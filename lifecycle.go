package yu

import (
	"context"
	"fmt"
	"net/http"
	"sync"
)

type lifecycle struct {
	mu       sync.Mutex
	server   *http.Server
	drained  chan struct{}
	requests sync.WaitGroup
	workers  sync.WaitGroup
}

// Admission and the transition to draining share the lock so a request
// cannot increment a zero counter after Shutdown starts waiting.
func (l *lifecycle) begin() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.drained != nil {
		return false
	}
	l.requests.Add(1)
	return true
}

// Run serves until the listener fails or Shutdown closes it. A normal
// shutdown returns http.ErrServerClosed.
func (engine *Engine) Run(addr string) error {
	l := &engine.lifecycle
	l.mu.Lock()
	if l.drained != nil {
		l.mu.Unlock()
		return http.ErrServerClosed
	}
	if l.server != nil {
		l.mu.Unlock()
		return fmt.Errorf("yu: engine is already serving")
	}
	srv := &http.Server{Addr: addr, Handler: engine}
	l.server = srv
	l.mu.Unlock()

	err := srv.ListenAndServe()
	l.mu.Lock()
	l.server = nil
	l.mu.Unlock()
	return err
}

// Shutdown stops admission and waits for HTTP requests, queued tasks and
// outstanding skill goroutines. A deadline ends the wait. Draining continues,
// and another Shutdown call can wait for the same work. For an externally
// owned http.Server, also call its Shutdown to close the listener.
func (engine *Engine) Shutdown(ctx context.Context) error {
	l := &engine.lifecycle
	l.mu.Lock()
	if l.drained == nil {
		l.drained = make(chan struct{})
		go engine.drain(l.server, l.drained)
	}
	done := l.drained
	l.mu.Unlock()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (engine *Engine) drain(srv *http.Server, done chan struct{}) {
	ctx := context.Background()
	if srv != nil {
		_ = srv.Shutdown(ctx)
	}
	l := &engine.lifecycle
	l.requests.Wait()
	engine.Close()
	for _, entry := range engine.router.entries {
		if entry.scheduler != nil {
			_ = entry.scheduler.Shutdown(ctx)
		}
	}
	// No request or partition worker can start another skill from here.
	l.workers.Wait()
	close(done)
}
