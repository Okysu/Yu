package yu

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitForState(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for scheduler state")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestQueueOverloadAndGracefulShutdown(t *testing.T) {
	e := NewWithConfig(Config{EnableMetrics: true, ErrorHandler: JSONErrorHandler})
	started := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var calls atomic.Int32
	e.POST("/jobs/:id", PartitionBy(func(Request) string { return "key" }, 1),
		WithPartitionQueue(1, true), func(r Request) Response {
			calls.Add(1)
			if r.Param("id") == "first" {
				close(started)
				<-release
			}
			return Text(200, "ok")
		})
	e.GET("/ping", dagSkillResp1)
	done := make(chan int, 2)
	go func() { done <- serve(e, "POST", "/jobs/first", nil).Code }()
	<-started
	go func() { done <- serve(e, "POST", "/jobs/second", nil).Code }()
	lane := func() LaneStats { return e.Metrics()["POST-/jobs/:id"].Lanes[0] }
	waitForState(t, func() bool { return lane().Queued == 1 })
	checkJSONError(t, serve(e, "POST", "/jobs/full", nil), 503)
	if got := lane(); !got.Running || got.Capacity != 1 || got.Full != 1 || got.Rejected != 1 {
		t.Fatalf("full lane: %+v", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := e.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown of busy engine: %v", err)
	}
	checkJSONError(t, serve(e, "GET", "/ping", nil), 503)
	unblock()
	wait, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	if err := e.Shutdown(wait); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if status := <-done; status != 200 {
			t.Fatalf("accepted request returned %d", status)
		}
	}
	m := e.Metrics()["POST-/jobs/:id"]
	if calls.Load() != 2 || m.Calls != 3 || m.Errors != 1 || m.Lanes[0].Running || m.Lanes[0].Queued != 0 {
		t.Fatalf("drained stats: %+v", m)
	}
}

func TestSchedulerShutdownWakesSendersAndSkipsExpiredTasks(t *testing.T) {
	ps := newPartitionScheduler(1, func(Request) string { return "key" }, 1, false)
	started := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	defer ps.Close()
	first := make(chan error, 1)
	go func() {
		_, err := ps.Dispatch(context.Background(), Request{}, func() (Response, error) {
			close(started)
			<-release
			return Text(200, "ok"), nil
		})
		first <- err
	}()
	<-started
	var unexpected atomic.Bool
	never := func() (Response, error) { unexpected.Store(true); return Response{}, nil }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	queued := make(chan error, 1)
	go func() { _, err := ps.Dispatch(ctx, Request{}, never); queued <- err }()
	waitForState(t, func() bool { return ps.Stats()[0].Queued == 1 })
	cancel()
	if err := <-queued; !errors.Is(err, context.Canceled) {
		t.Fatalf("queued cancel: %v", err)
	}
	blocked := make(chan error, 1)
	go func() { _, err := ps.Dispatch(context.Background(), Request{}, never); blocked <- err }()
	waitForState(t, func() bool { return ps.Stats()[0].Full == 1 })
	ps.Close()
	select {
	case err := <-blocked:
		if !errors.Is(err, ErrSchedulerClosed) {
			t.Fatalf("blocked sender: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked sender did not wake up")
	}
	if err := ps.Shutdown(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown: %v", err)
	}
	unblock()
	wait, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	if err := ps.Shutdown(wait); err != nil {
		t.Fatal(err)
	}
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if unexpected.Load() || ps.Stats()[0].Skipped != 1 {
		t.Fatalf("cancelled work was executed: %+v", ps.Stats())
	}
}

func TestShutdownWaitsForLateSkills(t *testing.T) {
	for _, ready := range []bool{false, true} {
		e := New()
		started := make(chan struct{})
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		slow := func() dagA { close(started); <-release; return dagA{} }
		if ready {
			e.GET("/", slow, dagSkillB, func(dagB) Response { <-started; return Text(200, "ok") })
		} else {
			e.GET("/", slow, func() Response { <-started; return Text(200, "ok") })
		}
		if w := serve(e, "GET", "/", nil); w.Code != 200 {
			t.Fatal(w.Code)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		err := e.Shutdown(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("late skill not tracked: %v", err)
		}
		unblock()
		wait, stop := context.WithTimeout(context.Background(), time.Second)
		if err := e.Shutdown(wait); err != nil {
			t.Fatal(err)
		}
		stop()
	}
}

func TestRunStopsOnShutdown(t *testing.T) {
	e := New()
	done := make(chan error, 1)
	go func() { done <- e.Run("127.0.0.1:0") }()
	waitForState(t, func() bool {
		e.lifecycle.mu.Lock()
		defer e.lifecycle.mu.Unlock()
		return e.lifecycle.server != nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := e.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, http.ErrServerClosed) {
			t.Fatalf("Run: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("Run kept listening")
	}
	if err := e.Run("127.0.0.1:0"); !errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("Run after shutdown: %v", err)
	}
}

func TestTimedSerialWorkerIsDrainedAfterCancellation(t *testing.T) {
	e := NewWithConfig(Config{Timeout: time.Minute})
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var downstream atomic.Int32
	e.GET("/:id", func(req Request) dagA {
		if req.Param("id") == "late" {
			close(started)
			<-release
		}
		return dagA{}
	}, func(req Request, a dagA) Response {
		downstream.Add(1)
		return Text(200, req.Param("id"))
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	returned := make(chan struct{})
	go func() {
		req := httptest.NewRequest("GET", "/late", nil).WithContext(ctx)
		e.ServeHTTP(httptest.NewRecorder(), req)
		close(returned)
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("first skill did not start")
	}
	cancel()
	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		t.Fatal("cancellation waited for a blocked skill")
	}
	if w := serve(e, "GET", "/next", nil); w.Code != 200 || w.Body.String() != "next" {
		t.Fatalf("next request: %d %q", w.Code, w.Body)
	}
	wait, stop := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer stop()
	if err := e.Shutdown(wait); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown missed running serial worker: %v", err)
	}
	unblock()
	drain, done := context.WithTimeout(context.Background(), 2*time.Second)
	defer done()
	if err := e.Shutdown(drain); err != nil || downstream.Load() != 1 {
		t.Fatalf("drain: %v, downstream calls: %d", err, downstream.Load())
	}
}
