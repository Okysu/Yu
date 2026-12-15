package yu

import (
	"context"
	"errors"
	"fmt"
	"log"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

// PartitionKeyFunc defines how to extract a sharding routing key (such as item_id or user_id)
// from a frozen Request.
type PartitionKeyFunc func(req Request) string

// RouteOption attaches scheduling policies (such as PartitionBy) to a route.
type RouteOption interface {
	apply(cfg *routeConfig)
}

type routeConfig struct {
	auth            any
	authBeforeBody  bool
	queueSize       int
	rejectFull      bool
	keyFn           PartitionKeyFunc
	workers         int
	timeout         time.Duration
	bodyLimit       int64
	inlineWaveLimit int
}

type partitionOption struct {
	keyFn   PartitionKeyFunc
	workers int
}

func (p partitionOption) apply(cfg *routeConfig) {
	cfg.keyFn = p.keyFn
	cfg.workers = p.workers
}

// PartitionBy configures the route to execute partitioned by the hash of the specified key.
// By default, it initializes 32 independent lock-free worker queues.
func PartitionBy(keyFn PartitionKeyFunc, workers ...int) RouteOption {
	w := 32
	if len(workers) > 0 && workers[0] > 0 {
		w = workers[0]
	}
	return partitionOption{keyFn: keyFn, workers: w}
}

type timeoutOption struct {
	d time.Duration
}

func (t timeoutOption) apply(cfg *routeConfig) {
	cfg.timeout = t.d
}

// WithTimeout covers partition queueing and execution. Its clock starts
// after body reading, or before authentication with RequireAuthBeforeBody.
// A nonpositive value disables the route timeout. Use http.Server.ReadTimeout
// to bound network reads.
func WithTimeout(d time.Duration) RouteOption {
	return timeoutOption{d: d}
}

type bodyLimitOption struct {
	maxBytes int64
}

func (o bodyLimitOption) apply(cfg *routeConfig) {
	cfg.bodyLimit = o.maxBytes
}

// WithBodyLimit caps the request body size for a route. Larger bodies are
// rejected with 413 Request Entity Too Large. maxBytes <= 0 disables the limit.
func WithBodyLimit(maxBytes int64) RouteOption {
	return bodyLimitOption{maxBytes: maxBytes}
}

type inlineWaveOption struct {
	maxNodes int
}

func (o inlineWaveOption) apply(cfg *routeConfig) {
	cfg.inlineWaveLimit = o.maxNodes
}

// WithInlineWaveLimit defaults to 1, allowing independent branches to overlap
// across waves. Values above 1 opt into wave-by-wave execution and run waves
// of at most maxNodes skills sequentially. This can reduce scheduling overhead
// for trivial CPU work.
func WithInlineWaveLimit(maxNodes int) RouteOption {
	return inlineWaveOption{maxNodes: maxNodes}
}

const defaultQueueSize = 256

type queueOption struct {
	size   int
	reject bool
}

func (o queueOption) apply(cfg *routeConfig) {
	cfg.queueSize, cfg.rejectFull = o.size, o.reject
}

// WithPartitionQueue sets the capacity of each PartitionBy lane. When
// rejectFull is true a full queue returns ErrQueueFull (HTTP 503) immediately.
func WithPartitionQueue(capacity int, rejectFull bool) RouteOption {
	if capacity < 1 {
		panic("yu: partition queue capacity must be positive")
	}
	return queueOption{capacity, rejectFull}
}

type partitionTask struct {
	ctx  context.Context
	fn   func() (Response, error)
	done chan executionResult
}

// PartitionScheduler maintains a fixed pool of worker goroutines to guarantee serial execution
// for identical keys while executing distinct keys concurrently.
//
// A scheduler is created per partitioned route, so the same key on two routes
// is not mutually exclusive. Lanes are hash buckets: different keys may map to
// the same lane and queue behind each other.
type PartitionScheduler struct {
	lanes []chan partitionTask
	keyFn PartitionKeyFunc

	stats      []laneCounters
	rejectFull bool
	mu         sync.Mutex
	stopping   chan struct{}
	drained    chan struct{}
	enqueuers  sync.WaitGroup
	workers    sync.WaitGroup
}

// NewPartitionScheduler initializes a PartitionScheduler with the specified number of worker
// lanes and key extraction function.
func NewPartitionScheduler(workers int, keyFn PartitionKeyFunc) *PartitionScheduler {
	return newPartitionScheduler(workers, keyFn, defaultQueueSize, false)
}

func newPartitionScheduler(workers int, keyFn PartitionKeyFunc, capacity int, rejectFull bool) *PartitionScheduler {
	workers = max(workers, 1)
	ps := &PartitionScheduler{
		lanes:      make([]chan partitionTask, workers),
		stats:      make([]laneCounters, workers),
		keyFn:      keyFn,
		rejectFull: rejectFull,
		stopping:   make(chan struct{}),
		drained:    make(chan struct{}),
	}
	ps.workers.Add(workers)
	for i := range ps.lanes {
		ps.lanes[i] = make(chan partitionTask, capacity)
		go ps.work(i)
	}
	return ps
}

func (ps *PartitionScheduler) work(i int) {
	defer ps.workers.Done()
	s := &ps.stats[i]
	for task := range ps.lanes[i] {
		if err := task.ctx.Err(); err != nil {
			s.skipped.Add(1)
			task.done <- executionResult{err: mapContextErr(err)}
			continue
		}
		s.running.Store(true)
		result := runPartitionTask(task.fn)
		s.running.Store(false)
		task.done <- result
	}
}

type laneCounters struct {
	running                 atomic.Bool
	full, rejected, skipped atomic.Uint64
}

// LaneStats describes the current backlog and cumulative overload events.
// Full counts arrivals that found a full queue, including those that waited.
type LaneStats struct {
	Queued   int    `json:"queued"`
	Capacity int    `json:"capacity"`
	Running  bool   `json:"running"`
	Full     uint64 `json:"full"`
	Rejected uint64 `json:"rejected"`
	Skipped  uint64 `json:"skipped"`
}

// Stats returns one snapshot per lane, in lane index order.
func (ps *PartitionScheduler) Stats() []LaneStats {
	stats := make([]LaneStats, len(ps.lanes))
	for i, lane := range ps.lanes {
		s := &ps.stats[i]
		stats[i] = LaneStats{
			Queued: len(lane), Capacity: cap(lane), Running: s.running.Load(),
			Full: s.full.Load(), Rejected: s.rejected.Load(), Skipped: s.skipped.Load(),
		}
	}
	return stats
}

// laneFor returns the lane index a key is pinned to.
func (ps *PartitionScheduler) laneFor(key string) int {
	return laneIndex(fnv32a(key), len(ps.lanes))
}

// laneIndex reduces a uint32 hash in unsigned space. Converting the hash to
// int first would produce a negative index on 32-bit platforms for hashes with
// the high bit set.
func laneIndex(h uint32, lanes int) int {
	return int(h % uint32(lanes))
}

// fnv32a is an allocation-free FNV-1a hash, matching hash/fnv.New32a.
func fnv32a(s string) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= prime32
	}
	return h
}

// ErrSchedulerClosed is returned when dispatching to a closed scheduler.
var ErrSchedulerClosed = errors.New("yu: partition scheduler is closed")

// ErrQueueFull indicates that an opt-in overload limit rejected a request.
var ErrQueueFull = errors.New("yu: partition queue is full")

// Dispatch routes a request to its designated worker queue based on the hashed key
// and blocks until execution completes or ctx is cancelled.
//
// Cancellation is honoured while the task waits in the queue and while it runs,
// so a route timeout is never stretched by a backlogged lane.
func (ps *PartitionScheduler) Dispatch(ctx context.Context, req Request, exec func() (Response, error)) (Response, error) {
	if err := ctx.Err(); err != nil {
		return Response{}, mapContextErr(err)
	}
	i := ps.laneFor(ps.keyFn(req))
	task := partitionTask{ctx: ctx, fn: exec, done: make(chan executionResult, 1)}
	if err := ps.enqueue(i, task); err != nil {
		return Response{}, err
	}
	select {
	case res := <-task.done:
		return res.resp, res.err
	case <-ctx.Done():
		return Response{}, mapContextErr(ctx.Err())
	}
}

func (ps *PartitionScheduler) enqueue(i int, task partitionTask) error {
	ps.mu.Lock()
	select {
	case <-ps.stopping:
		ps.mu.Unlock()
		return ErrSchedulerClosed
	default:
		ps.enqueuers.Add(1)
		ps.mu.Unlock()
	}
	defer ps.enqueuers.Done()

	lane := ps.lanes[i]
	select {
	case lane <- task:
		return nil
	default:
		ps.stats[i].full.Add(1)
	}
	if ps.rejectFull {
		ps.stats[i].rejected.Add(1)
		return ErrQueueFull
	}
	select {
	case lane <- task:
		return nil
	case <-task.ctx.Done():
		return mapContextErr(task.ctx.Err())
	case <-ps.stopping:
		return ErrSchedulerClosed
	}
}

// Close stops admission, wakes blocked senders and lets workers finish
// accepted tasks. It is safe to call more than once.
func (ps *PartitionScheduler) Close() {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	select {
	case <-ps.stopping:
		return
	default:
		close(ps.stopping)
	}
	go func() {
		ps.enqueuers.Wait()
		for _, lane := range ps.lanes {
			close(lane)
		}
		ps.workers.Wait()
		close(ps.drained)
	}()
}

// Shutdown closes the scheduler and waits for all workers to exit. If ctx
// expires, the workers continue draining and Shutdown may be called again.
func (ps *PartitionScheduler) Shutdown(ctx context.Context) error {
	ps.Close()
	select {
	case <-ps.drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// runPartitionTask isolates a lane from panics: a crashing task must not
// permanently kill the worker goroutine that serializes a shard.
func runPartitionTask(fn func() (Response, error)) (result executionResult) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[Yu Recovery] Panic recovered in partition worker: %v\n%s", r, debug.Stack())
			result = executionResult{err: fmt.Errorf("yu: partition worker panicked: %v", r)}
		}
	}()
	resp, err := fn()
	return executionResult{resp: resp, err: err}
}
