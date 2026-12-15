package yu

import (
	"context"
	"errors"
	"fmt"
	"log"
	"reflect"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	respType  = reflect.TypeOf(Response{})
	errorType = reflect.TypeOf((*error)(nil)).Elem()
	ctxType   = reflect.TypeOf((*context.Context)(nil)).Elem()
	reqType   = reflect.TypeOf(Request{})
)

// FuncNode wraps static metadata of a single atomic skill (reflected once at startup, zero metadata parsing overhead at runtime)
type FuncNode struct {
	Name     string
	Fn       reflect.Value
	InTypes  []reflect.Type
	OutTypes []reflect.Type

	index    int
	auth     bool
	metric   *metric
	argsPool sync.Pool // recycles []reflect.Value argument slices per node
}

// CompiledDAG is the startup-compiled execution plan of a route.
//
// Waves describe the topology. By default a skill can start as soon as its
// producers finish, even while unrelated skills in earlier waves are running.
// Response producers run in wave order to preserve deterministic early exits.
type CompiledDAG struct {
	RouteKey string
	Nodes    []*FuncNode
	Waves    [][]*FuncNode

	direct          func(Request) (Response, error)
	workers         *sync.WaitGroup // engine shutdown waits for late workers
	readyPlan       *readyPlan
	blackboards     *blackboardPool
	inlineWaveLimit int
}

// Each request gets its own values and scratch space for dependency tracking.
type blackboard struct {
	values    map[reflect.Type]reflect.Value
	remaining []int
	ready     []*FuncNode
}

type blackboardPool struct {
	pool sync.Pool
}

func newBlackboardPool(size int) *blackboardPool {
	p := &blackboardPool{}
	p.pool.New = func() any {
		return &blackboard{values: make(map[reflect.Type]reflect.Value, size)}
	}
	return p
}

func (p *blackboardPool) get() *blackboard {
	return p.pool.Get().(*blackboard)
}

func (p *blackboardPool) put(b *blackboard) {
	// Drop references so pooled maps do not retain request bodies or outputs.
	clear(b.values)
	p.pool.Put(b)
}

// CompileDAG compiles a DAG into a CompiledDAG.
//
// Compilation is strict on purpose: ambiguous causality, impossible flows and
// non-deterministic terminal signals are rejected at startup instead of
// surfacing as wrong answers at runtime.
func CompileDAG(routeKey string, singletons map[reflect.Type]reflect.Value, rawFuncs ...any) *CompiledDAG {
	return compileDAG(routeKey, singletons, nil, rawFuncs...)
}

func compileDAG(routeKey string, singletons map[reflect.Type]reflect.Value, auth any, rawFuncs ...any) *CompiledDAG {
	if auth != nil {
		rawFuncs = append([]any{auth}, rawFuncs...)
	}
	if len(rawFuncs) == 0 {
		panic(fmt.Sprintf("yu: route [%s] must have at least one skill node", routeKey))
	}

	nodes := make([]*FuncNode, 0, len(rawFuncs))
	availableTypes := make(map[reflect.Type]bool, len(singletons)+2)

	// pre-register global singletons
	availableTypes[reqType] = true
	availableTypes[ctxType] = true
	for t := range singletons {
		availableTypes[t] = true
	}

	// producers enforces single assignment per data type.
	producers := make(map[reflect.Type]*FuncNode)
	responseProducers := 0

	// parse all nodes
	for i, raw := range rawFuncs {
		v := reflect.ValueOf(raw)
		if !v.IsValid() || v.Kind() != reflect.Func || v.IsNil() {
			panic(fmt.Sprintf("yu: route [%s] node #%d is not a function", routeKey, i))
		}

		t := v.Type()
		name := getFuncName(v)

		if t.IsVariadic() {
			panic(fmt.Sprintf("yu: route [%s] node #%d [%s] is variadic; skills must declare fixed parameters", routeKey, i, name))
		}

		inTypes := make([]reflect.Type, t.NumIn())
		for j := range inTypes {
			inTypes[j] = t.In(j)
		}

		outTypes := make([]reflect.Type, t.NumOut())
		for j := range outTypes {
			outTypes[j] = t.Out(j)
		}

		for _, in := range inTypes {
			if in == respType {
				panic(fmt.Sprintf(
					"yu: route [%s] node #%d [%s] takes yu.Response as input; Response is a terminal signal, not data",
					routeKey, i, name))
			}
		}

		for j, out := range outTypes {
			if out == errorType && j != len(outTypes)-1 {
				panic(fmt.Sprintf(
					"yu: route [%s] node #%d [%s] returns error before other values; error must be the last return value",
					routeKey, i, name))
			}
		}

		node := &FuncNode{
			Name:     name,
			Fn:       v,
			InTypes:  inTypes,
			OutTypes: outTypes,
			index:    i,
			auth:     auth != nil && i == 0,
		}
		for _, out := range outTypes {
			if out == errorType {
				continue
			}
			if out == respType {
				responseProducers++
				continue
			}
			if out == reqType {
				panic(fmt.Sprintf(
					"yu: route [%s] node #%d [%s] produces yu.Request; request data is already provided and cannot be shadowed",
					routeKey, i, name))
			}
			if out == ctxType {
				panic(fmt.Sprintf(
					"yu: route [%s] node #%d [%s] produces context.Context; the request context is already provided and cannot be shadowed",
					routeKey, i, name))
			}
			if _, isSingleton := singletons[out]; isSingleton {
				panic(fmt.Sprintf(
					"yu: route [%s] node #%d [%s] produces %v, which collides with a provided singleton",
					routeKey, i, name, out))
			}
			if prev, ok := producers[out]; ok {
				panic(fmt.Sprintf(
					"yu: route [%s] output type %v is produced by both [%s] and [%s]; a type has exactly one producer — declare a distinct type for a refined value",
					routeKey, out, prev.Name, name))
			}
			producers[out] = node
		}

		node.argsPool.New = func() any {
			args := make([]reflect.Value, len(node.InTypes))
			return &args
		}
		nodes = append(nodes, node)
	}

	if responseProducers == 0 {
		panic(fmt.Sprintf("yu: route [%s] has no skill producing yu.Response", routeKey))
	}

	pending := make([]*FuncNode, len(nodes))
	copy(pending, nodes)

	var waves [][]*FuncNode
	if auth != nil {
		guard := nodes[0]
		guard.validateAuth(routeKey, availableTypes)
		waves = append(waves, []*FuncNode{guard})
		availableTypes[guard.OutTypes[0]] = true
		pending = pending[1:]
	}

	// topological sort to build execution waves
	for len(pending) > 0 {
		var currentWave []*FuncNode
		var nextPending []*FuncNode

		for _, node := range pending {
			ready := true
			for _, in := range node.InTypes {
				if !availableTypes[in] {
					ready = false
					break
				}
			}
			if ready {
				currentWave = append(currentWave, node)
			} else {
				nextPending = append(nextPending, node)
			}
		}

		if len(currentWave) == 0 {
			var missingDetails []string
			for _, n := range nextPending {
				for _, in := range n.InTypes {
					if !availableTypes[in] {
						missingDetails = append(missingDetails, fmt.Sprintf("%s needs %v", n.Name, in))
					}
				}
			}
			panic(fmt.Sprintf("yu: route [%s] unresolvable or cyclic dependencies: %v", routeKey, missingDetails))
		}

		for _, node := range currentWave {
			for _, out := range node.OutTypes {
				if out != errorType && out != respType {
					availableTypes[out] = true
				}
			}
		}

		waves = append(waves, currentWave)
		pending = nextPending
	}

	// A wave may have only one response producer. Across waves their
	// topological order determines which one gets to respond first.
	for waveIndex, wave := range waves {
		var waveProducers []string
		for _, n := range wave {
			for _, out := range n.OutTypes {
				if out == respType {
					waveProducers = append(waveProducers, n.Name)
					break
				}
			}
		}
		if len(waveProducers) > 1 {
			panic(fmt.Sprintf(
				"yu: route [%s] wave %d has multiple skills producing yu.Response: %v; a wave runs concurrently, so its terminal signal must be unique",
				routeKey, waveIndex, waveProducers))
		}
	}

	// Single-skill routes with common signatures need no reflection or
	// blackboard at request time.
	var direct func(Request) (Response, error)
	if len(rawFuncs) == 1 {
		switch fn := rawFuncs[0].(type) {
		case func(Request) Response:
			direct = func(req Request) (Response, error) { return fn(req), nil }
		case func(Request) (Response, error):
			direct = fn
		}
	}
	return &CompiledDAG{
		direct:          direct,
		RouteKey:        routeKey,
		Nodes:           nodes,
		Waves:           waves,
		readyPlan:       compileReadyPlan(waves, producers, len(nodes)),
		blackboards:     newBlackboardPool(len(singletons) + len(nodes) + 2),
		inlineWaveLimit: 1,
	}
}

// SetInlineWaveLimit opts into wave-by-wave scheduling when n > 1. Waves
// with at most n skills then run sequentially. Values below 1 are treated
// as 1. Call it before using the DAG concurrently.
func (dag *CompiledDAG) SetInlineWaveLimit(n int) {
	if n < 1 {
		n = 1
	}
	dag.inlineWaveLimit = n
}

// Run executes a single request, propagating cancellation and recovering skill panics.
func (dag *CompiledDAG) Run(parent context.Context, singletons map[reflect.Type]reflect.Value, req Request) (Response, error) {
	return dag.run(parent, singletons, req, reflect.Value{})
}

// A timed request has one waiting caller and one scheduler. Serial skills
// stay on the scheduler goroutine, including in explicitly inlined waves.
var timedResults = sync.Pool{New: func() any { return make(chan executionResult, 1) }}

func (dag *CompiledDAG) run(parent context.Context, singletons map[reflect.Type]reflect.Value, req Request, identity reflect.Value) (Response, error) {
	if _, timed := parent.Deadline(); !timed {
		return dag.execute(parent, singletons, req, identity)
	}
	if err := parent.Err(); err != nil {
		return Response{}, mapContextErr(err)
	}

	done := timedResults.Get().(chan executionResult)
	if dag.workers != nil {
		dag.workers.Add(1)
	}
	go func() {
		if dag.workers != nil {
			defer dag.workers.Done()
		}
		resp, err := dag.execute(parent, singletons, req, identity)
		done <- executionResult{resp: resp, err: err}
	}()
	select {
	case result := <-done:
		timedResults.Put(done)
		if err := parent.Err(); err != nil {
			return Response{}, mapContextErr(err)
		}
		return result.resp, result.err
	case <-parent.Done():
		// The worker can still send. Never reuse its channel in this case.
		return Response{}, mapContextErr(parent.Err())
	}
}

func (b *blackboard) seed(singletons map[reflect.Type]reflect.Value, req Request) {
	for k, v := range singletons {
		b.values[k] = v
	}
	b.values[reqType] = reflect.ValueOf(req)
	b.values[ctxType] = reflect.ValueOf(req.Context)
}

func (dag *CompiledDAG) execute(parent context.Context, singletons map[reflect.Type]reflect.Value, req Request, identity reflect.Value) (Response, error) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	req.Context = ctx
	if dag.direct != nil {
		return dag.runDirect(req)
	}

	var board *blackboard

	// keepBoard is set when returning while wave goroutines may still read the
	// map; such a board is dropped instead of being cleared and pooled.
	keepBoard := false
	if dag.blackboards != nil {
		board = dag.blackboards.get()
		defer func() {
			if !keepBoard {
				dag.blackboards.put(board)
			}
		}()
	} else {
		board = &blackboard{values: make(map[reflect.Type]reflect.Value, len(singletons)+len(dag.Nodes)+2)}
	}

	board.seed(singletons, req)
	blackboard := board.values
	waves := dag.Waves
	if identity.IsValid() {
		// The pre-body guard completed in the HTTP layer.
		blackboard[identity.Type()] = identity
		waves = waves[1:]
	}
	if dag.readyPlan != nil && dag.inlineWaveLimit <= 1 {
		return dag.runReady(ctx, board, identity.IsValid())
	}

	inlineLimit := dag.inlineWaveLimit
	if inlineLimit < 1 {
		inlineLimit = 1
	}

	for _, wave := range waves {
		// Check for request timeout or client disconnection before entering the next wave.
		if err := ctx.Err(); err != nil {
			return Response{}, mapContextErr(err)
		}

		if len(wave) <= inlineLimit {
			for _, n := range wave {
				args, err := n.acquireArgs(blackboard)
				if err != nil {
					return Response{}, err
				}
				result := n.call(ctx, args)
				if err := ctx.Err(); err != nil {
					return Response{}, mapContextErr(err)
				}
				if result.err != nil {
					return Response{}, result.err
				}
				if resp, ok := absorbOutputs(result.outs, blackboard); ok {
					return resp, nil
				}
			}
			continue
		}

		// Concurrent path. The first node that returns an error or a non-zero
		// Response claims the early slot, cancels the wave, and lets the
		// request return without waiting for its siblings.
		results := make([]waveResult, len(wave))
		var early int32 = -1
		// The last worker signals completion without a separate waiter.
		doneCh := make(chan struct{})
		var remaining atomic.Int32
		remaining.Store(int32(len(wave)))

		if dag.workers != nil {
			dag.workers.Add(len(wave))
		}
		for idx, node := range wave {
			go func(i int, n *FuncNode) {
				if dag.workers != nil {
					defer dag.workers.Done()
				}
				defer func() {
					if remaining.Add(-1) == 0 {
						close(doneCh)
					}
				}()
				args, err := n.acquireArgs(blackboard)
				if err != nil {
					results[i] = waveResult{err: err}
					if atomic.CompareAndSwapInt32(&early, -1, int32(i)) {
						cancel()
					}
					return
				}
				// Guard each child goroutine with safeCall to capture panics and errors.
				outs, callErr := safeCall(ctx, n, *args)
				n.releaseArgs(args)
				results[i] = waveResult{outs: outs, err: callErr}

				abort := callErr != nil
				if !abort {
					_, abort = findResponse(outs)
				}
				if abort && atomic.CompareAndSwapInt32(&early, -1, int32(i)) {
					cancel()
				}
			}(idx, node)
		}

		// Wait for every node, the first terminal signal, or cancellation.
		select {
		case <-doneCh:
			if idx := atomic.LoadInt32(&early); idx >= 0 {
				return interpretWaveResult(results[idx], ctx)
			}
		case <-ctx.Done():
			keepBoard = true
			cancel()
			if idx := atomic.LoadInt32(&early); idx >= 0 {
				return interpretWaveResult(results[idx], ctx)
			}
			return Response{}, mapContextErr(ctx.Err())
		}

		for _, res := range results {
			if res.err != nil {
				// Capture the context error before cancelling, otherwise our own
				// cancel would mask a deadline with context.Canceled.
				ctxErr := ctx.Err()
				cancel()
				if ctxErr != nil {
					return Response{}, mapContextErr(ctxErr)
				}
				return Response{}, res.err
			}
			if resp, ok := absorbOutputs(res.outs, blackboard); ok {
				cancel()
				return resp, nil
			}
		}

		if err := ctx.Err(); err != nil {
			cancel()
			return Response{}, mapContextErr(err)
		}
	}

	return Response{}, fmt.Errorf("yu: pipeline finished without producing Response")
}

// waveResult is the outcome of a single skill in a concurrent wave.
type waveResult struct {
	outs []reflect.Value
	err  error
}

// findResponse returns the first non-zero Response among a skill's outputs.
func findResponse(outs []reflect.Value) (Response, bool) {
	for _, out := range outs {
		if out.Type() == respType {
			if r := out.Interface().(Response); r.Status != 0 || len(r.Body) > 0 {
				return r, true
			}
		}
	}
	return Response{}, false
}

// interpretWaveResult turns the node that won the early slot into a route
// result. A deadline still wins over the skill's own error.
func interpretWaveResult(res waveResult, ctx context.Context) (Response, error) {
	if res.err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return Response{}, ErrRouteTimeout
		}
		return Response{}, res.err
	}
	if resp, ok := findResponse(res.outs); ok {
		return resp, nil
	}
	if err := ctx.Err(); err != nil {
		return Response{}, mapContextErr(err)
	}
	return Response{}, fmt.Errorf("yu: wave aborted without a terminal result")
}

// acquireArgs fills a pooled argument slice for the node's declared inputs.
func (n *FuncNode) acquireArgs(blackboard map[reflect.Type]reflect.Value) (*[]reflect.Value, error) {
	argsPtr := n.argsPool.Get().(*[]reflect.Value)
	args := *argsPtr
	if len(args) != len(n.InTypes) {
		args = make([]reflect.Value, len(n.InTypes))
		*argsPtr = args
	}

	for i, inType := range n.InTypes {
		v, ok := blackboard[inType]
		if !ok {
			n.releaseArgs(argsPtr)
			return nil, fmt.Errorf("yu: missing dependency %v for skill [%s]", inType, n.Name)
		}
		args[i] = v
	}
	return argsPtr, nil
}

// releaseArgs clears references and returns the slice to the node's pool.
func (n *FuncNode) releaseArgs(argsPtr *[]reflect.Value) {
	for i := range *argsPtr {
		(*argsPtr)[i] = reflect.Value{}
	}
	n.argsPool.Put(argsPtr)
}

// absorbOutputs records non-Response outputs on the blackboard and reports a
// non-zero Response as the terminal result of the route.
func absorbOutputs(outs []reflect.Value, blackboard map[reflect.Type]reflect.Value) (Response, bool) {
	for _, out := range outs {
		if out.Type() == respType {
			r := out.Interface().(Response)
			if r.Status != 0 || len(r.Body) > 0 {
				return r, true
			}
			continue
		}
		blackboard[out.Type()] = out
	}
	return Response{}, false
}

// mapContextErr converts a deadline expiry into ErrRouteTimeout.
func mapContextErr(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return ErrRouteTimeout
	}
	return err
}

// getFuncName extracts the short name of a function for logging and debugging.
func getFuncName(v reflect.Value) string {
	fullName := runtime.FuncForPC(v.Pointer()).Name()
	if idx := strings.LastIndex(fullName, "."); idx != -1 {
		return fullName[idx+1:]
	}
	return fullName
}

var ErrRouteTimeout = errors.New("yu: route execution timed out")

func recoverSkill(n *FuncNode, err *error) {
	if r := recover(); r != nil {
		log.Printf("[Yu Recovery] Panic recovered in skill [%s]: %v\n%s", n.Name, r, debug.Stack())
		*err = fmt.Errorf("skill [%s] panicked: %v", n.Name, r)
	}
}

func (dag *CompiledDAG) runDirect(req Request) (resp Response, err error) {
	if err := req.Context.Err(); err != nil {
		return Response{}, mapContextErr(err)
	}
	n := dag.Nodes[0]
	if n.metric != nil {
		start := time.Now()
		defer func() {
			n.metric.observe(start, err != nil || resp.Status >= 400 || req.Context.Err() == context.DeadlineExceeded)
		}()
	}
	defer recoverSkill(n, &err)
	resp, err = dag.direct(req)
	if ctxErr := req.Context.Err(); ctxErr != nil {
		return Response{}, mapContextErr(ctxErr)
	}
	if err != nil {
		return Response{}, err
	}
	if resp.Status == 0 && len(resp.Body) == 0 {
		return Response{}, fmt.Errorf("yu: pipeline finished without producing Response")
	}
	return resp, nil
}

// safeCall isolates a skill panic and strips its optional trailing error.
func safeCall(ctx context.Context, n *FuncNode, args []reflect.Value) (outs []reflect.Value, err error) {
	if n.metric != nil {
		start := time.Now()
		defer func() {
			resp, _ := findResponse(outs)
			n.metric.observe(start, err != nil || resp.Status >= 400 || ctx.Err() == context.DeadlineExceeded)
		}()
	}
	defer recoverSkill(n, &err)

	outs = n.Fn.Call(args)
	if len(outs) > 0 && outs[len(outs)-1].Type() == errorType {
		if !outs[len(outs)-1].IsNil() {
			err = outs[len(outs)-1].Interface().(error)
		}
		outs = outs[:len(outs)-1]
	}
	if n.auth && err == nil {
		err = checkIdentity(outs[0])
	}
	return outs, err
}
