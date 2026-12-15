package yu

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type dagA struct{ V int }
type dagB struct{ V int }
type dagC struct{ V int }
type dagDep struct{ Name string }
type dagSingleton struct{}

func dagSkillA(req Request) dagA                            { return dagA{V: 1} }
func dagSkillA2(req Request) dagA                           { return dagA{V: 2} }
func dagSkillB(req Request) dagB                            { return dagB{V: 2} }
func dagSkillFinalA(a dagA) Response                        { return Text(200, "final") }
func dagSkillNeedsC(req Request, c dagC) Response           { return Text(200, "c") }
func dagSkillCycleA(b dagB) dagA                            { return dagA{} }
func dagSkillCycleB(a dagA) dagB                            { return dagB{} }
func dagSkillPanic(req Request) dagA                        { panic("boom") }
func dagSkillUseDep(d *dagDep, req Request) Response        { return Text(200, d.Name) }
func dagSkillNeedsResponse(r Response) Response             { return Text(200, "x") }
func dagSkillVariadic(req Request, vals ...string) Response { return Text(200, "v") }
func dagSkillErrNotLast(req Request) (error, dagA)          { return nil, dagA{} }
func dagSkillRespZero(req Request) Response                 { return Response{} }
func dagSkillResp1(req Request) Response                    { return Text(200, "one") }
func dagSkillResp2(req Request) Response                    { return Text(200, "two") }

func dagSkillMerge(a dagA, b dagB) Response {
	return Text(200, fmt.Sprintf("a=%d,b=%d", a.V, b.V))
}

func dagSkillSlowA(req Request) dagA            { time.Sleep(200 * time.Millisecond); return dagA{} }
func dagSkillSlowB(req Request) dagB            { time.Sleep(200 * time.Millisecond); return dagB{} }
func dagSkillMergeSlow(a dagA, b dagB) Response { return Text(200, "merged") }

func dagSkillCtxAware(req Request) Response {
	select {
	case <-time.After(time.Second):
		return Text(200, "late")
	case <-req.Context.Done():
		return Response{}
	}
}

func dagSkillHasDeadline(req Request) Response {
	if _, ok := req.Context.Deadline(); ok {
		return Text(200, "yes")
	}
	return Text(200, "no")
}

func dagSkillErr(req Request) (Response, error) {
	return Response{}, errors.New("skill failed")
}

func dagSkillReturnsRequest(req Request) (Request, Response) {
	return req, Text(200, "shadowed")
}

func dagSkillReturnsContext(req Request) (context.Context, Response) {
	return req.Context, Text(200, "shadowed")
}

func dagSkillReturnsSingleton(req Request) (dagSingleton, Response) {
	return dagSingleton{}, Text(200, "shadowed")
}

func expectPanicContains(t *testing.T, substr string, fn func()) {
	t.Helper()
	defer func() {
		r := recover()
		if r == nil {
			t.Fatalf("expected a panic containing %q", substr)
		}
		if msg, ok := r.(string); !ok || !strings.Contains(msg, substr) {
			t.Fatalf("panic = %v, want a message containing %q", r, substr)
		}
	}()
	fn()
}

func expectPanic(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatal("expected a compile-time panic")
		}
	}()
	fn()
}

func TestCompileBuildsWaves(t *testing.T) {
	dag := CompileDAG("GET-/w", nil, dagSkillA, dagSkillB, dagSkillMerge)

	if len(dag.Waves) != 2 {
		t.Fatalf("waves = %d, want 2", len(dag.Waves))
	}
	if len(dag.Waves[0]) != 2 || len(dag.Waves[1]) != 1 {
		t.Fatalf("wave sizes = %d/%d, want 2/1", len(dag.Waves[0]), len(dag.Waves[1]))
	}
	if len(dag.Nodes) != 3 {
		t.Fatalf("nodes = %d, want 3", len(dag.Nodes))
	}
	if dag.readyPlan != nil {
		t.Fatal("a complete join should use the wave fast path")
	}
}

func TestRunParallelMerge(t *testing.T) {
	dag := CompileDAG("GET-/w", nil, dagSkillA, dagSkillB, dagSkillMerge)

	resp, err := dag.Run(context.Background(), nil, Request{})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if resp.String() != "a=1,b=2" {
		t.Fatalf("body = %q", resp.String())
	}
}

func TestRunStartsDependentWhileUnrelatedSkillIsRunning(t *testing.T) {
	aStarted := make(chan struct{})
	cStarted := make(chan struct{})
	a := func() (dagA, error) {
		close(aStarted)
		select {
		case <-cStarted:
			return dagA{V: 1}, nil
		case <-time.After(time.Second):
			return dagA{}, errors.New("C waited for A even though it only needs B")
		}
	}
	b := func() dagB {
		<-aStarted
		return dagB{V: 2}
	}
	c := func(b dagB) dagC {
		close(cStarted)
		return dagC{V: b.V + 1}
	}
	join := func(a dagA, c dagC) Response {
		return Text(200, fmt.Sprintf("a=%d,c=%d", a.V, c.V))
	}

	// Register out of order. Only the join needs both branches to finish.
	dag := CompileDAG("GET-/overlap", nil, join, c, a, b)
	resp, err := dag.Run(context.Background(), nil, Request{})
	if err != nil {
		t.Fatal(err)
	}
	if resp.String() != "a=1,c=3" {
		t.Fatalf("body = %q", resp.String())
	}
}

func TestRunDependentCanTerminateWhileSiblingIsRunning(t *testing.T) {
	boom := errors.New("C failed")
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"response", nil},
		{"error", boom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{})
			cancelled := make(chan struct{})
			a := func(ctx context.Context) dagA {
				close(started)
				<-ctx.Done()
				close(cancelled)
				return dagA{}
			}
			b := func() dagB {
				<-started
				return dagB{}
			}
			c := func(dagB) (Response, error) { return Text(200, "C"), tc.err }
			dag := CompileDAG("GET-/early", nil, a, b, c)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			resp, err := dag.Run(ctx, nil, Request{})
			if err != tc.err || (err == nil && resp.String() != "C") {
				t.Fatalf("got %q, %v, want C to terminate the request with error %v", resp.String(), err, tc.err)
			}
			select {
			case <-cancelled:
			case <-ctx.Done():
				t.Fatal("A did not observe cancellation")
			}
		})
	}
}

func TestRunOrdersResponseProducersOnSeparateBranches(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cache Response
		want  string
	}{
		{"hit", Text(200, "cached"), "cached"},
		{"miss", Response{}, "fallback"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Both consumers of B have their data before the cache lookup
			// finishes. Only the response producer must wait for the lookup.
			processed := make(chan struct{})
			cache := func(ctx context.Context) Response {
				select {
				case <-processed:
				case <-ctx.Done():
				}
				return tc.cache
			}
			process := func(dagB) { close(processed) }
			var calls atomic.Int32
			fallback := func(dagB) Response {
				calls.Add(1)
				return Text(200, "fallback")
			}
			dag := CompileDAG("GET-/cache", nil, fallback, dagSkillB, cache, process)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			resp, err := dag.Run(ctx, nil, Request{})
			if err != nil || resp.String() != tc.want {
				t.Fatalf("got %q, %v, want %q", resp.String(), err, tc.want)
			}
			if tc.name == "hit" && calls.Load() != 0 {
				t.Fatal("fallback ran on a cache hit")
			}
		})
	}
}

func TestRunSharedProducersAcrossRequests(t *testing.T) {
	// One consumer uses multiple values from the same producer. The join
	// also needs the other root, which may finish in any order.
	type left string
	type right string
	type other string
	dag := CompileDAG("GET-/shared", nil,
		func(r Request) (dagA, dagB) { return dagA{V: 1}, dagB{V: 2} },
		func(r Request) other { return other(r.Path) },
		func(a, again dagA, b dagB, r Request) left {
			return left(fmt.Sprintf("%s-%d", r.Path, a.V+again.V+b.V))
		},
		func(b dagB, r Request) right { return right(fmt.Sprintf("%s-%d", r.Path, b.V)) },
		func(l left, r right, o other) Response { return Text(200, fmt.Sprint(l, "/", r, "/", o)) },
	)

	for i := 0; i < 32; i++ {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			path := fmt.Sprint(i)
			resp, err := dag.Run(context.Background(), nil, Request{Path: path})
			if want := path + "-4/" + path + "-2/" + path; err != nil || resp.String() != want {
				t.Fatalf("got %q, %v, want %q", resp.String(), err, want)
			}
		})
	}
}

func TestRunReadyDeadline(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	dag := CompileDAG("GET-/deadline", nil,
		func() dagA { <-release; return dagA{} },
		dagSkillB,
		func(dagB) Response { <-release; return Text(200, "late") },
	)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := dag.Run(ctx, nil, Request{})
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrRouteTimeout) {
			t.Fatalf("err = %v, want ErrRouteTimeout", err)
		}
	case <-time.After(time.Second):
		t.Fatal("scheduler waited for skills that ignored cancellation")
	}
}

func TestRunReadyInlineOptIn(t *testing.T) {
	var finished atomic.Bool
	dag := CompileDAG("GET-/inline", nil,
		dagSkillB,
		func() dagA { finished.Store(true); return dagA{} },
		func(dagB) Response { return Text(200, fmt.Sprint(finished.Load())) },
	)
	dag.SetInlineWaveLimit(2)
	resp, err := dag.Run(context.Background(), nil, Request{})
	if err != nil || resp.String() != "true" {
		t.Fatalf("got %q, %v, want the inlined wave to finish first", resp.String(), err)
	}
}

func TestCompileRequiresResponseProducer(t *testing.T) {
	expectPanic(t, func() {
		CompileDAG("GET-/w", nil, dagSkillA)
	})
}

func TestCompileRejectsMultipleResponseInSameWave(t *testing.T) {
	expectPanic(t, func() {
		CompileDAG("GET-/w", nil, dagSkillResp1, dagSkillResp2)
	})
}

func TestRunAllowsOneResponseProducerPerWave(t *testing.T) {
	hit := func(req Request) (Response, dagC) { return Text(200, "hit"), dagC{} }
	fallbackRan := false
	fallback := func(c dagC) Response {
		fallbackRan = true
		return Text(200, "fallback")
	}

	dag := CompileDAG("GET-/cache", nil, hit, fallback)
	if len(dag.Waves) != 2 {
		t.Fatalf("waves = %d, want 2", len(dag.Waves))
	}

	resp, err := dag.Run(context.Background(), nil, Request{})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if resp.String() != "hit" {
		t.Fatalf("body = %q, want hit", resp.String())
	}
	if fallbackRan {
		t.Fatal("later wave must not run after an earlier wave produced a response")
	}

	miss := func(req Request) (Response, dagC) { return Response{}, dagC{} }
	dag = CompileDAG("GET-/cache", nil, miss, fallback)
	fallbackRan = false

	resp, err = dag.Run(context.Background(), nil, Request{})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if resp.String() != "fallback" {
		t.Fatalf("body = %q, want fallback", resp.String())
	}
	if !fallbackRan {
		t.Fatal("later wave should run when the earlier wave produced no response")
	}
}

func TestCompileRejectsDuplicateProducers(t *testing.T) {
	expectPanic(t, func() {
		CompileDAG("GET-/w", nil, dagSkillA, dagSkillA2, dagSkillFinalA)
	})
}

func TestCompileRejectsMissingDependency(t *testing.T) {
	expectPanic(t, func() {
		CompileDAG("GET-/w", nil, dagSkillNeedsC)
	})
}

func TestCompileRejectsCyclicDependencies(t *testing.T) {
	expectPanic(t, func() {
		CompileDAG("GET-/w", nil, dagSkillCycleA, dagSkillCycleB, dagSkillFinalA)
	})
}

func TestCompileRejectsVariadicSkill(t *testing.T) {
	expectPanic(t, func() {
		CompileDAG("GET-/w", nil, dagSkillVariadic)
	})
}

func TestCompileRejectsMisplacedError(t *testing.T) {
	expectPanic(t, func() {
		CompileDAG("GET-/w", nil, dagSkillErrNotLast)
	})
}

func TestCompileRejectsResponseAsInput(t *testing.T) {
	expectPanic(t, func() {
		CompileDAG("GET-/w", nil, dagSkillResp1, dagSkillNeedsResponse)
	})
}

func TestCompileRejectsShadowingRequest(t *testing.T) {
	expectPanicContains(t, "yu.Request", func() {
		CompileDAG("GET-/w", nil, dagSkillReturnsRequest)
	})
}

func TestCompileRejectsShadowingContext(t *testing.T) {
	expectPanicContains(t, "context.Context", func() {
		CompileDAG("GET-/w", nil, dagSkillReturnsContext)
	})
}

func TestCompileRejectsShadowingSingleton(t *testing.T) {
	singletons := map[reflect.Type]reflect.Value{
		reflect.TypeOf(dagSingleton{}): reflect.ValueOf(dagSingleton{}),
	}

	expectPanicContains(t, "singleton", func() {
		CompileDAG("GET-/w", singletons, dagSkillReturnsSingleton)
	})
}

func TestRunRecoversFromPanic(t *testing.T) {
	dag := CompileDAG("GET-/w", nil, dagSkillPanic, dagSkillFinalA)

	_, err := dag.Run(context.Background(), nil, Request{})
	if err == nil || !strings.Contains(err.Error(), "panicked") {
		t.Fatalf("err = %v, want a recovered panic", err)
	}
}

func TestRunRecoversFromPanicInParallelWave(t *testing.T) {
	dag := CompileDAG("GET-/w", nil, dagSkillPanic, dagSkillB, dagSkillMerge)

	_, err := dag.Run(context.Background(), nil, Request{})
	if err == nil || !strings.Contains(err.Error(), "panicked") {
		t.Fatalf("err = %v, want a recovered panic", err)
	}
}

func TestRunTimeoutReturnsErrRouteTimeout(t *testing.T) {
	dag := CompileDAG("GET-/w", nil, dagSkillCtxAware)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	_, err := dag.Run(ctx, nil, Request{})
	if !errors.Is(err, ErrRouteTimeout) {
		t.Fatalf("err = %v, want ErrRouteTimeout", err)
	}
}

func TestRunTimeoutAbortsParallelWave(t *testing.T) {
	dag := CompileDAG("GET-/w", nil, dagSkillSlowA, dagSkillSlowB, dagSkillMergeSlow)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := dag.Run(ctx, nil, Request{})
	elapsed := time.Since(start)

	if !errors.Is(err, ErrRouteTimeout) {
		t.Fatalf("err = %v, want ErrRouteTimeout", err)
	}
	if elapsed > 150*time.Millisecond {
		t.Fatalf("parallel wave waited for slow skills: %v", elapsed)
	}
}

func TestRunPropagatesDeadline(t *testing.T) {
	dag := CompileDAG("GET-/w", nil, dagSkillHasDeadline)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	resp, err := dag.Run(ctx, nil, Request{})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if resp.String() != "yes" {
		t.Fatalf("skill did not receive a deadline-bearing context")
	}
}

func TestRunInjectsSingletons(t *testing.T) {
	dep := &dagDep{Name: "singleton"}
	singletons := map[reflect.Type]reflect.Value{
		reflect.TypeOf(dep): reflect.ValueOf(dep),
	}

	dag := CompileDAG("GET-/w", singletons, dagSkillUseDep)

	resp, err := dag.Run(context.Background(), singletons, Request{})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if resp.String() != "singleton" {
		t.Fatalf("body = %q", resp.String())
	}
}

func TestRunReturnsSkillError(t *testing.T) {
	dag := CompileDAG("GET-/w", nil, dagSkillErr)

	_, err := dag.Run(context.Background(), nil, Request{})
	if err == nil || !strings.Contains(err.Error(), "skill failed") {
		t.Fatalf("err = %v", err)
	}
}

func TestRunFailsFastWithinWave(t *testing.T) {
	var canceled int32
	slowDone := make(chan struct{})

	fastErr := func(req Request) (dagA, error) {
		return dagA{}, errors.New("boom")
	}
	slow := func(req Request) (dagB, error) {
		select {
		case <-time.After(2 * time.Second):
		case <-req.Context.Done():
			atomic.StoreInt32(&canceled, 1)
		}
		close(slowDone)
		return dagB{}, req.Context.Err()
	}
	merge := func(a dagA, b dagB) Response { return Text(200, "ok") }

	dag := CompileDAG("GET-/fastfail", nil, fastErr, slow, merge)

	start := time.Now()
	_, err := dag.Run(context.Background(), nil, Request{})
	elapsed := time.Since(start)

	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("err = %v, want boom", err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("wave did not fail fast: %v", elapsed)
	}

	select {
	case <-slowDone:
	case <-time.After(time.Second):
		t.Fatal("slow sibling was not cancelled")
	}
	if atomic.LoadInt32(&canceled) != 1 {
		t.Fatal("slow sibling did not observe context cancellation")
	}
}

func TestRunFastResponseSkipsSibling(t *testing.T) {
	var canceled int32
	slowDone := make(chan struct{})

	fastResp := func(req Request) (dagA, Response) {
		return dagA{}, Text(200, "fast")
	}
	slow := func(req Request) (dagB, error) {
		select {
		case <-time.After(2 * time.Second):
		case <-req.Context.Done():
			atomic.StoreInt32(&canceled, 1)
		}
		close(slowDone)
		return dagB{}, req.Context.Err()
	}
	merge := func(a dagA, b dagB) Response { return Text(200, "ok") }

	dag := CompileDAG("GET-/fastresp", nil, fastResp, slow, merge)

	start := time.Now()
	resp, err := dag.Run(context.Background(), nil, Request{})
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if resp.String() != "fast" {
		t.Fatalf("body = %q", resp.String())
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("response did not short-circuit the wave: %v", elapsed)
	}

	select {
	case <-slowDone:
	case <-time.After(time.Second):
		t.Fatal("slow sibling was not cancelled")
	}
	if atomic.LoadInt32(&canceled) != 1 {
		t.Fatal("slow sibling did not observe context cancellation")
	}
}

func TestRunWithoutResponseReturnsError(t *testing.T) {
	dag := CompileDAG("GET-/w", nil, dagSkillRespZero)

	_, err := dag.Run(context.Background(), nil, Request{})
	if err == nil || !strings.Contains(err.Error(), "without producing Response") {
		t.Fatalf("err = %v", err)
	}
}
