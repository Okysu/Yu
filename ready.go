package yu

import (
	"context"
	"fmt"
	"reflect"
	"slices"
)

// readyPlan is immutable and indexed by the original position in dag.Nodes.
type readyPlan struct {
	indegree   []int
	dependents [][]*FuncNode
}

// If each skill needs the entire previous wave, waiting once per wave is
// cheaper than delivering individual completions. Keep that executor for
// chains and complete joins.
func compileReadyPlan(waves [][]*FuncNode, producers map[reflect.Type]*FuncNode, size int) *readyPlan {
	if !slices.ContainsFunc(waves[:len(waves)-1], func(w []*FuncNode) bool { return len(w) > 1 }) {
		return nil
	}

	plan := &readyPlan{indegree: make([]int, size), dependents: make([][]*FuncNode, size)}
	canOverlap := false
	var previousResponse *FuncNode
	for i, wave := range waves {
		for _, n := range wave {
			// Count a producer once, even for repeated parameters or
			// several different outputs from the same call.
			parents := make(map[*FuncNode]bool)
			if i == 1 && waves[0][0].auth {
				parents[waves[0][0]] = true
			}
			for _, in := range n.InTypes {
				if p := producers[in]; p != nil {
					parents[p] = true
				}
			}
			if slices.Contains(n.OutTypes, respType) {
				// An independent fallback must still wait for the earlier
				// producer to return a zero Response.
				if previousResponse != nil {
					parents[previousResponse] = true
				}
				previousResponse = n
			}
			if i > 0 && !canOverlap {
				canOverlap = slices.ContainsFunc(waves[i-1], func(prev *FuncNode) bool {
					return !parents[prev]
				})
			}
			plan.indegree[n.index] = len(parents)
			for p := range parents {
				plan.dependents[p.index] = append(plan.dependents[p.index], n)
			}
		}
	}
	if !canOverlap {
		return nil
	}
	return plan
}

type nodeResult struct {
	node *FuncNode
	outs []reflect.Value
	err  error
}

func (n *FuncNode) call(ctx context.Context, args *[]reflect.Value) nodeResult {
	outs, err := safeCall(ctx, n, *args)
	n.releaseArgs(args)
	return nodeResult{node: n, outs: outs, err: err}
}

// runReady schedules skills across waves. Only this goroutine accesses the
// board. Workers get fully resolved arguments, so an early return can safely
// recycle the board while a cancelled worker is still finishing.
func (dag *CompiledDAG) runReady(ctx context.Context, board *blackboard, authenticated bool) (Response, error) {
	plan := dag.readyPlan
	board.remaining = append(board.remaining[:0], plan.indegree...)
	ready := dag.Waves[0]
	if authenticated {
		ready = board.release(plan, ready[0])
	}

	// Each node sends at most once. Even after an early return, no worker
	// needs a receiver to finish its send.
	results := make(chan nodeResult, len(dag.Nodes))
	running := 0
	for len(ready) > 0 || running > 0 {
		if err := ctx.Err(); err != nil {
			return Response{}, mapContextErr(err)
		}

		// Never delay other completions by blocking the scheduler.
		inline := running == 0 && len(ready) == 1
		var result nodeResult
		for _, n := range ready {
			args, err := n.acquireArgs(board.values)
			if err != nil {
				return Response{}, err
			}
			if inline {
				result = n.call(ctx, args)
			} else {
				running++
				dag.startCall(ctx, n, args, results)
			}
		}

		if !inline {
			select {
			case result = <-results:
				running--
			case <-ctx.Done():
				return Response{}, mapContextErr(ctx.Err())
			}
		}
		if err := ctx.Err(); err != nil {
			return Response{}, mapContextErr(err)
		}
		if result.err != nil {
			return Response{}, result.err
		}
		if resp, ok := absorbOutputs(result.outs, board.values); ok {
			return resp, nil
		}

		ready = board.release(plan, result.node)
	}

	return Response{}, fmt.Errorf("yu: pipeline finished without producing Response")
}

// release makes a producer's dependents runnable when their last input arrives.
func (b *blackboard) release(plan *readyPlan, producer *FuncNode) []*FuncNode {
	b.ready = b.ready[:0]
	for _, next := range plan.dependents[producer.index] {
		b.remaining[next.index]--
		if b.remaining[next.index] == 0 {
			b.ready = append(b.ready, next)
		}
	}
	return b.ready
}

// startCall accounts for workers that can outlive a timed-out or cancelled request.
func (dag *CompiledDAG) startCall(ctx context.Context, n *FuncNode, args *[]reflect.Value, results chan<- nodeResult) {
	if dag.workers != nil {
		dag.workers.Add(1)
	}
	go func() {
		if dag.workers != nil {
			defer dag.workers.Done()
		}
		results <- n.call(ctx, args)
	}()
}
