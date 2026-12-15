package yu

import (
	"fmt"
	"net/http"
	"reflect"
)

type authOption struct {
	skill      any
	beforeBody bool
}

func (a authOption) apply(cfg *routeConfig) {
	if cfg.auth != nil {
		panic("yu: only one RequireAuth option is allowed per route")
	}
	cfg.auth = a.skill
	cfg.authBeforeBody = a.beforeBody
}

// RequireAuth runs authenticate before any other skill on a DAG route.
// It may depend on Request, context.Context and singletons, and must return
// (Identity, error). Return an HTTPError to reject an unauthenticated request.
// A nil identity fails closed even if the error is nil. Raw handlers bypass it.
func RequireAuth(authenticate any) RouteOption {
	return requireAuth(authenticate, false)
}

// RequireAuthBeforeBody runs the same guard as RequireAuth before Yu reads
// the body or computes a partition key. The guard sees request metadata and
// a nil Body. On success its identity is reused by the business skills.
func RequireAuthBeforeBody(authenticate any) RouteOption {
	return requireAuth(authenticate, true)
}

func requireAuth(authenticate any, beforeBody bool) RouteOption {
	v := reflect.ValueOf(authenticate)
	if !v.IsValid() || v.Kind() != reflect.Func || v.IsNil() {
		panic("yu: RequireAuth needs an authentication function")
	}
	return authOption{skill: authenticate, beforeBody: beforeBody}
}

// Only the HTTP goroutine handles the body. A timed guard that outlives the
// request owns just its resolved arguments and a buffered result channel.
func (dag *CompiledDAG) authenticate(req Request, singletons map[reflect.Type]reflect.Value) (reflect.Value, error) {
	ctx := req.Context
	if err := ctx.Err(); err != nil {
		return reflect.Value{}, mapContextErr(err)
	}
	guard := dag.Nodes[0]
	board := dag.blackboards.get()
	board.seed(singletons, req)
	args, err := guard.acquireArgs(board.values)
	dag.blackboards.put(board)
	if err != nil {
		return reflect.Value{}, err
	}
	var result nodeResult
	if _, timed := ctx.Deadline(); timed {
		done := make(chan nodeResult, 1)
		dag.startCall(ctx, guard, args, done)
		select {
		case result = <-done:
		case <-ctx.Done():
			return reflect.Value{}, mapContextErr(ctx.Err())
		}
	} else {
		result = guard.call(ctx, args)
	}
	if err := ctx.Err(); err != nil {
		return reflect.Value{}, mapContextErr(err)
	}
	if result.err != nil {
		return reflect.Value{}, result.err
	}
	return result.outs[0], nil
}

func (n *FuncNode) validateAuth(route string, available map[reflect.Type]bool) {
	if len(n.OutTypes) != 2 || n.OutTypes[0] == respType || n.OutTypes[1] != errorType {
		panic(fmt.Sprintf("yu: route [%s] RequireAuth must return (Identity, error)", route))
	}
	for _, in := range n.InTypes {
		if !available[in] {
			panic(fmt.Sprintf("yu: route [%s] RequireAuth cannot depend on a business skill producing %v", route, in))
		}
	}
}

func checkIdentity(identity reflect.Value) error {
	for identity.Kind() == reflect.Interface && !identity.IsNil() {
		identity = identity.Elem()
	}
	switch identity.Kind() {
	case reflect.Interface, reflect.Pointer, reflect.Map, reflect.Chan, reflect.Func, reflect.Slice:
		if identity.IsNil() {
			return &HTTPError{Status: http.StatusUnauthorized}
		}
	}
	return nil
}
