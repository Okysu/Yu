package yu

import (
	"fmt"
	"net/http"
	"reflect"
)

type authOption struct{ skill any }

func (a authOption) apply(cfg *routeConfig) {
	if cfg.auth != nil {
		panic("yu: only one RequireAuth option is allowed per route")
	}
	cfg.auth = a.skill
}

// RequireAuth runs authenticate before any other skill on a DAG route.
// It may depend on Request, context.Context and singletons, and must return
// (Identity, error). Return an HTTPError to reject an unauthenticated request.
// A nil identity fails closed even if the error is nil. Raw handlers bypass it.
func RequireAuth(authenticate any) RouteOption {
	v := reflect.ValueOf(authenticate)
	if !v.IsValid() || v.Kind() != reflect.Func || v.IsNil() {
		panic("yu: RequireAuth needs an authentication function")
	}
	return authOption{authenticate}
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
