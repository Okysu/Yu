package yu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type brokenBody struct{}

func (brokenBody) Read([]byte) (int, error) { return 0, errors.New("private transport failure") }

func checkJSONError(t *testing.T, w *httptest.ResponseRecorder, status int) {
	t.Helper()
	if w.Code != status || !strings.HasPrefix(w.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("got %d %s %q, want JSON %d", w.Code, w.Header().Get("Content-Type"), w.Body, status)
	}
	var got struct {
		Status int
		Error  string
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got.Status != status ||
		got.Error != http.StatusText(status) || strings.Contains(w.Body.String(), "private") {
		t.Fatalf("unexpected error body %q (%v)", w.Body, err)
	}
}

func TestJSONErrorHandler(t *testing.T) {
	e := NewWithConfig(Config{BodyLimit: 4, ErrorHandler: JSONErrorHandler})
	e.POST("/data", dagSkillResp1)
	e.GET("/denied", func(Request) (Response, error) {
		return Response{}, fmt.Errorf("private: %w", &HTTPError{Status: 403})
	})
	e.GET("/fail", func(Request) (Response, error) { return Response{}, errors.New("private") })
	e.GET("/panic", func(Request) Response { panic("private") })
	e.GET("/encode", func(Request) Response { return JSON(200, make(chan int)) })
	e.GET("/timeout", WithTimeout(10*time.Millisecond), dagSkillCtxAware)
	e.GET("/closed", PartitionBy(func(Request) string { return "a" }, 1), dagSkillResp1)
	e.Close()
	for _, tc := range []struct {
		method, path string
		body         io.Reader
		status       int
	}{
		{"GET", "/missing", nil, 404},
		{"GET", "/data", nil, 405},
		{"POST", "/data", brokenBody{}, 400},
		{"POST", "/data", strings.NewReader("12345"), 413},
		{"GET", "/denied", nil, 403},
		{"GET", "/fail", nil, 500},
		{"GET", "/panic", nil, 500},
		{"GET", "/encode", nil, 500},
		{"GET", "/timeout", nil, 504},
		{"GET", "/closed", nil, 503},
	} {
		w := serve(e, tc.method, tc.path, tc.body)
		checkJSONError(t, w, tc.status)
		if tc.status == 405 && w.Header().Get("Allow") != "POST" {
			t.Fatal("lost Allow header")
		}
	}
}

func TestCustomErrorHandler(t *testing.T) {
	cause := errors.New("private")
	e := NewWithConfig(Config{ErrorHandler: func(req *http.Request, status int, err error) Response {
		if req.URL.Path != "/test" || status != 401 || !errors.Is(err, cause) {
			t.Fatalf("unexpected error details: %s %d %v", req.URL, status, err)
		}
		resp := JSON(200, map[string]string{"code": "auth_required"})
		resp.Header["X-Request-ID"] = "42"
		return resp
	}})
	e.GET("/test", func(Request) (Response, error) {
		return Response{}, &HTTPError{Status: 401, Err: cause}
	})
	w := serve(e, "GET", "/test", nil)
	if w.Code != 401 || w.Header().Get("X-Request-ID") != "42" || w.Body.String() != `{"code":"auth_required"}` {
		t.Fatalf("bad custom error: %d %s %q", w.Code, w.Header(), w.Body)
	}
}

func TestConfigDefaultsAndOverrides(t *testing.T) {
	e := NewWithConfig(Config{BodyLimit: 4, Timeout: time.Second})
	e.POST("/default", dagSkillHasDeadline)
	e.POST("/off", WithTimeout(0), WithBodyLimit(0), dagSkillHasDeadline)
	e.POST("/larger", WithBodyLimit(6), dagSkillHasDeadline)
	for _, tc := range []struct {
		path, body string
		status     int
		want       string
	}{
		{"/default", "1234", 200, "yes"},
		{"/default", "12345", 413, ""},
		{"/off", "1234567", 200, "no"},
		{"/larger", "123456", 200, "yes"},
		{"/larger", "1234567", 413, ""},
	} {
		w := serve(e, "POST", tc.path, strings.NewReader(tc.body))
		if w.Code != tc.status || (tc.want != "" && w.Body.String() != tc.want) {
			t.Fatalf("%s: got %d %q", tc.path, w.Code, w.Body)
		}
	}
}

func TestInlineLimitCannotDefeatDeadline(t *testing.T) {
	e := NewWithConfig(Config{Timeout: 20 * time.Millisecond})
	block := make(chan struct{})
	defer close(block)
	var ran atomic.Bool
	e.GET("/inline", WithInlineWaveLimit(2),
		func() dagA { <-block; return dagA{} },
		func() dagB { ran.Store(true); return dagB{} },
		dagSkillMerge,
	)
	status := make(chan int, 1)
	go func() { status <- serve(e, "GET", "/inline", nil).Code }()
	select {
	case got := <-status:
		if got != 504 || ran.Load() {
			t.Fatalf("status %d, second skill ran %v", got, ran.Load())
		}
	case <-time.After(time.Second):
		t.Fatal("inline skill held the request past its deadline")
	}
}

type principal struct{ name string }

func TestRequireAuthGatesEveryBranch(t *testing.T) {
	for _, limit := range []int{1, 2} {
		e := NewWithConfig(Config{EnableMetrics: true, ErrorHandler: JSONErrorHandler})
		var calls atomic.Int32
		auth := func(req Request) (*principal, error) {
			switch req.Param("user") {
			case "denied":
				return &principal{"private"}, &HTTPError{Status: 403}
			case "missing":
				return nil, nil
			}
			return &principal{req.Param("user")}, nil
		}
		group := e.Group("/account", RequireAuth(auth))
		group.GET("/:user", WithInlineWaveLimit(limit),
			func() dagA { calls.Add(1); return dagA{} },
			func(p *principal) dagB { calls.Add(1); return dagB{V: len(p.name)} },
			func(b dagB) dagC { return dagC{V: b.V} },
			func(a dagA, c dagC, p *principal) Response { return Text(200, fmt.Sprint(p.name, c.V)) },
		)
		checkJSONError(t, serve(e, "GET", "/account/denied", nil), 403)
		checkJSONError(t, serve(e, "GET", "/account/missing", nil), 401)
		if calls.Load() != 0 {
			t.Fatal("a business skill ran after rejected authentication")
		}
		w := serve(e, "GET", "/account/yu", nil)
		if w.Code != 200 || w.Body.String() != "yu2" || calls.Load() != 2 {
			t.Fatalf("auth response %d %q, calls %d", w.Code, w.Body, calls.Load())
		}
		m := e.Metrics()["GET-/account/:user"]
		if m.Calls != 3 || m.Errors != 2 || m.ErrorRate != 2.0/3 || len(m.Nodes) != 5 ||
			m.Nodes[0].Calls != 3 || m.Nodes[0].Errors != 2 {
			t.Fatalf("metrics: %+v", m)
		}
		for _, node := range m.Nodes[1:] {
			if node.Calls != 1 || node.Errors != 0 {
				t.Fatalf("business node should run only on authorized requests: %+v", node)
			}
		}
	}
}

func TestRouteAndNodeDurations(t *testing.T) {
	e := NewWithConfig(Config{EnableMetrics: true})
	e.GET("/timed", func() Response {
		// A fast skill can finish within one clock tick. Only this test
		// needs measurable work, even on systems with coarse timers.
		for start := time.Now(); time.Since(start) < time.Millisecond; {
			time.Sleep(time.Millisecond)
		}
		return Text(200, "ok")
	})
	if w := serve(e, "GET", "/timed", nil); w.Code != http.StatusOK {
		t.Fatalf("status = %d", w.Code)
	}
	route := e.Metrics()["GET-/timed"]
	if len(route.Nodes) != 1 {
		t.Fatalf("nodes = %d, want 1", len(route.Nodes))
	}
	node := route.Nodes[0]
	for _, s := range []Stats{route.Stats, node.Stats} {
		if s.Calls != 1 || s.TotalDuration <= 0 || s.MaxDuration != s.TotalDuration || s.MeanDuration != s.TotalDuration ||
			s.P95Duration != s.TotalDuration || s.P99Duration != s.TotalDuration {
			t.Fatalf("unexpected durations for a single call: %+v", s)
		}
	}
	if route.TotalDuration < node.TotalDuration {
		t.Fatalf("route duration %v shorter than node duration %v", route.TotalDuration, node.TotalDuration)
	}
}

func TestRequireAuthRejectsInvalidSignatures(t *testing.T) {
	for _, invalid := range []any{nil, dagSkillResp1, dagSkillErr, func(dagA) (principal, error) { return principal{}, nil }} {
		expectPanic(t, func() { New().GET("/", RequireAuth(invalid), dagSkillA, dagSkillFinalA) })
	}
	auth := RequireAuth(func() (principal, error) { return principal{}, nil })
	expectPanic(t, func() { New().Group("/api", auth).GET("/test", auth, dagSkillResp1) })
}

func TestRouteMetricsConcurrent(t *testing.T) {
	e := NewWithConfig(Config{EnableMetrics: true, BodyLimit: 1})
	e.POST("/items/:id", func(req Request) Response {
		switch req.Param("id") {
		case "panic":
			panic("bad")
		case "missing":
			return Text(404, "missing")
		}
		return Text(200, "ok")
	})
	e.Raw("/raw", func(http.ResponseWriter, *http.Request) {})
	e.EnableDebugDAG("/debug")
	serve(e, "POST", "/items/panic", nil)
	serve(e, "POST", "/items/missing", nil)
	serve(e, "POST", "/items/oversize", strings.NewReader("xx"))
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			serve(e, "POST", fmt.Sprintf("/items/%d", i), nil)
			_ = e.Metrics()
		}()
	}
	wg.Wait()
	stats := e.Metrics()
	m := stats["POST-/items/:id"]
	if len(stats) != 1 || m.Calls != 35 || m.Errors != 3 || m.Nodes[0].Calls != 34 || m.Nodes[0].Errors != 2 {
		t.Fatalf("stats %+v", stats)
	}
	m.Nodes[0].Errors = 100
	if e.Metrics()["POST-/items/:id"].Nodes[0].Errors != 2 {
		t.Fatal("snapshot aliases live data")
	}
	withoutMetrics := New()
	withoutMetrics.GET("/ping", dagSkillResp1)
	serve(withoutMetrics, "GET", "/ping", nil)
	if len(withoutMetrics.Metrics()) != 0 {
		t.Fatal("metrics enabled by default")
	}
}

func TestAuthDeadlineDoesNotReleaseBusiness(t *testing.T) {
	e := NewWithConfig(Config{Timeout: 20 * time.Millisecond, EnableMetrics: true, ErrorHandler: JSONErrorHandler})
	var business atomic.Bool
	e.GET("/protected",
		RequireAuth(func(ctx context.Context) (principal, error) {
			<-ctx.Done()
			// A late success must not unlock the protected route.
			return principal{name: "late"}, nil
		}),
		func(p principal) Response { business.Store(true); return Text(200, p.name) },
	)
	checkJSONError(t, serve(e, "GET", "/protected", nil), 504)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := e.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	m := e.Metrics()["GET-/protected"]
	if business.Load() || m.Errors != 1 || m.Nodes[0].Errors != 1 || m.Nodes[1].Calls != 0 {
		t.Fatalf("late auth result: %+v", m)
	}
}
