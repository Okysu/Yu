package yu

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A client may wait for approval before sending any of its request body.
func TestEarlyAuthRejectsWithoutWaitingForUpload(t *testing.T) {
	e := NewWithConfig(Config{BodyLimit: 1, ErrorHandler: JSONErrorHandler})
	e.POST("/upload", RequireAuthBeforeBody(func() (*principal, error) { return nil, nil }), dagSkillResp1)
	srv := httptest.NewServer(e)
	defer srv.Close()
	for _, extra := range []string{"Expect: 100-continue\r\n", ""} {
		conn, err := net.DialTimeout("tcp", srv.Listener.Addr().String(), 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if _, err := fmt.Fprintf(conn, "POST /upload HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1000\r\n%s\r\n", extra); err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != 401 {
			t.Fatalf("first response = %s, want 401", resp.Status)
		}
		resp.Body.Close()
		conn.Close()
	}
}

type observedBody struct{ read bool }

func (b *observedBody) Read([]byte) (int, error) {
	b.read = true
	return 0, io.EOF
}

func TestRequireAuthBeforeBodyRejectsEarly(t *testing.T) {
	e := NewWithConfig(Config{EnableMetrics: true, BodyLimit: 1, ErrorHandler: JSONErrorHandler})
	defer e.Close()
	var keys, business atomic.Int32
	e.POST("/upload/:id", RequireAuthBeforeBody(func(req Request) (*principal, error) {
		switch req.Param("id") {
		case "denied":
			return &principal{}, &HTTPError{Status: 403}
		case "missing":
			return nil, nil
		case "panic":
			panic("private")
		}
		return &principal{}, nil
	}), PartitionBy(func(Request) string { keys.Add(1); return "k" }, 1),
		func() Response { business.Add(1); return Text(200, "unexpected") })

	for name, code := range map[string]int{"denied": 403, "missing": 401, "panic": 500} {
		body := &observedBody{}
		checkJSONError(t, serve(e, "POST", "/upload/"+name, body), code)
		if body.read {
			t.Fatalf("%s: body read before authorization", name)
		}
	}
	checkJSONError(t, serve(e, "POST", "/upload/ok", strings.NewReader("12")), 413)
	checkJSONError(t, serve(e, "POST", "/upload/ok", brokenBody{}), 400)
	if keys.Load() != 0 || business.Load() != 0 {
		t.Fatalf("partition calls = %d, business calls = %d", keys.Load(), business.Load())
	}
	stats := e.Metrics()["POST-/upload/:id"]
	if stats.Calls != 5 || stats.Errors != 5 || stats.Nodes[0].Calls != 5 || stats.Nodes[0].Errors != 3 || stats.Nodes[1].Calls != 0 {
		t.Fatalf("unexpected metrics: %+v", stats)
	}
}

func TestRequireAuthBeforeBodyReusesIdentity(t *testing.T) {
	for _, limit := range []int{1, 2} {
		e := NewWithConfig(Config{Timeout: time.Second, EnableMetrics: true})
		defer e.Close()
		svc := &engineSvc{Name: "yu"}
		e.Provide(svc)
		var calls atomic.Int32
		auth := func(ctx context.Context, req Request, s *engineSvc) (*principal, error) {
			calls.Add(1)
			if _, ok := ctx.Deadline(); !ok || ctx != req.Context || s != svc || req.Body() != nil ||
				req.Param("id") != "42" || req.Get("Authorization") != "token" || req.QueryDefault("q", "") != "a" {
				return nil, fmt.Errorf("unexpected early request: %+v", req)
			}
			return &principal{s.Name}, nil
		}
		g := e.Group("/api", RequireAuthBeforeBody(auth))
		g.POST("/:id", WithInlineWaveLimit(limit), PartitionBy(func(req Request) string {
			if calls.Load() != 1 || string(req.Body()) != "body" {
				t.Error("partition key computed out of order")
			}
			return req.Param("id")
		}, 1),
			func(req Request) dagA { return dagA{V: len(req.Body())} },
			func(p *principal) dagB { return dagB{V: len(p.name)} },
			func(b dagB) dagC { return dagC{V: b.V} },
			func(a dagA, c dagC, p *principal, req Request) Response {
				return Text(200, fmt.Sprintf("%s-%d-%d-%s", p.name, a.V, c.V, req.Body()))
			})
		w := httptest.NewRecorder()
		req := httptest.NewRequest("POST", "/api/42?q=a", strings.NewReader("body"))
		req.Header.Set("Authorization", "token")
		e.ServeHTTP(w, req)
		if w.Code != 200 || w.Body.String() != "yu-4-2-body" || calls.Load() != 1 {
			t.Fatalf("limit %d: %d %q, auth calls %d", limit, w.Code, w.Body, calls.Load())
		}
		for _, n := range e.Metrics()["POST-/api/:id"].Nodes {
			if n.Calls != 1 || n.Errors != 0 {
				t.Fatalf("unexpected node metrics: %+v", n)
			}
		}
	}
}

func TestRequireAuthBeforeBodyTimeout(t *testing.T) {
	e := NewWithConfig(Config{ErrorHandler: JSONErrorHandler, Timeout: 20 * time.Millisecond})
	block := make(chan struct{})
	defer close(block)
	e.POST("/", RequireAuthBeforeBody(func() (principal, error) {
		<-block
		return principal{}, nil
	}), dagSkillResp1)
	body := &observedBody{}
	result := make(chan *httptest.ResponseRecorder, 1)
	go func() { result <- serve(e, "POST", "/", body) }()
	select {
	case w := <-result:
		checkJSONError(t, w, 504)
		if body.read {
			t.Fatal("body read on auth timeout")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed guard blocked the request")
	}
}

type waitForDeadlineBody struct{ ctx context.Context }

func (b *waitForDeadlineBody) Read([]byte) (int, error) {
	select {
	case <-b.ctx.Done():
		return 0, io.EOF
	case <-time.After(2 * time.Second):
		return 0, fmt.Errorf("early guard deadline did not fire")
	}
}

func TestEarlyAuthDeadlineAlsoCoversBodyReading(t *testing.T) {
	e := NewWithConfig(Config{Timeout: 20 * time.Millisecond, ErrorHandler: JSONErrorHandler})
	defer e.Close()
	body := &waitForDeadlineBody{}
	e.POST("/", RequireAuthBeforeBody(func(ctx context.Context) (principal, error) {
		body.ctx = ctx
		return principal{}, nil
	}), PartitionBy(func(Request) string {
		t.Error("expired request reached partition selection")
		return ""
	}, 1), dagSkillResp1)
	checkJSONError(t, serve(e, "POST", "/", body), 504)
}

func TestRequireAuthBodyCompatibility(t *testing.T) {
	e := New()
	auth := func(req Request) (principal, error) { return principal{string(req.Body())}, nil }
	e.POST("/", RequireAuth(auth), func(p principal) Response { return Text(200, p.name) })
	if w := serve(e, "POST", "/", strings.NewReader("signed")); w.Body.String() != "signed" {
		t.Fatalf("RequireAuth lost body: %q", w.Body)
	}
	expectPanic(t, func() { e.GET("/both", RequireAuth(auth), RequireAuthBeforeBody(auth), dagSkillResp1) })
	expectPanic(t, func() { e.GET("/invalid", RequireAuthBeforeBody(dagSkillResp1), dagSkillResp1) })
}
