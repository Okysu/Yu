package yu

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestLoginRedirectSetsMultipleCookies(t *testing.T) {
	e := New()
	e.GET("/callback", func(Request) Response {
		r := Redirect(http.StatusSeeOther, "/account")
		r.Header["Link"] = "</me>"
		r.AddHeader("link", "</users>")
		r.AddHeader("Link", "</settings>")
		r.SetCookie(&http.Cookie{Name: "session", Value: "abc", Path: "/", HttpOnly: true, Secure: true})
		r.SetCookie(&http.Cookie{Name: "state", MaxAge: -1, Expires: time.Unix(1, 0), Path: "/"})
		return r
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		http.SetCookie(w, &http.Cookie{Name: "middleware", Value: "123"})
		e.ServeHTTP(w, req)
	}))
	defer srv.Close()
	client := srv.Client()
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Get(srv.URL + "/callback")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 303 || resp.Header.Get("Location") != "/account" {
		t.Fatalf("invalid redirect: %s %+v", resp.Status, resp.Header)
	}
	cookies := resp.Cookies()
	if len(resp.Header.Values("Set-Cookie")) != 3 || len(cookies) != 3 ||
		cookies[0].Name != "middleware" || cookies[1].Name != "session" || !cookies[1].HttpOnly ||
		!cookies[1].Secure || cookies[2].Name != "state" || cookies[2].MaxAge != -1 || cookies[2].Expires.Unix() != 1 {
		t.Fatalf("Set-Cookie fields: %q", resp.Header.Values("Set-Cookie"))
	}
	if got := resp.Header.Values("Link"); !slices.Equal(got, []string{"</me>", "</users>", "</settings>"}) {
		t.Fatalf("Link = %q", got)
	}
}

func TestMultiHeaderOnError(t *testing.T) {
	e := NewWithConfig(Config{ErrorHandler: func(*http.Request, int, error) Response {
		return Response{MultiHeader: http.Header{"Www-Authenticate": {"Bearer", "Basic"}}}
	}})
	e.GET("/", func() (Response, error) { return Response{}, &HTTPError{Status: 401} })
	w := serve(e, "GET", "/", nil)
	if w.Code != 401 || !slices.Equal(w.Header().Values("WWW-Authenticate"), []string{"Bearer", "Basic"}) {
		t.Fatalf("got %d %v", w.Code, w.Header())
	}
}

func TestRawMethods(t *testing.T) {
	e := NewWithConfig(Config{BodyLimit: 1})
	g := e.Group("/api", RequireAuthBeforeBody(func() (principal, error) { panic("raw called auth") }))
	g.RawMethod(http.MethodPost, "/files/:id", func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		_, _ = io.WriteString(w, req.PathValue("id")+":"+string(body))
	})
	g.HandleMethod(http.MethodPut, "/files/:id", engineRawStatus{status: 202})
	g.GET("/files/:id", dagSkillResp1)
	if w := serve(e, "POST", "/api/files/42", strings.NewReader("abc")); w.Code != 200 || w.Body.String() != "42:abc" {
		t.Fatalf("POST got %d %q", w.Code, w.Body)
	}
	if w := serve(e, "PUT", "/api/files/42", nil); w.Code != 202 {
		t.Fatalf("PUT got %d", w.Code)
	}
	if w := serve(e, "DELETE", "/api/files/42", nil); w.Code != 405 || w.Header().Get("Allow") != "GET, HEAD, POST, PUT" {
		t.Fatalf("DELETE got %d %v", w.Code, w.Header())
	}
	expectPanic(t, func() { g.HandleMethod("", "/bad", engineRawStatus{}) })
	expectPanic(t, func() { g.HandleMethod("GET,POST", "/bad", engineRawStatus{}) })
	expectPanic(t, func() { g.RawMethod("GET", "/nil", nil) })
}

func TestHeadAcrossHandlers(t *testing.T) {
	e := NewWithConfig(Config{ErrorHandler: JSONErrorHandler})
	e.GET("/dag/:id", func(req Request) Response {
		return Text(200, req.Method+req.Param("id"))
	})
	e.GET("/explicit", func() Response { t.Error("GET ran instead of HEAD"); return Response{} })
	e.HEAD("/explicit", func() Response { return Text(202, "yes") })
	e.RawMethod("GET", "/raw/:id", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("X-Method", req.Method)
		w.WriteHeader(203)
		_, _ = w.Write([]byte("你好"))
		_, _ = io.WriteString(w, req.PathValue("id"))
	})
	e.RawMethod("HEAD", "/manual", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Length", "20000")
		_, _ = w.Write([]byte("placeholder"))
	})
	e.POST("/only-post", dagSkillResp1)
	for _, tc := range []struct {
		path   string
		status int
		length string
	}{
		{"/dag/42", 200, "6"},
		{"/explicit", 202, "3"},
		{"/raw/42", 203, "8"},
		{"/manual", 200, "20000"},
		{"/missing", 404, ""},
		{"/only-post", 405, ""},
	} {
		w := serve(e, "HEAD", tc.path, nil)
		h := w.Result().Header
		if w.Code != tc.status || w.Body.Len() != 0 {
			t.Fatalf("%s: got %d %q", tc.path, w.Code, w.Body)
		}
		if tc.length != "" && h.Get("Content-Length") != tc.length {
			t.Fatalf("%s: headers %v, want length %s", tc.path, h, tc.length)
		}
		if tc.path == "/raw/42" && (h.Get("X-Method") != "HEAD" || !strings.HasPrefix(h.Get("Content-Type"), "text/plain")) {
			t.Fatalf("raw HEAD headers: %v", h)
		}
		if tc.status >= 400 {
			get := serve(e, "GET", tc.path, nil)
			if h.Get("Content-Length") != strconv.Itoa(get.Body.Len()) || h.Get("Content-Type") != get.Header().Get("Content-Type") {
				t.Fatalf("HEAD lost error metadata: %v", h)
			}
		}
	}
	if w := serve(e, "GET", "/dag/42", nil); w.Body.String() != "GET42" {
		t.Fatal("GET body lost")
	}
	if w := serve(e, "DELETE", "/explicit", nil); w.Header().Get("Allow") != "GET, HEAD" {
		t.Fatalf("duplicate HEAD: %v", w.Header())
	}
}

func TestHeadFlushPreservesStatus(t *testing.T) {
	e := New()
	e.RawMethod("GET", "/chunks", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(202)
		_, _ = w.Write([]byte("chunk"))
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Fatal(err)
		}
		_, _ = w.Write([]byte("end"))
	})
	w := serve(e, "HEAD", "/chunks", nil)
	if !w.Flushed || w.Code != 202 || w.Body.Len() != 0 || w.Result().Header.Get("Content-Length") != "" {
		t.Fatalf("unexpected flushed HEAD: %+v", w)
	}
}

func TestTrailingSlashPolicy(t *testing.T) {
	for _, redirect := range []bool{false, true} {
		e := NewWithConfig(Config{RedirectTrailingSlash: redirect})
		e.GET("/", dagSkillResp1)
		e.POST("/upload/:id/", dagSkillResp1)
		e.RawMethod("GET", "/raw/:id", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
		for _, tc := range []struct{ method, path, location string }{
			{"GET", "/", ""},
			{"GET", "/raw/x", ""},
			{"GET", "/raw/a%20b/?q=x%26y&q=2", "/raw/a%20b?q=x%26y&q=2"},
			{"HEAD", "/raw/a///?", "/raw/a?"},
			{"GET", "//raw/a/", "/raw/a"},
			{"POST", "/upload/a/", ""},
			{"POST", "/upload/a?q=x", "/upload/a/?q=x"},
		} {
			body := &observedBody{}
			w := serve(e, tc.method, tc.path, body)
			if redirect && tc.location != "" {
				if w.Code != 308 || w.Header().Get("Location") != tc.location || w.Body.Len() != 0 || body.read {
					t.Fatalf("%s %s: got %d %v, read %t", tc.method, tc.path, w.Code, w.Header(), body.read)
				}
				w = serve(e, tc.method, tc.location, nil)
			}
			if w.Code != 200 || w.Header().Get("Location") != "" {
				t.Fatalf("%s %s: got %d %v", tc.method, tc.path, w.Code, w.Header())
			}
		}
		if w := serve(e, "PUT", "/upload/a", nil); w.Code != 405 {
			t.Fatalf("wrong method: %d", w.Code)
		}
	}
}
