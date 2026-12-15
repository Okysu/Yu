package yu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"reflect"
	"strings"
	"time"
)

// Config sets default DAG limits and HTTP behavior. Nonpositive limits are
// disabled. Route options override each limit, including an explicit zero.
type Config struct {
	BodyLimit             int64
	Timeout               time.Duration
	ErrorHandler          ErrorHandler
	EnableMetrics         bool
	RedirectTrailingSlash bool // send 308 to the registered slash form on DAG and raw routes
}

// Engine is the core of the Yu framework.
type Engine struct {
	*RouterGroup
	config     Config
	lifecycle  lifecycle
	router     *router
	singletons map[reflect.Type]reflect.Value // global singletons
}

// Request is an immutable request packet. Its containers are unexported and
// only exposed through read-only accessors, so skills running concurrently
// cannot mutate shared state by accident.
type Request struct {
	Method     string
	Path       string
	RawQuery   string
	Context    context.Context
	RemoteAddr string

	query  map[string][]string
	params map[string]string
	header http.Header
	body   []byte
}

// Param returns the dynamic route parameter by key (e.g., ":id" or "*filepath").
func (r Request) Param(key string) string {
	return r.params[key]
}

// QueryDefault returns the first query value or a default.
func (r Request) QueryDefault(key, def string) string {
	if vals, ok := r.query[key]; ok && len(vals) > 0 {
		return vals[0]
	}
	return def
}

// Get returns the first value of the named request header.
func (r Request) Get(key string) string {
	return r.header.Get(key)
}

// Body returns the raw request body. It must be treated as read-only.
func (r Request) Body() []byte {
	return r.body
}

// BindJSON decodes the request body into dst.
func (r Request) BindJSON(dst any) error {
	return json.Unmarshal(r.body, dst)
}

// Response is the final response packet. Treat it as immutable after returning it.
type Response struct {
	Status      int
	Header      map[string]string
	MultiHeader http.Header // appended after Header, preserving repeated field values
	Body        []byte

	marshalErr error
}

type executionResult struct {
	resp Response
	err  error
}

// JSON creates a JSON response. A marshalling failure is reported as 500
// instead of silently returning an empty body.
func JSON(status int, data any) Response {
	b, err := json.Marshal(data)
	if err != nil {
		resp := Text(http.StatusInternalServerError, "yu: failed to marshal JSON response")
		resp.marshalErr = err
		return resp
	}
	return Response{
		Status: status,
		Header: map[string]string{"Content-Type": "application/json; charset=utf-8"},
		Body:   b,
	}
}

// Text creates a plain text response.
func Text(status int, body string) Response {
	return Response{
		Status: status,
		Header: map[string]string{"Content-Type": "text/plain; charset=utf-8"},
		Body:   []byte(body),
	}
}

// AddHeader appends another value without replacing earlier values.
func (r *Response) AddHeader(name, value string) {
	if r.MultiHeader == nil {
		r.MultiHeader = make(http.Header)
	}
	r.MultiHeader.Add(name, value)
}

// SetCookie appends one Set-Cookie field using the standard HTTP encoding.
func (r *Response) SetCookie(cookie *http.Cookie) {
	if value := cookie.String(); value != "" {
		r.AddHeader("Set-Cookie", value)
	}
}

// Redirect builds a redirect response. Use a trusted destination and a
// redirect status such as http.StatusSeeOther for a login callback.
func Redirect(status int, location string) Response {
	return Response{Status: status, Header: map[string]string{"Location": location}}
}

// String returns the response body as a string.
func (r Response) String() string {
	return string(r.Body)
}

// New returns a new Engine.
func New() *Engine {
	return NewWithConfig(Config{})
}

// NewWithConfig creates an engine with application-wide route defaults.
func NewWithConfig(config Config) *Engine {
	engine := &Engine{
		config:     config,
		router:     newRouter(),
		singletons: make(map[reflect.Type]reflect.Value),
	}
	engine.RouterGroup = &RouterGroup{engine: engine}
	return engine
}

// Provide registers global singletons into the engine.
func (engine *Engine) Provide(items ...any) {
	for _, item := range items {
		if item == nil {
			panic("yu: cannot provide nil singleton")
		}

		v := reflect.ValueOf(item)
		switch v.Kind() {
		case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
			if v.IsNil() {
				panic(fmt.Sprintf("yu: cannot provide nil singleton for type %v", v.Type()))
			}
		}

		if _, exists := engine.singletons[v.Type()]; exists {
			panic(fmt.Sprintf("yu: singleton %v is already provided", v.Type()))
		}
		engine.singletons[v.Type()] = v
	}
}

// Close releases the partition schedulers created for partitioned routes.
// It is safe to call more than once. In-flight requests are not interrupted;
// tasks already queued in a lane are drained by its worker.
func (engine *Engine) Close() {
	seen := make(map[*PartitionScheduler]struct{})
	for _, entry := range engine.router.entries {
		if entry.scheduler == nil {
			continue
		}
		if _, ok := seen[entry.scheduler]; ok {
			continue
		}
		seen[entry.scheduler] = struct{}{}
		entry.scheduler.Close()
	}
}

// addRoute adds a route with a compiled DAG pipeline.
func (engine *Engine) addRoute(method, pattern string, items ...any) {
	key := method + "-" + pattern
	var skillFuncs []any
	cfg := routeConfig{
		bodyLimit: engine.config.BodyLimit,
		timeout:   engine.config.Timeout,
		queueSize: defaultQueueSize,
	}

	for _, item := range items {
		if opt, ok := item.(RouteOption); ok {
			opt.apply(&cfg)
		} else {
			skillFuncs = append(skillFuncs, item)
		}
	}

	dag := compileDAG(key, engine.singletons, cfg.auth, skillFuncs...)
	dag.workers = &engine.lifecycle.workers
	var routeMetric *metric
	if engine.config.EnableMetrics {
		routeMetric = &metric{}
		for _, n := range dag.Nodes {
			n.metric = &metric{}
		}
	}
	if cfg.inlineWaveLimit > 0 {
		dag.SetInlineWaveLimit(cfg.inlineWaveLimit)
	}

	var scheduler *PartitionScheduler
	modeDesc := "Lock-Free Parallel"
	if cfg.keyFn != nil {
		scheduler = newPartitionScheduler(cfg.workers, cfg.keyFn, cfg.queueSize, cfg.rejectFull)
		modeDesc = fmt.Sprintf("Sharded(%d lanes)", cfg.workers)
	}

	log.Printf("[Yu Compiler] Route %-22s -> %d wave(s) | Mode: %s", key, len(dag.Waves), modeDesc)
	engine.router.addRoute(method, pattern, &routeEntry{
		dag:            dag,
		authBeforeBody: cfg.authBeforeBody,
		metric:         routeMetric,
		scheduler:      scheduler,
		timeout:        cfg.timeout,
		bodyLimit:      cfg.bodyLimit,
	})
}

// addRawRoute registers a plain net/http handler. Raw routes bypass the DAG,
// route options and group nodes.
func (engine *Engine) addRawRoute(method, pattern string, handler http.Handler) {
	key := method + "-" + pattern
	log.Printf("[Yu Compiler] Route %-22s -> raw http.Handler", key)
	engine.router.addRoute(method, pattern, &routeEntry{raw: handler})
}

// ServeHTTP implements http.Handler.
func (engine *Engine) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	admitted := engine.lifecycle.begin()
	if admitted {
		defer engine.lifecycle.requests.Done()
	}
	if req.Method == http.MethodHead {
		head := &headWriter{ResponseWriter: w}
		w = head
		defer head.finish()
	}
	if !admitted {
		engine.writeError(w, req, http.StatusServiceUnavailable, http.ErrServerClosed, "503 Service Unavailable")
		return
	}
	entry, params := engine.router.getRoute(req.Method, req.URL.Path)
	if entry == nil {
		if allowed := engine.router.allowedMethods(req.URL.Path); len(allowed) > 0 {
			w.Header().Set("Allow", strings.Join(allowed, ", "))
			engine.writeError(w, req, http.StatusMethodNotAllowed, nil, "405 Method Not Allowed")
			return
		}
		engine.writeError(w, req, http.StatusNotFound, nil, "404 page not found")
		return
	}

	if engine.config.RedirectTrailingSlash {
		if location := canonicalLocation(req.URL, entry.trailingSlash); location != "" {
			writeResponse(w, Redirect(http.StatusPermanentRedirect, location))
			return
		}
	}

	// Raw handlers receive the untouched request. Path parameters are exposed
	// through the standard net/http accessor (Go 1.22+), so third-party
	// handlers can read them without knowing about Yu.
	if entry.raw != nil {
		for name, value := range params {
			req.SetPathValue(name, value)
		}
		entry.raw.ServeHTTP(w, req)
		return
	}

	var status int
	if entry.metric != nil {
		start := time.Now()
		defer func() { entry.metric.observe(start, status >= 400 || status == 0) }()
	}

	// Parse the query string only when one is present.
	var query map[string][]string
	if req.URL.RawQuery != "" {
		query = req.URL.Query()
	}

	frozenReq := Request{
		Method:     req.Method,
		Path:       req.URL.Path,
		RawQuery:   req.URL.RawQuery,
		query:      query,
		params:     params,
		header:     req.Header.Clone(),
		Context:    req.Context(),
		RemoteAddr: req.RemoteAddr,
	}

	var identity reflect.Value
	if entry.authBeforeBody {
		if entry.timeout > 0 {
			ctx, cancel := context.WithTimeout(frozenReq.Context, entry.timeout)
			defer cancel()
			frozenReq.Context = ctx
		}
		var err error
		identity, err = entry.dag.authenticate(frozenReq, engine.singletons)
		if err != nil {
			// Let net/http close the unread body after sending the response.
			// Reusing an HTTP/1 connection could require draining it first.
			if req.ProtoMajor == 1 && req.ContentLength != 0 {
				w.Header().Set("Connection", "close")
			}
			status = engine.writeExecutionError(w, req, entry.dag.RouteKey, err)
			return
		}
	}

	if req.Body != nil {
		defer req.Body.Close()
		var reader io.Reader = req.Body
		if entry.bodyLimit > 0 {
			reader = http.MaxBytesReader(w, req.Body, entry.bodyLimit)
		}

		bodyBytes, readErr := io.ReadAll(reader)
		if readErr != nil {
			var maxErr *http.MaxBytesError
			if errors.As(readErr, &maxErr) {
				status = http.StatusRequestEntityTooLarge
				engine.writeError(w, req, status, readErr, "413 Request Entity Too Large")
				return
			}
			status = http.StatusBadRequest
			engine.writeError(w, req, status, readErr, "400 Bad Request: failed to read request body")
			return
		}
		frozenReq.body = bodyBytes
	}

	ctx := frozenReq.Context
	if entry.timeout > 0 && !entry.authBeforeBody {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, entry.timeout)
		defer cancel()
		frozenReq.Context = ctx
	}
	if err := ctx.Err(); err != nil {
		status = engine.writeExecutionError(w, req, entry.dag.RouteKey, mapContextErr(err))
		return
	}
	execFn := func() (Response, error) {
		return entry.dag.run(ctx, engine.singletons, frozenReq, identity)
	}

	var resp Response
	var err error
	if entry.scheduler != nil {
		resp, err = entry.scheduler.Dispatch(ctx, frozenReq, execFn)
	} else {
		resp, err = execFn()
	}

	if err != nil {
		status = engine.writeExecutionError(w, req, entry.dag.RouteKey, err)
		return
	}

	if resp.marshalErr != nil {
		status = http.StatusInternalServerError
		log.Printf("[Yu Error] %s: failed to marshal JSON response: %v", entry.dag.RouteKey, resp.marshalErr)
		engine.writeError(w, req, status, resp.marshalErr, "yu: failed to marshal JSON response")
		return
	}

	status = resp.Status
	if status == 0 {
		status = http.StatusOK
	}
	writeResponse(w, resp)
}
