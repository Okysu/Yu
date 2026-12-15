# API reference

Package import path:

```go
import yu "github.com/Okysu/Yu"
```

## Engine

```go
type Engine struct {
	*RouterGroup
	// unexported fields
}

func New() *Engine
func NewWithConfig(config Config) *Engine

type Config struct {
	BodyLimit             int64
	Timeout               time.Duration
	ErrorHandler          ErrorHandler
	EnableMetrics         bool
	RedirectTrailingSlash bool
}

type ErrorHandler func(r *http.Request, status int, cause error) Response
func JSONErrorHandler(r *http.Request, status int, cause error) Response

func (engine *Engine) Provide(items ...any)
func (engine *Engine) Run(addr string) error
func (engine *Engine) ServeHTTP(w http.ResponseWriter, req *http.Request)
func (engine *Engine) EnableDebugDAG(path string)
func (engine *Engine) Metrics() map[string]RouteStats
func (engine *Engine) Close()
func (engine *Engine) Shutdown(ctx context.Context) error
```

`Engine` embeds `*RouterGroup`, so every route method is available directly on
the engine.

| Method | Description |
|---|---|
| `New` | Creates an engine with an empty router and singleton registry. |
| `NewWithConfig` | Sets global defaults for DAG routes. `New()` uses `Config{}`. |
| `Provide` | Registers global singletons by concrete type. Panics on nil, typed-nil, or duplicate types. Call before `Run`. |
| `Run` | Starts an HTTP server owned by the engine. It returns `http.ErrServerClosed` on shutdown. |
| `ServeHTTP` | Standard `http.Handler` entry point; useful with `httptest`. |
| `EnableDebugDAG` | Registers a topology inspector at `path`. `?format=json` returns structured data. The route is flagged internal and excluded from the listing. |
| `Close` | Closes every route partition scheduler. Idempotent. New dispatches get `ErrSchedulerClosed` (`503`); queued tasks are drained. |
| `Shutdown` | Stops admission, closes the listener started by `Run` and waits for requests, partitions and skill workers. The context bounds the wait. |
| `Metrics` | Returns independent snapshots for registered DAG routes when `EnableMetrics` is set. |

`BodyLimit` is in bytes. `Timeout` starts after reading the request body by
default. With `RequireAuthBeforeBody`, it starts before the guard and time
spent reading the body counts against that same budget. Both modes cover
partition queueing and skill execution. Nonpositive values disable a limit.
Explicit route options take precedence, including zero. Configure
`http.Server.ReadTimeout` to interrupt slow network reads.

Set `ErrorHandler: yu.JSONErrorHandler` for JSON errors such as
`{"status":403,"error":"Forbidden"}`. A custom handler returns headers and a
body. Yu preserves the mapped status. The cause can be nil on a routing
miss and can contain private details on a skill failure. This hook covers
framework errors, including routing, request decoding, queue rejection,
panics, deadlines and JSON encoding failures. Explicit skill responses and
raw handlers retain their own response formats.

### Metrics

`Metrics()` keys results by route template such as `GET-/items/:id`. It
excludes raw handlers, internal routes, automatic slash redirects and
unmatched requests. HEAD requests that fall back to GET count toward the
matched GET template.

- `RouteStats` embeds `Stats` and includes `Nodes []NodeStats` and
  `Lanes []LaneStats`. `NodeStats` embeds `Stats` and adds `Index` and `Name`.
- `Stats` contains `Calls`, `Errors`, `ErrorRate` (0 to 1), `TotalDuration`,
  `MeanDuration` and `MaxDuration` over the lifetime of each route or node.
  Durations are `time.Duration`, encoded in nanoseconds. Route timing
  includes reading the body, queueing, execution
  and writing the response. HTTP statuses of 400 or higher count as errors.
- `P95Duration` and `P99Duration` (JSON `p95_duration_ns` and
  `p99_duration_ns`) use each route or node's last 1,024 completed calls,
  including failures. For fewer calls, Yu uses all available samples.
  The nearest rank is `ceil(p × count)` in ascending order. Empty windows
  return zero. Sorting happens on a copy when a snapshot is requested.
- Node timing covers a skill invocation. A returned error, panic, expired
  deadline or response status of 400 or higher counts as an error. A skill
  finishing after the request updates its own metrics on completion.
  Skipped skills have no invocation.
- `LaneStats` reports `Queued`, `Capacity`, `Running`, and cumulative counts
  of `Full` arrivals, `Rejected` requests and `Skipped` cancelled tasks.

Snapshots are local to the process. The
[production example](../examples/production/main.go) shows an authenticated
endpoint. Yu registers no public metrics route by default.

## RouterGroup

```go
type RouterGroup struct {
	// unexported fields
}

func (group *RouterGroup) Group(relativePath string, nodes ...any) *RouterGroup
func (group *RouterGroup) Use(nodes ...any) *RouterGroup

func (group *RouterGroup) GET(pattern string, nodes ...any)
func (group *RouterGroup) POST(pattern string, nodes ...any)
func (group *RouterGroup) PUT(pattern string, nodes ...any)
func (group *RouterGroup) DELETE(pattern string, nodes ...any)
func (group *RouterGroup) PATCH(pattern string, nodes ...any)
func (group *RouterGroup) HEAD(pattern string, nodes ...any)
func (group *RouterGroup) OPTIONS(pattern string, nodes ...any)
func (group *RouterGroup) Any(pattern string, nodes ...any)

func (group *RouterGroup) Raw(pattern string, handler http.HandlerFunc)
func (group *RouterGroup) Handle(pattern string, handler http.Handler)
func (group *RouterGroup) RawMethod(method, pattern string, handler http.HandlerFunc)
func (group *RouterGroup) HandleMethod(method, pattern string, handler http.Handler)
```

Route methods accept skills and `RouteOption` values in any order; options are
extracted and applied to the route.

Group nodes are merged into the same DAG as route nodes. They are not
middleware and have no registration-order semantics.

`RawMethod` and `HandleMethod` register a standard HTTP handler for one
method, for example `engine.RawMethod(http.MethodPost, "/hook", receive)`.
A GET handler can also receive HEAD. `Raw`, `Handle` and `Any` cover the
seven built-in methods GET, POST, PUT, DELETE, PATCH, HEAD and OPTIONS.

Raw handlers receive the original request and can read path parameters
with `req.PathValue(name)`. They bypass the DAG, including group
authentication, route timeouts, body limits, partition scheduling and the
DAG inspector. Protect them separately. See the
[streaming example](../examples/sse/main.go).

### Patterns

| Pattern | Example | Matches |
|---|---|---|
| static | `/users/me` | `/users/me` |
| parameter | `/users/:id` | `/users/42` (`req.Param("id")`) |
| catch-all | `/files/*path` | `/files/a/b.txt` (`req.Param("path") == "a/b.txt"`) |

Static segments win over parameters at the same position. A catch-all must be
the last segment. Two different wildcards at the same position panic at
registration time.

Both DAG and raw handlers follow the same routing rules.

- Trailing slashes are ignored by default. Set `Config.RedirectTrailingSlash`
  to send a 308 to the registered form before invoking the handler or
  reading the body. The redirect preserves the escaped path and query.
  A wrong method still returns 405 and an unknown path returns 404.
- HEAD uses an explicit HEAD match first, then falls back to GET. The
  handler sees `HEAD` and may still do work. Register a dedicated HEAD
  handler for expensive or streaming GET routes. All HEAD responses
  suppress the body, including errors. Yu preserves an explicit
  `Content-Length` or infers it from nonempty writes when possible.
- A 405 response carries a sorted `Allow` header including HEAD for GET.

## Request

```go
type Request struct {
	Method     string
	Path       string
	RawQuery   string
	Context    context.Context
	RemoteAddr string
	// unexported query, params, header, body
}

func (r Request) Param(key string) string
func (r Request) QueryDefault(key, def string) string
func (r Request) Get(key string) string
func (r Request) Body() []byte
func (r Request) BindJSON(dst any) error
```

- `Param` returns a path parameter or `""`.
- `QueryDefault` returns the first query value or `def`.
- `Get` returns the first header value; header lookup is case-insensitive.
- `Body` returns the raw body. Treat it as read-only.
- `BindJSON` decodes the raw body into `dst`.
- `Context` carries the route timeout and client-disconnect cancellation.

The request is frozen before execution. Containers are unexported so skills
cannot mutate shared request state.

## Response

```go
type Response struct {
	Status      int
	Header      map[string]string
	MultiHeader http.Header
	Body        []byte
	// unexported encoding error
}

func JSON(status int, data any) Response
func Text(status int, body string) Response
func Redirect(status int, location string) Response
func (r *Response) AddHeader(name, value string)
func (r *Response) SetCookie(cookie *http.Cookie)
func (r Response) String() string
```

A zero `Response` (`Status == 0` and empty body) means "continue the pipeline".
A non-zero response terminates the route and becomes the HTTP response.

`JSON` returns a `500` response if marshalling fails. Use named fields in
`Response` literals, such as `yu.Response{Status: 204}`. The private encoding
error field lets the engine call the configured formatter on failure.

If a response has `Status == 0` but a non-empty body, `ServeHTTP` sends `200`.

Yu sets the single values in `Header`, then appends each value from
`MultiHeader` in slice order. `AddHeader` appends to `MultiHeader`.
`SetCookie` uses `http.Cookie.String` and appends a separate `Set-Cookie`
field for each nonempty encoding. Custom error handlers can use the same
helpers. Set a status for a headers-only response.

`Redirect` builds an empty response with the supplied status and `Location`.
Pass a trusted destination and a redirect status such as `http.StatusSeeOther`
after a login callback.

## Route options

```go
type RouteOption interface {
	apply(cfg *routeConfig)
}

func WithTimeout(d time.Duration) RouteOption
func WithBodyLimit(maxBytes int64) RouteOption
func WithInlineWaveLimit(maxNodes int) RouteOption
func RequireAuth(authenticate any) RouteOption
func RequireAuthBeforeBody(authenticate any) RouteOption
func PartitionBy(keyFn PartitionKeyFunc, workers ...int) RouteOption
func WithPartitionQueue(capacity int, rejectFull bool) RouteOption
```

| Option | Default | Behavior |
|---|---|---|
| `WithTimeout` | no timeout | Derives a deadline context; expiry returns `504`. Cancellation is cooperative; see [advanced](advanced.md#timeouts-and-cancellation). |
| `WithBodyLimit` | unlimited | Rejects larger bodies with `413` before running business skills. `<= 0` disables the limit. |
| `PartitionBy` | off | Serializes same-key requests through one of `workers` lanes (default `32`). |
| `WithPartitionQueue` | 256, false | Sets positive capacity per lane. A full lane waits for space or returns 503 immediately when `rejectFull` is true. |
| `RequireAuth` | off | Runs the authentication skill after reading the body and queueing, before any business skill. |
| `RequireAuthBeforeBody` | off | Runs the guard once before body reading and partition selection. Its `Request.Body()` is nil. |
| `WithInlineWaveLimit(n)` | `1` | At `2` or higher, waits between waves and runs waves of at most `n` skills sequentially. |

Choose one authentication option per DAG route, including inherited options.
Both guards must return `(Identity, error)`. See the
[authentication example](advanced.md#protecting-a-route-or-group).

With the default of `1`, a single ready skill can run inline if no other
skills are running. A timed DAG uses one scheduler goroutine for serial work.
Raising the limit can help with trivial CPU work but serializes I/O in small
waves.

## Partitioning

```go
type PartitionKeyFunc func(req Request) string

type PartitionScheduler struct {
	// unexported fields
}

func NewPartitionScheduler(workers int, keyFn PartitionKeyFunc) *PartitionScheduler

func (ps *PartitionScheduler) Dispatch(
	ctx context.Context,
	req Request,
	exec func() (Response, error),
) (Response, error)

func (ps *PartitionScheduler) Close()
func (ps *PartitionScheduler) Shutdown(ctx context.Context) error
func (ps *PartitionScheduler) Stats() []LaneStats
```

`NewPartitionScheduler` defaults `workers <= 0` to `1`. `Dispatch` waits for a
lane slot and for execution, honouring `ctx` in both phases. Skill panics
inside a lane are recovered per task. `Close` is idempotent and drains buffered
tasks before the lane worker exits; dispatches after `Close` return
`ErrSchedulerClosed`.

`Shutdown` also waits for the workers to finish. A cancelled or expired task
is skipped when its turn arrives. A cancelled wait can be retried with a
new context. `Stats` is available even for standalone schedulers.

A scheduler is created per partitioned route: the same key on different routes
is not mutually exclusive. Lanes are hash buckets, so different keys may share
a lane.

## Compilation

```go
type FuncNode struct {
	Name     string
	Fn       reflect.Value
	InTypes  []reflect.Type
	OutTypes []reflect.Type
}

type CompiledDAG struct {
	RouteKey string
	Nodes    []*FuncNode
	Waves    [][]*FuncNode
}

func CompileDAG(
	routeKey string,
	singletons map[reflect.Type]reflect.Value,
	rawFuncs ...any,
) *CompiledDAG

func (dag *CompiledDAG) Run(
	ctx context.Context,
	singletons map[reflect.Type]reflect.Value,
	req Request,
) (Response, error)

func (dag *CompiledDAG) SetInlineWaveLimit(n int)
```

`CompileDAG` is the low-level compiler used by route registration. It panics on
invalid graphs; `Run` recovers skill panics and maps deadline expiry to
`ErrRouteTimeout`.

`Waves` describes the compiled topology. By default, skills in different
waves can overlap as soon as their inputs are available. A response producer
also waits for any earlier response producer to return a zero response.
The first error or non-zero response cancels outstanding work.

`SetInlineWaveLimit` selects wave-by-wave scheduling for `n > 1` and runs
waves with at most `n` skills sequentially. Call it before using the DAG
concurrently. Values below `1` are treated as `1`.
The route-level equivalent is `WithInlineWaveLimit`.

## Errors

```go
var ErrRouteTimeout = errors.New("yu: route execution timed out")
var ErrSchedulerClosed = errors.New("yu: partition scheduler is closed")
var ErrQueueFull = errors.New("yu: partition queue is full")

type HTTPError struct {
	Status int
	Err    error
}

func (e *HTTPError) Error() string
func (e *HTTPError) Unwrap() error
```

`ServeHTTP` maps errors as follows:

| error | response |
|---|---|
| `ErrRouteTimeout` | `504 Gateway Timeout` |
| `ErrSchedulerClosed` | `503 Service Unavailable` |
| `ErrQueueFull` | `503 Service Unavailable` |
| `*HTTPError` with status 400–599 | that status; body is the status text |
| anything else | `500 Internal Server Error` |

The wrapped error is always logged server-side; it is never sent to the client.

## Debug types

```go
type RouteTopologyDTO struct {
	RouteKey   string      `json:"route_key"`
	Mode       string      `json:"mode"`
	TotalWaves int         `json:"total_waves"`
	Waves      [][]NodeDTO `json:"waves"`
}

type NodeDTO struct {
	Name    string   `json:"name"`
	Inputs  []string `json:"inputs"`
	Outputs []string `json:"outputs"`
}
```

## Compile-time guarantees

`CompileDAG` panics when:

- no skill produces `yu.Response`
- a data type has more than one producer
- a wave has more than one `yu.Response` producer
- `yu.Response` is used as an input
- `error` is not the last return value
- a skill is variadic
- a dependency cannot be resolved or the graph is cyclic
- a route pattern is empty

`router.addRoute` also panics on conflicting wildcard segments.
