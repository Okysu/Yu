# Yu

> Guide, don't block. Let causality drive itself.

English | [简体中文](README.md)

Yu is a type-driven HTTP framework for Go.

You write only lock-free pure functions — atomic skills. Hand them to a route and the engine compiles a topology at startup from their parameter and return types: **independent skills run in parallel across cores, and writes sharing a key are sharded into per-key queues**. No middleware, no service/controller split, no hand-written concurrency glue.

- A route is a set of plain functions whose causality is expressed by **Go types**
- By default, independent branches can overlap across waves as their inputs become ready
- Every data type has exactly one producer, so causality is never ambiguous
- `Response` is a terminal signal, not data: at most one producer per wave, with cross-wave early exit allowed
- A panicking skill only fails the current request; it never takes down the process or a shard lane
- Startup compilation: ambiguous causality, unreachable dependencies and illegal signatures fail fast

## Why "Yu"

Yu is named after Yu the Great (大禹), who controlled the great flood not by
building dams but by dredging channels and letting the water find its own way.
The framework follows the same principle: instead of blocking concurrency with
middleware, locks and glue code, it expresses causality in Go types and lets
the engine compile a topology at startup.

> Guide, don't block. Let causality drive itself. — Yu

Requires Go 1.22+.

## Install

```bash
go get github.com/Okysu/Yu
```

## Documentation and examples

- [Quickstart](docs/quickstart.md)
- [Advanced usage](docs/advanced.md)
- [API reference](docs/api.md)
- [Benchmarks](docs/benchmarks.md)
- Runnable examples: [`examples/quickstart`](examples/quickstart),
  [`examples/advanced`](examples/advanced),
  [`examples/middleware`](examples/middleware), [`examples/sse`](examples/sse)

## Quick start

```go
package main

import (
	"database/sql"
	"time"

	yu "github.com/Okysu/Yu"
)

type User struct {
	ID   int
	Name string
}

type Stats struct {
	Orders int
}

func LoadUser(db *sql.DB, req yu.Request) (User, error) {
	// SELECT ... WHERE id = req.Param("id")
	return User{}, nil
}

func LoadStats(db *sql.DB, req yu.Request) (Stats, error) {
	// SELECT ...
	return Stats{}, nil
}

func Render(u User, s Stats) yu.Response {
	return yu.JSON(200, map[string]any{"user": u, "stats": s})
}

func main() {
	db, _ := sql.Open("postgres", "dsn")

	e := yu.New()
	e.Provide(db)

	e.GET("/users/:id",
		yu.WithTimeout(2*time.Second),
		LoadUser,  // wave 0
		LoadStats, // wave 0, concurrent with LoadUser
		Render,    // wave 1, needs User + Stats
	)

	e.Run(":8080")
}
```

`LoadUser` and `LoadStats` both need only `*sql.DB` and `yu.Request`, so they land in the same wave and run concurrently. `Render` consumes both outputs and moves to the next wave automatically. No dependency declarations, goroutines or locks.

## Production configuration

`yu.New()` keeps plain-text framework errors, unlimited request bodies,
no route deadline and metrics disabled. This example sets a 1 MiB body
limit and a two-second execution budget.

```go
e := yu.NewWithConfig(yu.Config{
    ErrorHandler:  yu.JSONErrorHandler,
    BodyLimit:     1 << 20,
    Timeout:       2 * time.Second,
    EnableMetrics: true,
})

api := e.Group("/api", yu.RequireAuthBeforeBody(authenticate))
api.POST("/jobs/:id",
    yu.PartitionBy(func(r yu.Request) string { return r.Param("id") }, 8),
    yu.WithPartitionQueue(32, true),
    submitJob,
)
```

- `authenticate` takes only request inputs and singletons and returns
  `(Identity, error)`. All other skills wait for successful authentication.
  Return an `*yu.HTTPError` with 401 or 403 for rejected credentials. A nil
  identity fails closed.
- This example uses `RequireAuthBeforeBody` to check headers before reading
  the body or picking a partition. For signed bodies, use `RequireAuth` after
  reading and queueing. Choose one guard per route.
- `yu.JSONErrorHandler` formats framework errors as
  `{"status":401,"error":"Unauthorized"}`. A custom formatter can choose the
  response body and headers. Keep internal errors private.
- Route limits override these defaults. Zero disables the corresponding
  limit. The budget starts after the body is read by default. With
  `RequireAuthBeforeBody`, it starts before authentication and includes time
  spent reading the body. Configure network timeouts on `http.Server`.
- `e.Metrics()` returns route, node and lane snapshots. Route and node
  P95 and P99 cover the last 1,024 completed calls each. Yu does
  not expose an endpoint automatically. Protect access to those snapshots.
- All raw handlers bypass group authentication and DAG policies. Protect
  those handlers separately.
- Use `e.Shutdown(ctx)` to stop admission and wait for outstanding work.
  If you own the HTTP server, call `srv.Shutdown(ctx)` first. A deadline
  ends the wait while draining continues.

The [runnable example](examples/production/main.go) includes a protected
metrics route and signal handling. Set `YU_DEMO_TOKEN` locally and run
`go run ./examples/production`. The example listens on `127.0.0.1:8080`
and accepts `Authorization: Bearer <token>`.

## Core concepts

### Atomic skills

A skill is an ordinary function:

```go
func LoadUser(db *sql.DB, req yu.Request) (User, error)
```

- Inputs are resolved from a type-keyed blackboard: `yu.Request`, `context.Context`, global singletons, and upstream outputs
- Return values are published to the blackboard; `error` must be the last return value and aborts the pipeline when non-nil
- Returning a non-zero `yu.Response` terminates the route and becomes the response

### Execution model

1. **Compilation** builds dependencies from input and output types and groups skills by topological depth into waves for validation and inspection.
2. **Execution** starts skills as their inputs become available. If A and B start together and C needs only B, C can overlap A as soon as B finishes. A join that needs A and C still waits for both.
3. **Single assignment**: each data type has exactly one producer. To express a refined value, declare a new type — a type's identity is the identity of its causality
4. **Termination** uses `yu.Response` as an output only. Each wave can have at most one response producer. Producers run in wave order, with a zero response allowing the next producer to run.

### Sharded scheduling

When same-key writes must be serialized, declare it:

```go
func ParseOrder(req yu.Request) (Order, error) { /* ... */ }
func SaveOrder(db *sql.DB, o Order) yu.Response { /* ... */ }

e.POST("/orders/:id",
	yu.PartitionBy(func(req yu.Request) string {
		return req.Param("id")
	}),
	ParseOrder,
	SaveOrder,
)
```

Requests with the same key are pinned to the same lane and run serially; different keys run in parallel. Cancellation is honoured both while queued and while running, so a route timeout is never stretched by a backlogged lane.

### Global singletons

```go
e.Provide(db, logger) // injected by concrete type
```

Register before `Run`; duplicate types and typed-nil values panic at startup.

## Request accessors

| Method | Description |
|---|---|
| `req.Param("id")` | Path parameter (`:id` / `*filepath`) |
| `req.QueryDefault("q", "def")` | First query value, or a default |
| `req.Get("Content-Type")` | First header value (case-insensitive) |
| `req.Body()` | Raw body (read-only contract) |
| `req.BindJSON(&dst)` | Decode the body as JSON |
| `req.Context` | Context carrying timeout/cancellation |

Containers are private and exposed only through read-only accessors, so concurrent skills cannot corrupt shared maps.

## Routing

| Option | Description |
|---|---|
| `yu.WithTimeout(d)` | Per-route timeout; returns 504 when exceeded |
| `yu.WithBodyLimit(n)` | Request body cap; returns 413 when exceeded (unlimited by default) |
| `yu.WithInlineWaveLimit(n)` | The default of `1` schedules by dependency. At `2` or higher, waves run in order and waves with at most `n` skills run sequentially. |
| `yu.PartitionBy(keyFn, workers...)` | Sharded serial scheduling, 32 lanes by default |
| `yu.WithPartitionQueue(n, rejectFull)` | Defaults to 256 buffered tasks per lane and waiting for space. Set `rejectFull` to return 503 on overload. |
| `yu.RequireAuth(fn)` | Authenticate after body reading and queueing, before business skills. |
| `yu.RequireAuthBeforeBody(fn)` | Authenticate before body reading, partition selection and business skills. |

Static segments take precedence over `:param` and `*catch-all`. Conflicting wildcards at the same position are rejected. A known path with the wrong method returns 405 with `Allow`. An unknown path returns 404.

- Both trailing slash forms match by default. Set `Config.RedirectTrailingSlash` to send a 308 to the registered form with the original query string.
- An explicit HEAD route takes priority over the GET fallback. Handlers still see the HEAD method. Yu sends headers and status only. `Allow` includes HEAD whenever GET is available.
- Use `r.RawMethod(http.MethodPost, "/callback", fn)` or `r.HandleMethod(method, pattern, handler)` for one method. `Raw` and `Handle` register all seven built-in methods. Use `req.PathValue(name)` for path parameters.

Nodes passed to `Group("/api", nodes...)` or `Use(nodes...)` are not middleware. They join the same type-driven DAG as route nodes, and ordering is decided purely by types.

## Login callbacks and repeated headers

Use `Response.Header` for single values and `AddHeader` or `MultiHeader` to append more values. Each valid cookie gets its own `Set-Cookie` field. A login callback can establish a session and expire a temporary cookie in the same redirect.

```go
resp := yu.Redirect(http.StatusSeeOther, "/account")
resp.SetCookie(&http.Cookie{Name: "session", Value: sessionID, Path: "/", Secure: true, HttpOnly: true})
resp.SetCookie(&http.Cookie{Name: "state", MaxAge: -1, Path: "/", Secure: true, HttpOnly: true})
return resp
```

## Compile-time rules

These panic at startup instead of producing wrong answers at runtime:

- A route has no skill producing `yu.Response`
- Two skills produce the same data type
- Two skills in the same wave produce `yu.Response`
- `yu.Response` appears as an input
- `error` is not the last return value
- A skill is variadic
- Dependencies are unresolvable or cyclic
- Two different wildcards appear at the same path position
- A route pattern is empty
- `Provide` is called twice for the same type, or with a typed-nil

## Observability

```go
e.EnableDebugDAG("/debug/dag")
```

Open `/debug/dag` to inspect each route's compiled wave topology; `/debug/dag?format=json` returns the same data structurally. The inspector itself is excluded from the listing.

## Project layout

```
yu.go         Engine, Request, Response, HTTP entry point
dag.go        skill reflection, topological compilation, wave scheduling, panic/timeout handling
ready.go      dependency tracking and scheduling across waves
auth.go       authentication gates
metrics.go    route, node and lane snapshots
lifecycle.go  shutdown and draining
http_error.go status-coded errors
router.go     trie routing and route entries
trie.go       route tree nodes
group.go      route groups
partition.go  sharded scheduler and route options
debug.go      topology visualisation
docs/         documentation: quickstart, advanced, API, benchmarks
examples/     runnable examples: quickstart, advanced, middleware, sse
benchmarks/   comparison harness as a separate module
```

## Design constraints

- Skills must be pure: do not mutate `Request`, singletons or upstream values. The framework keeps containers read-only, but object state is your responsibility.
- The first non-nil error or non-zero `Response` ends the request and cancels other running skills. Cancellation is cooperative and cannot roll back side effects. If a skill must wait for authentication or a response must wait for a write, make it consume the corresponding output type.
- Cross-cutting concerns (CORS, compression, access logs) live outside the engine: `*Engine` is an `http.Handler`, so standard net/http middleware composes around it.
- Skill panics are recovered and logged server-side; clients only receive a 500 without internal details.
- When one value needs to be refined in stages, declare distinct types:

```go
type Price struct{ Cents int }
type DiscountedPrice Price

func FetchPrice(req yu.Request) Price
func ApplyDiscount(p Price) DiscountedPrice
func Checkout(p DiscountedPrice) yu.Response
```

## License

[MIT](LICENSE)
