# Advanced usage

This page covers the rules that make the DAG deterministic and the patterns
that follow from them.

## Execution semantics and their limits

Waves show topological depth. By default, a skill starts as soon as its
producers have finished successfully. If A and B start together and C needs
only B, the path through B and C can run alongside A. A final skill consuming
A and C waits for both. A route that takes time `max(A, B) + C` with a wave
barrier can therefore take roughly `max(A, B + C)` before the final skill.

1. **The route fails fast.** The first error or non-zero `Response` cancels
   the request, including work still running in earlier waves. If a response
   must wait for a write to complete, consume a value returned by the write.
2. **Ordering comes from types.** A guard that only takes
   `yu.Request` lands in the same wave as any business skill that also only
   takes `yu.Request`. A 401 from the guard does not prevent the business skill
   from executing. Make the business skill consume a capability the guard
   produces:

   ```go
   type AuthUser struct{ ID string }

   func authenticate(req yu.Request) (AuthUser, error)       // wave 0
   func loadItems(req yu.Request, u AuthUser) ([]Item, error) // wave 1
   ```

   If authentication fails, the route stops before `loadItems` runs. Group
   nodes are ordinary DAG nodes; they are not middleware and add no barrier.
3. **Cancellation is cooperative.** The engine checks the context before
   scheduling more work and while waiting for workers. A running Go function
   must observe the context itself. Completed side effects remain in place. See
   [Timeouts and cancellation](#timeouts-and-cancellation).

## Protecting a route or group

Use a typed input for skills that need a user. When all business work must
wait for authentication, choose one guard for the route or group.

```go
type AuthUser struct{ ID string }

func authenticate(req yu.Request, sessions *Sessions) (AuthUser, error) {
	id, ok := sessions.Lookup(req.Get("Authorization"))
	if !ok {
		return AuthUser{}, &yu.HTTPError{Status: 401}
	}
	return AuthUser{ID: id}, nil
}

// After engine.Provide(sessions)
api := engine.Group("/api", yu.RequireAuthBeforeBody(authenticate))
api.GET("/items", loadItems, render)
```

The compiler places the authentication skill alone in the first wave.
It may consume `yu.Request`, `context.Context` and provided singletons. Its
signature must return one identity value followed by `error`. The application
validates credentials and must return an error for any invalid identity.
A nil or typed-nil identity with a nil error produces 401. Successful
authentication publishes the identity by type. Even skills without that
input wait until authentication succeeds.

| Route option | Order of operations | Typical use |
|---|---|---|
| `RequireAuthBeforeBody` | Guard, body read and size check, partition selection and queueing, business skills | Header or cookie credentials |
| `RequireAuth` | Body read and size check, partition selection and queueing, guard, business skills | Signed request bodies |

The early guard receives request metadata and a nil `req.Body()`. Yu runs it
once. A rejected request skips body reading and partition selection. When an
HTTP/1 request has a pending body, Yu asks the server to close the connection
so the client can receive the rejection before uploading. For a valid
identity, an oversized body still returns 413. Keep partition key functions
pure, especially on routes that authenticate after queueing.

All raw handlers bypass both guards, including on protected groups.

## Causality is type identity

The engine keys the blackboard by Go type. That gives three rules:

1. **Every data type has exactly one producer.** Two skills returning the same
   type is a compile error, because downstream skills could not tell which
   value they received.
2. **A refined value needs a new type.** If one stage transforms `Price` into a
   discounted price, declare a distinct type. The type name is the causal
   identity of the value.
3. **`yu.Response` is a terminal signal.** Skills can only return it. Each
   wave may contain at most one response producer.

```go
type Price struct{ Cents int }
type DiscountedPrice Price

func fetchPrice(req yu.Request) Price                // wave 0
func applyDiscount(p Price) DiscountedPrice          // wave 1
func checkout(p DiscountedPrice) yu.Response         // wave 2
```

Registering `applyDiscount` to return `Price` instead would fail at startup
with a duplicate-producer error. That is intentional: without a new type the
graph hides a version of the value, and consumers in different waves would
silently observe different values.

## Early exit across waves

Multiple `yu.Response` producers are allowed **in different waves**. This
lets a cache hit end the request before a fallback runs. The compiler orders
response producers by wave even on independent branches. Each producer waits
for the previous one to return a zero response. To delay other work until a
cache miss, make that work consume the lookup's output as well.

```go
type CacheMiss struct{ Miss bool }

func cacheLookup(req yu.Request) (yu.Response, CacheMiss) {
	// return yu.JSON(200, cached), CacheMiss{} on a hit
	return yu.Response{}, CacheMiss{Miss: true}
}

func loadFromDB(miss CacheMiss, req yu.Request) (Item, error) {
	// A hit already terminated the route; only misses reach this skill.
	return Item{ID: req.Param("id")}, nil
}

func reply(item Item) yu.Response {
	return yu.JSON(200, item)
}
```

Wave 0 contains `cacheLookup`. A non-zero response ends the request. Otherwise
`CacheMiss` is published, `loadFromDB` runs in wave 1, and so on.

Two `Response` producers in the **same** wave are rejected at startup: they
would run concurrently and produce a non-deterministic terminal signal.

## Groups and `Use`

Group nodes are **not middleware**. They are merged into the same type-driven
DAG as route nodes, so their position is decided by types, not registration
order:

```go
type RequestID string

func requestID(req yu.Request) RequestID {
	return RequestID(req.Get("X-Request-ID"))
}

api := engine.Group("/api", requestID)
api.POST("/items/:id", parseItem, storeItem, reply)
```

`requestID` runs in the first wave and its output is available to any skill in
the route that asks for `RequestID`.

`Use` appends nodes to a group for routes registered afterwards. Child groups
copy the parent's node list when they are created.

## Partitioned execution

`PartitionBy` pins requests to worker lanes by key. Same key ⇒ serialized;
different keys ⇒ parallel:

```go
engine.POST("/items/:id",
	yu.PartitionBy(func(req yu.Request) string {
		return req.Param("id")
	}, 16), // number of lanes; default 32
	parseItem, storeItem, reply,
)
```

The scheduler respects the request context both while a task waits in its lane
queue and while it runs. A timeout is never stretched by a backlogged lane.
Skill panics are recovered per task, so a shard worker never dies.

Scheduler semantics worth knowing:

- It is created **per route**. The same key on two different routes is not
  mutually exclusive.
- Lanes are hash buckets, not one queue per key. Different keys can map to the
  same lane and queue behind each other; choose `workers` accordingly.
- Each lane buffers 256 tasks by default. A full lane waits for space,
  cancellation or shutdown. Add `yu.WithPartitionQueue(32, true)` alongside
  `PartitionBy` to buffer up to 32 requests per lane and reject excess
  arrivals with 503. Cancelled tasks still in the queue are skipped.
- With `EnableMetrics`, check `engine.Metrics()[routeKey].Lanes` for individual
  hot lanes. Each `Full` arrival encountered a saturated queue. `Rejected`
  counts immediate refusals, while `Skipped` counts cancelled queued tasks.
- `Engine.Close` closes every route scheduler. New dispatches return
  `ErrSchedulerClosed` (`503` over HTTP); tasks already buffered are drained by
  their workers before the lane exits.

## Timeouts and cancellation

`WithTimeout` overrides `Config.Timeout`. The budget covers queueing,
authentication and the rest of the DAG. It starts after body reading by
default. `RequireAuthBeforeBody` starts the same budget before authentication,
so reading the body consumes some of the available time. An expired context
is checked before partition selection. Configure `http.Server.ReadTimeout`
to bound a blocked network read. Zero disables the route budget.
Earlier deadlines from the caller still apply.
Skills can read it through `req.Context` or take `context.Context` directly:

```go
func slowQuery(ctx context.Context, req yu.Request) (Rows, error) {
	rows, err := db.QueryContext(ctx, "...", req.Param("id"))
	return rows, err
}

engine.GET("/report/:id", yu.WithTimeout(500*time.Millisecond), slowQuery, render)
```

Cancellation depends on how the skill runs.

- By default, a deadline applies even when a single skill is ready. The engine
  can return `504` while a worker that ignores cancellation is still running.
- A timed DAG runs serial skills on one scheduler goroutine, including
  waves selected by `WithInlineWaveLimit(2+)`. Parallel branches still
  get their own workers. A timed early guard runs separately so it can time
  out before the HTTP handler reads the body.
- Abandoned goroutines cannot be killed. Skills that perform I/O must watch
  `req.Context` or take `context.Context` directly.
- If a write must not survive a timeout, use a transaction or check the
  context before committing.
- A client disconnect cancels the request context; the pipeline returns at the
  next cancellation point.

A skill that answers cancellation with a zero `yu.Response` is still reported
as a timeout, not as an empty pipeline.

## Request body limits

Set `Config.BodyLimit` for the engine and override it per route when needed.
Zero disables the limit. Without configuration the body is unlimited.

```go
engine.POST("/upload", yu.WithBodyLimit(1<<20), storeUpload)
```

Larger bodies are rejected with `413 Request Entity Too Large` before business
skills run, including when the length is unknown. An early guard can reject
a request before the size check. Use `http.Server.ReadTimeout`
to bound slow uploads. The [production example](../examples/production)
sets separate read, write and idle timeouts.

## Singletons

`Provide` registers values by their concrete type:

```go
engine.Provide(db, logger, clock)
```

Rules:

- Register before `Run`.
- Duplicate types panic.
- Typed-nil values panic.
- Interfaces are keyed by their dynamic type, so a skill that declares an
  interface parameter will not receive a concrete singleton. Declare the
  concrete type in your skills, or provide a wrapper struct.

## Errors and panics

`error` must be the last return value. A non-nil error aborts the route; by
default it returns `500`, unless it is an `*HTTPError` (see below). The full
error is written to the server log, not to the response body.

A panic in a skill is recovered, logged with a stack trace, and converted into
an error that cancels the current request. Other requests and partition lanes
are unaffected.

Skills can fail with a status code instead of a bare 500:

```go
func validate(req yu.Request) (Input, error) {
	if req.QueryDefault("token", "") == "" {
		return Input{}, &yu.HTTPError{Status: 401, Err: errors.New("missing token")}
	}
	return Input{}, nil
}
```

`ServeHTTP` maps `*HTTPError` to its status (400–599) and logs the wrapped
error. The client receives only the status text. Skills already running
continue until they finish or observe the cancelled context.

## HTTP-layer middleware

Cross-cutting concerns belong outside the engine. `*yu.Engine` implements
`http.Handler`, so ordinary net/http middleware composes:

```go
handler := withAccessLog(withCORS(engine))
http.ListenAndServe(":8080", handler)
```

CORS, compression, access logs and metrics all fit here; see
[`examples/middleware`](../examples/middleware). The engine deliberately has no
middleware concept inside the DAG: nodes are causal skills, not wrappers. A
wrapper can observe the final status and headers, but it cannot reorder or
cancel DAG nodes.

## Raw handlers, third-party compatibility and streaming

Use `RawMethod` for a function or `HandleMethod` for an `http.Handler` when
only one method should match. `Raw` and `Handle` register all seven built-in
methods.

```go
engine.HandleMethod(http.MethodPost, "/legacy/:id", thirdPartyHandler)
```

Raw routes ignore group nodes, route options (timeout, body limit,
partitioning) and the blackboard. They are also excluded from the DAG
inspector. Use them for third-party handlers and for anything that needs the
`http.ResponseWriter` directly.

A DAG returns a buffered `yu.Response`. Use a raw handler for SSE, chunked
responses and WebSocket upgrades. Register a short HEAD handler for streams
so HEAD requests can return immediately without starting a GET stream. The
[complete SSE example](../examples/sse) includes both methods.

```go
engine.RawMethod(http.MethodHead, "/events", func(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
})
engine.RawMethod(http.MethodGet, "/events", func(w http.ResponseWriter, r *http.Request) {
	flusher := w.(http.Flusher)
	w.Header().Set("Content-Type", "text/event-stream")
	for {
		select {
		case <-r.Context().Done():
			return
		default:
			fmt.Fprintf(w, "data: tick\n\n")
			flusher.Flush()
			time.Sleep(time.Second)
		}
	}
})
```

## Graceful shutdown

`engine.Shutdown(ctx)` closes the listener started by `engine.Run`, stops
accepting new requests, and waits for existing requests, partition tasks
and outstanding skill goroutines. `Run` returns `http.ErrServerClosed`. Keep
the process alive until `Shutdown` returns.

When you own the HTTP server, close its listener first.

```go
srv := &http.Server{Addr: ":8080", Handler: engine}
go func() { _ = srv.ListenAndServe() }()

// On SIGTERM:
ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
if err := srv.Shutdown(ctx); err != nil {
	log.Printf("HTTP shutdown: %v", err)
}
if err := engine.Shutdown(ctx); err != nil {
	log.Printf("Yu shutdown: %v", err)
}
```

If the context expires, `Shutdown` returns its error while draining continues.
You may call it again with another budget. `Engine.Close` remains a
nonblocking stop for partition schedulers only. For a standalone partition
scheduler, use `ps.Shutdown(ctx)` to wait for its workers.

## Testing

Skills are ordinary functions, so most of your logic can be tested directly:

```go
func TestSanitize(t *testing.T) {
	if got := sanitize(Item{Value: -1}); got.Value != 0 {
		t.Fatalf("got %+v", got)
	}
}
```

For the HTTP layer, use `httptest` against the engine:

```go
func TestRoute(t *testing.T) {
	engine := yu.New()
	engine.GET("/hello/:name", greet)

	w := httptest.NewRecorder()
	engine.ServeHTTP(w, httptest.NewRequest("GET", "/hello/yu", nil))

	if w.Code != 200 || w.Body.String() != "hello, yu" {
		t.Fatalf("%d %q", w.Code, w.Body.String())
	}
}
```

Because `Request` containers are private, construct requests through
`httptest.NewRequest`; there is no way for a skill to mutate shared request
state.

## Debugging the topology

```go
engine.EnableDebugDAG("/debug/dag")
```

- `/debug/dag` renders waves and type signatures.
- `/debug/dag?format=json` returns `[]RouteTopologyDTO`.

The inspector never lists itself.

## Inline waves

By default, a single ready skill runs inline when no other workers are
running. For trivial CPU work, goroutine
setup can cost more than the work it overlaps.

```go
engine.GET("/tiny", yu.WithInlineWaveLimit(2), skillA, skillB, respond)
```

Raising the limit above `1` restores wave-by-wave execution for the route.
Skills in waves up to the limit run sequentially in registration order.
Larger waves still run concurrently. Measurements for two skills follow.

| wave | parallel | inline |
|---|---:|---:|
| trivial CPU skills | 3.3 µs | **0.96 µs** |
| 2 ms I/O calls | **2.14 ms** | 4.24 ms |

Raise the limit only when the wave contains no I/O. The engine cannot infer
cost at compile time, so serializing small waves is opt-in. A deadline still
bounds how long the caller waits for a single skill or an inlined wave.

## Performance notes

- Keep skills pure and allocation-light; the engine adds reflection calls and
  one blackboard map per request.
- Use `PartitionBy` for writes that must be ordered by key, not as a global
  lock.
- Intra-request parallelism pays off for independent I/O or CPU work; at high
  concurrency, the Go scheduler already has plenty of runnable work, so measure
  before assuming a win.
- The [benchmarks](../benchmarks) directory compares the same business routes
  against several popular Go frameworks.
