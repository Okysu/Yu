# Release notes

## v0.1.0-rc.2

This prerelease targets Go 1.22 and later. Install it with
`go get github.com/Okysu/Yu@v0.1.0-rc.2`.

### HTTP behavior and migration

- Set multiple cookies on a login redirect using `yu.Redirect` and
  `Response.SetCookie`. `Response.AddHeader` and `MultiHeader` append values
  after the existing single-value `Header`. Error formatters use the same
  response writer.
- Register individual methods with `RawMethod` or `HandleMethod`. Raw
  handlers continue to bypass the DAG and require their own authentication.
- Use `RequireAuthBeforeBody` to check credentials before reading the body
  or selecting a partition. The route budget then starts before the guard.
  Keep `RequireAuth` for signed bodies. Configure `http.Server.ReadTimeout`
  for slow uploads.
- HEAD now falls back to GET when no HEAD route matches. Handlers receive
  the HEAD method and responses omit the body. A 405 includes HEAD in
  `Allow` when GET is available. Use an explicit HEAD for streaming routes.
- Both slash forms still match by default. `Config.RedirectTrailingSlash`
  opts into 308 redirects to the registered form with the query intact.
  Use named fields in `Config` and `Stats` literals as both have new fields.

### Scheduling and metrics

- Timed DAGs share one scheduler goroutine across serial skills. In the
  [local benchmarks](docs/benchmarks.md#rc2-scheduling-measurements),
  the four-skill timed chain took about 24% less time. Untimed controls
  took 1–4% longer.
- `P95Duration` and `P99Duration` use each route or node's most recent
  1,024 completed calls. HTTP latency benchmarks now report P50, P95 and
  P99 for ping, CPU fan-out and I/O fan-out.
- Authentication tests accept zero-duration calls on coarse clocks.
  A separate test checks elapsed times.

## v0.1.0-rc

This release candidate targets Go 1.22 and later. See the
[production example](examples/production/main.go) for an authenticated service
with explicit limits, metrics and graceful shutdown.

### Adopting the release

- `New()` keeps plain-text errors and no default body or execution limits.
  Configure `NewWithConfig` to enable JSON errors, metrics and route defaults.
  Route timeouts start after the body is read. Configure network timeouts on
  your HTTP server.
- Use **named fields** in response literals, for example
  `yu.Response{Status: 204}`. Positional literals need updating because
  responses now track private JSON encoding errors. The client no longer
  receives the underlying encoding error.
- Independent branches can overlap across waves. A final response must
  consume the result of any operation that must finish first. Use
  `RequireAuth` to run an authentication skill before other DAG skills.
  Protect raw handlers separately.
- Deadlines also apply to explicitly sequential waves. A timed-out or
  cancelled task that is still queued will be skipped. Full queues wait by
  default. Use `WithPartitionQueue` to set capacity and opt into immediate 503s.
- Use `Engine.Shutdown(ctx)` to wait for requests, queued tasks and remaining
  skill goroutines. `Engine.Close()` only closes partition schedulers.

### Observability and performance

`Engine.Metrics()` exposes process-local route, node and lane snapshots
when enabled. See [API details](docs/api.md#metrics) and
[scheduling benchmarks](docs/benchmarks.md#release-candidate-scheduling-measurements).
