# Release notes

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
