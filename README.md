# Hypercube OpenTelemetry

Optional live instrumentation for Hypercube applications. Core and companion services
have no OpenTelemetry dependency. The adapter captures selected metadata only;
inspection previews and raw error descriptions are never exported.

Construct `otel.New(otel.Options{TracerProvider: tp, MeterProvider: mp})` for borrowed
providers, or `otlp.New(ctx, otlp.Config{ServiceName: "orders"})` for an owned
OTLP/HTTP SDK. Pass the resulting instrumentation to `app.Options.Instrumentation`
and standalone companion service instrumentation options. No global providers change.
The default propagator is W3C TraceContext; baggage is excluded.

The helper uses official OTLP endpoint/TLS/header environment variables and exporter
options. Its parent-based sampler samples all new root traces by default; configure
`Sampler` for production traffic. Trace admission is bounded and nonblocking.
Drain HTTP handlers, workers and gateways first, then call runtime.Shutdown with a
fresh context. Borrowed providers are never shut down by the adapter.

Wrap clients before injecting them: `i.Cache`, `i.Driver` / `i.Connector`,
`i.Transport`, `i.Storage`, and `i.Limiter`. SQL query latency excludes row consumption;
iteration errors are separate observations. HTTP client spans finish at body EOF or
Close, so callers must close responses. Storage readers remain caller-owned.

Queue gauges require an explicit queue allowlist in Options.Queues and registration
through ObserveQueues. A collection cycle has a two-second total I/O budget. Failed
snapshots are omitted. Queue statistics are approximate and cannot prove completion.
Configure Options.Operations (or the helper Config.Operations) to permit registered
job names; unconfigured operation names become `other`. Namespace/queue labels outside explicit allowlists become `other`; raw URLs, keys,
identifiers, payloads, SQL, credentials and stacks are excluded. Registered HTTP route
templates may be exported. Custom observers must use finite operation/stage names.

Telemetry is best effort: sampling, SDK overflow, exporter failures, invalid trace
carriers and process termination can lose data. Inspect event loss does not affect
live scopes. External providers and queue implementations must honor cancellation;
Go cannot forcibly terminate a callback that ignores its context.

Development checkouts use a sibling framework replacement. Module and workflow
requirements pin a compatible reviewed core revision containing `observe`. Publish
that core commit before publishing this module. The sibling replacement does not
substitute for workflow compatibility and live-service checks.

For a local Collector listening with the supplied
`examples/otlp/collector.yaml`, run:

```sh
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 go run ./examples/otlp
```

## Outbox telemetry

Framework transactional recording and relay operations use the normal observer
and preserve producer trace correlation across relay attempts. Recording success
is provisional until the caller's SQL transaction commits. Message IDs and attempt
IDs are not metric labels.

Register a configured store with `instrumentation.ObserveOutbox("orders", store)`;
include `"orders"` in `Options.Operations`. This registers
`hypercube.outbox.messages` (pending, leased, blocked and sent) and
`hypercube.outbox.oldest_unsent_age` in seconds. Names are explicitly configured,
not taken from records. Collection has a two-second SQL budget and propagates
collection errors without reporting zero backlog. `Close` unregisters callbacks
without closing the store, database, or telemetry providers.
