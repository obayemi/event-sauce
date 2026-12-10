# Telemetry

event-sauce traces what a request does with `tracing` spans, and
`event-sauce-telemetry` exports them, with the logs emitted inside them, to
an OpenTelemetry collector over OTLP. The spans need nothing but `tracing`:
an application that never exports still sees them in its console.

## What is traced

| span | opened by | fields |
|---|---|---|
| `HTTP request` | `event-sauce-axum`'s `CorrelationLayer` (feature `tracing`) | `otel.name` (`GET /orders/{id}`), `http.request.method`, `http.route`, `http.response.status_code`, `request_id` |
| `event_store.append` | `Traced<S>` (`event-sauce-core`) | `aggregate` (type), `events` (count) |
| `event_store.append_batch` | `Traced<S>` | `streams` (count) |
| `event_store.load_stream` | `Traced<S>` | `aggregate` |
| `event_store.get_version`, `event_store.stream_exists` | `Traced<S>` | `aggregate` |
| `event_store.resolve_claim` | `Traced<S>` | `claim` (the claim type, never its key) |
| `uow.commit` | `Traced<T>` as a `TransactionalStore` (feature `unit-of-work`) | `streams`, `events`, `states` (counts) |
| `projection` | the Postgres projection runner, per non-empty batch | `projection` (name), `events` (batch size), exported as `projection.<NAME>` |

Spans carry ids of requests, names, kinds and counts only: never an
aggregate id, a claimed value, a payload, a raw URL or a header. A request
span is named by its route template, never by its path; it is marked as
failed on a `5xx` or an error of the inner service, never on a `4xx` or a
redirect.

The global log reads a projection or policy worker polls with
(`stream_all`, `fetch_batch`, `max_position`), the snapshot calls and an
empty projection poll open no span, so an idle worker does not flood a
trace.

Wrap the store once, where the application builds it:

```rust,ignore
use std::sync::Arc;
use event_sauce::prelude::Traced;

let store = Arc::new(Traced::new(backend.event_store()));
let repo = store.repository::<Order>();
```

`Traced` delegates everything else, the checkpoint, key and snapshot
configuration included. As a `TransactionalStore` its event and state store
halves are the wrapped, untraced ones: a unit of work's commit is the
`uow.commit` span.

## Exporting

With the `export` feature (`telemetry` on the facade), `init` installs the
global subscriber:

```rust,ignore
use tracing_subscriber::EnvFilter;

let telemetry = event_sauce::telemetry::init(
    EnvFilter::new(&log_level),
    env!("CARGO_PKG_VERSION"),
)?;
// serve ...
if let Some(telemetry) = telemetry {
    telemetry.shutdown().await;
}
```

- The console log is always on, filtered by the `EnvFilter` the caller
  gives. The OpenTelemetry crates stop at INFO there whatever the filter:
  their debug records carry the collector's response bodies, which may
  echo the export's credentials back.
- The export is on exactly when `OTEL_EXPORTER_OTLP_ENDPOINT` is set and not
  blank. Traces go to `<endpoint>/v1/traces` and logs to
  `<endpoint>/v1/logs`, over HTTP protobuf, the only protocol compiled in.
  Everything else comes from the standard variables the SDK reads:
  `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_SERVICE_NAME`,
  `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_TRACES_SAMPLER[_ARG]` and the timeouts.
- `service.version` is `OTEL_SERVICE_VERSION` when set, the version the
  caller passes otherwise.
- Spans of INFO and above are exported; events of INFO and above become log
  records carrying the trace and span ids of the span they were emitted
  in. The exporter's own HTTP client and the SDK (`EXPORTER_TARGETS`) never
  become log records, so an export never logs about itself.
- A set but unbuildable configuration, a malformed endpoint for instance,
  makes `init` fail: treat it as fatal at startup.
- `init` registers the W3C trace context propagator, so an incoming
  `traceparent` joins its trace.
- `Telemetry::shutdown` flushes both exports off the async workers; call it
  before the process exits, or the last batch is lost.

A process that assembles its own subscriber takes the pieces instead:
`Telemetry::from_env` (or `Telemetry::with_exporters` over any exporter),
`Telemetry::layer`, `console_layer` and `install`. `install` registers the
W3C propagator; a subscriber built without it calls
`propagation::install_propagator`, or `inject` returns an empty map and
`join` does nothing.

## Joining a trace across processes

A request that hands work to another process carries its trace with the
work: `propagation::inject` turns the context of a span into a string map
(`traceparent`, `tracestate`), stored with the job, and the process that
picks the job up `propagation::join`s it into the span it runs the job in,
before entering it. Both ends are then one trace.

```rust,ignore
use event_sauce::telemetry::propagation::{inject, join};

// Server, while serving the request that queues the job:
let trace_context = inject(&tracing::Span::current());
queue.push(Job { trace_context, .. });

// Worker:
let span = tracing::info_span!("job.run", job = %job.id);
join(&span, &job.trace_context);
run(job).instrument(span).await;
```

With the `otel` feature of `event-sauce-axum` (the facade's `telemetry` with
`axum`), the `HTTP request` span joins an incoming `traceparent` the same
way.

## Keeping secrets out

The path and the query of a request hold reset, invite and calendar tokens,
OAuth codes and search text. Whatever instrumentation recorded them, the
fields of `redact::URL_FIELDS` (`url.path`, `url.query`, `url.full`,
`url.original`, `url.fragment`, `http.target`, `http.url`, and the `uri`
of tower-http's `TraceLayer`) never leave the process:

- `RedactingProcessor` drops them from every exported span and from the
  events inside it, and puts the `http.route` template back as `url.path`;
- `RedactingLogProcessor` drops them from every exported log record;
- `ConsoleFields`, the field formatter of `console_layer`, leaves them out
  of the console.

The pipeline `init` installs uses all three. Never record a token, a
cookie, a header, a credential-bearing URL, a payload or a prompt on a span
or an event: redaction covers the URL fields only.

## Testing

The `testing` feature of `event-sauce-telemetry` gives a test:

- `SpanLog`, which records the spans opened on the current thread with
  their parent and fields, without OpenTelemetry;
- `InMemoryTelemetry`, the export pipeline into memory, redaction included,
  with `spans()`, `named(..)`, `logs()` and the `attribute` helper;
- `ConsoleLog`, the console log captured as `console_layer` formats it.

```rust,ignore
use event_sauce_telemetry::testing::SpanLog;

let log = SpanLog::default();
let _guard = log.install();
repo.save(&mut order).await?;
assert_eq!(log.named("event_store.append")[0].fields["aggregate"], "Order");
```
