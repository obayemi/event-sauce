//! The telemetry pipeline: `tracing` spans and events turned into
//! OpenTelemetry spans and log records, redacted, batched and exported.

use opentelemetry::trace::TracerProvider as _;
use opentelemetry::KeyValue;
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::logs::{BatchLogProcessor, LogExporter, SdkLoggerProvider};
use opentelemetry_sdk::trace::{BatchSpanProcessor, SdkTracerProvider, SpanExporter};
use opentelemetry_sdk::Resource;
use tracing::Subscriber;
use tracing_subscriber::filter::{FilterExt as _, LevelFilter, Targets};
use tracing_subscriber::fmt::format::Format;
use tracing_subscriber::layer::Filter;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::{SubscriberInitExt as _, TryInitError};
use tracing_subscriber::{EnvFilter, Layer};

use crate::propagation::install_propagator;
use crate::redact::{ConsoleFields, RedactingLogProcessor, RedactingProcessor};

const TRACER_NAME: &str = "event-sauce";

/// The prefix of the targets of the OpenTelemetry crates, whose debug records
/// include the response bodies of the collector.
const SDK_TARGETS: &str = "opentelemetry";

/// The targets whose events never become exported log records: the HTTP
/// client of the exporter and the SDK itself, which would otherwise log
/// about every export they make, and export that too.
pub const EXPORTER_TARGETS: [&str; 8] = [
    "h2",
    "hyper",
    "hyper_util",
    "opentelemetry",
    "opentelemetry_http",
    "opentelemetry_otlp",
    "opentelemetry_sdk",
    "reqwest",
];

/// A running export of spans and log records.
///
/// Spans of INFO and above become OpenTelemetry spans, and events of INFO
/// and above become log records carrying the trace and span ids of the span
/// they were emitted in. Both are redacted ([`crate::redact`]), batched and
/// sent from background threads until [`Telemetry::shutdown`] flushes the
/// last ones. The `service.version` resource attribute is the version given;
/// the service name and the other resource attributes come from the
/// standard `OTEL_SERVICE_NAME` and `OTEL_RESOURCE_ATTRIBUTES` variables.
#[derive(Debug)]
pub struct Telemetry {
    tracer: SdkTracerProvider,
    logger: SdkLoggerProvider,
}

impl Telemetry {
    /// A pipeline exporting spans to `spans` and log records to `logs`,
    /// tagged with `version` as the `service.version`.
    #[must_use]
    pub fn with_exporters(
        spans: impl SpanExporter + 'static,
        logs: impl LogExporter + 'static,
        version: &str,
    ) -> Self {
        let resource = Resource::builder()
            .with_attribute(KeyValue::new("service.version", version.to_owned()))
            .build();
        let tracer = SdkTracerProvider::builder()
            .with_resource(resource.clone())
            .with_span_processor(RedactingProcessor::new(
                BatchSpanProcessor::builder(spans).build(),
            ))
            .build();
        let logger = SdkLoggerProvider::builder()
            .with_resource(resource)
            .with_log_processor(RedactingLogProcessor::new(
                BatchLogProcessor::builder(logs).build(),
            ))
            .build();
        Self { tracer, logger }
    }

    /// The `tracing` layer that feeds the pipeline: the spans of INFO and
    /// above, and the events of INFO and above outside the
    /// [`EXPORTER_TARGETS`].
    #[must_use]
    pub fn layer<S>(&self) -> impl Layer<S>
    where
        S: Subscriber + for<'span> LookupSpan<'span>,
    {
        let logs = Targets::new()
            .with_default(LevelFilter::INFO)
            .with_targets(EXPORTER_TARGETS.map(|target| (target, LevelFilter::OFF)));
        tracing_opentelemetry::layer()
            .with_tracer(self.tracer.tracer(TRACER_NAME))
            .with_filter(LevelFilter::INFO)
            .and_then(OpenTelemetryTracingBridge::new(&self.logger).with_filter(logs))
    }

    /// Exports every span and log record buffered so far, blocking until the
    /// exporters answer.
    ///
    /// # Errors
    ///
    /// The span or the log export failed or timed out.
    pub fn force_flush(&self) -> OTelSdkResult {
        self.tracer.force_flush().and(self.logger.force_flush())
    }

    /// Exports what is still buffered and stops the export. The flush blocks
    /// until the collector answers or times out, so it runs off the async
    /// workers; a failure is logged, never returned, since there is nothing
    /// left to do about it at shutdown.
    pub async fn shutdown(self) {
        let outcome =
            tokio::task::spawn_blocking(move || self.tracer.shutdown().and(self.logger.shutdown()))
                .await;
        match outcome {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(%error, "telemetry export did not shut down cleanly"),
            Err(error) => tracing::warn!(%error, "telemetry export shutdown did not complete"),
        }
    }
}

/// The console log layer: `tracing`'s human-readable format, with the
/// [`URL_FIELDS`](crate::redact::URL_FIELDS) left out, filtered by `filter`.
///
/// The records of the OpenTelemetry crates stop at INFO whatever `filter`
/// lets through: their debug records carry the collector's response
/// bodies, which may echo the credentials of the export back.
pub fn console_layer<S>(filter: EnvFilter) -> impl Layer<S>
where
    S: Subscriber + for<'span> LookupSpan<'span>,
{
    console_format().with_filter(console_filter(filter))
}

pub(crate) fn console_filter<S>(filter: EnvFilter) -> impl Filter<S>
where
    S: Subscriber + for<'span> LookupSpan<'span>,
{
    filter.and(
        Targets::new()
            .with_default(LevelFilter::TRACE)
            .with_target(SDK_TARGETS, LevelFilter::INFO),
    )
}

pub(crate) fn console_format<S>() -> tracing_subscriber::fmt::Layer<S, ConsoleFields, Format>
where
    S: Subscriber + for<'span> LookupSpan<'span>,
{
    tracing_subscriber::fmt::layer::<S>().fmt_fields(ConsoleFields)
}

/// Installs the global subscriber: the [`console_layer`] filtered by
/// `console`, plus the layer of `telemetry` when there is one, and the W3C
/// trace context propagator, so a `traceparent` received joins its trace.
///
/// # Errors
///
/// A global subscriber is already installed.
pub fn install(console: EnvFilter, telemetry: Option<&Telemetry>) -> Result<(), TryInitError> {
    install_propagator();
    tracing_subscriber::registry()
        .with(console_layer(console))
        .with(telemetry.map(Telemetry::layer))
        .try_init()
}

#[cfg(test)]
#[path = "tests/pipeline_tests.rs"]
mod tests;
