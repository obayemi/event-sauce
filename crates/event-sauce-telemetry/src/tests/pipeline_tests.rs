use std::sync::{Arc, Mutex};

use opentelemetry::logs::AnyValue;
use opentelemetry::trace::TraceContextExt as _;
use opentelemetry::{Key, KeyValue, Value};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::logs::{InMemoryLogExporter, SdkLogRecord};
use opentelemetry_sdk::trace::{SpanData, SpanExporter};
use opentelemetry_sdk::Resource;
use tracing::subscriber::DefaultGuard;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;
use tracing_subscriber::layer::SubscriberExt;

use super::*;

#[derive(Debug, Clone, Default)]
struct Recorder {
    spans: Arc<Mutex<Vec<SpanData>>>,
    resource: Arc<Mutex<Option<Resource>>>,
}

impl SpanExporter for Recorder {
    fn export(
        &self,
        batch: Vec<SpanData>,
    ) -> impl std::future::Future<Output = OTelSdkResult> + Send {
        self.spans.lock().unwrap().extend(batch);
        std::future::ready(Ok(()))
    }

    fn set_resource(&mut self, resource: &Resource) {
        *self.resource.lock().unwrap() = Some(resource.clone());
    }
}

struct Pipeline {
    telemetry: Telemetry,
    spans: Recorder,
    logs: InMemoryLogExporter,
    guard: DefaultGuard,
}

impl Pipeline {
    fn install() -> Self {
        let spans = Recorder::default();
        let logs = InMemoryLogExporter::default();
        let telemetry = Telemetry::with_exporters(spans.clone(), logs.clone(), "1.2.3");
        let guard = tracing::subscriber::set_default(
            tracing_subscriber::registry().with(telemetry.layer()),
        );
        Self {
            telemetry,
            spans,
            logs,
            guard,
        }
    }

    fn spans(&self) -> Vec<SpanData> {
        self.telemetry.force_flush().unwrap();
        self.spans.spans.lock().unwrap().clone()
    }

    fn logs(&self) -> Vec<SdkLogRecord> {
        self.telemetry.force_flush().unwrap();
        self.logs
            .get_emitted_logs()
            .unwrap()
            .into_iter()
            .map(|log| log.record)
            .collect()
    }
}

#[test]
fn an_info_span_is_exported_with_the_service_version() {
    let pipeline = Pipeline::install();
    tracing::info_span!("event_store.append").in_scope(|| {});
    let spans = pipeline.spans();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].name, "event_store.append");
    let resource = pipeline.spans.resource.lock().unwrap().clone().unwrap();
    assert_eq!(
        resource.get(&Key::from("service.version")),
        Some(Value::from("1.2.3"))
    );
}

#[test]
fn a_debug_span_is_not_exported() {
    let pipeline = Pipeline::install();
    tracing::debug_span!("chatty").in_scope(|| {});
    assert!(pipeline.spans().is_empty());
}

#[test]
fn a_log_inside_a_span_is_exported_with_its_trace_and_span_ids() {
    let pipeline = Pipeline::install();
    let span = tracing::info_span!("job");
    let context = span.context();
    span.in_scope(|| tracing::info!(attempt = 2, "job started"));
    drop(span);
    let logs = pipeline.logs();
    assert_eq!(logs.len(), 1, "{logs:?}");
    let ids = logs[0].trace_context().unwrap();
    let span_context = context.span().span_context().clone();
    assert_eq!(ids.trace_id, span_context.trace_id());
    assert_eq!(ids.span_id, span_context.span_id());
    assert_eq!(logs[0].body(), Some(&AnyValue::from("job started")));
}

#[test]
fn a_debug_log_and_the_logs_of_the_exporter_s_own_http_client_are_not_exported() {
    let pipeline = Pipeline::install();
    tracing::debug!("chatty");
    tracing::warn!(target: "hyper", "connection closed");
    tracing::warn!(target: "hyper_util::client::legacy", "retrying");
    tracing::error!(target: "reqwest::blocking::client", "timed out");
    tracing::warn!(target: "h2::proto", "reset");
    tracing::warn!("kept");
    let logs = pipeline.logs();
    assert_eq!(logs.len(), 1, "{logs:?}");
    assert_eq!(logs[0].body(), Some(&AnyValue::from("kept")));
}

#[test]
fn neither_an_exported_span_nor_a_log_record_carries_the_raw_url() {
    let pipeline = Pipeline::install();
    tracing::info_span!(
        "HTTP request",
        http.route = "/reset/{token}",
        url.path = "/reset/s3cret",
        url.query = "token=s3cret",
    )
    .in_scope(|| tracing::info!(url.full = "https://host/reset/s3cret", "served"));
    let (spans, logs) = (pipeline.spans(), pipeline.logs());
    assert_eq!((spans.len(), logs.len()), (1, 1));
    assert!(
        !format!("{spans:?}{logs:?}").contains("s3cret"),
        "{spans:#?}{logs:#?}"
    );
    assert!(spans[0]
        .attributes
        .contains(&KeyValue::new("url.path", "/reset/{token}")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn shutdown_exports_what_is_still_buffered() {
    let Pipeline {
        telemetry,
        spans,
        guard,
        ..
    } = Pipeline::install();
    tracing::info_span!("buffered").in_scope(|| {});
    drop(guard);
    assert!(spans.spans.lock().unwrap().is_empty());
    telemetry.shutdown().await;
    let names: Vec<_> = spans
        .spans
        .lock()
        .unwrap()
        .iter()
        .map(|span| span.name.to_string())
        .collect();
    assert_eq!(names, ["buffered"]);
}
