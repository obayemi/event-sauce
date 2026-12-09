//! `install` sets up the whole process: console, export and propagation.
//!
//! Lives in its own test binary: it installs the global subscriber, which a
//! process can do once.

use std::collections::HashMap;

use event_sauce_telemetry::propagation::join;
use event_sauce_telemetry::{install, Telemetry};
use opentelemetry_sdk::logs::InMemoryLogExporter;
use opentelemetry_sdk::trace::InMemorySpanExporter;
use tracing_subscriber::EnvFilter;

const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT_ID: &str = "00f067aa0ba902b7";

#[test]
fn every_thread_exports_its_spans_and_logs_joined_to_the_carried_trace() {
    let spans = InMemorySpanExporter::default();
    let logs = InMemoryLogExporter::default();
    let telemetry = Telemetry::with_exporters(spans.clone(), logs.clone(), "9.9.9");
    install(EnvFilter::new("info"), Some(&telemetry)).expect("first install");
    assert!(install(EnvFilter::new("info"), None).is_err());

    std::thread::spawn(|| {
        let carrier = HashMap::from([(
            "traceparent".to_owned(),
            format!("00-{TRACE_ID}-{PARENT_ID}-01"),
        )]);
        let span = tracing::info_span!("job", url.query = "token=s3cret");
        join(&span, &carrier);
        span.in_scope(|| tracing::info!(url.path = "/s3cret", "job ran"));
    })
    .join()
    .expect("worker thread");
    telemetry.force_flush().expect("flush");

    let spans = spans.get_finished_spans().expect("spans");
    let logs = logs.get_emitted_logs().expect("logs");
    assert_eq!((spans.len(), logs.len()), (1, 1));
    assert_eq!(spans[0].span_context.trace_id().to_string(), TRACE_ID);
    assert_eq!(spans[0].parent_span_id.to_string(), PARENT_ID);
    let ids = logs[0].record.trace_context().expect("trace context");
    assert_eq!(ids.trace_id.to_string(), TRACE_ID);
    assert_eq!(ids.span_id, spans[0].span_context.span_id());
    assert!(!format!("{spans:?}{logs:?}").contains("s3cret"));
}
