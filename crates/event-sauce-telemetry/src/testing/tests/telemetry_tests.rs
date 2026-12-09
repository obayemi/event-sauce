use opentelemetry::Value;

use super::*;

const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

#[test]
fn a_span_is_captured_redacted_with_its_attributes() {
    let telemetry = InMemoryTelemetry::install();
    tracing::info_span!(
        "HTTP request",
        http.route = "/r/{token}",
        url.path = "/r/s3cret"
    )
    .in_scope(|| {});
    let requests = telemetry.named("HTTP request");
    assert_eq!(requests.len(), 1);
    assert_eq!(
        attribute(&requests[0], "url.path"),
        Some(Value::from("/r/{token}"))
    );
    assert_eq!(attribute(&requests[0], "missing"), None);
    assert!(telemetry.named("other").is_empty());
}

#[test]
fn a_log_is_captured_with_the_ids_of_its_span() {
    let telemetry = InMemoryTelemetry::install();
    tracing::info_span!("job").in_scope(|| tracing::info!("ran"));
    let job = telemetry.named("job").remove(0);
    let logs = telemetry.logs();
    assert_eq!(logs.len(), 1);
    let ids = logs[0].trace_context().unwrap();
    assert_eq!(ids.trace_id, job.span_context.trace_id());
    assert_eq!(ids.span_id, job.span_context.span_id());
}

#[test]
fn a_captured_span_joins_a_carried_trace() {
    let telemetry = InMemoryTelemetry::install();
    let carrier = std::collections::HashMap::from([(
        "traceparent".to_owned(),
        format!("00-{TRACE_ID}-00f067aa0ba902b7-01"),
    )]);
    let span = tracing::info_span!("job");
    crate::propagation::join(&span, &carrier);
    drop(span);
    assert_eq!(
        telemetry.named("job")[0]
            .span_context
            .trace_id()
            .to_string(),
        TRACE_ID
    );
}

#[test]
fn the_console_log_is_captured_without_the_raw_url() {
    let console = ConsoleLog::install();
    tracing::info_span!(
        "HTTP request",
        http.route = "/r/{token}",
        url.query = "t=s3cret"
    )
    .in_scope(|| tracing::info!("served"));
    let output = console.output();
    assert!(
        output.contains("HTTP request{http.route=\"/r/{token}\"}"),
        "{output}"
    );
    assert!(output.contains("served"), "{output}");
    assert!(!output.contains("s3cret"), "{output}");
}

#[test]
fn the_console_never_shows_the_exporter_s_debug_records() {
    let console = ConsoleLog::install();
    tracing::debug!(
        target: "opentelemetry-otlp",
        response_body = "token=s3cret",
        "HttpClient.StatusError"
    );
    tracing::warn!(target: "opentelemetry-otlp", "export failed");
    tracing::debug!(target: "app", "kept");
    let output = console.output();
    assert!(!output.contains("s3cret"), "{output}");
    assert!(output.contains("export failed"), "{output}");
    assert!(output.contains("kept"), "{output}");
}
