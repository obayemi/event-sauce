use std::sync::{Arc, Mutex};

use opentelemetry::logs::{AnyValue, LogRecord as _, Logger as _, LoggerProvider as _, Severity};
use opentelemetry::trace::{
    Span as _, SpanId, TraceFlags, TraceId, Tracer as _, TracerProvider as _,
};
use opentelemetry::{Key, KeyValue};
use opentelemetry_sdk::logs::{
    InMemoryLogExporter, SdkLogRecord, SdkLoggerProvider, SimpleLogProcessor,
};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SimpleSpanProcessor};
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::SubscriberExt;

use super::spans::redact_span_attributes;
use super::*;

fn kv(key: &'static str, value: &'static str) -> KeyValue {
    KeyValue::new(key, value)
}

fn keys(attributes: &[KeyValue]) -> Vec<&str> {
    attributes.iter().map(|a| a.key.as_str()).collect()
}

#[test]
fn the_query_is_dropped_and_the_path_becomes_the_route() {
    let mut attributes = vec![
        kv(ROUTE, "/calendar/{token}"),
        kv(PATH, "/calendar/s3cret"),
        kv(QUERY, "code=s3cret"),
        kv("other", "kept"),
    ];
    redact_span_attributes(&mut attributes);
    assert_eq!(keys(&attributes), [ROUTE, "other", PATH]);
    assert_eq!(attributes[2].value.as_str(), "/calendar/{token}");
}

#[test]
fn the_path_is_dropped_when_no_route_matched() {
    let mut attributes = vec![kv(PATH, "/nowhere/s3cret")];
    redact_span_attributes(&mut attributes);
    assert!(attributes.is_empty());
}

#[test]
fn every_raw_url_field_is_dropped() {
    let mut attributes: Vec<_> = URL_FIELDS
        .iter()
        .map(|field| kv(field, "https://host/s3cret?token=s3cret"))
        .collect();
    redact_span_attributes(&mut attributes);
    assert!(attributes.is_empty(), "{attributes:?}");
}

#[test]
fn an_exported_span_carries_the_route_and_no_secret() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_span_processor(RedactingProcessor::new(SimpleSpanProcessor::new(
            exporter.clone(),
        )))
        .build();
    provider
        .tracer("test")
        .span_builder("HTTP request")
        .with_attributes([
            kv(ROUTE, "/reset/{token}"),
            kv(PATH, "/reset/s3cret"),
            kv(QUERY, "token=s3cret"),
        ])
        .start(&provider.tracer("test"))
        .end();
    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    assert!(!format!("{spans:?}").contains("s3cret"), "{spans:?}");
    assert!(spans[0]
        .attributes
        .contains(&KeyValue::new(PATH, "/reset/{token}")));
}

#[test]
fn the_events_of_an_exported_span_carry_no_raw_url() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_span_processor(RedactingProcessor::new(SimpleSpanProcessor::new(
            exporter.clone(),
        )))
        .build();
    let tracer = provider.tracer("test");
    let mut span = tracer.start("HTTP request");
    span.add_event(
        "served",
        vec![kv(QUERY, "token=s3cret"), kv("status", "ok")],
    );
    span.end();
    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    assert!(!format!("{spans:?}").contains("s3cret"), "{spans:?}");
    assert_eq!(keys(&spans[0].events[0].attributes), ["status"]);
}

fn logs_through(emit: impl FnOnce(&SdkLoggerProvider)) -> Vec<SdkLogRecord> {
    let exporter = InMemoryLogExporter::default();
    let provider = SdkLoggerProvider::builder()
        .with_log_processor(RedactingLogProcessor::new(SimpleLogProcessor::new(
            exporter.clone(),
        )))
        .build();
    emit(&provider);
    provider.force_flush().unwrap();
    exporter
        .get_emitted_logs()
        .unwrap()
        .into_iter()
        .map(|log| log.record)
        .collect()
}

#[test]
fn an_exported_log_record_keeps_everything_but_the_raw_url() {
    let trace_id = TraceId::from_hex("4bf92f3577b34da6a3ce929d0e0e4736").unwrap();
    let span_id = SpanId::from_hex("00f067aa0ba902b7").unwrap();
    let at = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(7);
    let logs = logs_through(|provider| {
        let logger = provider.logger("test");
        let mut record = logger.create_log_record();
        record.set_event_name("request.done");
        record.set_target("app::http");
        record.set_timestamp(at);
        record.set_observed_timestamp(at);
        record.set_severity_text("INFO");
        record.set_severity_number(Severity::Info);
        record.set_body(AnyValue::from("served"));
        record.set_trace_context(trace_id, span_id, Some(TraceFlags::SAMPLED));
        record.add_attribute(PATH, "/reset/s3cret");
        record.add_attribute(QUERY, "token=s3cret");
        record.add_attribute("http.route", "/reset/{token}");
        record.add_attribute("status", 200);
        logger.emit(record);
    });
    assert_eq!(logs.len(), 1);
    let record = &logs[0];
    assert!(!format!("{record:?}").contains("s3cret"), "{record:?}");
    assert_eq!(record.event_name(), Some("request.done"));
    assert_eq!(record.target().map(AsRef::as_ref), Some("app::http"));
    assert_eq!(record.timestamp(), Some(at));
    assert_eq!(record.observed_timestamp(), Some(at));
    assert_eq!(record.severity_text(), Some("INFO"));
    assert_eq!(record.severity_number(), Some(Severity::Info));
    assert_eq!(record.body(), Some(&AnyValue::from("served")));
    let context = record.trace_context().unwrap();
    assert_eq!(
        (context.trace_id, context.span_id, context.trace_flags),
        (trace_id, span_id, Some(TraceFlags::SAMPLED))
    );
    let attributes: Vec<_> = record.attributes_iter().cloned().collect();
    assert_eq!(
        attributes,
        [
            (Key::from("http.route"), AnyValue::from("/reset/{token}")),
            (Key::from("status"), AnyValue::from(200)),
        ]
    );
}

#[test]
fn a_log_record_without_url_fields_passes_untouched() {
    let logs = logs_through(|provider| {
        let logger = provider.logger("test");
        let mut record = logger.create_log_record();
        record.set_body(AnyValue::from("plain"));
        record.add_attribute("kept", "yes");
        logger.emit(record);
    });
    let attributes: Vec<_> = logs[0].attributes_iter().cloned().collect();
    assert_eq!(attributes, [(Key::from("kept"), AnyValue::from("yes"))]);
    assert!(logs[0].trace_context().is_none());
}

#[test]
fn the_redacting_processors_pass_flushes_and_shutdowns_on() {
    let spans = RedactingProcessor::new(SimpleSpanProcessor::new(InMemorySpanExporter::default()));
    assert!(opentelemetry_sdk::trace::SpanProcessor::force_flush(&spans).is_ok());
    assert!(opentelemetry_sdk::trace::SpanProcessor::shutdown(&spans).is_ok());
    let logs = RedactingLogProcessor::new(SimpleLogProcessor::new(InMemoryLogExporter::default()));
    assert!(opentelemetry_sdk::logs::LogProcessor::event_enabled(
        &logs,
        Severity::Info,
        "app",
        None
    ));
    assert!(opentelemetry_sdk::logs::LogProcessor::force_flush(&logs).is_ok());
    assert!(opentelemetry_sdk::logs::LogProcessor::shutdown(&logs).is_ok());
}

#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Buffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Buffer {
    type Writer = Buffer;

    fn make_writer(&'a self) -> Buffer {
        self.clone()
    }
}

#[test]
fn the_console_log_leaves_the_raw_url_out() {
    let buffer = Buffer::default();
    let layer = tracing_subscriber::fmt::layer()
        .fmt_fields(ConsoleFields)
        .with_writer(buffer.clone())
        .with_ansi(false);
    let subscriber = tracing_subscriber::registry().with(layer);
    tracing::subscriber::with_default(subscriber, || {
        tracing::info_span!(
            "HTTP request",
            url.path = "/reset/s3cret",
            url.query = "token=s3cret",
            http.route = "/reset/{token}",
        )
        .in_scope(|| tracing::info!(url.full = "https://host/s3cret", status = 200, "served"));
    });
    let output = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
    assert!(
        output.contains("HTTP request{http.route=\"/reset/{token}\"}"),
        "{output}"
    );
    assert!(output.contains("served status=200"), "{output}");
    assert!(!output.contains("s3cret"), "{output}");
    assert!(!output.contains("url."), "{output}");
}

#[test]
fn the_raw_url_fields_of_common_instrumentation_are_dropped() {
    let mut attributes = vec![
        kv("uri", "/reset/s3cret?token=s3cret"),
        kv("url.original", "/reset/s3cret"),
        kv("url.fragment", "token=s3cret"),
    ];
    redact_span_attributes(&mut attributes);
    assert!(attributes.is_empty(), "{attributes:?}");
}

#[test]
fn the_console_log_leaves_a_request_uri_out() {
    let buffer = Buffer::default();
    let layer = tracing_subscriber::fmt::layer()
        .fmt_fields(ConsoleFields)
        .with_writer(buffer.clone())
        .with_ansi(false);
    let subscriber = tracing_subscriber::registry().with(layer);
    tracing::subscriber::with_default(subscriber, || {
        tracing::info_span!("request", uri = "/reset/s3cret?token=s3cret")
            .in_scope(|| tracing::info!("served"));
    });
    let output = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
    assert!(output.contains("served"), "{output}");
    assert!(!output.contains("s3cret"), "{output}");
}
