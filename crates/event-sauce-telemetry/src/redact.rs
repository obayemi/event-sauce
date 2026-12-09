//! Keeps the raw URL of a request out of exported spans, exported log
//! records and console logs.
//!
//! The path and the query of a request hold reset, invite and calendar
//! tokens, OAuth codes and search text. Whatever instrumentation recorded
//! them, every field of [`URL_FIELDS`] is dropped; a span that also carries
//! its `http.route` template gets it back as its `url.path`.

use std::fmt::{self, Debug};
use std::time::Duration;

use opentelemetry::logs::{LogRecord as _, Logger as _, LoggerProvider as _};
use opentelemetry::{Context, KeyValue, Value};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::logs::{LogProcessor, SdkLogRecord, SdkLogger, SdkLoggerProvider};
use opentelemetry_sdk::trace::{Span, SpanData, SpanProcessor};
use opentelemetry_sdk::Resource;
use tracing::field::{Field, Visit};
use tracing_subscriber::field::RecordFields;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::FormatFields;

const PATH: &str = "url.path";
const QUERY: &str = "url.query";
const ROUTE: &str = "http.route";

/// The fields that hold a raw URL, or a part of one that may carry a secret:
/// neither the export nor the console log carries them.
pub const URL_FIELDS: [&str; 8] = [
    PATH,
    QUERY,
    "url.full",
    "url.original",
    "url.fragment",
    "http.target",
    "http.url",
    "uri",
];

fn is_url_field(key: &str) -> bool {
    URL_FIELDS.contains(&key)
}

fn drop_url_fields(attributes: &mut Vec<KeyValue>) {
    attributes.retain(|attribute| !is_url_field(attribute.key.as_str()));
}

/// The value of the attribute `key` among `attributes`.
pub(crate) fn value_of(attributes: &[KeyValue], key: &str) -> Option<Value> {
    attributes
        .iter()
        .find(|attribute| attribute.key.as_str() == key)
        .map(|attribute| attribute.value.clone())
}

fn redact_span_attributes(attributes: &mut Vec<KeyValue>) {
    let route = value_of(attributes, ROUTE);
    drop_url_fields(attributes);
    if let Some(route) = route {
        attributes.push(KeyValue::new(PATH, route));
    }
}

/// A span processor that drops the [`URL_FIELDS`] of every span and of its
/// events (the `tracing` events emitted inside it) before `next` sees it,
/// and puts the `http.route` template of a request span back as its
/// `url.path`.
#[derive(Debug)]
pub struct RedactingProcessor<P> {
    next: P,
}

impl<P> RedactingProcessor<P> {
    /// Redacts the spans `next` receives.
    #[must_use]
    pub const fn new(next: P) -> Self {
        Self { next }
    }
}

impl<P: SpanProcessor> SpanProcessor for RedactingProcessor<P> {
    fn on_start(&self, span: &mut Span, cx: &Context) {
        self.next.on_start(span, cx);
    }

    fn on_end(&self, mut span: SpanData) {
        redact_span_attributes(&mut span.attributes);
        for event in &mut span.events.events {
            drop_url_fields(&mut event.attributes);
        }
        self.next.on_end(span);
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.next.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.next.shutdown_with_timeout(timeout)
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.next.set_resource(resource);
    }
}

/// A log processor that drops the [`URL_FIELDS`] attributes of every log
/// record before `next` sees it.
#[derive(Debug)]
pub struct RedactingLogProcessor<P> {
    next: P,
    blank: SdkLogger,
}

impl<P> RedactingLogProcessor<P> {
    /// Redacts the log records `next` receives.
    #[must_use]
    pub fn new(next: P) -> Self {
        Self {
            next,
            blank: SdkLoggerProvider::builder().build().logger("redaction"),
        }
    }

    fn redacted(&self, record: &SdkLogRecord) -> SdkLogRecord {
        let mut redacted = self.blank.create_log_record();
        if let Some(name) = record.event_name() {
            redacted.set_event_name(name);
        }
        if let Some(target) = record.target() {
            redacted.set_target(target.clone());
        }
        if let Some(timestamp) = record.timestamp() {
            redacted.set_timestamp(timestamp);
        }
        if let Some(observed) = record.observed_timestamp() {
            redacted.set_observed_timestamp(observed);
        }
        if let Some(context) = record.trace_context() {
            redacted.set_trace_context(context.trace_id, context.span_id, context.trace_flags);
        }
        if let Some(text) = record.severity_text() {
            redacted.set_severity_text(text);
        }
        if let Some(number) = record.severity_number() {
            redacted.set_severity_number(number);
        }
        if let Some(body) = record.body() {
            redacted.set_body(body.clone());
        }
        redacted.add_attributes(
            record
                .attributes_iter()
                .filter(|(key, _)| !is_url_field(key.as_str()))
                .cloned(),
        );
        redacted
    }
}

impl<P: LogProcessor> LogProcessor for RedactingLogProcessor<P> {
    fn emit(&self, record: &mut SdkLogRecord, scope: &opentelemetry::InstrumentationScope) {
        if record
            .attributes_iter()
            .any(|(key, _)| is_url_field(key.as_str()))
        {
            *record = self.redacted(record);
        }
        self.next.emit(record, scope);
    }

    fn event_enabled(
        &self,
        level: opentelemetry::logs::Severity,
        target: &str,
        name: Option<&str>,
    ) -> bool {
        self.next.event_enabled(level, target, name)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.next.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.next.shutdown_with_timeout(timeout)
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.next.set_resource(resource);
    }
}

/// A console field formatter, `name=value` pairs like the default one, that
/// leaves the [`URL_FIELDS`] out of the log lines.
#[derive(Debug, Clone, Copy, Default)]
pub struct ConsoleFields;

struct FieldWriter<'writer> {
    writer: Writer<'writer>,
    result: fmt::Result,
    first: bool,
}

impl FieldWriter<'_> {
    fn separate(&mut self) {
        if !self.first {
            self.result = self.result.and_then(|()| self.writer.write_char(' '));
        }
        self.first = false;
    }
}

impl Visit for FieldWriter<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if is_url_field(field.name()) {
            return;
        }
        self.separate();
        let result = if field.name() == "message" {
            write!(self.writer, "{value:?}")
        } else {
            write!(self.writer, "{}={value:?}", field.name())
        };
        self.result = self.result.and(result);
    }
}

impl<'writer> FormatFields<'writer> for ConsoleFields {
    fn format_fields<R: RecordFields>(&self, writer: Writer<'writer>, fields: R) -> fmt::Result {
        let mut visitor = FieldWriter {
            writer,
            result: Ok(()),
            first: true,
        };
        fields.record(&mut visitor);
        visitor.result
    }
}

#[cfg(test)]
#[path = "tests/redact_tests.rs"]
mod tests;
