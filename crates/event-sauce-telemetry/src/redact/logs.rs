//! The log record side of the redaction.

use std::time::Duration;

use opentelemetry::logs::{LogRecord as _, Logger as _, LoggerProvider as _};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::logs::{LogProcessor, SdkLogRecord, SdkLogger, SdkLoggerProvider};
use opentelemetry_sdk::Resource;

use super::is_url_field;

/// A log processor that drops the [`URL_FIELDS`](super::URL_FIELDS)
/// attributes of every log record before `next` sees it.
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
