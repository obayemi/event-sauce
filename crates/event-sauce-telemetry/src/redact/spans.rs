//! The span side of the redaction.

use std::time::Duration;

use opentelemetry::{Context, KeyValue};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{Span, SpanData, SpanProcessor};
use opentelemetry_sdk::Resource;

use super::{is_url_field, value_of, PATH, ROUTE};

fn drop_url_fields(attributes: &mut Vec<KeyValue>) {
    attributes.retain(|attribute| !is_url_field(attribute.key.as_str()));
}

/// Drops the [`URL_FIELDS`](super::URL_FIELDS) of a span's `attributes`,
/// and puts its `http.route` template back as its `url.path`.
pub(super) fn redact_span_attributes(attributes: &mut Vec<KeyValue>) {
    let route = value_of(attributes, ROUTE);
    drop_url_fields(attributes);
    if let Some(route) = route {
        attributes.push(KeyValue::new(PATH, route));
    }
}

/// A span processor that drops the [`URL_FIELDS`](super::URL_FIELDS) of
/// every span and of its events (the `tracing` events emitted inside it)
/// before `next` sees it, and puts the `http.route` template of a request
/// span back as its `url.path`.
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
