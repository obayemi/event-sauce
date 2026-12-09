//! An in-memory telemetry pipeline and console, for tests that check what an
//! application exports and logs.

use std::sync::{Arc, Mutex};

use opentelemetry::{KeyValue, Value};
use opentelemetry_sdk::logs::{InMemoryLogExporter, SdkLogRecord};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SpanData};
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::SubscriberExt as _;

use crate::propagation::install_propagator;
use crate::Telemetry;

/// Exports every span and log record of the current thread to memory, through
/// the same redacting pipeline as [`Telemetry`], until dropped.
///
/// ```
/// use event_sauce_telemetry::testing::InMemoryTelemetry;
///
/// let telemetry = InMemoryTelemetry::install();
/// tracing::info_span!("job").in_scope(|| tracing::info!("ran"));
/// assert_eq!(telemetry.named("job").len(), 1);
/// assert_eq!(telemetry.logs().len(), 1);
/// ```
#[derive(Debug)]
pub struct InMemoryTelemetry {
    telemetry: Telemetry,
    spans: InMemorySpanExporter,
    logs: InMemoryLogExporter,
    _guard: DefaultGuard,
}

impl InMemoryTelemetry {
    /// Installs the pipeline on the current thread, with the W3C trace
    /// context propagator.
    #[must_use]
    pub fn install() -> Self {
        install_propagator();
        let spans = InMemorySpanExporter::default();
        let logs = InMemoryLogExporter::default();
        let telemetry = Telemetry::with_exporters(spans.clone(), logs.clone(), "test");
        let guard = tracing::subscriber::set_default(
            tracing_subscriber::registry().with(telemetry.layer()),
        );
        Self {
            telemetry,
            spans,
            logs,
            _guard: guard,
        }
    }

    /// Every span exported so far, in the order it ended.
    ///
    /// # Panics
    ///
    /// The in-memory export failed, which it never does.
    #[must_use]
    pub fn spans(&self) -> Vec<SpanData> {
        self.flush();
        self.spans.get_finished_spans().expect("in-memory spans")
    }

    /// The exported spans named `name`.
    #[must_use]
    pub fn named(&self, name: &str) -> Vec<SpanData> {
        self.spans()
            .into_iter()
            .filter(|span| span.name == name)
            .collect()
    }

    /// Every log record exported so far, in the order it was emitted.
    ///
    /// # Panics
    ///
    /// The in-memory export failed, which it never does.
    #[must_use]
    pub fn logs(&self) -> Vec<SdkLogRecord> {
        self.flush();
        self.logs
            .get_emitted_logs()
            .expect("in-memory logs")
            .into_iter()
            .map(|log| log.record)
            .collect()
    }

    fn flush(&self) {
        self.telemetry
            .force_flush()
            .expect("the in-memory export flushes");
    }
}

/// The value of the attribute `key` of `span`.
#[must_use]
pub fn attribute(span: &SpanData, key: &str) -> Option<Value> {
    span.attributes
        .iter()
        .find(|KeyValue { key: k, .. }| k.as_str() == key)
        .map(|attribute| attribute.value.clone())
}

#[derive(Debug, Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Buffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(bytes);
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

/// Captures the console log of the current thread, formatted the way
/// [`console_layer`](crate::console_layer) formats it, until dropped.
#[derive(Debug)]
pub struct ConsoleLog {
    buffer: Buffer,
    _guard: DefaultGuard,
}

impl ConsoleLog {
    /// Installs the console format, every level included, without colours.
    #[must_use]
    pub fn install() -> Self {
        let buffer = Buffer::default();
        let layer = crate::pipeline::console_format()
            .with_writer(buffer.clone())
            .with_ansi(false);
        let guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(layer));
        Self {
            buffer,
            _guard: guard,
        }
    }

    /// Everything logged so far.
    #[must_use]
    pub fn output(&self) -> String {
        let bytes = self
            .buffer
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        String::from_utf8_lossy(&bytes).into_owned()
    }
}

#[cfg(test)]
#[path = "tests/telemetry_tests.rs"]
mod tests;
