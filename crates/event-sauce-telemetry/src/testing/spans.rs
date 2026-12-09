//! Recording the `tracing` spans a test opens.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::{Arc, Mutex, MutexGuard};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Record};
use tracing::subscriber::DefaultGuard;
use tracing::{Id, Subscriber};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::{Layer, Registry};

/// One span a [`SpanLog`] saw open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedSpan {
    /// The span's name.
    pub name: &'static str,
    /// The name of the span it opened under, if any.
    pub parent: Option<&'static str>,
    /// Its fields rendered as text, those recorded after it opened included.
    pub fields: BTreeMap<String, String>,
}

type Entry = Arc<Mutex<RecordedSpan>>;

/// A `tracing` layer that records every span opened while it is installed.
///
/// ```
/// use event_sauce_telemetry::testing::SpanLog;
///
/// let log = SpanLog::default();
/// let _guard = log.install();
/// let _span = tracing::info_span!("event_store.append", events = 2);
/// assert_eq!(log.named("event_store.append")[0].fields["events"], "2");
/// ```
#[derive(Debug, Clone, Default)]
pub struct SpanLog(Arc<Mutex<Vec<Entry>>>);

impl SpanLog {
    /// Records the spans of the current thread until the guard drops.
    #[must_use]
    pub fn install(&self) -> DefaultGuard {
        tracing::subscriber::set_default(Registry::default().with(self.clone()))
    }

    /// Forgets every span recorded so far and returns them.
    #[must_use]
    pub fn take(&self) -> Vec<RecordedSpan> {
        std::mem::take(&mut *self.entries())
            .iter()
            .map(snapshot)
            .collect()
    }

    /// Every span recorded so far, in the order it opened.
    #[must_use]
    pub fn spans(&self) -> Vec<RecordedSpan> {
        self.entries().iter().map(snapshot).collect()
    }

    /// The recorded spans named `name`.
    #[must_use]
    pub fn named(&self, name: &str) -> Vec<RecordedSpan> {
        self.spans()
            .into_iter()
            .filter(|span| span.name == name)
            .collect()
    }

    fn entries(&self) -> MutexGuard<'_, Vec<Entry>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

fn snapshot(entry: &Entry) -> RecordedSpan {
    lock(entry).clone()
}

fn lock(entry: &Entry) -> MutexGuard<'_, RecordedSpan> {
    entry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

struct Fields<'a>(&'a mut BTreeMap<String, String>);

impl Visit for Fields<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }
}

impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for SpanLog {
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let mut fields = BTreeMap::new();
        attrs.record(&mut Fields(&mut fields));
        let Some(span) = ctx.span(id) else { return };
        let entry = Arc::new(Mutex::new(RecordedSpan {
            name: attrs.metadata().name(),
            parent: span.parent().map(|parent| parent.name()),
            fields,
        }));
        span.extensions_mut().insert(Arc::clone(&entry));
        self.entries().push(entry);
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(id) {
            if let Some(entry) = span.extensions().get::<Entry>() {
                values.record(&mut Fields(&mut lock(entry).fields));
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/spans_tests.rs"]
mod tests;
