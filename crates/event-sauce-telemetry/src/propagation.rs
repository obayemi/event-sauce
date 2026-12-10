//! Carrying a trace from one process to another.
//!
//! A request that hands work to another process, through a queue, a job
//! table or an HTTP call, [`inject`]s the context of its span into a string
//! map that travels with the work; the process that picks the work up
//! [`join`]s that map into the span it runs the work in, so both sides are
//! one trace. The map holds the W3C `traceparent` (and `tracestate`) entries
//! only, never a secret.
//!
//! Both use the global propagator, which [`install_propagator`] sets to the
//! W3C trace context one; `init` (feature `export`) does it for you.
//!
//! ```
//! use event_sauce_telemetry::propagation::{inject, install_propagator, join};
//!
//! install_propagator();
//! let carried = inject(&tracing::info_span!("enqueue"));
//! let run = tracing::info_span!("run");
//! join(&run, &carried);
//! ```

use std::collections::HashMap;

use opentelemetry::global;
use opentelemetry::propagation::Extractor;
use opentelemetry::trace::TraceContextExt as _;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

/// Sets the global propagator to the W3C trace context one, which reads and
/// writes `traceparent` and `tracestate`.
pub fn install_propagator() {
    global::set_text_map_propagator(TraceContextPropagator::new());
}

/// The context of `span`, as the string map a job or a request carries to
/// another process. Empty when no OpenTelemetry layer traces `span`.
#[must_use]
pub fn inject(span: &Span) -> HashMap<String, String> {
    let mut carrier = HashMap::new();
    let context = span.context();
    global::get_text_map_propagator(|propagator| propagator.inject_context(&context, &mut carrier));
    carrier
}

/// Makes `span` a child of the context `carrier` holds, so it joins the trace
/// of the process that injected it.
///
/// Call it before `span` is first entered: once it has started, its parent
/// is fixed. A carrier holding no valid context leaves `span` where it is,
/// and so does a subscriber without an OpenTelemetry layer.
pub fn join(span: &Span, carrier: &impl Extractor) {
    let context = global::get_text_map_propagator(|propagator| propagator.extract(carrier));
    if context.span().span_context().is_valid() {
        let _ = span.set_parent(context);
    }
}

#[cfg(test)]
#[path = "tests/propagation_tests.rs"]
mod tests;
