//! Test support: recording what an application traces, exports and logs.

mod spans;
mod telemetry;

pub use spans::{RecordedSpan, SpanLog};
pub use telemetry::{attribute, ConsoleLog, InMemoryTelemetry};
