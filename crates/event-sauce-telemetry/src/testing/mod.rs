//! Test support: recording what an application traces, exports and logs.

use std::sync::{Mutex, MutexGuard, PoisonError};

mod spans;
mod telemetry;

pub use spans::{RecordedSpan, SpanLog};
pub use telemetry::{attribute, ConsoleLog, InMemoryTelemetry};

/// Locks `mutex`, even one a panicking test left poisoned.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
