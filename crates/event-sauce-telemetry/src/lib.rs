//! # event-sauce-telemetry
//!
//! Telemetry for event-sauce applications.
//!
//! - [`redact`] keeps the raw URL of a request, where tokens and codes
//!   live, out of exported spans and log records
//!   ([`redact::RedactingProcessor`], [`redact::RedactingLogProcessor`]) and
//!   out of console logs ([`redact::ConsoleFields`]).
//! - [`propagation`] carries a trace from one process to another in a
//!   string map, so a worker joins the trace of the request that queued its
//!   job.
//! - With the `testing` feature, [`testing::SpanLog`] records the `tracing`
//!   spans a test opens, so a test can assert their names, fields and
//!   parents.

#![deny(missing_docs)]
#![deny(clippy::all)]
#![warn(clippy::pedantic)]

pub mod propagation;
pub mod redact;

#[cfg(feature = "testing")]
pub mod testing;
