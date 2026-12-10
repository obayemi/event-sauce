//! # event-sauce-telemetry
//!
//! Telemetry for event-sauce applications: the spans and events of
//! `tracing` exported as OpenTelemetry traces and log records, with the
//! secrets of a request kept out.
//!
//! - With the `export` feature, [`init`] installs the global subscriber:
//!   console logs filtered by the caller, plus, when
//!   `OTEL_EXPORTER_OTLP_ENDPOINT` is set, an OTLP export of traces and logs
//!   over HTTP protobuf, and the W3C trace context propagator. It returns a
//!   [`Telemetry`] to [`Telemetry::shutdown`] before the process exits.
//! - The pieces of [`init`] are public for a process that assembles its own
//!   subscriber: [`Telemetry`] (its [`Telemetry::layer`], over any exporter
//!   with [`Telemetry::with_exporters`]), [`console_layer`] and [`install`].
//!   A subscriber built without [`install`] calls
//!   [`propagation::install_propagator`] to carry traces.
//! - [`redact`] keeps the raw URL of a request, where tokens and codes
//!   live, out of exported spans and log records
//!   ([`redact::RedactingProcessor`], [`redact::RedactingLogProcessor`]) and
//!   out of console logs ([`redact::ConsoleFields`]).
//! - [`propagation`] carries a trace from one process to another in a
//!   string map, so a worker joins the trace of the request that queued its
//!   job.
//! - With the `testing` feature, [`testing::SpanLog`] records the `tracing`
//!   spans a test opens, [`testing::InMemoryTelemetry`] runs the export
//!   pipeline into memory and [`testing::ConsoleLog`] captures the console
//!   log, so a test can assert what an application traces and logs.
//!
//! The store and projection spans come from `event-sauce-core`'s `Traced`
//! and the Postgres projection runner, the request spans from
//! `event-sauce-axum`'s `CorrelationLayer`: they need `tracing` only, and
//! this crate exports them.

#![deny(missing_docs)]
#![deny(clippy::all)]
#![warn(clippy::pedantic)]

#[cfg(feature = "export")]
mod otlp;
mod pipeline;
pub mod propagation;
pub mod redact;

#[cfg(feature = "testing")]
pub mod testing;

#[cfg(feature = "export")]
pub use otlp::{enabled, init, service_version, InitError, ENDPOINT_VAR, VERSION_VAR};
pub use pipeline::{console_layer, install, Telemetry, EXPORTER_TARGETS};
