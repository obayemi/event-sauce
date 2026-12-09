//! # event-sauce-telemetry
//!
//! Telemetry for event-sauce applications.
//!
//! - With the `testing` feature, [`testing::SpanLog`] records the `tracing`
//!   spans a test opens, so a test can assert their names, fields and
//!   parents.

#![deny(missing_docs)]
#![deny(clippy::all)]
#![warn(clippy::pedantic)]

#[cfg(feature = "testing")]
pub mod testing;
