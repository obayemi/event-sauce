//! The OTLP export, configured from the standard `OTEL_*` variables.
//!
//! Export is on exactly when [`ENDPOINT_VAR`] is set and not blank. The
//! headers (`OTEL_EXPORTER_OTLP_HEADERS`), the timeouts, the service name
//! (`OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`) and the sampler
//! (`OTEL_TRACES_SAMPLER[_ARG]`) are read by the exporter and the SDK. The
//! protocol is always OTLP over HTTP protobuf, the only one compiled in:
//! traces go to `<endpoint>/v1/traces` and logs to `<endpoint>/v1/logs`.
//! The service version is [`VERSION_VAR`] when set, the caller's otherwise.
//!
//! A set but unbuildable configuration, such as a malformed endpoint, makes
//! [`init`] fail: treat it as fatal at startup.

use opentelemetry_otlp::{ExporterBuildError, LogExporter, SpanExporter};
use tracing_subscriber::util::TryInitError;
use tracing_subscriber::EnvFilter;

use crate::{install, Telemetry};

/// The variable whose presence turns the export on.
pub const ENDPOINT_VAR: &str = "OTEL_EXPORTER_OTLP_ENDPOINT";

/// The variable that overrides the version the caller reports.
pub const VERSION_VAR: &str = "OTEL_SERVICE_VERSION";

/// Whether an `endpoint` value switches the export on: any non-blank one.
#[must_use]
pub fn enabled(endpoint: Option<&str>) -> bool {
    endpoint.is_some_and(|endpoint| !endpoint.trim().is_empty())
}

/// The version to report: the `configured` one when it is set and not
/// blank, `fallback` otherwise.
#[must_use]
pub fn service_version<'a>(configured: Option<&'a str>, fallback: &'a str) -> &'a str {
    configured
        .map(str::trim)
        .filter(|version| !version.is_empty())
        .unwrap_or(fallback)
}

impl Telemetry {
    /// Starts the OTLP export when [`ENDPOINT_VAR`] is set, reporting
    /// `version` (or [`VERSION_VAR`]) as the `service.version`.
    ///
    /// # Errors
    ///
    /// An exporter cannot be built from the `OTEL_*` variables.
    pub fn from_env(version: &str) -> Result<Option<Self>, ExporterBuildError> {
        if !enabled(std::env::var(ENDPOINT_VAR).ok().as_deref()) {
            return Ok(None);
        }
        let configured = std::env::var(VERSION_VAR).ok();
        Ok(Some(Self::with_exporters(
            SpanExporter::builder().with_http().build()?,
            LogExporter::builder().with_http().build()?,
            service_version(configured.as_deref(), version),
        )))
    }
}

/// What keeps [`init`] from installing the telemetry.
#[derive(Debug, thiserror::Error)]
pub enum InitError {
    /// The export is configured but an exporter cannot be built.
    #[error("the OTLP export is misconfigured: {0}")]
    Exporter(#[from] ExporterBuildError),
    /// A global subscriber is already installed.
    #[error("a global tracing subscriber is already installed: {0}")]
    Subscriber(#[from] TryInitError),
}

/// Installs the global subscriber with [`install`]: console logs filtered by
/// `console`, plus the OTLP export of [`Telemetry::from_env`] when it is
/// configured. Returns the export's handle, to [`Telemetry::shutdown`] it
/// before the process exits.
///
/// ```no_run
/// use tracing_subscriber::EnvFilter;
///
/// # async fn run() -> Result<(), event_sauce_telemetry::InitError> {
/// let telemetry = event_sauce_telemetry::init(
///     EnvFilter::new("info"),
///     env!("CARGO_PKG_VERSION"),
/// )?;
/// // ... serve ...
/// if let Some(telemetry) = telemetry {
///     telemetry.shutdown().await;
/// }
/// # Ok(())
/// # }
/// ```
///
/// # Errors
///
/// The export is configured but cannot be built, or a global subscriber is
/// already installed.
pub fn init(console: EnvFilter, version: &str) -> Result<Option<Telemetry>, InitError> {
    let telemetry = Telemetry::from_env(version)?;
    install(console, telemetry.as_ref())?;
    Ok(telemetry)
}

#[cfg(test)]
#[path = "tests/otlp_tests.rs"]
mod tests;
