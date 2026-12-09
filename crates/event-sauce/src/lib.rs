//! # event-sauce
//!
//! Event-driven modeling and event sourcing for Rust.
//!
//! Aggregates express every state change as an explicit, validated event,
//! persisted behind the [`Repository`] trait. Simple by default, powerful
//! when needed.
//!
//! ## The only companion dependency you need
//!
//! This crate is the entry point to the whole library. The core traits and
//! types are re-exported at its root, the backends live under [`memory`] and
//! [`postgres`], and the bundled AES-256-GCM provider sits in [`crypto`]
//! next to the traits it implements. The derive macros expand to paths rooted
//! here, so `event-sauce` is the one line a downstream `Cargo.toml` needs
//! for the library itself:
//!
//! ```toml
//! [dependencies]
//! event-sauce = { version = "0.1", features = ["postgres"] }
//! ```
//!
//! Login for user aggregates sits under `auth` (feature `auth`, plus
//! `auth-postgres`, `auth-moka`, `auth-redis`, `auth-oauth`, `auth-reset` and
//! `auth-totp` for its optional parts), and the axum integration under
//! `axum` (features `axum`, `axum-login`, `axum-throttle`, `axum-totp`,
//! `axum-reset`, `axum-oauth` and `axum-app`), and the OpenTelemetry export
//! under `telemetry` (feature `telemetry`).
//!
//! [`define_events!`](crate::define_events) still expands to
//! `#[derive(Serialize, Deserialize)]` on the generated event structs, so a
//! caller using it also needs `serde` with the `derive` feature. `pastey`,
//! `uuid`, `serde_json` and `async-trait` (needed only by `policy!`) are
//! macro-only: a caller adds none of them to use the macros.
//!
//! `chrono` is not macro-only — every aggregate command without `@clock`
//! takes its instant as a parameter, and every generated event carries a
//! public `DateTime<Utc>` field, so `chrono` types are part of the public
//! API. A caller still adds no `chrono` line of its own: the crate is
//! reachable as [`chrono`], the same one `event-sauce` already depends on. A
//! hand-written `impl` of one of the async traits (`StateProjection`,
//! `EventStore`, `CheckpointStore`) is a separate case: those traits are
//! themselves declared with `#[async_trait]`, so implementing one by hand
//! still needs the `async-trait` crate as a direct dependency, the same way
//! implementing any other trait needs whatever attribute macros that
//! trait's definition depends on.
//!
//! Crates that depend on `event-sauce-core` directly keep working — the
//! macros resolve their generated paths to whichever of the two a crate
//! depends on, under whatever name it is renamed to.
//!
//! ## Quick Start
//!
//! ```rust,ignore
//! use event_sauce::prelude::*;
//!
//! #[aggregate(event = "CounterEvent", error = "CounterError")]
//! struct Counter {
//!     #[id]
//!     id: EntityId,
//!     count: i32,
//! }
//! ```
//!
//! ## Features
//!
//! - **Streaming first**: Memory-efficient event processing
//! - **Type-safe**: Compile-time guarantees with derive macros
//! - **Multiple backends**: `PostgreSQL`, in-memory
//! - **100% test coverage**: Built with strict TDD
//!
//! ## TDD Philosophy
//!
//! This library is built following strict Test-Driven Development.
//! Every line of code has corresponding tests.

#![deny(missing_docs)]
#![deny(clippy::all)]
#![warn(clippy::pedantic)]

// Re-export core types
pub use event_sauce_core::*;

#[cfg(feature = "macros")]
pub use event_sauce_macros::*;

/// Encryption traits and helpers, plus the bundled AES-256-GCM provider.
///
/// Shadows the `crypto` module re-exported from `event-sauce-core` so the
/// traits and the provider that implements them share one path.
#[cfg(feature = "event-sourcing")]
pub mod crypto {
    pub use event_sauce_core::crypto::*;

    #[cfg(feature = "crypto")]
    pub use event_sauce_crypto::Aes256GcmProvider;
}

/// In-memory backend: stores, projections, and test doubles.
///
/// Needs a persistence style (`event-sourcing` and/or `state-store`)
/// enabled alongside `memory`, otherwise the backend has nothing to export.
#[cfg(all(
    feature = "memory",
    any(feature = "event-sourcing", feature = "state-store")
))]
pub mod memory {
    pub use event_sauce_memory::*;
}

/// `PostgreSQL` backend: event store, state store, checkpoints, and outbox.
#[cfg(feature = "postgres")]
pub mod postgres {
    pub use event_sauce_postgres::*;
}

/// Pluggable credentials, login methods and authentication for user
/// aggregates.
///
/// `#[aggregate(user)]` expands to paths rooted here.
#[cfg(feature = "auth")]
pub mod auth {
    pub use event_sauce_auth::*;
}

/// axum and tower integration.
///
/// Behind `axum`: the correlation layer, the `Store`, `Repo`, `UnitOfWork`
/// and `Found` extractors, the `StoreError` response and `ReturnTo`, a
/// same-origin redirect target.
///
/// Behind `axum-login`: the login session, `LoginStep` and `LoginError`, the
/// `LoginRedirect` layer, and the `Authorized`, `CurrentUser`, `Registered`
/// and `Acting` extractors.
///
/// Behind `axum-throttle`: `LoginThrottles`, `Throttled` and `ClientAddr`.
///
/// Behind `axum-totp`: `TotpChallenge`, `TotpProof` and the `Pages` the
/// application answers their steps with.
///
/// Behind `axum-reset`: `PasswordReset`, `PublicOrigin` and the traits the
/// application answers a reset with.
///
/// Behind `axum-oauth`: `OAuthSignIn` and the traits the application answers
/// an OAuth sign-in, link or claim with.
///
/// Behind `axum-app`: the application builder.
#[cfg(feature = "axum")]
pub mod axum {
    pub use event_sauce_axum::*;
}

/// OpenTelemetry export of traces and logs, trace propagation across
/// processes, and the redaction that keeps the raw URL of a request out of
/// both and out of the console.
///
/// Behind `telemetry`: `init`, `Telemetry`, the `propagation` and `redact`
/// modules. With `axum` too, the request span of the correlation layer
/// joins an incoming `traceparent`. The store spans come from [`Traced`],
/// with no feature beyond `event-sourcing`.
#[cfg(feature = "telemetry")]
pub mod telemetry {
    pub use event_sauce_telemetry::*;
}

/// Prelude module for convenient imports
///
/// Commonly used types and traits
pub mod prelude {

    pub use event_sauce_core::*;

    #[cfg(feature = "macros")]
    pub use event_sauce_macros::*;
}

/// Runs the README's rust-fenced code blocks as doctests.
///
/// Not part of the crate's API — `#[cfg(doctest)]` keeps it out of normal
/// builds. Its only job is to make `cargo test --doc` compile the README the
/// same way a copy-pasting reader would, so a macro change that breaks the
/// README fails CI instead of silently drifting.
#[cfg(doctest)]
#[doc = include_str!("../../../README.md")]
struct ReadmeDoctests;
