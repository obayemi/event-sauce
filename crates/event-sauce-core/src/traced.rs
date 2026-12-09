//! A store decorator that traces the calls a request makes.

use std::pin::Pin;
use std::task::{Context, Poll};

use async_trait::async_trait;
use futures::Stream;
use tracing::{instrument, Instrument, Span};

use crate::{
    AggregateClaim, AggregateVersion, CheckpointStoreRef, CryptoKeyStore, CryptoProvider, EntityId,
    EventEnvelope, EventLogEntry, EventStore, Position, Result, Snapshot, SnapshotConfig,
    StreamCommit, StreamId,
};
#[cfg(feature = "unit-of-work")]
use crate::{AtomicCommit, TransactionalStore};

/// A store that delegates every call to the store it wraps, tracing the ones
/// a request makes.
///
/// As an [`EventStore`] it opens an INFO span around:
///
/// | span | fields |
/// |---|---|
/// | `event_store.append` | `aggregate` (type), `events` (count) |
/// | `event_store.append_batch` | `streams` (count) |
/// | `event_store.load_stream` | `aggregate` |
/// | `event_store.get_version` | `aggregate` |
/// | `event_store.stream_exists` | `aggregate` |
/// | `event_store.resolve_claim` | `claim` (the claim type, never its key) |
///
/// The spans carry aggregate types, claim types and counts only, never an
/// id, a claimed value or a payload. `load_stream` keeps its span open while
/// the stream is consumed, so the rows fetched lazily are inside it. The
/// global log reads of a projection or policy worker (`stream_all`,
/// `fetch_batch`, `max_position`) and the snapshot calls pass through
/// untraced, so a polling worker does not flood a trace.
///
/// With the `unit-of-work` feature, as a [`TransactionalStore`] it opens one
/// `uow.commit` span per atomic commit, counting its `streams`, `events` and
/// `states`. Its event and state store halves are the wrapped ones, untraced.
///
/// Spans only need the `tracing` crate: export them with the subscriber of
/// your choice, such as `event-sauce-telemetry`'s.
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
/// use event_sauce_core::{EventStore, Traced};
/// # use event_sauce_core::{AggregateClaim, AggregateVersion, EntityId, EventEnvelope,
/// #     EventLogEntry, Position, Result, StreamId};
/// # struct Postgres;
/// # #[async_trait::async_trait]
/// # impl EventStore for Postgres {
/// #     async fn append(&self, _: StreamId, _: Vec<EventEnvelope>, _: AggregateVersion,
/// #         _: Vec<AggregateClaim>, _: bool) -> Result<()> { Ok(()) }
/// #     async fn load_stream(&self, _: StreamId, _: AggregateVersion)
/// #         -> Result<impl futures::Stream<Item = Result<EventEnvelope>> + Send> {
/// #         Ok(futures::stream::empty()) }
/// #     async fn stream_all(&self, _: Position)
/// #         -> Result<impl futures::Stream<Item = Result<EventLogEntry>> + Send> {
/// #         Ok(futures::stream::empty()) }
/// #     async fn resolve_claim(&self, _: &AggregateClaim) -> Result<Option<EntityId>> { Ok(None) }
/// #     async fn get_version(&self, _: StreamId) -> Result<AggregateVersion> {
/// #         Ok(AggregateVersion::initial()) }
/// # }
///
/// let store = Arc::new(Traced::new(Postgres));
/// # let _ = store;
/// ```
#[derive(Debug, Clone, Default)]
pub struct Traced<S>(S);

impl<S> Traced<S> {
    /// Wraps `inner`.
    #[must_use]
    pub const fn new(inner: S) -> Self {
        Self(inner)
    }

    /// The wrapped store.
    #[must_use]
    pub const fn inner(&self) -> &S {
        &self.0
    }

    /// Unwraps the store.
    #[must_use]
    pub fn into_inner(self) -> S {
        self.0
    }
}

/// A stream polled inside `span`, so the work it does lazily is attributed
/// to the span.
pub(crate) struct InSpan<St> {
    span: Span,
    inner: Pin<Box<St>>,
}

impl<St> InSpan<St> {
    pub(crate) fn new(span: Span, inner: St) -> Self {
        Self {
            span,
            inner: Box::pin(inner),
        }
    }
}

impl<St: Stream> Stream for InSpan<St> {
    type Item = St::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let _entered = this.span.enter();
        this.inner.as_mut().poll_next(cx)
    }
}

#[async_trait]
impl<S: EventStore> EventStore for Traced<S> {
    #[instrument(
        name = "event_store.append",
        skip_all,
        fields(aggregate = %stream_id.aggregate_type(), events = events.len())
    )]
    async fn append(
        &self,
        stream_id: StreamId,
        events: Vec<EventEnvelope>,
        expected_version: AggregateVersion,
        claims: Vec<AggregateClaim>,
        clear_claims: bool,
    ) -> Result<()> {
        self.0
            .append(stream_id, events, expected_version, claims, clear_claims)
            .await
    }

    #[instrument(name = "event_store.append_batch", skip_all, fields(streams = commits.len()))]
    async fn append_batch(&self, commits: Vec<StreamCommit>) -> Result<()> {
        self.0.append_batch(commits).await
    }

    async fn load_stream(
        &self,
        stream_id: StreamId,
        from_version: AggregateVersion,
    ) -> Result<impl Stream<Item = Result<EventEnvelope>> + Send> {
        let span =
            tracing::info_span!("event_store.load_stream", aggregate = %stream_id.aggregate_type());
        let inner = self
            .0
            .load_stream(stream_id, from_version)
            .instrument(span.clone())
            .await?;
        Ok(InSpan::new(span, inner))
    }

    async fn stream_all(
        &self,
        from_position: Position,
    ) -> Result<impl Stream<Item = Result<EventLogEntry>> + Send> {
        self.0.stream_all(from_position).await
    }

    async fn fetch_batch(
        &self,
        from_position: Position,
        limit: usize,
    ) -> Result<Vec<EventLogEntry>> {
        self.0.fetch_batch(from_position, limit).await
    }

    async fn max_position(&self) -> Result<Position> {
        self.0.max_position().await
    }

    #[instrument(name = "event_store.resolve_claim", skip_all, fields(claim = claim.claim_type))]
    async fn resolve_claim(&self, claim: &AggregateClaim) -> Result<Option<EntityId>> {
        self.0.resolve_claim(claim).await
    }

    #[instrument(name = "event_store.get_version", skip_all, fields(aggregate = %stream_id.aggregate_type()))]
    async fn get_version(&self, stream_id: StreamId) -> Result<AggregateVersion> {
        self.0.get_version(stream_id).await
    }

    #[instrument(name = "event_store.stream_exists", skip_all, fields(aggregate = %stream_id.aggregate_type()))]
    async fn stream_exists(&self, stream_id: StreamId) -> Result<bool> {
        self.0.stream_exists(stream_id).await
    }

    async fn save_snapshot(&self, snapshot: Snapshot) -> Result<()> {
        self.0.save_snapshot(snapshot).await
    }

    async fn load_snapshot(&self, stream_id: StreamId) -> Result<Option<Snapshot>> {
        self.0.load_snapshot(stream_id).await
    }

    fn snapshot_config(&self) -> &SnapshotConfig {
        self.0.snapshot_config()
    }

    fn checkpoint_store(&self) -> Option<CheckpointStoreRef> {
        self.0.checkpoint_store()
    }

    fn crypto_key_store(&self) -> Option<&dyn CryptoKeyStore> {
        self.0.crypto_key_store()
    }

    fn crypto_provider(&self) -> Option<&dyn CryptoProvider> {
        self.0.crypto_provider()
    }
}

#[cfg(feature = "unit-of-work")]
#[async_trait]
impl<T: TransactionalStore> TransactionalStore for Traced<T> {
    type Events = T::Events;
    type States = T::States;

    fn event_store(&self) -> &Self::Events {
        self.0.event_store()
    }

    fn state_store(&self) -> &Self::States {
        self.0.state_store()
    }

    async fn commit_atomic(&self, commit: AtomicCommit) -> Result<()> {
        let span = tracing::info_span!(
            "uow.commit",
            streams = commit.stream_writes.len(),
            events = commit
                .stream_writes
                .iter()
                .map(|write| write.events.len())
                .sum::<usize>(),
            states = commit.state_writes.len(),
        );
        self.0.commit_atomic(commit).instrument(span).await
    }
}

#[cfg(test)]
#[path = "tests/traced_tests.rs"]
mod tests;
