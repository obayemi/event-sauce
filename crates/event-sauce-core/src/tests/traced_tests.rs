use std::sync::Arc;

use event_sauce_telemetry::testing::SpanLog;
use futures::StreamExt;

use super::*;
use crate::test_fixtures::{MockEventStore, SimpleTestEntity, SimpleTestEvent};
use crate::{AggregateClaim, EntityId, EventEnvelope, EventSourcedRepository, Repository};

type Repo = EventSourcedRepository<Traced<MockEventStore>, SimpleTestEntity>;

fn traced() -> Arc<Traced<MockEventStore>> {
    Arc::new(Traced::new(MockEventStore::new()))
}

async fn saved_entity(repo: &Repo) -> EntityId {
    let mut root = repo.create_with_id(EntityId::new());
    root.apply(SimpleTestEvent::Created { value: 1 }).unwrap();
    root.apply(SimpleTestEvent::Updated { value: 2 }).unwrap();
    repo.save(&mut root).await.unwrap();
    root.entity_id()
}

fn envelope(stream: &StreamId) -> EventEnvelope {
    EventEnvelope::new(
        uuid::Uuid::new_v4(),
        stream.aggregate_id(),
        stream.aggregate_type().to_string(),
        "Created".to_owned(),
        crate::EventVersion::new(1),
        serde_json::json!({}),
    )
}

#[tokio::test]
async fn a_save_is_one_append_span_naming_the_aggregate_and_counting_its_events() {
    let store = traced();
    let log = SpanLog::default();
    let _guard = log.install();
    let id = saved_entity(&store.repository()).await;
    let appends = log.named("event_store.append");
    assert_eq!(appends.len(), 1, "{:?}", log.spans());
    assert_eq!(appends[0].fields["aggregate"], "SimpleTestEntity");
    assert_eq!(appends[0].fields["events"], "2");
    assert!(
        !format!("{:?}", log.spans()).contains(&id.to_string()),
        "{:?}",
        log.spans()
    );
}

#[tokio::test]
async fn a_load_reads_the_stream_under_a_span() {
    let store = traced();
    let repo: Repo = store.repository();
    let id = saved_entity(&repo).await;
    let log = SpanLog::default();
    let _guard = log.install();
    repo.load(id).await.unwrap();
    let reads = log.named("event_store.load_stream");
    assert_eq!(reads.len(), 1, "{:?}", log.spans());
    assert_eq!(reads[0].fields["aggregate"], "SimpleTestEntity");
}

#[tokio::test]
async fn a_batch_append_counts_its_streams() {
    let store = traced();
    let log = SpanLog::default();
    let _guard = log.install();
    let commits = (0..3)
        .map(|_| {
            let stream_id = StreamId::new("SimpleTestEntity", uuid::Uuid::new_v4());
            StreamCommit {
                events: vec![envelope(&stream_id)],
                stream_id,
                expected_version: AggregateVersion::initial(),
                claims: vec![],
                clear_claims: false,
            }
        })
        .collect();
    store.append_batch(commits).await.unwrap();
    let batches = log.named("event_store.append_batch");
    assert_eq!(batches.len(), 1, "{:?}", log.spans());
    assert_eq!(batches[0].fields["streams"], "3");
}

#[tokio::test]
async fn a_version_check_names_the_aggregate() {
    let store = traced();
    let stream_id = StreamId::new("SimpleTestEntity", uuid::Uuid::new_v4());
    let log = SpanLog::default();
    let _guard = log.install();
    assert_eq!(
        store.get_version(stream_id.clone()).await.unwrap(),
        AggregateVersion::initial()
    );
    assert!(!store.stream_exists(stream_id).await.unwrap());
    assert_eq!(
        log.named("event_store.get_version")[0].fields["aggregate"],
        "SimpleTestEntity"
    );
    assert_eq!(
        log.named("event_store.stream_exists")[0].fields["aggregate"],
        "SimpleTestEntity"
    );
}

#[tokio::test]
async fn a_claim_lookup_names_the_claim_type_and_never_its_key() {
    let store = traced();
    let log = SpanLog::default();
    let _guard = log.install();
    let claim = AggregateClaim::new("User.email", serde_json::json!("secret@example.com"));
    assert_eq!(store.resolve_claim(&claim).await.unwrap(), None);
    let lookups = log.named("event_store.resolve_claim");
    assert_eq!(lookups.len(), 1, "{:?}", log.spans());
    assert_eq!(lookups[0].fields["claim"], "User.email");
    assert!(!format!("{lookups:?}").contains("secret"), "{lookups:?}");
}

#[tokio::test]
async fn the_log_reads_of_a_worker_open_no_span() {
    let store = traced();
    saved_entity(&store.repository()).await;
    let log = SpanLog::default();
    let _guard = log.install();
    let all: Vec<_> = store
        .stream_all(Position::start())
        .await
        .unwrap()
        .collect()
        .await;
    let batch = store.fetch_batch(Position::start(), 10).await.unwrap();
    let max = store.max_position().await.unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(batch.len(), 2);
    assert_eq!(max, batch[1].position);
    assert!(log.spans().is_empty(), "{:?}", log.spans());
}

#[tokio::test]
async fn the_wrapped_store_answers_for_snapshots_checkpoints_and_keys() {
    let store = Traced::new(MockEventStore::new());
    let stream_id = StreamId::new("SimpleTestEntity", uuid::Uuid::new_v4());
    let log = SpanLog::default();
    let _guard = log.install();
    let snapshot = crate::Snapshot::new(
        stream_id.aggregate_id(),
        "SimpleTestEntity",
        AggregateVersion::initial(),
        serde_json::json!({}),
    );
    store.save_snapshot(snapshot).await.unwrap();
    assert!(store.load_snapshot(stream_id).await.unwrap().is_none());
    assert!(std::ptr::eq(
        store.snapshot_config(),
        store.inner().snapshot_config()
    ));
    assert!(store.checkpoint_store().is_none());
    assert!(store.crypto_key_store().is_none());
    assert!(store.crypto_provider().is_none());
    assert!(log.spans().is_empty(), "{:?}", log.spans());
}

#[tokio::test]
async fn the_inner_store_is_reachable() {
    let store = Traced::new(MockEventStore::new());
    assert!(store.inner().get_events().is_empty());
    assert!(store.into_inner().get_events().is_empty());
}

struct ReportsSpan(Option<()>);

impl Stream for ReportsSpan {
    type Item = Option<&'static str>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let seen = tracing::Span::current()
            .metadata()
            .map(tracing::Metadata::name);
        std::task::Poll::Ready(self.0.take().map(|()| seen))
    }
}

#[tokio::test]
async fn a_stream_is_polled_inside_its_span() {
    let log = SpanLog::default();
    let _guard = log.install();
    let mut stream = InSpan::new(
        tracing::info_span!("event_store.load_stream"),
        ReportsSpan(Some(())),
    );
    assert_eq!(stream.next().await, Some(Some("event_store.load_stream")));
}

#[cfg(feature = "unit-of-work")]
mod unit_of_work {
    use super::*;
    use crate::test_fixtures::MockStateStore;
    use crate::{AtomicCommit, TransactionalStore};

    struct Pair {
        events: MockEventStore,
        states: MockStateStore,
    }

    #[async_trait::async_trait]
    impl TransactionalStore for Pair {
        type Events = MockEventStore;
        type States = MockStateStore;

        fn event_store(&self) -> &MockEventStore {
            &self.events
        }

        fn state_store(&self) -> &MockStateStore {
            &self.states
        }

        async fn commit_atomic(&self, _commit: AtomicCommit) -> Result<()> {
            Ok(())
        }
    }

    fn pair() -> Traced<Pair> {
        Traced::new(Pair {
            events: MockEventStore::new(),
            states: MockStateStore::new(),
        })
    }

    #[tokio::test]
    async fn an_atomic_commit_is_one_span_counting_its_writes() {
        let store = pair();
        let log = SpanLog::default();
        let _guard = log.install();
        let writes = (1..=2)
            .map(|count| {
                let stream_id = StreamId::new("SimpleTestEntity", uuid::Uuid::new_v4());
                StreamCommit {
                    events: (0..count).map(|_| envelope(&stream_id)).collect(),
                    stream_id,
                    expected_version: AggregateVersion::initial(),
                    claims: vec![],
                    clear_claims: false,
                }
            })
            .collect();
        let commit = AtomicCommit {
            stream_writes: writes,
            ..AtomicCommit::new()
        };
        store.commit_atomic(commit).await.unwrap();
        let commits = log.named("uow.commit");
        assert_eq!(commits.len(), 1, "{:?}", log.spans());
        assert_eq!(commits[0].fields["streams"], "2");
        assert_eq!(commits[0].fields["events"], "3");
        assert_eq!(commits[0].fields["states"], "0");
    }

    #[tokio::test]
    async fn the_halves_of_the_pair_are_the_wrapped_ones() {
        let store = pair();
        assert!(std::ptr::eq(
            store.event_store(),
            &raw const store.inner().events
        ));
        assert!(std::ptr::eq(
            store.state_store(),
            &raw const store.inner().states
        ));
    }
}
