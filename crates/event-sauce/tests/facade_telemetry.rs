//! The telemetry crate and the traced store reach a caller through the
//! facade alone.

use std::sync::Arc;

use event_sauce::memory::InMemoryEventStore;
use event_sauce::prelude::{EventStore, Traced};
use event_sauce::telemetry::propagation::{inject, install_propagator, join};
use event_sauce::telemetry::{enabled, service_version, Telemetry};

#[test]
fn the_export_switch_is_reachable() {
    assert!(enabled(Some("http://collector:4318")));
    assert_eq!(service_version(None, "1.0.0"), "1.0.0");
    assert!(std::any::type_name::<Telemetry>().contains("Telemetry"));
}

#[test]
fn a_carried_context_is_reachable() {
    install_propagator();
    let span = tracing::info_span!("job");
    join(&span, &inject(&span));
}

#[tokio::test]
async fn a_traced_store_is_reachable() {
    let store = Arc::new(Traced::new(InMemoryEventStore::new()));
    assert!(store.max_position().await.is_ok());
}
