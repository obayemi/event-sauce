use super::*;

#[test]
fn a_span_is_recorded_with_its_name_and_fields() {
    let log = SpanLog::default();
    {
        let _guard = log.install();
        let _span = tracing::info_span!("event_store.append", aggregate = "Order", events = 2);
    }
    let spans = log.spans();
    assert_eq!(spans.len(), 1, "{spans:?}");
    assert_eq!(spans[0].name, "event_store.append");
    assert_eq!(spans[0].fields["aggregate"], "Order");
    assert_eq!(spans[0].fields["events"], "2");
    assert_eq!(spans[0].parent, None);
}

#[test]
fn a_span_names_the_span_it_opened_under() {
    let log = SpanLog::default();
    let _guard = log.install();
    tracing::info_span!("outer").in_scope(|| {
        let _inner = tracing::info_span!("inner");
    });
    assert_eq!(log.named("inner")[0].parent, Some("outer"));
}

#[test]
fn a_field_recorded_after_the_opening_is_kept() {
    let log = SpanLog::default();
    let _guard = log.install();
    let span = tracing::info_span!("request", status = tracing::field::Empty);
    span.record("status", 200);
    assert_eq!(log.named("request")[0].fields["status"], "200");
}

#[test]
fn an_empty_field_is_not_recorded() {
    let log = SpanLog::default();
    let _guard = log.install();
    let _span = tracing::info_span!("request", status = tracing::field::Empty);
    assert!(log.named("request")[0].fields.is_empty());
}

#[test]
fn named_keeps_only_the_spans_of_that_name() {
    let log = SpanLog::default();
    let _guard = log.install();
    let _first = tracing::info_span!("first");
    let _second = tracing::info_span!("second");
    let names: Vec<_> = log.named("second").iter().map(|span| span.name).collect();
    assert_eq!(names, ["second"]);
}

#[test]
fn take_empties_the_log() {
    let log = SpanLog::default();
    let _guard = log.install();
    let _span = tracing::info_span!("once");
    assert_eq!(log.take().len(), 1);
    assert!(log.spans().is_empty());
}

#[test]
fn nothing_is_recorded_once_the_guard_drops() {
    let log = SpanLog::default();
    drop(log.install());
    let _span = tracing::info_span!("after");
    assert!(log.spans().is_empty());
}
