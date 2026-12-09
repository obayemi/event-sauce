use axum::routing::get;
use axum::Router;
use event_sauce_telemetry::testing::{attribute, InMemoryTelemetry};
use opentelemetry::trace::SpanKind;
use opentelemetry::Value;

use super::*;

const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT_ID: &str = "00f067aa0ba902b7";

async fn get_order(headers: &[(&str, &str)]) -> InMemoryTelemetry {
    let telemetry = InMemoryTelemetry::install();
    let app: Router = Router::new()
        .route("/orders/{id}", get(|| async { "order" }))
        .layer(CorrelationLayer::new());
    let mut request = Request::builder().uri("/orders/s3cret?token=s3cret");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    app.oneshot(request.body(axum::body::Body::empty()).unwrap())
        .await
        .unwrap();
    telemetry
}

#[tokio::test]
async fn a_request_joins_the_trace_of_its_traceparent() {
    let traceparent = format!("00-{TRACE_ID}-{PARENT_ID}-01");
    let telemetry = get_order(&[("traceparent", &traceparent)]).await;
    let spans = telemetry.spans();
    assert_eq!(spans.len(), 1, "{spans:?}");
    assert_eq!(spans[0].span_context.trace_id().to_string(), TRACE_ID);
    assert_eq!(spans[0].parent_span_id.to_string(), PARENT_ID);
}

#[tokio::test]
async fn a_request_without_traceparent_starts_a_trace() {
    let telemetry = get_order(&[]).await;
    let spans = telemetry.spans();
    assert_eq!(spans.len(), 1, "{spans:?}");
    assert!(!spans[0].parent_span_is_remote);
}

#[tokio::test]
async fn the_exported_request_is_a_server_span_named_by_its_route_without_secrets() {
    let telemetry = get_order(&[
        ("authorization", "Bearer s3cret"),
        ("cookie", "session=s3cret"),
    ])
    .await;
    let spans = telemetry.spans();
    assert_eq!(spans[0].name, "GET /orders/{id}");
    assert_eq!(spans[0].span_kind, SpanKind::Server);
    assert_eq!(
        attribute(&spans[0], "http.route"),
        Some(Value::from("/orders/{id}"))
    );
    assert_eq!(
        attribute(&spans[0], "http.response.status_code"),
        Some(Value::I64(200))
    );
    assert!(!format!("{spans:?}").contains("s3cret"), "{spans:?}");
}
