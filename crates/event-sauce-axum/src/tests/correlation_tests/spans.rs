use axum::http::StatusCode;
use axum::routing::get;
use axum::Router;
use event_sauce_telemetry::testing::{RecordedSpan, SpanLog};

use super::*;

fn app() -> Router {
    Router::new()
        .route(
            "/orders/{id}",
            get(|| async {
                let _store = tracing::info_span!("event_store.load_stream").entered();
                "order"
            }),
        )
        .route(
            "/broken",
            get(|| async { StatusCode::INTERNAL_SERVER_ERROR }),
        )
        .layer(CorrelationLayer::new())
}

async fn request_span(app: Router, uri: &str) -> (SpanLog, StatusCode) {
    let log = SpanLog::default();
    let _guard = log.install();
    let request = Request::builder()
        .uri(uri)
        .header("x-request-id", "req-7")
        .header("authorization", "Bearer s3cret")
        .header("cookie", "session=s3cret")
        .body(axum::body::Body::empty())
        .unwrap();
    let status = app.oneshot(request).await.unwrap().status();
    (log, status)
}

fn only_request(log: &SpanLog) -> RecordedSpan {
    let requests = log.named("HTTP request");
    assert_eq!(requests.len(), 1, "{:?}", log.spans());
    requests.into_iter().next().unwrap()
}

#[tokio::test]
async fn a_routed_request_is_one_span_named_by_its_route() {
    let (log, status) = request_span(app(), "/orders/s3cret?token=s3cret").await;
    assert_eq!(status, StatusCode::OK);
    let request = only_request(&log);
    assert_eq!(request.fields["otel.name"], "GET /orders/{id}");
    assert_eq!(request.fields["otel.kind"], "server");
    assert_eq!(request.fields["http.request.method"], "GET");
    assert_eq!(request.fields["http.route"], "/orders/{id}");
    assert_eq!(request.fields["http.response.status_code"], "200");
    assert_eq!(request.fields["request_id"], "req-7");
    assert!(!request.fields.contains_key("otel.status_code"));
    assert!(
        !format!("{:?}", log.spans()).contains("s3cret"),
        "{:?}",
        log.spans()
    );
}

#[tokio::test]
async fn the_spans_of_a_handler_nest_under_its_request() {
    let (log, _) = request_span(app(), "/orders/1").await;
    assert_eq!(
        log.named("event_store.load_stream")[0].parent,
        Some("HTTP request")
    );
}

#[tokio::test]
async fn a_server_error_marks_its_span_as_failed() {
    let (log, status) = request_span(app(), "/broken").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let request = only_request(&log);
    assert_eq!(request.fields["http.response.status_code"], "500");
    assert_eq!(request.fields["otel.status_code"], "ERROR");
}

#[tokio::test]
async fn a_client_error_leaves_its_span_unmarked() {
    let (log, status) = request_span(app(), "/nowhere").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let request = only_request(&log);
    assert_eq!(request.fields["http.response.status_code"], "404");
    assert!(!request.fields.contains_key("otel.status_code"));
}

#[tokio::test]
async fn a_request_outside_a_router_is_named_by_its_method() {
    let log = SpanLog::default();
    let _guard = log.install();
    call(CorrelationLayer::new(), None).await;
    let request = only_request(&log);
    assert_eq!(request.fields["otel.name"], "GET");
    assert!(!request.fields.contains_key("http.route"));
}

#[tokio::test]
async fn an_inner_error_marks_its_span_as_failed() {
    let log = SpanLog::default();
    let _guard = log.install();
    let service = CorrelationLayer::new().layer(service_fn(|_: Request<()>| async {
        Err::<Response<()>, _>("boom")
    }));
    service.oneshot(Request::new(())).await.unwrap_err();
    let request = only_request(&log);
    assert_eq!(request.fields["otel.status_code"], "ERROR");
    assert!(!request.fields.contains_key("http.response.status_code"));
}
