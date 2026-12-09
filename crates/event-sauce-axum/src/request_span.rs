//! The `HTTP request` span [`CorrelationLayer`](crate::CorrelationLayer)
//! opens around each request, when the `tracing` feature is on.

use axum::extract::MatchedPath;
use http::{Request, Response};
use tracing::field::Empty;
use tracing::{info_span, Span};

use crate::RequestId;

/// Opens the span of `request`: an INFO server span named by its method and
/// matched route, never by its raw path, carrying the request id.
///
/// With the `otel` feature, a `traceparent` header makes the span a child of
/// the trace it names.
pub(crate) fn open<B>(request: &Request<B>, id: &RequestId) -> Span {
    let method = request.method();
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str);
    let name = route.map_or_else(|| method.to_string(), |route| format!("{method} {route}"));
    let span = info_span!(
        "HTTP request",
        otel.name = name,
        otel.kind = "server",
        http.request.method = %method,
        http.route = route,
        http.response.status_code = Empty,
        otel.status_code = Empty,
        request_id = %id,
    );
    #[cfg(feature = "otel")]
    event_sauce_telemetry::propagation::join(&span, &HeaderCarrier(request.headers()));
    span
}

/// Records how the request ended on its `span`: the response status, and a
/// failure for a server error or an error of the inner service. A client
/// error or a redirect is an answer, not a failure of the server.
pub(crate) fn record<R, E>(span: &Span, outcome: &Result<Response<R>, E>) {
    let failed = match outcome {
        Ok(response) => {
            span.record(
                "http.response.status_code",
                i64::from(response.status().as_u16()),
            );
            response.status().is_server_error()
        }
        Err(_) => true,
    };
    if failed {
        span.record("otel.status_code", "ERROR");
    }
}

#[cfg(feature = "otel")]
struct HeaderCarrier<'a>(&'a http::HeaderMap);

#[cfg(feature = "otel")]
impl opentelemetry::propagation::Extractor for HeaderCarrier<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|value| value.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(http::HeaderName::as_str).collect()
    }
}
