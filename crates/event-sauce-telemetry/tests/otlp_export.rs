//! The OTLP export reaches a collector over HTTP protobuf.
//!
//! Lives in its own test binary: it sets process environment variables,
//! which no other test may race with.

use std::collections::BTreeSet;
use std::time::Duration;

use event_sauce_telemetry::{Telemetry, ENDPOINT_VAR, VERSION_VAR};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing_subscriber::layer::SubscriberExt;

async fn read_request(socket: &mut TcpStream) -> Vec<u8> {
    let mut received = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let read = socket.read(&mut chunk).await.expect("read");
        received.extend_from_slice(&chunk[..read]);
        let Some(end) = received.windows(4).position(|w| w == b"\r\n\r\n") else {
            continue;
        };
        let head = String::from_utf8_lossy(&received[..end]).to_ascii_lowercase();
        let length = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length:"))
            .and_then(|value| value.trim().parse::<usize>().ok())
            .unwrap_or(0);
        if received.len() >= end + 4 + length || read == 0 {
            return received;
        }
    }
}

async fn collect(listener: TcpListener, requests: usize) -> Vec<Vec<u8>> {
    let mut collected = Vec::new();
    while collected.len() < requests {
        let (mut socket, _) = listener.accept().await.expect("accept");
        collected.push(read_request(&mut socket).await);
        socket
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
            .await
            .expect("respond");
    }
    collected
}

fn first_line(request: &[u8]) -> String {
    String::from_utf8_lossy(request)
        .lines()
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn traces_and_logs_reach_the_collector_over_http_protobuf() {
    std::env::remove_var(ENDPOINT_VAR);
    assert!(Telemetry::from_env("1.0.0").unwrap().is_none());
    std::env::set_var(ENDPOINT_VAR, "   ");
    assert!(Telemetry::from_env("1.0.0").unwrap().is_none());

    std::env::set_var(ENDPOINT_VAR, "not a url");
    assert!(Telemetry::from_env("1.0.0").is_err());

    std::env::set_var(ENDPOINT_VAR, "https://127.0.0.1:1");
    Telemetry::from_env("1.0.0")
        .expect("an https endpoint builds a TLS client")
        .expect("enabled by the endpoint")
        .shutdown()
        .await;

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let endpoint = format!("http://{}", listener.local_addr().expect("addr"));
    std::env::set_var(ENDPOINT_VAR, &endpoint);
    std::env::set_var(VERSION_VAR, "from-env-version");
    let collector = tokio::spawn(collect(listener, 2));

    let telemetry = Telemetry::from_env("1.0.0")
        .expect("build the exporters")
        .expect("enabled by the endpoint");
    {
        let subscriber = tracing_subscriber::registry().with(telemetry.layer());
        let _guard = tracing::subscriber::set_default(subscriber);
        tracing::info_span!(
            "HTTP request",
            http.route = "/reset/{token}",
            url.path = "/reset/s3cret",
            url.query = "token=s3cret",
        )
        .in_scope(|| tracing::info!(url.full = "https://host/reset/s3cret", "probe"));
    }
    telemetry.shutdown().await;

    let requests = tokio::time::timeout(Duration::from_secs(10), collector)
        .await
        .expect("the collector receives the export in time")
        .expect("collector task");
    let paths: BTreeSet<_> = requests.iter().map(|request| first_line(request)).collect();
    assert_eq!(
        paths,
        BTreeSet::from([
            "post /v1/logs http/1.1".to_owned(),
            "post /v1/traces http/1.1".to_owned()
        ])
    );
    for request in &requests {
        let text = String::from_utf8_lossy(request);
        assert!(
            text.to_ascii_lowercase()
                .contains("content-type: application/x-protobuf"),
            "{text:?}"
        );
        assert!(text.contains("from-env-version"), "{text:?}");
        assert!(!text.contains("s3cret"), "{text:?}");
    }
}
