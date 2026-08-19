use logstream_proxy::{
    api::LogPayload,
    batch::WebhookWorker,
};
use tokio::sync::mpsc;
use tokio::time::Duration;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

fn make_payload(app: &str, level: &str, msg: &str) -> LogPayload {
    LogPayload {
        app: app.into(),
        level: level.into(),
        message: msg.into(),
        extra: HashMap::new(),
    }
}

/// Spin up a tiny HTTP server that collects the batch payloads it receives,
/// then verify the worker delivered them as a batch.
#[tokio::test]
async fn worker_flushes_batch_on_interval() {
    // Use a tokio channel to collect received payloads from the mock server.
    let (server_tx, mut server_rx) = tokio::sync::mpsc::channel::<String>(10);
    let server_tx = Arc::new(Mutex::new(server_tx));

    // Bind a random free port.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    // Spawn mock HTTP server (uses axum for simplicity).
    let stx = Arc::clone(&server_tx);
    tokio::spawn(async move {
        use axum::{routing::post, Router, extract::Json};
        use serde_json::Value;

        let stx = Arc::clone(&stx);
        let app = Router::new().route("/collect", post(move |Json(body): Json<Value>| {
            let stx = Arc::clone(&stx);
            async move {
                let _ = stx.lock().unwrap().try_send(body.to_string());
                axum::http::StatusCode::OK
            }
        }));
        axum::serve(listener, app).await.unwrap();
    });

    let url = format!("http://{}/collect", addr);

    // Create the worker channel.
    let (tx, rx) = mpsc::channel(100);
    let worker = WebhookWorker {
        url: url.clone(),
        token: None,
        receiver: rx,
        batch_size: 10,                        // batch up to 10
        flush_interval: Duration::from_millis(300), // flush every 300 ms
        dlq_path: "dlq.jsonl".into(),
        retry_delay: Duration::from_millis(500),
    };
    tokio::spawn(worker.run());

    // Send 3 logs (fewer than batch_size, so flush is driven by interval).
    tx.send(make_payload("svc", "info", "msg1")).await.unwrap();
    tx.send(make_payload("svc", "warn", "msg2")).await.unwrap();
    tx.send(make_payload("svc", "error", "msg3")).await.unwrap();

    // Wait long enough for the flush interval to fire.
    tokio::time::sleep(Duration::from_millis(800)).await;

    // The worker should have sent one request containing all 3 logs as an array.
    let body = server_rx.try_recv().expect("Expected a batch to arrive at mock server");
    let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(parsed.is_array(), "Expected a JSON array batch");
    assert_eq!(parsed.as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn worker_flushes_when_batch_size_reached() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (server_tx, mut server_rx) = tokio::sync::mpsc::channel::<String>(10);
    let server_tx = Arc::new(Mutex::new(server_tx));

    let stx = Arc::clone(&server_tx);
    tokio::spawn(async move {
        use axum::{routing::post, Router, extract::Json};
        use serde_json::Value;

        let stx = Arc::clone(&stx);
        let app = Router::new().route("/collect", post(move |Json(body): Json<Value>| {
            let stx = Arc::clone(&stx);
            async move {
                let _ = stx.lock().unwrap().try_send(body.to_string());
                axum::http::StatusCode::OK
            }
        }));
        axum::serve(listener, app).await.unwrap();
    });

    let url = format!("http://{}/collect", addr);
    let (tx, rx) = mpsc::channel(100);
    let worker = WebhookWorker {
        url,
        token: None,
        receiver: rx,
        batch_size: 3,                          // flush exactly on 3
        flush_interval: Duration::from_secs(60), // very long — should flush by size
        dlq_path: "dlq.jsonl".into(),
        retry_delay: Duration::from_millis(500),
    };
    tokio::spawn(worker.run());

    // Send exactly batch_size logs.
    tx.send(make_payload("svc", "info", "a")).await.unwrap();
    tx.send(make_payload("svc", "info", "b")).await.unwrap();
    tx.send(make_payload("svc", "info", "c")).await.unwrap();

    // Should arrive quickly — well before the 60 s timer.
    let body = tokio::time::timeout(
        Duration::from_secs(3),
        server_rx.recv()
    ).await.expect("Timed out").expect("channel closed");

    let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(parsed.is_array());
    assert_eq!(parsed.as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn worker_writes_to_dlq_on_failure() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener); // drop it so connection fails

    let url = format!("http://{}/collect", addr);
    let (tx, rx) = mpsc::channel(100);
    let dlq_path = "dlq_test_failure.jsonl".to_string();
    let _ = std::fs::remove_file(&dlq_path);

    let worker = WebhookWorker {
        url,
        token: None,
        receiver: rx,
        batch_size: 1,
        flush_interval: Duration::from_secs(60),
        dlq_path: dlq_path.clone(),
        retry_delay: Duration::from_millis(1),
    };
    tokio::spawn(worker.run());

    tx.send(make_payload("dlq-app", "error", "failed-delivery")).await.unwrap();

    // Poll for the file to be created and contain the logged payload (up to 5 seconds)
    let start = std::time::Instant::now();
    let mut content = String::new();
    while start.elapsed() < Duration::from_secs(5) {
        if let Ok(c) = std::fs::read_to_string(&dlq_path) {
            content = c;
            if content.contains("failed-delivery") {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    assert!(content.contains("failed-delivery"), "DLQ content: {}", content);
    assert!(content.contains("dlq-app"), "DLQ content: {}", content);

    let _ = std::fs::remove_file(&dlq_path);
}
