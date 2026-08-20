use logstream_proxy::{
    api::LogPayload,
    batch::{WebhookSender, WebhookWorker},
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tokio::time::Duration;

fn make_payload(app: &str, level: &str, msg: &str) -> LogPayload {
    LogPayload {
        app: app.into(),
        level: level.into(),
        message: msg.into(),
        extra: HashMap::new(),
    }
}

struct MockSender {
    received: Arc<Mutex<tokio::sync::mpsc::Sender<String>>>,
    fail: bool,
}

#[async_trait::async_trait]
impl WebhookSender for MockSender {
    async fn send(
        &self,
        _url: &str,
        _token: Option<&str>,
        _compression: Option<logstream_proxy::config::Compression>,
        batch: &[LogPayload],
    ) -> Result<(), anyhow::Error> {
        if self.fail {
            return Err(anyhow::anyhow!("simulated webhook failure"));
        }
        let serialized = serde_json::to_string(batch).map_err(anyhow::Error::from)?;
        let _ = self.received.lock().unwrap().try_send(serialized);
        Ok(())
    }
}

#[tokio::test]
async fn worker_flushes_batch_on_interval() {
    let (server_tx, mut server_rx) = tokio::sync::mpsc::channel::<String>(10);
    let server_tx = Arc::new(Mutex::new(server_tx));
    let sender = Arc::new(MockSender {
        received: server_tx,
        fail: false,
    });

    let (tx, rx) = mpsc::channel(100);
    let worker = WebhookWorker {
        url: "http://dummy".to_string(),
        token: None,
        receiver: rx,
        compression: None,
        consecutive_failures: 0,
        circuit_open_until: None,
        batch_size: 10,
        flush_interval: Duration::from_millis(300),
        dlq_path: "dlq.jsonl".into(),
        retry_delay: Duration::from_millis(500),
        sender,
    };
    tokio::spawn(worker.run());

    tx.send(make_payload("svc", "info", "msg1")).await.unwrap();
    tx.send(make_payload("svc", "warn", "msg2")).await.unwrap();
    tx.send(make_payload("svc", "error", "msg3")).await.unwrap();

    tokio::time::sleep(Duration::from_millis(800)).await;

    let body = server_rx
        .try_recv()
        .expect("Expected a batch to arrive at mock server");
    let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(parsed.is_array());
    assert_eq!(parsed.as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn worker_flushes_when_batch_size_reached() {
    let (server_tx, mut server_rx) = tokio::sync::mpsc::channel::<String>(10);
    let server_tx = Arc::new(Mutex::new(server_tx));
    let sender = Arc::new(MockSender {
        received: server_tx,
        fail: false,
    });

    let (tx, rx) = mpsc::channel(100);
    let worker = WebhookWorker {
        url: "http://dummy".to_string(),
        token: None,
        receiver: rx,
        compression: None,
        consecutive_failures: 0,
        circuit_open_until: None,
        batch_size: 3,
        flush_interval: Duration::from_secs(60),
        dlq_path: "dlq.jsonl".into(),
        retry_delay: Duration::from_millis(500),
        sender,
    };
    tokio::spawn(worker.run());

    tx.send(make_payload("svc", "info", "a")).await.unwrap();
    tx.send(make_payload("svc", "info", "b")).await.unwrap();
    tx.send(make_payload("svc", "info", "c")).await.unwrap();

    let body = tokio::time::timeout(Duration::from_secs(3), server_rx.recv())
        .await
        .expect("Timed out")
        .expect("channel closed");

    let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(parsed.is_array());
    assert_eq!(parsed.as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn worker_writes_to_dlq_on_failure() {
    let (server_tx, _server_rx) = tokio::sync::mpsc::channel::<String>(10);
    let server_tx = Arc::new(Mutex::new(server_tx));
    let sender = Arc::new(MockSender {
        received: server_tx,
        fail: true,
    });

    let (tx, rx) = mpsc::channel(100);
    let dlq_path = "dlq_test_failure.jsonl".to_string();
    let _ = std::fs::remove_file(&dlq_path);

    let worker = WebhookWorker {
        url: "http://dummy".to_string(),
        token: None,
        receiver: rx,
        compression: None,
        consecutive_failures: 0,
        circuit_open_until: None,
        batch_size: 1,
        flush_interval: Duration::from_secs(60),
        dlq_path: dlq_path.clone(),
        retry_delay: Duration::from_millis(1),
        sender,
    };
    tokio::spawn(worker.run());

    tx.send(make_payload("svc", "info", "failed"))
        .await
        .unwrap();

    let mut content = String::new();
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Ok(c) = std::fs::read_to_string(&dlq_path) {
            content = c;
            break;
        }
    }

    assert!(content.contains("failed"));

    let _ = std::fs::remove_file(&dlq_path);
}
