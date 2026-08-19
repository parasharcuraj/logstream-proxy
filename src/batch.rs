use crate::api::LogPayload;
use tokio::sync::mpsc;
use tokio::time::{interval, Duration};
use tracing::{error, info};
use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt;
use std::sync::Arc;


#[async_trait::async_trait]
pub trait WebhookSender: Send + Sync {
    async fn send(&self, url: &str, token: Option<&str>, batch: &[LogPayload]) -> Result<(), reqwest::Error>;
}

pub struct ReqwestSender {
    client: reqwest::Client,
}

impl ReqwestSender {
    pub fn new() -> Self {
        Self { client: reqwest::Client::new() }
    }
}


#[async_trait::async_trait]
impl WebhookSender for ReqwestSender {
    async fn send(&self, url: &str, token: Option<&str>, batch: &[LogPayload]) -> Result<(), reqwest::Error> {
        let mut req = self.client.post(url).json(batch);
        if let Some(t) = token {
            req = req.bearer_auth(t);
        }
        let resp = req.send().await?;
        resp.error_for_status().map(|_| ())
    }
}

pub struct WebhookWorker {
    pub url: String,
    pub token: Option<String>,
    pub receiver: mpsc::Receiver<LogPayload>,
    pub batch_size: usize,
    pub flush_interval: Duration,
    pub dlq_path: String,
    pub retry_delay: Duration,
    pub sender: Arc<dyn WebhookSender>,
}

impl WebhookWorker {
    pub async fn run(mut self) {
        let mut batch = Vec::with_capacity(self.batch_size);
        let mut flush_timer = interval(self.flush_interval);

        loop {
            tokio::select! {
                _ = flush_timer.tick() => {
                    if !batch.is_empty() {
                        self.send_batch(&batch).await;
                        batch.clear();
                    }
                }
                msg = self.receiver.recv() => {
                    match msg {
                        Some(payload) => {
                            batch.push(payload);
                            if batch.len() >= self.batch_size {
                                self.send_batch(&batch).await;
                                batch.clear();
                                flush_timer.reset(); // Don't tick immediately after a full batch flush
                            }
                        }
                        None => {
                            // Channel closed, drain remaining
                            if !batch.is_empty() {
                                self.send_batch(&batch).await;
                            }
                            break;
                        }
                    }
                }
            }
        }
    }

    async fn send_batch(&self, batch: &[LogPayload]) {
        let mut attempt = 0;
        
        loop {
            match self.sender.send(&self.url, self.token.as_deref(), batch).await {
                Ok(_) => {
                    info!("Successfully sent batch of {} logs to {}", batch.len(), self.url);
                    break;
                }
                Err(e) => {
                    error!("Webhook {} request failed: {}", self.url, e);
                }
            }

            attempt += 1;
            if attempt >= 5 {
                error!("Webhook {} failed after 5 attempts, writing batch of {} to DLQ ({})", self.url, batch.len(), self.dlq_path);
                if let Err(e) = self.write_to_dlq(batch).await {
                    error!("Failed to write to DLQ: {}", e);
                }
                break;
            }
            
            let delay = Self::calculate_backoff(self.retry_delay, attempt - 1);
            error!("Retrying webhook {} in {:?}...", self.url, delay);
            tokio::time::sleep(delay).await;
        }
    }

    pub fn calculate_backoff(base_delay: Duration, attempt: u32) -> Duration {
        base_delay * 2_u32.pow(attempt)
    }

    async fn write_to_dlq(&self, batch: &[LogPayload]) -> std::io::Result<()> {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.dlq_path)
            .await?;

        for payload in batch {
            if let Ok(serialized) = serde_json::to_string(payload) {
                file.write_all(serialized.as_bytes()).await?;
                file.write_all(b"\n").await?;
            }
        }
        file.flush().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tempfile::NamedTempFile;

    #[test]
    fn test_calculate_backoff() {
        let base = Duration::from_millis(100);
        assert_eq!(WebhookWorker::calculate_backoff(base, 0), Duration::from_millis(100));
        assert_eq!(WebhookWorker::calculate_backoff(base, 1), Duration::from_millis(200));
        assert_eq!(WebhookWorker::calculate_backoff(base, 2), Duration::from_millis(400));
        assert_eq!(WebhookWorker::calculate_backoff(base, 3), Duration::from_millis(800));
    }

    struct MockFailingSender {
        attempts: Arc<AtomicUsize>,
    }

    
    #[async_trait::async_trait]
impl WebhookSender for MockFailingSender {
        async fn send(&self, _url: &str, _token: Option<&str>, _batch: &[LogPayload]) -> Result<(), reqwest::Error> {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            // We simulate a reqwest error. It's tricky to instantiate a real reqwest::Error but we can mock an Err with some dummy URL parsing error or similar.
            Err(reqwest::Client::new().get("http://[:::1]").build().unwrap_err())
        }
    }

    #[tokio::test]
    async fn test_send_batch_retry_and_dlq() {
        let attempts = Arc::new(AtomicUsize::new(0));
        
        let (_tx, rx) = mpsc::channel(10);
        let dlq_file = NamedTempFile::new().unwrap();
        
        let worker = WebhookWorker {
            url: "http://dummy".to_string(),
            token: None,
            receiver: rx,
            batch_size: 1,
            flush_interval: Duration::from_millis(100),
            dlq_path: dlq_file.path().to_str().unwrap().to_string(),
            retry_delay: Duration::from_millis(10), // Short delay for test
            sender: Arc::new(MockFailingSender { attempts: attempts.clone() }),
        };

        let batch = vec![LogPayload {
            app: "test_app".to_string(),
            level: "error".to_string(),
            message: "test message".to_string(),
            extra: std::collections::HashMap::new(),
        }];

        worker.send_batch(&batch).await;

        // It should attempt 5 times
        assert_eq!(attempts.load(Ordering::SeqCst), 5);

        // Check if DLQ file was written
        let content = std::fs::read_to_string(dlq_file.path()).unwrap();
        assert!(content.contains("test message"));
    }
}
