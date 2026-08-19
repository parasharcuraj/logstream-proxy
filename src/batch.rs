use crate::api::LogPayload;
use tokio::sync::mpsc;
use tokio::time::{interval, Duration};
use tracing::{error, info};
use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt;

pub struct WebhookWorker {
    pub url: String,
    pub token: Option<String>,
    pub receiver: mpsc::Receiver<LogPayload>,
    pub batch_size: usize,
    pub flush_interval: Duration,
    pub dlq_path: String,
    pub retry_delay: Duration,
}

impl WebhookWorker {
    pub async fn run(mut self) {
        let client = reqwest::Client::new();
        let mut batch = Vec::with_capacity(self.batch_size);
        let mut flush_timer = interval(self.flush_interval);

        loop {
            tokio::select! {
                _ = flush_timer.tick() => {
                    if !batch.is_empty() {
                        self.send_batch(&client, &batch).await;
                        batch.clear();
                    }
                }
                msg = self.receiver.recv() => {
                    match msg {
                        Some(payload) => {
                            batch.push(payload);
                            if batch.len() >= self.batch_size {
                                self.send_batch(&client, &batch).await;
                                batch.clear();
                                flush_timer.reset(); // Don't tick immediately after a full batch flush
                            }
                        }
                        None => {
                            // Channel closed, drain remaining
                            if !batch.is_empty() {
                                self.send_batch(&client, &batch).await;
                            }
                            break;
                        }
                    }
                }
            }
        }
    }

    async fn send_batch(&self, client: &reqwest::Client, batch: &[LogPayload]) {
        let mut attempt = 0;
        let mut delay = self.retry_delay;
        
        loop {
            let mut req = client.post(&self.url).json(batch);
            if let Some(token) = &self.token {
                req = req.bearer_auth(token);
            }

            match req.send().await {
                Ok(resp) if resp.status().is_success() => {
                    info!("Successfully sent batch of {} logs to {}", batch.len(), self.url);
                    break;
                }
                Ok(resp) => {
                    error!("Webhook {} returned error status: {}", self.url, resp.status());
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
            
            error!("Retrying webhook {} in {:?}...", self.url, delay);
            tokio::time::sleep(delay).await;
            delay *= 2; // exponential backoff
        }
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
