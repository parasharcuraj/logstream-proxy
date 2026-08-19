use crate::api::LogPayload;
use tokio::sync::mpsc;
use tokio::time::{interval, Duration};
use tracing::{error, info};

pub struct WebhookWorker {
    pub url: String,
    pub token: Option<String>,
    pub receiver: mpsc::Receiver<LogPayload>,
    pub batch_size: usize,
    pub flush_interval: Duration,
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
        let mut delay = Duration::from_millis(500);
        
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
                error!("Webhook {} failed after 5 attempts, dropping batch of {}", self.url, batch.len());
                break;
            }
            
            error!("Retrying webhook {} in {:?}...", self.url, delay);
            tokio::time::sleep(delay).await;
            delay *= 2; // exponential backoff
        }
    }
}
