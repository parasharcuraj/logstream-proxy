use crate::api::LogPayload;
use tokio::sync::mpsc;
use tokio::time::{interval, Duration};
use tracing::{error, info, warn};
use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt;
use std::sync::Arc;
use std::io::Write;
use flate2::write::GzEncoder;
use flate2::Compression as FlateCompression;
use aws_sdk_s3::Client;
use aws_config::BehaviorVersion;
use uuid::Uuid;

#[async_trait::async_trait]
pub trait S3Uploader: Send + Sync {
    async fn upload(&self, bucket: &str, key: &str, body: Vec<u8>) -> Result<(), anyhow::Error>;
}

pub struct DefaultS3Uploader {
    client: Client,
}

impl DefaultS3Uploader {
    pub async fn new(region: &str) -> Self {
        let config = aws_config::defaults(BehaviorVersion::v2024_03_28())
            .region(aws_config::Region::new(region.to_string()))
            .load()
            .await;
        let client = Client::new(&config);
        Self { client }
    }
}

#[async_trait::async_trait]
impl S3Uploader for DefaultS3Uploader {
    async fn upload(&self, bucket: &str, key: &str, body: Vec<u8>) -> Result<(), anyhow::Error> {
        self.client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(body.into())
            .content_type("application/gzip")
            .send()
            .await?;
        Ok(())
    }
}

pub struct S3Worker {
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    pub receiver: mpsc::Receiver<LogPayload>,
    pub batch_size: usize,
    pub flush_interval: Duration,
    pub dlq_path: String,
    pub uploader: Arc<dyn S3Uploader>,
}

impl S3Worker {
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
                                flush_timer.reset();
                            }
                        }
                        None => {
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
        let serialized_lines: Vec<String> = batch
            .iter()
            .filter_map(|p| serde_json::to_string(p).ok())
            .collect();
        let payload_str = serialized_lines.join("\n") + "\n";
        
        let mut encoder = GzEncoder::new(Vec::new(), FlateCompression::default());
        if let Err(e) = encoder.write_all(payload_str.as_bytes()) {
            error!("Failed to compress S3 batch: {}", e);
            return;
        }
        let compressed = match encoder.finish() {
            Ok(c) => c,
            Err(e) => {
                error!("Failed to finish compression for S3 batch: {}", e);
                return;
            }
        };

        let key = format!("{}/{}.jsonl.gz", self.prefix, Uuid::new_v4());
        
        let mut attempt = 0;
        let mut success = false;

        while attempt < 5 {
            match self.uploader.upload(&self.bucket, &key, compressed.clone()).await {
                Ok(_) => {
                    info!("Successfully uploaded batch of {} logs to s3://{}/{}", batch.len(), self.bucket, key);
                    success = true;
                    break;
                }
                Err(e) => {
                    error!("Failed to upload to S3 (attempt {}/5): {}", attempt + 1, e);
                    attempt += 1;
                    tokio::time::sleep(Duration::from_millis(1000 * attempt as u64)).await;
                }
            }
        }

        if !success {
            error!("Failed to upload to S3 after 5 attempts, writing to DLQ ({})", self.dlq_path);
            if let Err(e) = self.write_to_dlq(batch).await {
                error!("Failed to write S3 batch to DLQ: {}", e);
            }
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
