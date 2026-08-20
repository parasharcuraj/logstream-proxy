use crate::api::LogPayload;
#[cfg(feature = "s3")]
use aws_config::BehaviorVersion;
#[cfg(feature = "s3")]
use aws_sdk_s3::Client;
use flate2::Compression as FlateCompression;
use flate2::write::GzEncoder;
use std::io::Write;
use std::sync::Arc;
use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tracing::{error, info};
use uuid::Uuid;

#[async_trait::async_trait]
pub trait S3Uploader: Send + Sync {
    async fn upload(&self, bucket: &str, key: &str, body: Vec<u8>) -> Result<(), anyhow::Error>;
}

#[cfg(feature = "s3")]
pub struct DefaultS3Uploader {
    client: Client,
}

#[cfg(not(feature = "s3"))]
#[derive(Debug)]
pub struct DefaultS3Uploader;

impl DefaultS3Uploader {
    #[cfg(feature = "s3")]
    pub async fn new(region: &str) -> Self {
        let config = aws_config::defaults(BehaviorVersion::v2024_03_28())
            .region(aws_config::Region::new(region.to_string()))
            .load()
            .await;
        let client = Client::new(&config);
        Self { client }
    }

    #[cfg(not(feature = "s3"))]
    pub async fn new(_region: &str) -> Self {
        Self
    }
}

#[cfg(feature = "s3")]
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

#[cfg(not(feature = "s3"))]
#[async_trait::async_trait]
impl S3Uploader for DefaultS3Uploader {
    async fn upload(&self, _bucket: &str, _key: &str, _body: Vec<u8>) -> Result<(), anyhow::Error> {
        Err(anyhow::anyhow!(
            "S3 support is disabled. Enable the `s3` feature."
        ))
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
            match self
                .uploader
                .upload(&self.bucket, &key, compressed.clone())
                .await
            {
                Ok(_) => {
                    info!(
                        "Successfully uploaded batch of {} logs to s3://{}/{}",
                        batch.len(),
                        self.bucket,
                        key
                    );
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
            error!(
                "Failed to upload to S3 after 5 attempts, writing to DLQ ({})",
                self.dlq_path
            );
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use tempfile::NamedTempFile;

    type MockUploadRecord = (String, String, Vec<u8>);
    type MockUploadStore = Arc<Mutex<Vec<MockUploadRecord>>>;

    struct MockUploader {
        received: MockUploadStore,
        fail: bool,
    }

    #[async_trait::async_trait]
    impl S3Uploader for MockUploader {
        async fn upload(
            &self,
            bucket: &str,
            key: &str,
            body: Vec<u8>,
        ) -> Result<(), anyhow::Error> {
            if self.fail {
                return Err(anyhow::anyhow!("simulated S3 failure"));
            }
            self.received
                .lock()
                .unwrap()
                .push((bucket.to_string(), key.to_string(), body));
            Ok(())
        }
    }

    fn make_payload(message: &str) -> LogPayload {
        LogPayload {
            app: "test-app".to_string(),
            level: "info".to_string(),
            message: message.to_string(),
            extra: HashMap::new(),
        }
    }

    #[tokio::test]
    async fn worker_uploads_batch_with_mock_uploader() {
        let (tx, rx) = mpsc::channel(10);
        let uploader = Arc::new(MockUploader {
            received: Arc::new(Mutex::new(Vec::new())),
            fail: false,
        });
        let worker = S3Worker {
            bucket: "logs-bucket".to_string(),
            prefix: "events".to_string(),
            region: "us-east-1".to_string(),
            receiver: rx,
            batch_size: 2,
            flush_interval: Duration::from_secs(60),
            dlq_path: "dlq.jsonl".to_string(),
            uploader: uploader.clone(),
        };

        tokio::spawn(async move { worker.run().await });

        tx.send(make_payload("hello")).await.unwrap();
        tx.send(make_payload("world")).await.unwrap();

        tokio::time::sleep(Duration::from_millis(250)).await;
        let observed = uploader.received.lock().unwrap();
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].0, "logs-bucket");
        let mut decoder = flate2::read::GzDecoder::new(&observed[0].2[..]);
        let mut decoded = String::new();
        std::io::Read::read_to_string(&mut decoder, &mut decoded).unwrap();
        assert!(decoded.contains("\"app\":\"test-app\""));
    }

    #[tokio::test]
    async fn worker_writes_to_dlq_when_upload_fails() {
        let (tx, rx) = mpsc::channel(10);
        let dlq_file = NamedTempFile::new().unwrap();
        let uploader = Arc::new(MockUploader {
            received: Arc::new(Mutex::new(Vec::new())),
            fail: true,
        });
        let worker = S3Worker {
            bucket: "logs-bucket".to_string(),
            prefix: "events".to_string(),
            region: "us-east-1".to_string(),
            receiver: rx,
            batch_size: 1,
            flush_interval: Duration::from_secs(60),
            dlq_path: dlq_file.path().to_str().unwrap().to_string(),
            uploader: uploader.clone(),
        };

        tokio::spawn(async move { worker.run().await });
        tx.send(make_payload("failed")).await.unwrap();

        let mut content = String::new();
        drop(tx);
        for _ in 0..220 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if let Ok(c) = std::fs::read_to_string(dlq_file.path()) {
                content = c;
                if content.contains("failed") {
                    break;
                }
            }
        }

        assert!(content.contains("failed"));
    }
}
