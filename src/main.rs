use async_trait::async_trait;
use clap::{Parser, Subcommand};
use logstream_proxy::api::app_router;
use logstream_proxy::batch::WebhookWorker;
use logstream_proxy::config::{AppConfig, Sink};
use logstream_proxy::metrics::AppMetrics;
use logstream_proxy::s3::{DefaultS3Uploader, S3Worker};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{error, info};

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Cli {
    #[arg(short, long, default_value = "config.toml")]
    config: String,
    #[arg(long, default_value_t = 50)]
    batch_size: usize,
    #[arg(long, default_value_t = 2)]
    flush_secs: u64,
    #[arg(long, default_value_t = 1000)]
    queue_capacity: usize,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand, Debug, PartialEq)]
enum Commands {
    /// Start the proxy server (default)
    Serve,
    /// Replay logs from the Dead Letter Queue
    Replay {
        #[arg(long, default_value = "dlq.jsonl")]
        dlq: String,
    },
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    tracing::info!("Shutdown signal received, starting graceful shutdown");
}

#[async_trait]
trait DlqReplayClient: Send + Sync {
    async fn send(
        &self,
        ingest_url: &str,
        auth_token: &Option<String>,
        payload: serde_json::Value,
    ) -> bool;
}

struct ReqwestDlqReplayClient;

#[async_trait]
impl DlqReplayClient for ReqwestDlqReplayClient {
    async fn send(
        &self,
        ingest_url: &str,
        auth_token: &Option<String>,
        payload: serde_json::Value,
    ) -> bool {
        let client = reqwest::Client::new();
        let mut req = client.post(ingest_url).json(&payload);
        if let Some(token) = auth_token {
            req = req.header("authorization", format!("Bearer {}", token));
        }

        match req.send().await {
            Ok(resp) => resp.status().is_success(),
            Err(_) => false,
        }
    }
}

async fn replay_dlq_file(
    path: &str,
    ingest_url: &str,
    auth_token: &Option<String>,
    client: &impl DlqReplayClient,
) -> usize {
    use std::io::{BufRead, BufReader};
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(e) => {
            error!("Could not open DLQ file {}: {}", path, e);
            return 0;
        }
    };

    let reader = BufReader::new(file);
    let mut count = 0usize;

    for line in reader.lines() {
        if let Ok(content) = line {
            let Ok(payload) = serde_json::from_str::<serde_json::Value>(&content) else {
                continue;
            };
            if client.send(ingest_url, auth_token, payload).await {
                count += 1;
            }
        }
    }

    count
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().json().init();
    let cli = Cli::parse();
    let config = match AppConfig::load(&cli.config) {
        Ok(c) => Arc::new(c),
        Err(e) => {
            error!("Failed to load configuration from {}: {}", cli.config, e);
            std::process::exit(1);
        }
    };
    let metrics = Arc::new(AppMetrics::new());
    if let Some(Commands::Replay { dlq }) = cli.command {
        info!("Starting DLQ replay from file: {}", dlq);
        let ingest_url = format!("http://127.0.0.1:{}/ingest", config.server.port);
        let count = replay_dlq_file(
            &dlq,
            &ingest_url,
            &config.server.auth_token,
            &ReqwestDlqReplayClient,
        )
        .await;
        if count > 0 {
            info!("Successfully replayed {} logs.", count);
            let _ = std::fs::remove_file(&dlq);
            info!("Removed DLQ file after successful replay.");
        } else {
            error!("No logs replayed from DLQ file: {}", dlq);
        }
        return Ok(());
    }

    let mut webhook_channels = HashMap::new();
    let mut s3_channels = HashMap::new();
    let worker_handles = Arc::new(std::sync::Mutex::new(Vec::new()));

    for route in &config.routes {
        for sink in &route.sinks {
            match sink {
                Sink::HttpWebhook {
                    url,
                    bearer_token,
                    compression,
                } => {
                    if webhook_channels.contains_key(url) {
                        continue;
                    }
                    let (tx, rx) = mpsc::channel(cli.queue_capacity);
                    let worker = WebhookWorker {
                        url: url.clone(),
                        token: bearer_token.clone(),
                        compression: *compression,
                        receiver: rx,
                        batch_size: cli.batch_size,
                        flush_interval: tokio::time::Duration::from_secs(cli.flush_secs),
                        dlq_path: config.server.dlq_path.clone(),
                        retry_delay: tokio::time::Duration::from_millis(500),
                        sender: std::sync::Arc::new(logstream_proxy::batch::ReqwestSender::new()),
                        consecutive_failures: 0,
                        circuit_open_until: None,
                    };
                    info!("Spawning batch worker for webhook: {}", url);
                    worker_handles
                        .lock()
                        .unwrap()
                        .push(tokio::spawn(worker.run()));
                    webhook_channels.insert(url.clone(), tx);
                }
                Sink::S3 {
                    bucket,
                    prefix,
                    region,
                } => {
                    let key = format!("s3://{}/{}", bucket, prefix);
                    if s3_channels.contains_key(&key) {
                        continue;
                    }
                    let (tx, rx) = mpsc::channel(cli.queue_capacity);
                    let worker = S3Worker {
                        bucket: bucket.clone(),
                        prefix: prefix.clone(),
                        region: region.clone(),
                        receiver: rx,
                        batch_size: cli.batch_size * 10, // larger batches for S3
                        flush_interval: tokio::time::Duration::from_secs(cli.flush_secs * 5),
                        dlq_path: config.server.dlq_path.clone(),
                        uploader: Arc::new(DefaultS3Uploader::new(region).await),
                    };
                    info!("Spawning batch worker for S3: {}", key);
                    worker_handles
                        .lock()
                        .unwrap()
                        .push(tokio::spawn(worker.run()));
                    s3_channels.insert(key, tx);
                }
                _ => {}
            }
        }
    }

    let shared_config = Arc::new(std::sync::RwLock::new(config.clone()));
    let shared_webhook_channels = Arc::new(std::sync::RwLock::new(webhook_channels));
    let shared_s3_channels = Arc::new(std::sync::RwLock::new(s3_channels));

    let mut transformers = HashMap::new();
    for route in &config.routes {
        if let Some(wasm_file) = &route.wasm_transform {
            if !transformers.contains_key(wasm_file) {
                match logstream_proxy::wasm::WasmTransformer::new(wasm_file) {
                    Ok(t) => {
                        transformers.insert(wasm_file.clone(), Arc::new(t));
                    }
                    Err(e) => {
                        error!("Failed to load wasm transform {}: {}", wasm_file, e);
                    }
                }
            }
        }
    }
    let wasm_transformers = Arc::new(transformers);

    let rate_limiter = Arc::new(
        logstream_proxy::rate_limiter::RateLimiter::new_with_optional_redis(
            config.server.redis_url.as_deref(),
            config.server.rate_limit_capacity,
            config.server.rate_limit_rate,
        ),
    );

    info!(
        "Starting LogStream Proxy on {}:{}",
        config.server.host, config.server.port
    );

    let app = app_router(
        shared_config.clone(),
        metrics,
        shared_webhook_channels.clone(),
        shared_s3_channels.clone(),
        rate_limiter,
        wasm_transformers,
    );
    let host: std::net::IpAddr = config.server.host.parse().unwrap_or_else(|_| {
        error!("Invalid host IP: {}", config.server.host);
        std::process::exit(1);
    });

    let addr = SocketAddr::from((host, config.server.port));
    let listener = tokio::net::TcpListener::bind(&addr).await?;

    info!("Listening on {}", addr);
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    info!("HTTP server shut down. Draining queues...");
    shared_webhook_channels.write().unwrap().clear();
    shared_s3_channels.write().unwrap().clear();

    let handles = {
        let mut guard = worker_handles.lock().unwrap();
        std::mem::take(&mut *guard)
    };

    for handle in handles {
        let _ = handle.await;
    }

    info!("All queues drained. Exiting.");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;
    use std::sync::{Arc, Mutex};

    #[test]
    fn verify_cli() {
        Cli::command().debug_assert();
    }

    struct MockReplayClient {
        payloads: Arc<Mutex<Vec<serde_json::Value>>>,
        fail: bool,
    }

    #[async_trait]
    impl DlqReplayClient for MockReplayClient {
        async fn send(
            &self,
            _ingest_url: &str,
            _auth_token: &Option<String>,
            payload: serde_json::Value,
        ) -> bool {
            if self.fail {
                return false;
            }
            self.payloads.lock().unwrap().push(payload);
            true
        }
    }

    #[tokio::test]
    async fn replay_file_replays_each_json_line() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        let mut file = NamedTempFile::new().unwrap();
        writeln!(
            file,
            "{{\"app\":\"api\",\"level\":\"info\",\"message\":\"one\"}}"
        )
        .unwrap();
        writeln!(
            file,
            "{{\"app\":\"api\",\"level\":\"warn\",\"message\":\"two\"}}"
        )
        .unwrap();
        let path = file.path().to_string_lossy().to_string();

        let client = MockReplayClient {
            payloads: Arc::new(Mutex::new(Vec::new())),
            fail: false,
        };
        let count = replay_dlq_file(&path, "http://127.0.0.1:8080/ingest", &None, &client).await;

        assert_eq!(count, 2);
        assert_eq!(client.payloads.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn replay_file_ignores_invalid_lines_and_counts_only_successful_sends() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        let mut file = NamedTempFile::new().unwrap();
        writeln!(
            file,
            "{{\"app\":\"api\",\"level\":\"info\",\"message\":\"one\"}}"
        )
        .unwrap();
        writeln!(file, "not-json-line").unwrap();
        writeln!(
            file,
            "{{\"app\":\"api\",\"level\":\"warn\",\"message\":\"two\"}}"
        )
        .unwrap();
        let path = file.path().to_string_lossy().to_string();

        let client = MockReplayClient {
            payloads: Arc::new(Mutex::new(Vec::new())),
            fail: false,
        };
        let count = replay_dlq_file(
            &path,
            "http://127.0.0.1:8080/ingest",
            &Some("auth-token".into()),
            &client,
        )
        .await;

        assert_eq!(count, 2);
        assert_eq!(client.payloads.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn replay_file_returns_zero_when_send_fails() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        let mut file = NamedTempFile::new().unwrap();
        writeln!(
            file,
            "{{\"app\":\"api\",\"level\":\"error\",\"message\":\"one\"}}"
        )
        .unwrap();
        let path = file.path().to_string_lossy().to_string();

        let client = MockReplayClient {
            payloads: Arc::new(Mutex::new(Vec::new())),
            fail: true,
        };
        let count = replay_dlq_file(&path, "http://127.0.0.1:8080/ingest", &None, &client).await;

        assert_eq!(count, 0);
        assert_eq!(client.payloads.lock().unwrap().len(), 0);
    }
}
