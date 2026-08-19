use std::collections::HashMap;
use std::sync::Arc;
use std::net::SocketAddr;
use tracing::{info, error};
use clap::Parser;
use tokio::sync::mpsc;
use logstream_proxy::api::app_router;
use logstream_proxy::batch::WebhookWorker;
use logstream_proxy::config::{AppConfig, Sink};
use logstream_proxy::metrics::AppMetrics;
use tokio::time::Duration;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Cli {
    /// Path to the configuration file
    #[arg(short, long, default_value = "config.toml")]
    config: String,

    /// Max logs per webhook batch before flushing
    #[arg(long, default_value_t = 50)]
    batch_size: usize,

    /// Max seconds to hold a batch before flushing (even if not full)
    #[arg(long, default_value_t = 2)]
    flush_secs: u64,

    /// Bounded channel capacity per webhook worker
    #[arg(long, default_value_t = 1000)]
    queue_capacity: usize,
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

    // Spin up one background WebhookWorker per unique webhook URL found in routes.
    let mut webhook_channels = HashMap::new();
    for route in &config.routes {
        for sink in &route.sinks {
            if let Sink::HttpWebhook { url, bearer_token } = sink {
                if webhook_channels.contains_key(url) {
                    continue; // Already spawned a worker for this URL
                }
                let (tx, rx) = mpsc::channel(cli.queue_capacity);
                let worker = WebhookWorker {
                    url: url.clone(),
                    token: bearer_token.clone(),
                    receiver: rx,
                    batch_size: cli.batch_size,
                    flush_interval: tokio::time::Duration::from_secs(cli.flush_secs),
                    dlq_path: config.server.dlq_path.clone(),
                    retry_delay: tokio::time::Duration::from_millis(500),
                    sender: std::sync::Arc::new(logstream_proxy::batch::ReqwestSender::new()),
                };
                info!("Spawning batch worker for webhook: {}", url);
                tokio::spawn(worker.run());
                webhook_channels.insert(url.clone(), tx);
            }
        }
    }

    let shared_config = Arc::new(std::sync::RwLock::new(config.clone()));
    let shared_channels = Arc::new(std::sync::RwLock::new(webhook_channels));

    let watcher_config_path = cli.config.clone();
    let watcher_config = shared_config.clone();
    let watcher_channels = shared_channels.clone();
    let cli_batch_size = cli.batch_size;
    let cli_flush_secs = cli.flush_secs;
    let cli_queue_capacity = cli.queue_capacity;

    let mut watcher = notify::recommended_watcher(move |res: Result<notify::Event, notify::Error>| {
        if let Ok(event) = res {
            if event.kind.is_modify() {
                info!("Configuration file changed, reloading...");
                match AppConfig::load(&watcher_config_path) {
                    Ok(new_config) => {
                        let new_config = Arc::new(new_config);
                        {
                            let mut lock = watcher_config.write().unwrap();
                            *lock = new_config.clone();
                        }
                        info!("Configuration reloaded successfully!");

                        let mut channels = watcher_channels.write().unwrap();
                        for route in &new_config.routes {
                            for sink in &route.sinks {
                                if let Sink::HttpWebhook { url, bearer_token } = sink {
                                    if !channels.contains_key(url) {
                                        let (worker_tx, worker_rx) = mpsc::channel(cli_queue_capacity);
                                        let worker = WebhookWorker {
                                            url: url.clone(),
                                            token: bearer_token.clone(),
                                            receiver: worker_rx,
                                            batch_size: cli_batch_size,
                                            flush_interval: tokio::time::Duration::from_secs(cli_flush_secs),
                                            dlq_path: new_config.server.dlq_path.clone(),
                                            retry_delay: tokio::time::Duration::from_millis(500),
                                            sender: std::sync::Arc::new(logstream_proxy::batch::ReqwestSender::new()),
                                        };
                                        info!("Spawning batch worker for new webhook: {}", url);
                                        tokio::spawn(worker.run());
                                        channels.insert(url.clone(), worker_tx);
                                    }
                                }
                            }
                        }
                    }
                    Err(e) => {
                        error!("Failed to reload configuration: {}", e);
                    }
                }
            }
        }
    })?;

    use notify::Watcher;
    watcher.watch(std::path::Path::new(&cli.config), notify::RecursiveMode::NonRecursive)?;
    let _watcher = watcher;

    let rate_limiter = Arc::new(logstream_proxy::rate_limiter::RateLimiter::new(
        config.server.rate_limit_capacity,
        config.server.rate_limit_rate,
    ));

    info!("Starting LogStream Proxy on {}:{}", config.server.host, config.server.port);

    let app = app_router(shared_config.clone(), metrics, shared_channels.clone(), rate_limiter);
    let host: std::net::IpAddr = config.server.host.parse().unwrap_or_else(|_| {
        error!("Invalid host IP: {}", config.server.host);
        std::process::exit(1);
    });

    let addr = SocketAddr::from((host, config.server.port));
    let listener = tokio::net::TcpListener::bind(&addr).await?;

    info!("Listening on {}", addr);
    axum::serve(listener, app).await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn verify_cli() {
        Cli::command().debug_assert();
    }
}
