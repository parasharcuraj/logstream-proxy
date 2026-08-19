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
                    flush_interval: Duration::from_secs(cli.flush_secs),
                    dlq_path: config.server.dlq_path.clone(),
                    retry_delay: Duration::from_millis(500),
                };
                info!("Spawning batch worker for webhook: {}", url);
                tokio::spawn(worker.run());
                webhook_channels.insert(url.clone(), tx);
            }
        }
    }

    let rate_limiter = Arc::new(logstream_proxy::rate_limiter::RateLimiter::new(
        config.server.rate_limit_capacity,
        config.server.rate_limit_rate,
    ));

    info!("Starting LogStream Proxy on {}:{}", config.server.host, config.server.port);

    let app = app_router(config.clone(), metrics, Arc::new(webhook_channels), rate_limiter);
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
