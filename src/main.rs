use std::sync::Arc;
use std::net::SocketAddr;
use tracing::{info, error};
use clap::Parser;
use logstream_proxy::api::app_router;
use logstream_proxy::config::AppConfig;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Cli {
    /// Path to the configuration file
    #[arg(short, long, default_value = "config.toml")]
    config: String,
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

    info!("Starting LogStream Proxy on {}:{}", config.server.host, config.server.port);

    let metrics = Arc::new(logstream_proxy::metrics::AppMetrics::new());
    let app = app_router(config.clone(), metrics);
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
