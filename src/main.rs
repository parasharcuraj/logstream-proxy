use std::sync::Arc;
use std::net::SocketAddr;
use tracing::info;
use logstream_proxy::api::app_router;
use logstream_proxy::config::{AppConfig, ServerConfig};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();

    // Default config for running directly
    let config = Arc::new(AppConfig {
        server: ServerConfig { host: "0.0.0.0".into(), port: 8080 },
        routes: vec![],
    });

    info!("Starting LogStream Proxy on {}:{}", config.server.host, config.server.port);

    let app = app_router(config.clone());
    let addr = SocketAddr::from(([0, 0, 0, 0], config.server.port));
    
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}
