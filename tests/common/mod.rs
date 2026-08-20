use axum::{body::Body, http::Request};
use logstream_proxy::{
    api::{S3Channels, WebhookChannels, app_router as app_router_with_wasm},
    config::{AppConfig, Filter, Route, ServerConfig},
    metrics::AppMetrics,
    rate_limiter::RateLimiter,
};
use std::collections::HashMap;
use std::sync::Arc;

pub fn empty_channels() -> Arc<std::sync::RwLock<WebhookChannels>> {
    Arc::new(std::sync::RwLock::new(HashMap::new()))
}

pub fn empty_s3_channels() -> Arc<std::sync::RwLock<S3Channels>> {
    Arc::new(std::sync::RwLock::new(HashMap::new()))
}

pub fn app_router(
    config: Arc<std::sync::RwLock<Arc<AppConfig>>>,
    metrics: Arc<AppMetrics>,
    webhook_channels: Arc<std::sync::RwLock<WebhookChannels>>,
    rate_limiter: Arc<RateLimiter>,
) -> axum::Router {
    app_router_with_wasm(
        config,
        metrics,
        webhook_channels,
        empty_s3_channels(),
        rate_limiter,
        Arc::new(HashMap::new()),
    )
}

pub fn make_route(filter: Filter, sink: logstream_proxy::config::Sink) -> Route {
    Route {
        name: "test-route".into(),
        filter,
        sinks: vec![sink],
        wasm_transform: None,
    }
}

pub fn make_config(routes: Vec<Route>) -> Arc<AppConfig> {
    Arc::new(AppConfig {
        server: ServerConfig {
            host: "127.0.0.1".into(),
            port: 8080,
            auth_token: None,
            dlq_path: "dlq.jsonl".into(),
            rate_limit_capacity: 100.0,
            rate_limit_rate: 10.0,
            redis_url: None,
            api_keys: None,
        },
        routes,
        mask_rules: vec![],
    })
}

pub fn json_request(body: serde_json::Value) -> Request<Body> {
    use axum::extract::ConnectInfo;
    use std::net::SocketAddr;

    Request::builder()
        .method("POST")
        .uri("/ingest")
        .header("content-type", "application/json")
        .extension(ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 8080))))
        .body(Body::from(body.to_string()))
        .unwrap()
}

pub fn test_metrics() -> Arc<AppMetrics> {
    Arc::new(AppMetrics::new())
}

pub fn test_rate_limiter() -> Arc<RateLimiter> {
    Arc::new(RateLimiter::new(100.0, 10.0))
}
