use axum::{
    extract::{Json, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
    Router,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use crate::config::{AppConfig, Filter, Sink};
use crate::masking::apply_masks;
use crate::metrics::AppMetrics;
use tracing::{info, warn, error};
use regex::Regex;
use std::sync::atomic::Ordering;
use tokio::sync::mpsc;

use validator::Validate;

#[derive(Debug, Deserialize, Serialize, Clone, Validate)]
pub struct LogPayload {
    #[validate(length(min = 1, message = "app field cannot be empty"))]
    pub app: String,
    #[validate(length(min = 1, message = "level field cannot be empty"))]
    pub level: String,
    pub message: String,
    #[serde(flatten)]
    pub extra: std::collections::HashMap<String, serde_json::Value>,
}

use crate::rate_limiter::RateLimiter;

/// Key: the webhook URL — sender side of the bounded channel for that worker.
pub type WebhookChannels = HashMap<String, mpsc::Sender<LogPayload>>;
/// Key: the s3 bucket name — sender side of the bounded channel for that worker.
pub type S3Channels = HashMap<String, mpsc::Sender<LogPayload>>;

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<std::sync::RwLock<Arc<AppConfig>>>,
    pub metrics: Arc<AppMetrics>,
    pub webhook_channels: Arc<std::sync::RwLock<WebhookChannels>>,
    pub s3_channels: Arc<std::sync::RwLock<S3Channels>>,
    pub rate_limiter: Arc<RateLimiter>,
}

pub fn app_router(
    config: Arc<std::sync::RwLock<Arc<AppConfig>>>,
    metrics: Arc<AppMetrics>,
    webhook_channels: Arc<std::sync::RwLock<WebhookChannels>>,
    s3_channels: Arc<std::sync::RwLock<S3Channels>>,
    rate_limiter: Arc<RateLimiter>,
) -> Router {
    Router::new()
        .route("/ingest", post(ingest_handler))
        .route("/health", get(health_handler))
        .route("/metrics", get(metrics_handler))
        .with_state(AppState { config, metrics, webhook_channels, s3_channels, rate_limiter })
}

async fn metrics_handler(State(state): State<AppState>) -> String {
    state.metrics.render_prometheus()
}

async fn health_handler() -> impl IntoResponse {
    (StatusCode::OK, "OK")
}

impl Filter {
    pub fn matches(&self, payload: &LogPayload) -> bool {
        match self {
            Filter::MatchAll => true,
            Filter::FieldEquals { field, value } => {
                let actual = match field.as_str() {
                    "app" => Some(payload.app.clone()),
                    "level" => Some(payload.level.clone()),
                    "message" => Some(payload.message.clone()),
                    _ => payload.extra.get(field).and_then(|v| v.as_str()).map(|s| s.to_string()),
                };
                actual.map(|v| v == *value).unwrap_or(false)
            }
            Filter::FieldContains { field, substring } => {
                let actual = match field.as_str() {
                    "app" => Some(payload.app.clone()),
                    "level" => Some(payload.level.clone()),
                    "message" => Some(payload.message.clone()),
                    _ => payload.extra.get(field).and_then(|v| v.as_str()).map(|s| s.to_string()),
                };
                actual.map(|v| v.contains(substring)).unwrap_or(false)
            }
            Filter::RegexMatch { field, pattern } => {
                let actual = match field.as_str() {
                    "app" => Some(payload.app.clone()),
                    "level" => Some(payload.level.clone()),
                    "message" => Some(payload.message.clone()),
                    _ => payload.extra.get(field).and_then(|v| v.as_str()).map(|s| s.to_string()),
                };
                actual.and_then(|v| Regex::new(pattern).ok().map(|re| re.is_match(&v))).unwrap_or(false)
            }
            Filter::And { filters } => {
                filters.iter().all(|f| f.matches(payload))
            }
            Filter::Or { filters } => {
                filters.iter().any(|f| f.matches(payload))
            }
            Filter::Not { filter } => {
                !filter.matches(payload)
            }
        }
    }
}

#[axum::debug_handler]
async fn ingest_handler(
    State(state): State<AppState>,
    axum::extract::ConnectInfo(addr): axum::extract::ConnectInfo<std::net::SocketAddr>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<LogPayload>,
) -> impl IntoResponse {
    let ip = addr.ip();

    if !state.rate_limiter.acquire(ip) {
        warn!("Rate limit exceeded for IP: {}", ip);
        return (StatusCode::TOO_MANY_REQUESTS, "Too Many Requests").into_response();
    }

    let current_config = {
        let lock = state.config.read().unwrap();
        Arc::clone(&*lock)
    };

    state.metrics.logs_ingested_total.fetch_add(1, Ordering::Relaxed);

    // Auth check
    if let Some(token) = &current_config.server.auth_token {
        let auth_header = headers.get("authorization").and_then(|h| h.to_str().ok());
        let expected = format!("Bearer {}", token);
        if auth_header != Some(&expected) {
            return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
        }
    }

    if let Err(e) = payload.validate() {
        let err_body = serde_json::json!({
            "error": "Validation failed",
            "details": e.to_string()
        });
        return (StatusCode::BAD_REQUEST, axum::Json(err_body)).into_response();
    }

    // Apply PII masking rules before routing to any sink.
    let payload = apply_masks(&payload, &current_config.mask_rules);

    let mut routed = false;
    for route in &current_config.routes {
        if route.filter.matches(&payload) {
            routed = true;
            for sink in &route.sinks {
                state.metrics.logs_routed_total.fetch_add(1, Ordering::Relaxed);
                match sink {
                    Sink::Stdout => {
                        info!("Routing to stdout: {:?}", payload);
                    }
                    Sink::LocalFile { path } => {
                        info!("Routing to file ({}): {:?}", path, payload);
                    }
                    Sink::HttpWebhook { url, .. } => {
                        let tx_opt = {
                            let channels = state.webhook_channels.read().unwrap();
                            channels.get(url).cloned()
                        };
                        // Send into the bounded channel for this URL's background worker.
                        if let Some(tx) = tx_opt {
                            if let Err(e) = tx.try_send(payload.clone()) {
                                error!("Webhook queue full for {}, dropping log: {}", url, e);
                                state.metrics.logs_dropped_total.fetch_add(1, Ordering::Relaxed);
                            }
                        } else {
                            error!("No worker found for webhook URL: {}", url);
                        }
                    }
                    Sink::S3 { bucket, prefix, .. } => {
                        let key = format!("s3://{}/{}", bucket, prefix);
                        let tx_opt = {
                            let channels = state.s3_channels.read().unwrap();
                            channels.get(&key).cloned()
                        };
                        if let Some(tx) = tx_opt {
                            if let Err(e) = tx.try_send(payload.clone()) {
                                error!("S3 queue full for {}, dropping log: {}", key, e);
                                state.metrics.logs_dropped_total.fetch_add(1, Ordering::Relaxed);
                            }
                        } else {
                            error!("No worker found for S3 key: {}", key);
                        }
                    }
                }
            }
        }
    }

    if !routed {
        state.metrics.logs_dropped_total.fetch_add(1, Ordering::Relaxed);
        warn!("Log dropped (no matching route): {:?}", payload);
    }

    (StatusCode::ACCEPTED, "Log accepted").into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    
    use tower::util::ServiceExt;
    use crate::config::{ServerConfig, Route};
    use crate::metrics::AppMetrics;

    fn test_config() -> Arc<AppConfig> {
        Arc::new(AppConfig {
            server: ServerConfig { host: "127.0.0.1".into(), port: 8080, auth_token: None, dlq_path: "dlq.jsonl".into(), rate_limit_capacity: 100.0, rate_limit_rate: 10.0 },
            routes: vec![
                Route {
                    name: "test".into(),
                    filter: Filter::FieldEquals { field: "level".into(), value: "error".into() },
                    sinks: vec![Sink::Stdout],
                }
            ],
            mask_rules: vec![],
        })
    }

    fn test_app() -> Router {
        app_router(
            Arc::new(std::sync::RwLock::new(test_config())),
            Arc::new(AppMetrics::new()),
            Arc::new(std::sync::RwLock::new(HashMap::new())),
            Arc::new(std::sync::RwLock::new(HashMap::new())),
            Arc::new(RateLimiter::new(100.0, 10.0)),
        )
    }

    #[tokio::test]
    async fn test_ingest_valid_payload() {
        let app = test_app();

        let payload = serde_json::json!({
            "app": "auth-service",
            "level": "error",
            "message": "User failed to login"
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ingest")
                    .header("content-type", "application/json")
                    .extension(axum::extract::ConnectInfo(std::net::SocketAddr::from(([127, 0, 0, 1], 8080))))
                    .body(Body::from(payload.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::ACCEPTED);
    }

    #[tokio::test]
    async fn test_ingest_missing_fields() {
        let app = test_app();

        let payload = serde_json::json!({
            "app": "",
            "level": "",
            "message": "User logged in"
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ingest")
                    .header("content-type", "application/json")
                    .extension(axum::extract::ConnectInfo(std::net::SocketAddr::from(([127, 0, 0, 1], 8080))))
                    .body(Body::from(payload.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn test_filter_matches() {
        let payload = LogPayload {
            app: "auth".into(),
            level: "info".into(),
            message: "msg".into(),
            extra: std::collections::HashMap::new(),
        };

        let filter_all = Filter::MatchAll;
        assert!(filter_all.matches(&payload));

        let filter_app = Filter::FieldEquals { field: "app".into(), value: "auth".into() };
        assert!(filter_app.matches(&payload));

        let filter_level = Filter::FieldEquals { field: "level".into(), value: "error".into() };
        assert!(!filter_level.matches(&payload));
    }

    #[tokio::test]
    async fn test_health_endpoint_returns_ok() {
        let app = test_app();

        let response = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_rate_limiting_enforced() {
        let config = Arc::new(std::sync::RwLock::new(test_config()));
        let limiter = Arc::new(RateLimiter::new(1.0, 0.0));
        let app = app_router(config, Arc::new(AppMetrics::new()), Arc::new(std::sync::RwLock::new(HashMap::new())),
            Arc::new(std::sync::RwLock::new(HashMap::new())), limiter);

        let req_body = serde_json::json!({
            "app": "auth-service",
            "level": "error",
            "message": "User failed to login"
        });

        let response1 = app.clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ingest")
                    .header("content-type", "application/json")
                    .extension(axum::extract::ConnectInfo(std::net::SocketAddr::from(([127, 0, 0, 1], 8080))))
                    .body(Body::from(req_body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response1.status(), StatusCode::ACCEPTED);

        let response2 = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ingest")
                    .header("content-type", "application/json")
                    .extension(axum::extract::ConnectInfo(std::net::SocketAddr::from(([127, 0, 0, 1], 8080))))
                    .body(Body::from(req_body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response2.status(), StatusCode::TOO_MANY_REQUESTS);
    }
}
