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

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct LogPayload {
    pub app: String,
    pub level: String,
    pub message: String,
    #[serde(flatten)]
    pub extra: std::collections::HashMap<String, serde_json::Value>,
}

/// Key: the webhook URL — sender side of the bounded channel for that worker.
pub type WebhookChannels = HashMap<String, mpsc::Sender<LogPayload>>;

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<AppConfig>,
    pub metrics: Arc<AppMetrics>,
    pub webhook_channels: Arc<WebhookChannels>,
}

pub fn app_router(
    config: Arc<AppConfig>,
    metrics: Arc<AppMetrics>,
    webhook_channels: Arc<WebhookChannels>,
) -> Router {
    Router::new()
        .route("/ingest", post(ingest_handler))
        .route("/health", get(health_handler))
        .route("/metrics", get(metrics_handler))
        .with_state(AppState { config, metrics, webhook_channels })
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
        }
    }
}

async fn ingest_handler(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<LogPayload>,
) -> impl IntoResponse {
    state.metrics.logs_ingested_total.fetch_add(1, Ordering::Relaxed);

    // Auth check
    if let Some(token) = &state.config.server.auth_token {
        let auth_header = headers.get("authorization").and_then(|h| h.to_str().ok());
        let expected = format!("Bearer {}", token);
        if auth_header != Some(&expected) {
            return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
        }
    }

    if payload.app.is_empty() || payload.level.is_empty() {
        return (StatusCode::BAD_REQUEST, "Missing required fields (app, level)").into_response();
    }

    // Apply PII masking rules before routing to any sink.
    let payload = apply_masks(&payload, &state.config.mask_rules);

    let mut routed = false;
    for route in &state.config.routes {
        if route.filter.matches(&payload) {
            routed = true;
            state.metrics.logs_routed_total.fetch_add(1, Ordering::Relaxed);
            match &route.sink {
                Sink::Stdout => {
                    info!("Routing to stdout: {:?}", payload);
                }
                Sink::LocalFile { path } => {
                    info!("Routing to file ({}): {:?}", path, payload);
                }
                Sink::HttpWebhook { url, .. } => {
                    // Send into the bounded channel for this URL's background worker.
                    if let Some(tx) = state.webhook_channels.get(url) {
                        if let Err(e) = tx.try_send(payload.clone()) {
                            error!("Webhook queue full for {}, dropping log: {}", url, e);
                            state.metrics.logs_dropped_total.fetch_add(1, Ordering::Relaxed);
                        }
                    } else {
                        error!("No worker found for webhook URL: {}", url);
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
            server: ServerConfig { host: "127.0.0.1".into(), port: 8080, auth_token: None, dlq_path: "dlq.jsonl".into() },
            routes: vec![
                Route {
                    name: "test".into(),
                    filter: Filter::FieldEquals { field: "level".into(), value: "error".into() },
                    sink: Sink::Stdout,
                }
            ],
            mask_rules: vec![],
        })
    }

    fn test_app() -> Router {
        app_router(test_config(), Arc::new(AppMetrics::new()), Arc::new(HashMap::new()))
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
}
