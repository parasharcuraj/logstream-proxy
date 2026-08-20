use crate::config::{AppConfig, Filter, Sink};
use crate::masking::apply_masks;
use crate::metrics::AppMetrics;
use anyhow::Result;
use axum::{
    Router,
    extract::{ConnectInfo, Json, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use tracing::{error, warn};
use validator::Validate;

#[derive(Debug, Deserialize, Serialize, Clone, Validate)]
pub struct LogPayload {
    #[validate(length(min = 1, message = "app field cannot be empty"))]
    pub app: String,
    #[validate(length(min = 1, message = "level field cannot be empty"))]
    pub level: String,
    #[validate(length(min = 1, message = "message field cannot be empty"))]
    pub message: String,
    #[serde(flatten)]
    pub extra: std::collections::HashMap<String, serde_json::Value>,
}

use crate::rate_limiter::RateLimiter;

pub type WebhookChannels = HashMap<String, mpsc::Sender<LogPayload>>;
pub type S3Channels = HashMap<String, mpsc::Sender<LogPayload>>;

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<std::sync::RwLock<Arc<AppConfig>>>,
    pub metrics: Arc<AppMetrics>,
    pub webhook_channels: Arc<std::sync::RwLock<WebhookChannels>>,
    pub s3_channels: Arc<std::sync::RwLock<S3Channels>>,
    pub rate_limiter: Arc<RateLimiter>,
    pub wasm_transformers: Arc<HashMap<String, Arc<crate::wasm::WasmTransformer>>>,
}

pub fn app_router(
    config: Arc<std::sync::RwLock<Arc<AppConfig>>>,
    metrics: Arc<AppMetrics>,
    webhook_channels: Arc<std::sync::RwLock<WebhookChannels>>,
    s3_channels: Arc<std::sync::RwLock<S3Channels>>,
    rate_limiter: Arc<RateLimiter>,
    wasm_transformers: Arc<HashMap<String, Arc<crate::wasm::WasmTransformer>>>,
) -> Router {
    Router::new()
        .route("/ingest", post(ingest_handler))
        .route("/health", get(health_handler))
        .route("/metrics", get(metrics_handler))
        .with_state(AppState {
            config,
            metrics,
            webhook_channels,
            s3_channels,
            rate_limiter,
            wasm_transformers,
        })
}

async fn metrics_handler(State(state): State<AppState>) -> String {
    state.metrics.render_prometheus()
}

async fn health_handler() -> &'static str {
    "OK\n"
}

impl Filter {
    fn field_value<'a>(payload: &'a LogPayload, field: &'a str) -> Option<&'a str> {
        match field {
            "app" => Some(&payload.app),
            "level" => Some(&payload.level),
            "message" => Some(&payload.message),
            _ => payload.extra.get(field).and_then(|v| v.as_str()),
        }
    }

    pub fn matches(&self, payload: &LogPayload) -> bool {
        match self {
            Filter::MatchAll => true,
            Filter::FieldEquals { field, value } => {
                Self::field_value(payload, field) == Some(value.as_str())
            }
            Filter::FieldContains { field, substring } => match Self::field_value(payload, field) {
                Some(value) => value.contains(substring),
                None => {
                    warn!("Field '{}' not found for filter match", field);
                    false
                }
            },
            Filter::RegexMatch { field, pattern } => {
                let re = match Regex::new(pattern) {
                    Ok(r) => r,
                    Err(e) => {
                        warn!("Invalid regex '{}' for field '{}': {}", pattern, field, e);
                        return false;
                    }
                };
                match Self::field_value(payload, field) {
                    Some(value) => re.is_match(value),
                    None => {
                        warn!("Field '{}' not found for filter match", field);
                        false
                    }
                }
            }
            Filter::And { filters } => filters.iter().all(|f| f.matches(payload)),
            Filter::Or { filters } => filters.iter().any(|f| f.matches(payload)),
            Filter::Not { filter } => !filter.matches(payload),
            Filter::Sample { percentage } => {
                let r: u8 = rand::random();
                (r % 100) < *percentage
            }
        }
    }
}

#[axum::debug_handler]
async fn ingest_handler(
    State(state): State<AppState>,
    ConnectInfo(addr): ConnectInfo<std::net::SocketAddr>,
    headers: axum::http::HeaderMap,
    Json(mut payload): Json<LogPayload>,
) -> impl IntoResponse {
    let ip = addr.ip();

    if !state.rate_limiter.acquire(ip).await {
        warn!("Rate limit exceeded for IP: {}", ip);
        return (StatusCode::TOO_MANY_REQUESTS, "Too Many Requests").into_response();
    }

    let current_config = {
        let lock = state.config.read().unwrap();
        Arc::clone(&*lock)
    };

    state
        .metrics
        .logs_ingested_total
        .fetch_add(1, Ordering::Relaxed);

    // Auth check
    if let Some(keys) = &current_config.server.api_keys {
        let auth_header = headers.get("authorization").and_then(|h| h.to_str().ok());
        if let Some(auth_val) = auth_header {
            if let Some(token) = auth_val.strip_prefix("Bearer ") {
                if let Some(tenant_id) = keys.get(token) {
                    payload.extra.insert(
                        "tenant_id".to_string(),
                        serde_json::Value::String(tenant_id.clone()),
                    );
                } else {
                    return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
                }
            } else {
                return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
            }
        } else {
            return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
        }
    } else if let Some(token) = &current_config.server.auth_token {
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
        return (StatusCode::BAD_REQUEST, Json(err_body)).into_response();
    }

    apply_masks(&mut payload, &current_config.mask_rules);

    let mut routed = false;
    for route in &current_config.routes {
        if route.filter.matches(&payload) {
            let mut final_payload = payload.clone();

            if let Some(wasm_file) = &route.wasm_transform {
                if let Some(transformer) = state.wasm_transformers.get(wasm_file) {
                    if let Ok(v) = serde_json::to_value(&final_payload) {
                        if let Ok(transformed) = transformer.transform(&v) {
                            if let Ok(parsed) = serde_json::from_value::<LogPayload>(transformed) {
                                final_payload = parsed;
                            }
                        }
                    }
                }
            }

            for sink in &route.sinks {
                routed = true;
                match sink {
                    Sink::Stdout => match serde_json::to_string(&final_payload) {
                        Ok(json) => println!("{}", json),
                        Err(e) => error!("Failed to serialize log for stdout sink: {}", e),
                    },
                    Sink::LocalFile { path } => {
                        if let Err(e) = write_local_file(path, &final_payload).await {
                            error!("Failed to write local_file sink {}: {}", path, e);
                        }
                    }
                    Sink::HttpWebhook { url, .. } => {
                        let tx = {
                            let channels = state.webhook_channels.read().unwrap();
                            channels.get(url).cloned()
                        };
                        if let Some(tx) = tx {
                            let _ = tx.send(final_payload.clone()).await;
                        }
                    }
                    Sink::S3 {
                        bucket,
                        prefix,
                        region: _,
                    } => {
                        let key = format!("s3://{}/{}", bucket, prefix);
                        let tx = {
                            let channels = state.s3_channels.read().unwrap();
                            channels.get(&key).cloned()
                        };
                        if let Some(tx) = tx {
                            let _ = tx.send(final_payload.clone()).await;
                        }
                    }
                }
            }
        }
    }

    if routed {
        state
            .metrics
            .logs_routed_total
            .fetch_add(1, Ordering::Relaxed);
    } else {
        state
            .metrics
            .logs_dropped_total
            .fetch_add(1, Ordering::Relaxed);
    }

    (StatusCode::ACCEPTED, "Ingested\n").into_response()
}

async fn write_local_file(path: &str, payload: &LogPayload) -> Result<()> {
    if let Some(parent) = Path::new(path).parent() {
        if !parent.as_os_str().is_empty() {
            tokio::fs::create_dir_all(parent).await?;
        }
    }

    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .await?;

    let mut output = serde_json::to_string(payload)?;
    output.push('\n');
    file.write_all(output.as_bytes()).await?;
    file.flush().await?;

    Ok(())
}
