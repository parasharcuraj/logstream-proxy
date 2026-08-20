use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use logstream_proxy::{
    api::{S3Channels, WebhookChannels, app_router as app_router_with_wasm},
    config::{AppConfig, Filter, Route, ServerConfig, Sink},
    metrics::AppMetrics,
    rate_limiter::RateLimiter,
};
use std::collections::HashMap;
use std::sync::Arc;
use tower::util::ServiceExt;

fn empty_channels() -> Arc<std::sync::RwLock<WebhookChannels>> {
    Arc::new(std::sync::RwLock::new(HashMap::new()))
}

fn empty_s3_channels() -> Arc<std::sync::RwLock<S3Channels>> {
    Arc::new(std::sync::RwLock::new(HashMap::new()))
}

fn app_router(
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

// ── helpers ──────────────────────────────────────────────────────────────────

fn make_config(filter: Filter, sink: Sink) -> Arc<AppConfig> {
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
        routes: vec![Route {
            name: "test-route".into(),
            filter,
            sinks: vec![sink],
            wasm_transform: None,
        }],
        mask_rules: vec![],
    })
}

fn json_request(body: serde_json::Value) -> Request<Body> {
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

// ── /health ───────────────────────────────────────────────────────────────────

#[tokio::test]
async fn health_returns_200() {
    let config = make_config(Filter::MatchAll, Sink::Stdout);
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        Arc::new(AppMetrics::new()),
        empty_channels(),
        Arc::new(RateLimiter::new(100.0, 10.0)),
    );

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

// ── /ingest – validation ──────────────────────────────────────────────────────

#[tokio::test]
async fn ingest_rejects_invalid_auth() {
    let mut config = make_config(Filter::MatchAll, Sink::Stdout);
    Arc::get_mut(&mut config).unwrap().server.auth_token = Some("secret123".into());
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        Arc::new(AppMetrics::new()),
        empty_channels(),
        Arc::new(RateLimiter::new(100.0, 10.0)),
    );

    // No token
    let response = app
        .clone()
        .oneshot(json_request(
            serde_json::json!({"app": "a", "level": "i", "message": "m"}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    // Wrong token
    let mut req = json_request(serde_json::json!({"app": "a", "level": "i", "message": "m"}));
    req.headers_mut()
        .insert("authorization", "Bearer wrong".parse().unwrap());
    let response = app.clone().oneshot(req).await.unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    // Correct token
    let mut req = json_request(serde_json::json!({"app": "a", "level": "i", "message": "m"}));
    req.headers_mut()
        .insert("authorization", "Bearer secret123".parse().unwrap());
    let response = app.oneshot(req).await.unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

#[tokio::test]
async fn ingest_rejects_empty_app_field() {
    let config = make_config(Filter::MatchAll, Sink::Stdout);
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        Arc::new(AppMetrics::new()),
        empty_channels(),
        Arc::new(RateLimiter::new(100.0, 10.0)),
    );

    let response = app
        .oneshot(json_request(serde_json::json!({
            "app": "",
            "level": "info",
            "message": "hello"
        })))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body_str = String::from_utf8(body_bytes.to_vec()).unwrap();
    assert!(body_str.contains("app field cannot be empty"));
}

#[tokio::test]
async fn ingest_rejects_empty_level_field() {
    let config = make_config(Filter::MatchAll, Sink::Stdout);
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        Arc::new(AppMetrics::new()),
        empty_channels(),
        Arc::new(RateLimiter::new(100.0, 10.0)),
    );

    let response = app
        .oneshot(json_request(serde_json::json!({
            "app": "frontend",
            "level": "",
            "message": "hello"
        })))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body_str = String::from_utf8(body_bytes.to_vec()).unwrap();
    assert!(body_str.contains("level field cannot be empty"));
}

#[tokio::test]
async fn ingest_accepts_valid_payload() {
    let config = make_config(Filter::MatchAll, Sink::Stdout);
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        Arc::new(AppMetrics::new()),
        empty_channels(),
        Arc::new(RateLimiter::new(100.0, 10.0)),
    );

    let response = app
        .oneshot(json_request(serde_json::json!({
            "app": "auth-service",
            "level": "error",
            "message": "Login failed"
        })))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

// ── Filter::MatchAll ──────────────────────────────────────────────────────────

#[tokio::test]
async fn filter_match_all_routes_every_log() {
    let config = make_config(Filter::MatchAll, Sink::Stdout);
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        Arc::new(AppMetrics::new()),
        empty_channels(),
        Arc::new(RateLimiter::new(100.0, 10.0)),
    );

    let response = app
        .oneshot(json_request(serde_json::json!({
            "app": "any-service",
            "level": "debug",
            "message": "anything"
        })))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

// ── Filter::FieldEquals ───────────────────────────────────────────────────────

#[tokio::test]
async fn filter_field_equals_matches_correct_value() {
    let config = make_config(
        Filter::FieldEquals {
            field: "level".into(),
            value: "error".into(),
        },
        Sink::Stdout,
    );
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        Arc::new(AppMetrics::new()),
        empty_channels(),
        Arc::new(RateLimiter::new(100.0, 10.0)),
    );

    let response = app
        .oneshot(json_request(serde_json::json!({
            "app": "api",
            "level": "error",
            "message": "Something broke"
        })))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

#[tokio::test]
async fn filter_field_equals_does_not_match_wrong_value() {
    let config = make_config(
        Filter::FieldEquals {
            field: "level".into(),
            value: "error".into(),
        },
        Sink::Stdout,
    );
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        Arc::new(AppMetrics::new()),
        empty_channels(),
        Arc::new(RateLimiter::new(100.0, 10.0)),
    );

    // "info" != "error" → no route matched, but still 202 (log dropped gracefully)
    let response = app
        .oneshot(json_request(serde_json::json!({
            "app": "api",
            "level": "info",
            "message": "All good"
        })))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

// ── Filter::FieldContains ─────────────────────────────────────────────────────

#[tokio::test]
async fn filter_field_contains_matches_substring() {
    let config = make_config(
        Filter::FieldContains {
            field: "message".into(),
            substring: "timeout".into(),
        },
        Sink::Stdout,
    );
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        Arc::new(AppMetrics::new()),
        empty_channels(),
        Arc::new(RateLimiter::new(100.0, 10.0)),
    );

    let response = app
        .oneshot(json_request(serde_json::json!({
            "app": "worker",
            "level": "warn",
            "message": "DB connection timeout after 30s"
        })))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

#[tokio::test]
async fn filter_field_contains_no_match_returns_accepted() {
    let config = make_config(
        Filter::FieldContains {
            field: "message".into(),
            substring: "timeout".into(),
        },
        Sink::Stdout,
    );
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        Arc::new(AppMetrics::new()),
        empty_channels(),
        Arc::new(RateLimiter::new(100.0, 10.0)),
    );

    let response = app
        .oneshot(json_request(serde_json::json!({
            "app": "worker",
            "level": "info",
            "message": "Heartbeat OK"
        })))
        .await
        .unwrap();

    // No route matched → dropped gracefully, still 202
    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

// ── Filter::RegexMatch ────────────────────────────────────────────────────────

#[tokio::test]
async fn filter_regex_match_routes_matching_log() {
    let config = make_config(
        Filter::RegexMatch {
            field: "app".into(),
            pattern: r"^auth.*".into(),
        },
        Sink::Stdout,
    );
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        Arc::new(AppMetrics::new()),
        empty_channels(),
        Arc::new(RateLimiter::new(100.0, 10.0)),
    );

    let response = app
        .oneshot(json_request(serde_json::json!({
            "app": "auth-service",
            "level": "error",
            "message": "Token expired"
        })))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

#[tokio::test]
async fn filter_regex_match_skips_non_matching_log() {
    let config = make_config(
        Filter::RegexMatch {
            field: "app".into(),
            pattern: r"^auth.*".into(),
        },
        Sink::Stdout,
    );
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        Arc::new(AppMetrics::new()),
        empty_channels(),
        Arc::new(RateLimiter::new(100.0, 10.0)),
    );

    let response = app
        .oneshot(json_request(serde_json::json!({
            "app": "payment-service",
            "level": "error",
            "message": "Card declined"
        })))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

// ── Sink::LocalFile ───────────────────────────────────────────────────────────

#[tokio::test]
async fn sink_local_file_accepts_log() {
    let config = make_config(
        Filter::MatchAll,
        Sink::LocalFile {
            path: "/tmp/test.log".into(),
        },
    );
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        Arc::new(AppMetrics::new()),
        empty_channels(),
        Arc::new(RateLimiter::new(100.0, 10.0)),
    );

    let response = app
        .oneshot(json_request(serde_json::json!({
            "app": "batch-job",
            "level": "info",
            "message": "Job started"
        })))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

// ── no routes configured ──────────────────────────────────────────────────────

#[tokio::test]
async fn no_routes_still_returns_accepted() {
    let config = Arc::new(AppConfig {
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
        routes: vec![],
        mask_rules: vec![],
    });
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        Arc::new(AppMetrics::new()),
        empty_channels(),
        Arc::new(RateLimiter::new(100.0, 10.0)),
    );

    let response = app
        .oneshot(json_request(serde_json::json!({
            "app": "orphan",
            "level": "warn",
            "message": "No one is listening"
        })))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

// ── Sink::HttpWebhook ─────────────────────────────────────────────────────────

#[tokio::test]
async fn sink_http_webhook_accepts_log() {
    let config = make_config(
        Filter::MatchAll,
        Sink::HttpWebhook {
            compression: None,
            url: "http://example.com/webhook".into(),
            bearer_token: Some("secret".into()),
        },
    );
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        Arc::new(AppMetrics::new()),
        empty_channels(),
        Arc::new(RateLimiter::new(100.0, 10.0)),
    );

    let response = app
        .oneshot(json_request(serde_json::json!({
            "app": "webhook-job",
            "level": "info",
            "message": "Pushing log"
        })))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

#[tokio::test]
async fn test_ingest_rate_limiting() {
    let mut config = make_config(Filter::MatchAll, Sink::Stdout);
    Arc::get_mut(&mut config)
        .unwrap()
        .server
        .rate_limit_capacity = 1.0;
    Arc::get_mut(&mut config).unwrap().server.rate_limit_rate = 0.0;

    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        Arc::new(AppMetrics::new()),
        empty_channels(),
        Arc::new(RateLimiter::new(1.0, 0.0)),
    );

    let response1 = app
        .clone()
        .oneshot(json_request(serde_json::json!({
            "app": "rl-job",
            "level": "info",
            "message": "Request 1"
        })))
        .await
        .unwrap();
    assert_eq!(response1.status(), StatusCode::ACCEPTED);

    let response2 = app
        .oneshot(json_request(serde_json::json!({
            "app": "rl-job",
            "level": "info",
            "message": "Request 2"
        })))
        .await
        .unwrap();
    assert_eq!(response2.status(), StatusCode::TOO_MANY_REQUESTS);
}

#[tokio::test]
async fn route_sends_to_multiple_sinks_simultaneously() {
    let dlq_path = "dlq.jsonl".to_string();
    let config = Arc::new(AppConfig {
        server: ServerConfig {
            host: "127.0.0.1".into(),
            port: 8080,
            auth_token: None,
            dlq_path,
            rate_limit_capacity: 100.0,
            rate_limit_rate: 10.0,
            redis_url: None,
            api_keys: None,
        },
        routes: vec![Route {
            name: "multi-sink".into(),
            filter: Filter::MatchAll,
            wasm_transform: None,
            sinks: vec![
                Sink::Stdout,
                Sink::LocalFile {
                    path: "/tmp/multi1.log".into(),
                },
            ],
        }],
        mask_rules: vec![],
    });

    let metrics = Arc::new(AppMetrics::new());
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config.clone())),
        metrics.clone(),
        empty_channels(),
        Arc::new(RateLimiter::new(100.0, 10.0)),
    );

    let response = app
        .oneshot(json_request(serde_json::json!({
            "app": "fanout-job",
            "level": "info",
            "message": "Testing fanout"
        })))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(
        metrics
            .logs_routed_total
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
}

#[tokio::test]
async fn test_live_config_reload() {
    let toml1 = r#"
        [server]
        host = "127.0.0.1"
        port = 8080

        [[routes]]
        name = "route1"
        [routes.filter]
        type = "field_equals"
        field = "app"
        value = "app1"
        [routes.sink]
        type = "stdout"
    "#;

    let config: AppConfig = toml::from_str(toml1).unwrap();
    let shared_config = Arc::new(std::sync::RwLock::new(Arc::new(config)));
    let shared_channels = Arc::new(std::sync::RwLock::new(HashMap::new()));
    let metrics = Arc::new(AppMetrics::new());
    let rate_limiter = Arc::new(RateLimiter::new(100.0, 10.0));

    let app = app_router(
        shared_config.clone(),
        metrics.clone(),
        shared_channels.clone(),
        rate_limiter,
    );

    let response1 = app
        .clone()
        .oneshot(json_request(serde_json::json!({
            "app": "app1", "level": "info", "message": "msg"
        })))
        .await
        .unwrap();
    assert_eq!(response1.status(), StatusCode::ACCEPTED);
    assert_eq!(
        metrics
            .logs_routed_total
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );

    let response2 = app
        .clone()
        .oneshot(json_request(serde_json::json!({
            "app": "app2", "level": "info", "message": "msg"
        })))
        .await
        .unwrap();
    assert_eq!(response2.status(), StatusCode::ACCEPTED);
    assert_eq!(
        metrics
            .logs_routed_total
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );

    let toml2 = r#"
        [server]
        host = "127.0.0.1"
        port = 8080

        [[routes]]
        name = "route1"
        [routes.filter]
        type = "field_equals"
        field = "app"
        value = "app2"
        [routes.sink]
        type = "stdout"
    "#;
    let new_config: AppConfig = toml::from_str(toml2).unwrap();
    {
        let mut lock = shared_config.write().unwrap();
        *lock = Arc::new(new_config);
    }

    let response3 = app
        .oneshot(json_request(serde_json::json!({
            "app": "app2", "level": "info", "message": "msg"
        })))
        .await
        .unwrap();
    assert_eq!(response3.status(), StatusCode::ACCEPTED);
    assert_eq!(
        metrics
            .logs_routed_total
            .load(std::sync::atomic::Ordering::Relaxed),
        2
    );
}
