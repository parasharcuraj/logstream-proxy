mod common;

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use common::{
    app_router, empty_channels, json_request, make_config, make_route, test_metrics,
    test_rate_limiter,
};
use logstream_proxy::config::{AppConfig, Filter, Route, ServerConfig, Sink};
use std::collections::HashMap;
use std::sync::Arc;
use tower::util::ServiceExt;

#[tokio::test]
async fn health_returns_200() {
    let config = make_config(vec![make_route(Filter::MatchAll, Sink::Stdout)]);
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        test_metrics(),
        empty_channels(),
        test_rate_limiter(),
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
        test_metrics(),
        empty_channels(),
        test_rate_limiter(),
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

#[tokio::test]
async fn test_ingest_rate_limiting() {
    let mut config = make_config(vec![make_route(Filter::MatchAll, Sink::Stdout)]);
    Arc::get_mut(&mut config)
        .unwrap()
        .server
        .rate_limit_capacity = 1.0;
    Arc::get_mut(&mut config).unwrap().server.rate_limit_rate = 0.0;

    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        test_metrics(),
        empty_channels(),
        Arc::new(logstream_proxy::rate_limiter::RateLimiter::new(1.0, 0.0)),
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

    let metrics = test_metrics();
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config.clone())),
        metrics.clone(),
        empty_channels(),
        test_rate_limiter(),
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
    let metrics = test_metrics();
    let rate_limiter = test_rate_limiter();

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
