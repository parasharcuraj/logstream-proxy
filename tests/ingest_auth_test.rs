mod common;

use axum::{
    body::to_bytes,
    http::{header, StatusCode},
};
use common::{
    app_router, empty_channels, json_request, make_config, make_route, test_metrics,
    test_rate_limiter,
};
use logstream_proxy::config::{Filter, Sink};
use std::sync::Arc;
use tower::util::ServiceExt;

#[tokio::test]
async fn ingest_rejects_invalid_auth() {
    let mut config = make_config(vec![make_route(Filter::MatchAll, Sink::Stdout)]);
    Arc::get_mut(&mut config).unwrap().server.auth_token = Some("secret123".into());
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        test_metrics(),
        empty_channels(),
        test_rate_limiter(),
    );

    let response = app
        .clone()
        .oneshot(json_request(
            serde_json::json!({"app": "a", "level": "i", "message": "m"}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let mut req = json_request(serde_json::json!({"app": "a", "level": "i", "message": "m"}));
    req.headers_mut()
        .insert(header::AUTHORIZATION, "Bearer wrong".parse().unwrap());
    let response = app.clone().oneshot(req).await.unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let mut req = json_request(serde_json::json!({"app": "a", "level": "i", "message": "m"}));
    req.headers_mut()
        .insert(header::AUTHORIZATION, "Bearer secret123".parse().unwrap());
    let response = app.oneshot(req).await.unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

#[tokio::test]
async fn ingest_rejects_empty_app_field() {
    let config = make_config(vec![make_route(Filter::MatchAll, Sink::Stdout)]);
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        test_metrics(),
        empty_channels(),
        test_rate_limiter(),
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
    let body_bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body_str = String::from_utf8(body_bytes.to_vec()).unwrap();
    assert!(body_str.contains("app field cannot be empty"));
}

#[tokio::test]
async fn ingest_rejects_empty_level_field() {
    let config = make_config(vec![make_route(Filter::MatchAll, Sink::Stdout)]);
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        test_metrics(),
        empty_channels(),
        test_rate_limiter(),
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
    let body_bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body_str = String::from_utf8(body_bytes.to_vec()).unwrap();
    assert!(body_str.contains("level field cannot be empty"));
}

#[tokio::test]
async fn ingest_accepts_valid_payload() {
    let config = make_config(vec![make_route(Filter::MatchAll, Sink::Stdout)]);
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        test_metrics(),
        empty_channels(),
        test_rate_limiter(),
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
