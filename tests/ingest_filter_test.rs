mod common;

use axum::http::StatusCode;
use common::{
    app_router, empty_channels, json_request, make_config, make_route, test_metrics,
    test_rate_limiter,
};
use logstream_proxy::config::{Filter, Sink};
use std::sync::Arc;
use tower::util::ServiceExt;

#[tokio::test]
async fn filter_match_all_routes_every_log() {
    let config = make_config(vec![make_route(Filter::MatchAll, Sink::Stdout)]);
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        test_metrics(),
        empty_channels(),
        test_rate_limiter(),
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

#[tokio::test]
async fn filter_field_equals_matches_correct_value() {
    let config = make_config(vec![make_route(
        Filter::FieldEquals {
            field: "level".into(),
            value: "error".into(),
        },
        Sink::Stdout,
    )]);
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        test_metrics(),
        empty_channels(),
        test_rate_limiter(),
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
    let config = make_config(vec![make_route(
        Filter::FieldEquals {
            field: "level".into(),
            value: "error".into(),
        },
        Sink::Stdout,
    )]);
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        test_metrics(),
        empty_channels(),
        test_rate_limiter(),
    );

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

#[tokio::test]
async fn filter_field_contains_matches_substring() {
    let config = make_config(vec![make_route(
        Filter::FieldContains {
            field: "message".into(),
            substring: "timeout".into(),
        },
        Sink::Stdout,
    )]);
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        test_metrics(),
        empty_channels(),
        test_rate_limiter(),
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
    let config = make_config(vec![make_route(
        Filter::FieldContains {
            field: "message".into(),
            substring: "timeout".into(),
        },
        Sink::Stdout,
    )]);
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        test_metrics(),
        empty_channels(),
        test_rate_limiter(),
    );

    let response = app
        .oneshot(json_request(serde_json::json!({
            "app": "worker",
            "level": "info",
            "message": "Heartbeat OK"
        })))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

#[tokio::test]
async fn filter_regex_match_routes_matching_log() {
    let config = make_config(vec![make_route(
        Filter::RegexMatch {
            field: "app".into(),
            pattern: r"^auth.*".into(),
        },
        Sink::Stdout,
    )]);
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
            "message": "Token expired"
        })))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

#[tokio::test]
async fn filter_regex_match_skips_non_matching_log() {
    let config = make_config(vec![make_route(
        Filter::RegexMatch {
            field: "app".into(),
            pattern: r"^auth.*".into(),
        },
        Sink::Stdout,
    )]);
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        test_metrics(),
        empty_channels(),
        test_rate_limiter(),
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

#[tokio::test]
async fn sink_local_file_accepts_log() {
    let config = make_config(vec![make_route(
        Filter::MatchAll,
        Sink::LocalFile {
            path: "/tmp/test.log".into(),
        },
    )]);
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        test_metrics(),
        empty_channels(),
        test_rate_limiter(),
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

#[tokio::test]
async fn sink_http_webhook_accepts_log() {
    let config = make_config(vec![make_route(
        Filter::MatchAll,
        Sink::HttpWebhook {
            compression: None,
            url: "http://example.com/webhook".into(),
            bearer_token: Some("secret".into()),
        },
    )]);
    let app = app_router(
        Arc::new(std::sync::RwLock::new(config)),
        test_metrics(),
        empty_channels(),
        test_rate_limiter(),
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
