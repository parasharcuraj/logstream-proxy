use crate::api::LogPayload;
use crate::config::MaskRule;
use regex::Regex;
use tracing::warn;

/// Apply all mask rules to a payload, returning a new masked copy.
pub fn apply_masks(payload: &LogPayload, rules: &[MaskRule]) -> LogPayload {
    let mut masked = payload.clone();

    for rule in rules {
        let re = match Regex::new(&rule.pattern) {
            Ok(r) => r,
            Err(e) => {
                warn!("Invalid mask pattern '{}': {}", rule.pattern, e);
                continue;
            }
        };

        match rule.field.as_str() {
            "app" => {
                masked.app = re
                    .replace_all(&masked.app, rule.replacement.as_str())
                    .into_owned();
            }
            "level" => {
                masked.level = re
                    .replace_all(&masked.level, rule.replacement.as_str())
                    .into_owned();
            }
            "message" => {
                masked.message = re
                    .replace_all(&masked.message, rule.replacement.as_str())
                    .into_owned();
            }
            field => {
                if let Some(val) = masked.extra.get_mut(field) {
                    if let Some(s) = val.as_str() {
                        let replaced = re.replace_all(s, rule.replacement.as_str()).into_owned();
                        *val = serde_json::Value::String(replaced);
                    }
                }
            }
        }
    }

    masked
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn make_payload(message: &str) -> LogPayload {
        LogPayload {
            app: "test-app".into(),
            level: "info".into(),
            message: message.into(),
            extra: HashMap::new(),
        }
    }

    #[test]
    fn test_email_masking() {
        let rules = vec![MaskRule {
            field: "message".into(),
            pattern: r"[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}".into(),
            replacement: "[REDACTED_EMAIL]".into(),
        }];
        let payload = make_payload("User john@example.com logged in");
        let masked = apply_masks(&payload, &rules);
        assert_eq!(masked.message, "User [REDACTED_EMAIL] logged in");
    }

    #[test]
    fn test_credit_card_masking() {
        let rules = vec![MaskRule {
            field: "message".into(),
            pattern: r"\b\d{4}[- ]?\d{4}[- ]?\d{4}[- ]?\d{4}\b".into(),
            replacement: "[REDACTED_CC]".into(),
        }];
        let payload = make_payload("Card charged: 4111 1111 1111 1111");
        let masked = apply_masks(&payload, &rules);
        assert_eq!(masked.message, "Card charged: [REDACTED_CC]");
    }

    #[test]
    fn test_password_masking() {
        let rules = vec![MaskRule {
            field: "message".into(),
            pattern: r#"(?i)(password|passwd|secret)=\S+"#.into(),
            replacement: "[REDACTED]".into(),
        }];
        let payload = make_payload("Login failed: password=hunter2 for user admin");
        let masked = apply_masks(&payload, &rules);
        assert_eq!(masked.message, "Login failed: [REDACTED] for user admin");
    }

    #[test]
    fn test_extra_field_masking() {
        let rules = vec![MaskRule {
            field: "token".into(),
            pattern: r"[A-Za-z0-9\-_]{20,}".into(),
            replacement: "[REDACTED_TOKEN]".into(),
        }];
        let mut extra = HashMap::new();
        extra.insert(
            "token".into(),
            serde_json::Value::String("eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9".into()),
        );
        let payload = LogPayload {
            app: "svc".into(),
            level: "warn".into(),
            message: "auth".into(),
            extra,
        };
        let masked = apply_masks(&payload, &rules);
        assert_eq!(masked.extra["token"].as_str().unwrap(), "[REDACTED_TOKEN]");
    }

    #[test]
    fn test_no_rules_returns_unchanged() {
        let payload = make_payload("sensitive data: password=1234");
        let masked = apply_masks(&payload, &[]);
        assert_eq!(masked.message, payload.message);
    }
}
