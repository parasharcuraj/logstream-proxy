use serde::Deserialize;
use std::fs;
use std::path::Path;

#[derive(Debug, Deserialize, Clone)]
pub struct AppConfig {
    pub server: ServerConfig,
    pub routes: Vec<Route>,
    #[serde(default)]
    pub mask_rules: Vec<MaskRule>,
}

/// A single PII masking rule: regex `pattern` in `field` is replaced with `replacement`.
#[derive(Debug, Deserialize, Clone)]
pub struct MaskRule {
    pub field: String,
    pub pattern: String,
    pub replacement: String,
}

fn default_dlq_path() -> String {
    "dlq.jsonl".to_string()
}

fn default_rate_limit_capacity() -> f64 {
    100.0
}

fn default_rate_limit_rate() -> f64 {
    10.0
}

#[derive(Debug, Deserialize, Clone)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    pub auth_token: Option<String>,
    #[serde(default = "default_dlq_path")]
    pub dlq_path: String,
    #[serde(default = "default_rate_limit_capacity")]
    pub rate_limit_capacity: f64,
    #[serde(default = "default_rate_limit_rate")]
    pub rate_limit_rate: f64,
    pub redis_url: Option<String>,
    pub api_keys: Option<std::collections::HashMap<String, String>>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct Route {
    pub name: String,
    pub filter: Filter,
    pub wasm_transform: Option<String>,
    #[serde(alias = "sink", deserialize_with = "deserialize_sinks")]
    pub sinks: Vec<Sink>,
}

fn deserialize_sinks<'de, D>(deserializer: D) -> Result<Vec<Sink>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum SingleOrList {
        Single(Sink),
        List(Vec<Sink>),
    }

    match SingleOrList::deserialize(deserializer)? {
        SingleOrList::Single(s) => Ok(vec![s]),
        SingleOrList::List(l) => Ok(l),
    }
}

#[derive(Debug, Deserialize, Clone)]
#[serde(tag = "type")]
pub enum Filter {
    #[serde(rename = "match_all")]
    MatchAll,
    #[serde(rename = "field_equals")]
    FieldEquals { field: String, value: String },
    #[serde(rename = "field_contains")]
    FieldContains { field: String, substring: String },
    #[serde(rename = "regex_match")]
    RegexMatch { field: String, pattern: String },
    #[serde(rename = "and")]
    /// Matches if ALL of the nested filters match.
    And { filters: Vec<Filter> },
    #[serde(rename = "or")]
    /// Matches if ANY of the nested filters match.
    Or { filters: Vec<Filter> },
    #[serde(rename = "not")]
    /// Matches if the nested filter does NOT match.
    Not { filter: Box<Filter> },
    #[serde(rename = "sample")]
    /// Randomly sample logs: percentage between 0 and 100.
    Sample { percentage: u8 },
}

#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Compression {
    Gzip,
    Zstd,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(tag = "type")]
pub enum Sink {
    #[serde(rename = "local_file")]
    LocalFile { path: String },
    #[serde(rename = "stdout")]
    Stdout,
    #[serde(rename = "http_webhook")]
    HttpWebhook {
        url: String,
        bearer_token: Option<String>,
        compression: Option<Compression>,
    },
    #[serde(rename = "s3")]
    S3 {
        bucket: String,
        prefix: String,
        region: String,
    },
}

impl AppConfig {
    pub fn load<P: AsRef<Path>>(path: P) -> anyhow::Result<Self> {
        let content = fs::read_to_string(path)?;
        let config: AppConfig = toml::from_str(&content)?;
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_load_valid_config() {
        let toml_str = r#"
            [server]
            host = "127.0.0.1"
            port = 8080

            [[routes]]
            name = "error_logs"
            [routes.filter]
            type = "field_equals"
            field = "level"
            value = "error"
            [routes.sink]
            type = "local_file"
            path = "/tmp/errors.log"

            [[routes]]
            name = "all_logs"
            [routes.filter]
            type = "match_all"
            [routes.sink]
            type = "stdout"
        "#;

        let config: AppConfig = toml::from_str(toml_str).expect("Failed to parse config");
        assert_eq!(config.server.port, 8080);
        assert_eq!(config.routes.len(), 2);
        assert_eq!(config.routes[0].name, "error_logs");

        match &config.routes[0].filter {
            Filter::FieldEquals { field, value } => {
                assert_eq!(field, "level");
                assert_eq!(value, "error");
            }
            _ => panic!("Expected FieldEquals filter"),
        }
    }

    #[test]
    fn test_load_config_applies_defaults() {
        let toml_str = r#"
            [server]
            host = "127.0.0.1"
            port = 8080
            auth_token = "abc123"

            [[routes]]
            name = "all_logs"
            [routes.filter]
            type = "match_all"
            [routes.sink]
            type = "local_file"
            path = "/tmp/all.log"
        "#;

        let config: AppConfig = toml::from_str(toml_str).expect("Failed to parse config");
        assert_eq!(config.server.dlq_path, "dlq.jsonl");
        assert_eq!(config.server.rate_limit_capacity, 100.0);
        assert_eq!(config.server.rate_limit_rate, 10.0);
        assert!(config.server.redis_url.is_none());
        assert!(config.routes[0].sinks.len() == 1);
        assert!(config.mask_rules.is_empty());
        assert!(config.server.api_keys.is_none());
    }
}
