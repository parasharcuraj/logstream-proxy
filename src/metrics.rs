use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Default)]
pub struct AppMetrics {
    pub logs_ingested_total: AtomicU64,
    pub logs_dropped_total: AtomicU64,
    pub logs_routed_total: AtomicU64,
}

impl AppMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn render_prometheus(&self) -> String {
        format!(
            "# HELP logstream_proxy_logs_ingested_total Total logs received via /ingest\n\
             # TYPE logstream_proxy_logs_ingested_total counter\n\
             logstream_proxy_logs_ingested_total {}\n\
             # HELP logstream_proxy_logs_dropped_total Total logs dropped (no matching route)\n\
             # TYPE logstream_proxy_logs_dropped_total counter\n\
             logstream_proxy_logs_dropped_total {}\n\
             # HELP logstream_proxy_logs_routed_total Total logs successfully routed to a sink\n\
             # TYPE logstream_proxy_logs_routed_total counter\n\
             logstream_proxy_logs_routed_total {}\n",
            self.logs_ingested_total.load(Ordering::Relaxed),
            self.logs_dropped_total.load(Ordering::Relaxed),
            self.logs_routed_total.load(Ordering::Relaxed),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;

    #[test]
    fn test_new_initializes_zeroed_counters() {
        let metrics = AppMetrics::new();
        assert_eq!(metrics.logs_ingested_total.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.logs_dropped_total.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.logs_routed_total.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_render_prometheus_contains_counter_values() {
        let metrics = AppMetrics {
            logs_ingested_total: 12u64.into(),
            logs_dropped_total: 3u64.into(),
            logs_routed_total: 9u64.into(),
        };

        let output = metrics.render_prometheus();
        assert!(output.contains("logstream_proxy_logs_ingested_total 12"));
        assert!(output.contains("logstream_proxy_logs_dropped_total 3"));
        assert!(output.contains("logstream_proxy_logs_routed_total 9"));
    }
}
