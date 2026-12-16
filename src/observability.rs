use prometheus::{
    Encoder, Histogram, HistogramOpts, IntCounter, IntCounterVec, IntGauge, Opts, Registry,
    TextEncoder,
};
use std::sync::OnceLock;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

pub fn init_tracing(service_name: &str) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let format = std::env::var("LATTICE_LOG_FORMAT").unwrap_or_else(|_| "json".to_string());

    if format.eq_ignore_ascii_case("pretty") {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_target(true)
            .try_init();
    } else {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .json()
            .with_current_span(true)
            .with_span_list(true)
            .try_init();
    }

    tracing::info!(service = service_name, "tracing initialized");
}

/// Generates a 32-character hex W3C-compatible trace ID.
pub fn new_trace_id() -> String {
    Uuid::new_v4().simple().to_string()
}

pub struct LatticeMetrics {
    pub registry: Registry,

    // --- Hot-path (Worker) ---
    pub events_shredded_total: IntCounter,
    pub shred_latency_us: Histogram,
    pub quarantined_total: IntCounterVec,
    pub rule_applied_total: IntCounterVec,
    pub shadow_eval_total: IntCounterVec,

    // --- Control Plane (Reconciler) ---
    pub routing_tier_total: IntCounterVec,
    pub rule_lifecycle_total: IntCounterVec,
    pub embedding_latency_ms: Histogram,
    pub dlq_events_total: IntCounterVec,

    // --- Storage, Catalog & Compaction ---
    pub catalog_commits_total: IntCounter,
    pub catalog_conflicts_total: IntCounter,
    pub compaction_pending_segments: IntGauge,
    pub compaction_duration_ms: Histogram,
    pub gc_reclaimed_bytes_total: IntCounter,

    // --- Query Engine ---
    pub query_latency_ms: Histogram,
    pub query_segments_scanned_total: IntCounter,
    pub query_segments_pruned_total: IntCounter,
}

static METRICS: OnceLock<LatticeMetrics> = OnceLock::new();

pub fn metrics() -> &'static LatticeMetrics {
    METRICS.get_or_init(|| {
        let registry = Registry::new();

        let events_shredded_total = IntCounter::with_opts(Opts::new(
            "lattice_events_shredded_total",
            "Total JSON events shredded by worker",
        ))
        .unwrap();

        let shred_latency_us = Histogram::with_opts(
            HistogramOpts::new(
                "lattice_shred_latency_us",
                "Per-batch shredding latency in microseconds",
            )
            .buckets(vec![
                25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0,
            ]),
        )
        .unwrap();

        let quarantined_total = IntCounterVec::new(
            Opts::new(
                "lattice_quarantined_records_total",
                "Total quarantined records by column and reason",
            ),
            &["column", "reason"],
        )
        .unwrap();

        let rule_applied_total = IntCounterVec::new(
            Opts::new(
                "lattice_rule_applied_total",
                "Total inline rule applications by column and rule name",
            ),
            &["column", "rule"],
        )
        .unwrap();

        let shadow_eval_total = IntCounterVec::new(
            Opts::new(
                "lattice_shadow_eval_total",
                "Live non-destructive shadow rule evaluations on worker traffic",
            ),
            &["column", "rule", "outcome"],
        )
        .unwrap();

        let routing_tier_total = IntCounterVec::new(
            Opts::new(
                "lattice_reconciler_tier_total",
                "Reconciler routing decisions by tier and column",
            ),
            &["tier", "column"],
        )
        .unwrap();

        let rule_lifecycle_total = IntCounterVec::new(
            Opts::new(
                "lattice_rule_lifecycle_total",
                "Rule state transitions (shadow_registered, promoted, rolled_back)",
            ),
            &["event", "column"],
        )
        .unwrap();

        let embedding_latency_ms = Histogram::with_opts(
            HistogramOpts::new(
                "lattice_reconciler_heal_latency_ms",
                "Reconciler quarantine evaluation and healing latency in milliseconds",
            )
            .buckets(vec![5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1500.0, 5000.0]),
        )
        .unwrap();

        let dlq_events_total = IntCounterVec::new(
            Opts::new(
                "lattice_dlq_events_total",
                "Unrecoverable events emitted to the Dead-Letter Queue",
            ),
            &["source", "column"],
        )
        .unwrap();

        let catalog_commits_total = IntCounter::with_opts(Opts::new(
            "lattice_catalog_commits_total",
            "Successful atomic catalog CAS commits",
        ))
        .unwrap();

        let catalog_conflicts_total = IntCounter::with_opts(Opts::new(
            "lattice_catalog_conflicts_total",
            "Optimistic concurrency CAS conflicts encountered during catalog commits",
        ))
        .unwrap();

        let compaction_pending_segments = IntGauge::with_opts(Opts::new(
            "lattice_compaction_pending_segments",
            "Number of uncompacted .lls segments pending compaction",
        ))
        .unwrap();

        let compaction_duration_ms = Histogram::with_opts(
            HistogramOpts::new(
                "lattice_compaction_duration_ms",
                "End-to-end compaction duration in milliseconds",
            )
            .buckets(vec![50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 15000.0]),
        )
        .unwrap();

        let gc_reclaimed_bytes_total = IntCounter::with_opts(Opts::new(
            "lattice_gc_reclaimed_bytes_total",
            "Total storage bytes reclaimed by manifest-safe GC",
        ))
        .unwrap();

        let query_latency_ms = Histogram::with_opts(
            HistogramOpts::new(
                "lattice_query_latency_ms",
                "DataFusion snapshot load and query latency in milliseconds",
            )
            .buckets(vec![10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0]),
        )
        .unwrap();

        let query_segments_scanned_total = IntCounter::with_opts(Opts::new(
            "lattice_query_segments_scanned_total",
            "Total segments read by query engine",
        ))
        .unwrap();

        let query_segments_pruned_total = IntCounter::with_opts(Opts::new(
            "lattice_query_segments_pruned_total",
            "Total segments skipped via partition pruning",
        ))
        .unwrap();

        registry.register(Box::new(events_shredded_total.clone())).unwrap();
        registry.register(Box::new(shred_latency_us.clone())).unwrap();
        registry.register(Box::new(quarantined_total.clone())).unwrap();
        registry.register(Box::new(rule_applied_total.clone())).unwrap();
        registry.register(Box::new(shadow_eval_total.clone())).unwrap();
        registry.register(Box::new(routing_tier_total.clone())).unwrap();
        registry.register(Box::new(rule_lifecycle_total.clone())).unwrap();
        registry.register(Box::new(embedding_latency_ms.clone())).unwrap();
        registry.register(Box::new(dlq_events_total.clone())).unwrap();
        registry.register(Box::new(catalog_commits_total.clone())).unwrap();
        registry.register(Box::new(catalog_conflicts_total.clone())).unwrap();
        registry.register(Box::new(compaction_pending_segments.clone())).unwrap();
        registry.register(Box::new(compaction_duration_ms.clone())).unwrap();
        registry.register(Box::new(gc_reclaimed_bytes_total.clone())).unwrap();
        registry.register(Box::new(query_latency_ms.clone())).unwrap();
        registry.register(Box::new(query_segments_scanned_total.clone())).unwrap();
        registry.register(Box::new(query_segments_pruned_total.clone())).unwrap();

        LatticeMetrics {
            registry,
            events_shredded_total,
            shred_latency_us,
            quarantined_total,
            rule_applied_total,
            shadow_eval_total,
            routing_tier_total,
            rule_lifecycle_total,
            embedding_latency_ms,
            dlq_events_total,
            catalog_commits_total,
            catalog_conflicts_total,
            compaction_pending_segments,
            compaction_duration_ms,
            gc_reclaimed_bytes_total,
            query_latency_ms,
            query_segments_scanned_total,
            query_segments_pruned_total,
        }
    })
}

pub fn render_prometheus_text() -> String {
    let encoder = TextEncoder::new();
    let metric_families = metrics().registry.gather();
    let mut buffer = Vec::new();
    let _ = encoder.encode(&metric_families, &mut buffer);
    String::from_utf8(buffer).unwrap_or_default()
}

/// Spawns a lightweight HTTP server serving Prometheus metrics at `/metrics` and `/health`.
pub fn spawn_metrics_server(port: u16) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let addr = format!("0.0.0.0:{}", port);
        let listener = match TcpListener::bind(&addr).await {
            Ok(l) => {
                tracing::info!(addr = %addr, "Prometheus metrics endpoint listening");
                l
            }
            Err(e) => {
                tracing::error!(addr = %addr, error = %e, "Failed to bind metrics endpoint");
                return;
            }
        };

        loop {
            if let Ok((mut socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut req_buf = [0u8; 1024];
                    let n = socket.read(&mut req_buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&req_buf[..n]);

                    let (status, content_type, body) = if req.starts_with("GET /health") {
                        ("200 OK", "text/plain", "ok\n".to_string())
                    } else if req.starts_with("GET /metrics") {
                        (
                            "200 OK",
                            "text/plain; version=0.0.4; charset=utf-8",
                            render_prometheus_text(),
                        )
                    } else {
                        ("404 Not Found", "text/plain", "not found\n".to_string())
                    };

                    let response = format!(
                        "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        status,
                        content_type,
                        body.len(),
                        body
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_prometheus_exposition_format() {
        let m = metrics();
        m.events_shredded_total.inc_by(5);
        m.quarantined_total.with_label_values(&["id", "type_mismatch"]).inc();
        let text = render_prometheus_text();
        assert!(text.contains("lattice_events_shredded_total"));
        assert!(text.contains("lattice_quarantined_records_total"));
        assert_eq!(new_trace_id().len(), 32);
    }
}
