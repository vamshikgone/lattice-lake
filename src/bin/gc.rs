use lattice_lake::catalog::{Catalog, KeySpec};
use lattice_lake::gc::{run_gc, GcConfig};
use lattice_lake::object_storage::build_object_store_from_env;
use lattice_lake::observability::{init_tracing, metrics, new_trace_id};
use std::sync::Arc;
use std::time::Instant;

fn parse_usize_arg(flag: &str, default: usize) -> usize {
    let args: Vec<String> = std::env::args().collect();
    args.windows(2)
        .find(|w| w[0] == flag)
        .and_then(|w| w[1].parse::<usize>().ok())
        .unwrap_or(default)
}

fn has_flag(flag: &str) -> bool {
    std::env::args().any(|a| a == flag)
}

#[tokio::main]
async fn main() {
    init_tracing("gc");
    let trace_id = new_trace_id();
    let retain_epochs = parse_usize_arg("--retain-epochs", 10);
    let dry_run = has_flag("--dry-run");
    let prune_manifests = has_flag("--prune-manifests");

    println!(
        "🗑️  Booting LatticeLake Manifest-Safe GC (retain_epochs={}, dry_run={}, prune_manifests={})...",
        retain_epochs, dry_run, prune_manifests
    );

    let start = Instant::now();
    let (store, store_desc) =
        build_object_store_from_env().expect("Failed to initialize ObjectStore");
    let catalog = Catalog::open(Arc::clone(&store), KeySpec::Single("id".to_string()))
        .await
        .expect("Failed to open catalog");

    let config = GcConfig {
        retain_epochs,
        dry_run,
        prune_manifests,
    };

    let report = run_gc(&catalog, &config)
        .await
        .expect("Garbage collection failed");

    if !report.dry_run {
        metrics().gc_reclaimed_bytes_total.inc_by(report.reclaimed_bytes);
    }
    tracing::info!(trace_id = %trace_id, dry_run = report.dry_run, retained = report.retained_epochs.len(), expired = report.expired_epochs.len(), deleted_segments = report.deleted_segments.len(), deleted_manifests = report.deleted_manifests.len(), reclaimed_bytes = report.reclaimed_bytes, "gc completed");
    let mode = if report.dry_run { "DRY-RUN" } else { "APPLIED" };
    println!(
        "✅ [{} | {}] GC finished in {:.2} ms",
        mode,
        store_desc,
        start.elapsed().as_secs_f64() * 1000.0
    );
    println!(
        "   Epochs: {} total | {} retained | {} expired",
        report.total_epochs,
        report.retained_epochs.len(),
        report.expired_epochs.len()
    );
    println!(
        "   Live objects protected: {}",
        report.live_objects_protected
    );
    println!(
        "   Segments {}: {} | Manifests {}: {} | Space {}: {:.2} KB",
        if report.dry_run { "eligible" } else { "deleted" },
        report.deleted_segments.len(),
        if report.dry_run { "eligible" } else { "deleted" },
        report.deleted_manifests.len(),
        if report.dry_run { "reclaimable" } else { "reclaimed" },
        report.reclaimed_bytes as f64 / 1024.0
    );
}
