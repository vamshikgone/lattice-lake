use crate::catalog::{Catalog, CatalogError};
use futures::TryStreamExt;
use object_store::path::Path as ObjectPath;
use std::collections::HashSet;

#[derive(Debug, Clone)]
pub struct GcConfig {
    /// Number of most recent manifest epochs to retain for time-travel.
    pub retain_epochs: usize,
    /// When true, computes exact deletions without removing any objects.
    pub dry_run: bool,
    /// When true, also removes expired manifest JSON files outside the retention window.
    pub prune_manifests: bool,
}

impl Default for GcConfig {
    fn default() -> Self {
        Self {
            retain_epochs: 10,
            dry_run: false,
            prune_manifests: false,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct GcReport {
    pub total_epochs: usize,
    pub retained_epochs: Vec<u64>,
    pub expired_epochs: Vec<u64>,
    pub live_objects_protected: usize,
    pub deleted_segments: Vec<String>,
    pub deleted_manifests: Vec<String>,
    pub reclaimed_bytes: u64,
    pub dry_run: bool,
}

fn is_gc_managed_data_file(path: &ObjectPath) -> bool {
    let s = path.as_ref();
    s.ends_with(".lls")
        || s.ends_with(".llq")
        || s.ends_with(".parquet")
        || s.ends_with(".llq.healed")
}

/// Runs manifest-safe garbage collection against any `ObjectStore`-backed `Catalog`.
pub async fn run_gc(catalog: &Catalog, config: &GcConfig) -> Result<GcReport, CatalogError> {
    let store = catalog.store();
    let all_epochs = catalog.list_epochs().await?;
    let total_epochs = all_epochs.len();

    if total_epochs == 0 {
        return Ok(GcReport {
            dry_run: config.dry_run,
            ..Default::default()
        });
    }

    let keep_n = config.retain_epochs.max(1).min(total_epochs);
    let split_idx = total_epochs - keep_n;
    let expired_epochs = all_epochs[..split_idx].to_vec();
    let retained_epochs = all_epochs[split_idx..].to_vec();

    // 1. Build reachability set across all retained epochs
    let mut live_paths: HashSet<ObjectPath> = HashSet::new();
    for &ep in &retained_epochs {
        let snap = catalog.load_epoch(ep).await?;
        for seg in snap.active_segments {
            live_paths.insert(ObjectPath::from(seg.segment_id.as_str()));
        }
    }

    let expired_manifest_paths: HashSet<ObjectPath> = expired_epochs
        .iter()
        .map(|ep| ObjectPath::from(format!("manifests/manifest_v{:08}.json", ep)))
        .collect();

    // 2. Scan all objects in the store and classify unreachable candidates
    let all_metas = store.list(None).try_collect::<Vec<_>>().await?;

    let mut report = GcReport {
        total_epochs,
        retained_epochs,
        expired_epochs,
        live_objects_protected: live_paths.len(),
        deleted_segments: Vec::new(),
        deleted_manifests: Vec::new(),
        reclaimed_bytes: 0,
        dry_run: config.dry_run,
    };

    for meta in all_metas {
        let loc = meta.location;
        if is_gc_managed_data_file(&loc) && !live_paths.contains(&loc) {
            if !config.dry_run {
                store.delete(&loc).await?;
            }
            report.reclaimed_bytes += meta.size as u64;
            report.deleted_segments.push(loc.to_string());
        } else if config.prune_manifests && expired_manifest_paths.contains(&loc) {
            if !config.dry_run {
                store.delete(&loc).await?;
            }
            report.reclaimed_bytes += meta.size as u64;
            report.deleted_manifests.push(loc.to_string());
        }
    }

    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{KeySpec, SegmentEntry, SegmentKind};
    use bytes::Bytes;
    use object_store::memory::InMemory;
    use object_store::{ObjectStore, PutPayload};
    use std::sync::Arc;

    fn seg(id: &str, kind: SegmentKind) -> SegmentEntry {
        SegmentEntry {
            segment_id: id.to_string(),
            kind,
            row_count: 10,
            min_epoch_rules: 0,
            kafka_partition: None,
            kafka_offset_end: None,
            created_at_ms: 1797200000000,
            partition: Some("dt=2026-12-13".to_string()),
        }
    }

    async fn put_dummy(store: &Arc<dyn ObjectStore>, path: &str, data: &[u8]) {
        store
            .put(
                &ObjectPath::from(path),
                PutPayload::from(Bytes::copy_from_slice(data)),
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn gc_protects_retained_epochs_and_reclaims_retired_and_orphan_files() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = Catalog::open(Arc::clone(&store), KeySpec::Single("id".to_string()))
            .await
            .unwrap();

        // Write segments + an uncommitted orphan + a non-managed auxiliary file
        put_dummy(&store, "seg_1.lls", b"old_segment_1").await;
        put_dummy(&store, "seg_2.lls", b"old_segment_2").await;
        put_dummy(&store, "orphan_crash.lls", b"uncommitted_crash_bytes").await;
        put_dummy(&store, "lattice_clusters.json", b"{}").await;

        // Epoch 1: register seg_1 & seg_2
        catalog
            .commit(0, |s| {
                s.register_segment(seg("seg_1.lls", SegmentKind::HotLls));
                s.register_segment(seg("seg_2.lls", SegmentKind::HotLls));
                Ok(())
            })
            .await
            .unwrap();

        // Epoch 2: compact seg_1 & seg_2 -> compacted_1.parquet
        put_dummy(
            &store,
            "data/dt=2026-12-13/compacted_1.parquet",
            b"parquet_payload",
        )
        .await;
        catalog
            .commit(1, |s| {
                s.swap_compacted(
                    &["seg_1.lls".to_string(), "seg_2.lls".to_string()],
                    seg("data/dt=2026-12-13/compacted_1.parquet", SegmentKind::Parquet),
                );
                Ok(())
            })
            .await
            .unwrap();

        // Retain 2 epochs (epochs 1 and 2) -> seg_1 & seg_2 MUST survive for epoch 1 time-travel;
        // only orphan_crash.lls should be deleted.
        let r1 = run_gc(
            &catalog,
            &GcConfig {
                retain_epochs: 2,
                dry_run: false,
                prune_manifests: false,
            },
        )
        .await
        .unwrap();
        assert_eq!(r1.deleted_segments, vec!["orphan_crash.lls"]);
        assert!(store.get(&ObjectPath::from("seg_1.lls")).await.is_ok());
        assert!(store.get(&ObjectPath::from("seg_2.lls")).await.is_ok());
        assert!(store.get(&ObjectPath::from("lattice_clusters.json")).await.is_ok());

        // Retain only 1 epoch (epoch 2) + prune manifests -> seg_1, seg_2, and manifests v0/v1 deleted;
        // compacted_1.parquet and lattice_clusters.json MUST survive.
        let r2 = run_gc(
            &catalog,
            &GcConfig {
                retain_epochs: 1,
                dry_run: false,
                prune_manifests: true,
            },
        )
        .await
        .unwrap();
        assert_eq!(r2.deleted_segments.len(), 2);
        assert_eq!(r2.deleted_manifests.len(), 2);
        assert!(store.get(&ObjectPath::from("seg_1.lls")).await.is_err());
        assert!(store
            .get(&ObjectPath::from("data/dt=2026-12-13/compacted_1.parquet"))
            .await
            .is_ok());
        assert!(store.get(&ObjectPath::from("lattice_clusters.json")).await.is_ok());
    }

    #[tokio::test]
    async fn gc_dry_run_never_deletes_objects() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = Catalog::open(Arc::clone(&store), KeySpec::Single("id".to_string()))
            .await
            .unwrap();

        put_dummy(&store, "orphan.lls", b"orphan_data").await;

        let report = run_gc(
            &catalog,
            &GcConfig {
                retain_epochs: 1,
                dry_run: true,
                prune_manifests: false,
            },
        )
        .await
        .unwrap();

        assert!(report.dry_run);
        assert_eq!(report.deleted_segments, vec!["orphan.lls"]);
        assert!(store.get(&ObjectPath::from("orphan.lls")).await.is_ok());
    }
}
