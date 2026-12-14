use crate::sandbox::CoercionRule;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum KeySpec {
    Single(String),
    Composite(Vec<String>),
    AppendOnly,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum SegmentKind {
    HotLls,
    BackfillLls,
    Parquet,
    Quarantine,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SegmentEntry {
    pub segment_id: String,
    pub kind: SegmentKind,
    pub row_count: usize,
    pub min_epoch_rules: u64,
    pub kafka_partition: Option<i32>,
    pub kafka_offset_end: Option<i64>,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RuleProvenance {
    pub rule: CoercionRule,
    pub promoted_at_epoch: u64,
    pub source_llq: String,
    pub pass_rate: f64,
    pub active: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogSnapshot {
    pub epoch: u64,
    pub key_spec: KeySpec,
    pub schema: HashMap<String, i32>,
    pub rules: HashMap<String, RuleProvenance>,
    pub active_segments: Vec<SegmentEntry>,
    pub retired_segments: Vec<String>,
}

impl CatalogSnapshot {
    pub fn empty(key_spec: KeySpec) -> Self {
        Self {
            epoch: 0,
            key_spec,
            schema: HashMap::new(),
            rules: HashMap::new(),
            active_segments: Vec::new(),
            retired_segments: Vec::new(),
        }
    }

    /// Returns only currently active coercion rules for hot-path workers.
    pub fn active_rules(&self) -> HashMap<String, CoercionRule> {
        self.rules
            .iter()
            .filter(|(_, prov)| prov.active)
            .map(|(col, prov)| (col.clone(), prov.rule))
            .collect()
    }

    pub fn segments_by_kind(&self, kind: SegmentKind) -> Vec<&SegmentEntry> {
        self.active_segments
            .iter()
            .filter(|s| s.kind == kind)
            .collect()
    }

    /// Idempotently registers a segment by segment_id.
    pub fn register_segment(&mut self, entry: SegmentEntry) {
        if !self
            .active_segments
            .iter()
            .any(|s| s.segment_id == entry.segment_id)
        {
            self.active_segments.push(entry);
        }
    }

    /// Promotes a rule with provenance. Returns true if state actually changed.
    pub fn promote_rule(
        &mut self,
        col: String,
        rule: CoercionRule,
        source_llq: String,
        pass_rate: f64,
    ) -> bool {
        if let Some(existing) = self.rules.get(&col) {
            if existing.active && existing.rule == rule {
                return false;
            }
        }
        let target_epoch = self.epoch;
        self.rules.insert(
            col,
            RuleProvenance {
                rule,
                promoted_at_epoch: target_epoch,
                source_llq,
                pass_rate,
                active: true,
            },
        );
        true
    }

    /// Disables a rule without erasing its provenance history.
    pub fn rollback_rule(&mut self, col: &str) -> bool {
        if let Some(prov) = self.rules.get_mut(col) {
            if prov.active {
                prov.active = false;
                return true;
            }
        }
        false
    }

    /// Atomically retires only the exact segments consumed by compaction,
    /// preserving any newer segments appended concurrently by workers.
    pub fn swap_compacted(&mut self, consumed_ids: &[String], compacted_entry: SegmentEntry) {
        let consumed: HashSet<&str> = consumed_ids.iter().map(|s| s.as_str()).collect();
        self.active_segments
            .retain(|seg| !consumed.contains(seg.segment_id.as_str()));
        self.register_segment(compacted_entry);
        for id in consumed_ids {
            if !self.retired_segments.contains(id) {
                self.retired_segments.push(id.clone());
            }
        }
    }
}

#[derive(Debug)]
pub enum CatalogError {
    Io(std::io::Error),
    Serde(serde_json::Error),
    EpochConflict { expected: u64, current: u64 },
    EpochNotFound(u64),
    MaxRetriesExceeded(usize),
}

impl fmt::Display for CatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CatalogError::Io(e) => write!(f, "Catalog IO error: {}", e),
            CatalogError::Serde(e) => write!(f, "Catalog serialization error: {}", e),
            CatalogError::EpochConflict { expected, current } => write!(
                f,
                "Fencing conflict: expected epoch {}, but catalog is at epoch {}",
                expected, current
            ),
            CatalogError::EpochNotFound(e) => write!(f, "Manifest for epoch {} not found", e),
            CatalogError::MaxRetriesExceeded(n) => {
                write!(f, "Catalog CAS commit failed after {} retries", n)
            }
        }
    }
}

impl std::error::Error for CatalogError {}

impl From<std::io::Error> for CatalogError {
    fn from(e: std::io::Error) -> Self {
        CatalogError::Io(e)
    }
}

impl From<serde_json::Error> for CatalogError {
    fn from(e: serde_json::Error) -> Self {
        CatalogError::Serde(e)
    }
}

#[derive(Debug, Clone)]
pub struct Catalog {
    manifests_dir: PathBuf,
}

/// Writes bytes to a unique hidden temp file, fsyncs it, then atomically publishes it
/// via POSIX hard_link (fails with AlreadyExists on CAS collision, never exposes 0-byte files).
fn write_atomic_exclusive(target_path: &Path, bytes: &[u8]) -> Result<(), std::io::Error> {
    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(".tmp_{}_{}.json", std::process::id(), seq);
    let tmp_path = target_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(tmp_name);

    {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }

    let link_res = fs::hard_link(&tmp_path, target_path);
    let _ = fs::remove_file(&tmp_path);
    link_res
}

impl Catalog {
    /// Opens (or atomically bootstraps at epoch 0) the versioned manifest catalog.
    pub fn open(storage_root: impl AsRef<Path>, default_key_spec: KeySpec) -> Result<Self, CatalogError> {
        let manifests_dir = storage_root.as_ref().join("manifests");
        fs::create_dir_all(&manifests_dir)?;

        let catalog = Self { manifests_dir };
        if catalog.latest_epoch()?.is_none() {
            let initial = CatalogSnapshot::empty(default_key_spec);
            let path = catalog.manifest_path(0);
            let bytes = serde_json::to_vec_pretty(&initial)?;
            match write_atomic_exclusive(&path, &bytes) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    // Another process bootstrapped epoch 0 concurrently; safe to continue.
                }
                Err(e) => return Err(CatalogError::Io(e)),
            }
        }

        Ok(catalog)
    }

    fn manifest_path(&self, epoch: u64) -> PathBuf {
        self.manifests_dir
            .join(format!("manifest_v{:08}.json", epoch))
    }

    fn parse_epoch(file_name: &str) -> Option<u64> {
        let stem = file_name.strip_prefix("manifest_v")?.strip_suffix(".json")?;
        stem.parse::<u64>().ok()
    }

    pub fn latest_epoch(&self) -> Result<Option<u64>, CatalogError> {
        let mut max_epoch: Option<u64> = None;
        for entry in fs::read_dir(&self.manifests_dir)? {
            let entry = entry?;
            if let Some(name) = entry.file_name().to_str() {
                if let Some(epoch) = Self::parse_epoch(name) {
                    max_epoch = Some(max_epoch.map_or(epoch, |curr| curr.max(epoch)));
                }
            }
        }
        Ok(max_epoch)
    }

    pub fn load_epoch(&self, epoch: u64) -> Result<CatalogSnapshot, CatalogError> {
        let path = self.manifest_path(epoch);
        if !path.exists() {
            return Err(CatalogError::EpochNotFound(epoch));
        }
        let data = fs::read_to_string(&path)?;
        Ok(serde_json::from_str(&data)?)
    }

    pub fn load_latest(&self) -> Result<CatalogSnapshot, CatalogError> {
        let epoch = self
            .latest_epoch()?
            .ok_or(CatalogError::EpochNotFound(0))?;
        self.load_epoch(epoch)
    }

    /// Atomic Compare-And-Swap (CAS) commit fenced by `expected_epoch`.
    /// Uses OS-level `O_CREAT | O_EXCL` (`create_new(true)`) so concurrent writers
    /// targeting `expected_epoch + 1` cannot overwrite each other.
    pub fn commit<F>(&self, expected_epoch: u64, mutate: F) -> Result<CatalogSnapshot, CatalogError>
    where
        F: FnOnce(&mut CatalogSnapshot) -> Result<(), CatalogError>,
    {
        let current = self.latest_epoch()?.unwrap_or(0);
        if current != expected_epoch {
            return Err(CatalogError::EpochConflict {
                expected: expected_epoch,
                current,
            });
        }

        let mut next = self.load_epoch(expected_epoch)?;
        next.epoch = expected_epoch + 1;
        mutate(&mut next)?;

        let target_path = self.manifest_path(next.epoch);
        let bytes = serde_json::to_vec_pretty(&next)?;
        match write_atomic_exclusive(&target_path, &bytes) {
            Ok(()) => Ok(next),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                let latest = self.latest_epoch()?.unwrap_or(next.epoch);
                Err(CatalogError::EpochConflict {
                    expected: expected_epoch,
                    current: latest,
                })
            }
            Err(e) => Err(CatalogError::Io(e)),
        }
    }

    /// Optimistic CAS retry loop for commutative updates (e.g., appending disjoint segments).
    pub fn commit_with_retry<F>(
        &self,
        max_retries: usize,
        mut mutate: F,
    ) -> Result<CatalogSnapshot, CatalogError>
    where
        F: FnMut(&mut CatalogSnapshot) -> Result<(), CatalogError>,
    {
        for _ in 0..=max_retries {
            let latest = self.load_latest()?;
            match self.commit(latest.epoch, &mut mutate) {
                Ok(snap) => return Ok(snap),
                Err(CatalogError::EpochConflict { .. }) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(CatalogError::MaxRetriesExceeded(max_retries))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    use std::thread;

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_storage_dir(label: &str) -> PathBuf {
        let id = TEST_COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "lattice_catalog_test_{}_{}_{}",
            label,
            std::process::id(),
            id
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn dummy_segment(id: &str, kind: SegmentKind, epoch: u64) -> SegmentEntry {
        SegmentEntry {
            segment_id: id.to_string(),
            kind,
            row_count: 100,
            min_epoch_rules: epoch,
            kafka_partition: Some(0),
            kafka_offset_end: Some(100),
            created_at_ms: 1797136000000,
        }
    }

    #[test]
    fn bootstraps_epoch_zero_and_fences_stale_writer() {
        let dir = temp_storage_dir("fence");
        let catalog = Catalog::open(&dir, KeySpec::Single("id".to_string())).unwrap();

        let snap0 = catalog.load_latest().unwrap();
        assert_eq!(snap0.epoch, 0);

        // Writer A commits epoch 0 -> 1
        let snap1 = catalog
            .commit(0, |s| {
                s.register_segment(dummy_segment("seg_a.lls", SegmentKind::HotLls, 0));
                Ok(())
            })
            .unwrap();
        assert_eq!(snap1.epoch, 1);

        // Stale Writer B tries to commit against epoch 0 -> must be fenced out
        let err = catalog
            .commit(0, |s| {
                s.register_segment(dummy_segment("seg_b.lls", SegmentKind::HotLls, 0));
                Ok(())
            })
            .unwrap_err();

        assert!(matches!(
            err,
            CatalogError::EpochConflict {
                expected: 0,
                current: 1
            }
        ));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn concurrent_writers_never_lose_segments_with_cas_retry() {
        let dir = temp_storage_dir("concurrent");
        let catalog = Arc::new(Catalog::open(&dir, KeySpec::Single("id".to_string())).unwrap());

        let mut handles = Vec::new();
        for worker_id in 0..8 {
            let cat = Arc::clone(&catalog);
            handles.push(thread::spawn(move || {
                cat.commit_with_retry(64, |s| {
                    let seg_name = format!("worker_{}_seg.lls", worker_id);
                    s.register_segment(dummy_segment(&seg_name, SegmentKind::HotLls, s.epoch));
                    Ok(())
                })
                .unwrap();
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        let final_snap = catalog.load_latest().unwrap();
        assert_eq!(final_snap.epoch, 8);
        assert_eq!(final_snap.active_segments.len(), 8);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn compaction_swap_preserves_concurrently_appended_segments() {
        let dir = temp_storage_dir("compact_swap");
        let catalog = Catalog::open(&dir, KeySpec::Single("id".to_string())).unwrap();

        // Epoch 1: Worker commits seg_1 and seg_2
        let snap1 = catalog
            .commit(0, |s| {
                s.register_segment(dummy_segment("seg_1.lls", SegmentKind::HotLls, 0));
                s.register_segment(dummy_segment("seg_2.lls", SegmentKind::HotLls, 0));
                Ok(())
            })
            .unwrap();

        // Compactor snapshots seg_1 and seg_2 at epoch 1
        let consumed: Vec<String> = snap1
            .active_segments
            .iter()
            .map(|s| s.segment_id.clone())
            .collect();

        // While compactor is running, Worker commits seg_3 at epoch 2
        catalog
            .commit(1, |s| {
                s.register_segment(dummy_segment("seg_3.lls", SegmentKind::HotLls, 1));
                Ok(())
            })
            .unwrap();

        // Compactor finishes and commits via CAS retry -> seg_3 MUST survive
        let snap3 = catalog
            .commit_with_retry(8, |s| {
                s.swap_compacted(
                    &consumed,
                    dummy_segment("compacted_1.parquet", SegmentKind::Parquet, s.epoch),
                );
                Ok(())
            })
            .unwrap();

        assert_eq!(snap3.epoch, 3);
        let active_ids: HashSet<&str> = snap3
            .active_segments
            .iter()
            .map(|s| s.segment_id.as_str())
            .collect();
        assert!(active_ids.contains("seg_3.lls"));
        assert!(active_ids.contains("compacted_1.parquet"));
        assert!(!active_ids.contains("seg_1.lls"));
        assert!(!active_ids.contains("seg_2.lls"));
        assert_eq!(snap3.retired_segments.len(), 2);

        // Time-travel check: epoch 1 still has seg_1 and seg_2 intact
        let historical = catalog.load_epoch(1).unwrap();
        assert_eq!(historical.active_segments.len(), 2);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn rule_promotion_and_rollback_preserve_provenance() {
        let dir = temp_storage_dir("rules");
        let catalog = Catalog::open(&dir, KeySpec::Single("id".to_string())).unwrap();

        let snap1 = catalog
            .commit(0, |s| {
                let changed = s.promote_rule(
                    "id".to_string(),
                    CoercionRule::ExtractLeadingInt,
                    "seg_1.llq".to_string(),
                    1.0,
                );
                assert!(changed);
                Ok(())
            })
            .unwrap();

        assert_eq!(
            snap1.active_rules().get("id"),
            Some(&CoercionRule::ExtractLeadingInt)
        );
        assert_eq!(snap1.rules["id"].promoted_at_epoch, 1);

        // Rollback flips active = false without deleting provenance
        let snap2 = catalog
            .commit(1, |s| {
                assert!(s.rollback_rule("id"));
                Ok(())
            })
            .unwrap();

        assert!(snap2.active_rules().is_empty());
        assert_eq!(snap2.rules["id"].source_llq, "seg_1.llq");
        assert!(!snap2.rules["id"].active);

        let _ = fs::remove_dir_all(&dir);
    }
}
