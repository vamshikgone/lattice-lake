use crate::observability::metrics;
use crate::sandbox::CoercionRule;
use crate::schema::{
    CompatibilityMode, FieldType, SchemaDefinition, SchemaField, SchemaViolation,
};
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutMode, PutOptions, PutPayload};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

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
    #[serde(default)]
    pub partition: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum RuleState {
    Shadow,
    PendingApproval,
    Active,
    RolledBack,
}

impl Default for RuleState {
    fn default() -> Self {
        RuleState::Active
    }
}

fn default_rollback_cooldown() -> u64 {
    5
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RuleProvenance {
    pub rule: CoercionRule,
    pub promoted_at_epoch: u64,
    pub source_llq: String,
    pub pass_rate: f64,
    pub active: bool,
    #[serde(default)]
    pub state: RuleState,
    #[serde(default)]
    pub shadow_samples: usize,
    #[serde(default)]
    pub shadow_successes: usize,
    #[serde(default)]
    pub live_samples: usize,
    #[serde(default)]
    pub live_failures: usize,
    #[serde(default)]
    pub rollback_reason: Option<String>,
    #[serde(default)]
    pub rolled_back_at_epoch: Option<u64>,
    #[serde(default)]
    pub approved_by: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogSnapshot {
    pub epoch: u64,
    pub key_spec: KeySpec,
    pub schema: HashMap<String, i32>,
    #[serde(default)]
    pub compatibility_mode: CompatibilityMode,
    #[serde(default)]
    pub schema_def: SchemaDefinition,
    pub rules: HashMap<String, RuleProvenance>,
    #[serde(default)]
    pub hitl_columns: HashSet<String>,
    #[serde(default = "default_rollback_cooldown")]
    pub rollback_cooldown_epochs: u64,
    pub active_segments: Vec<SegmentEntry>,
    pub retired_segments: Vec<String>,
}

impl CatalogSnapshot {
    pub fn empty(key_spec: KeySpec) -> Self {
        Self {
            epoch: 0,
            key_spec,
            schema: HashMap::new(),
            compatibility_mode: CompatibilityMode::default(),
            schema_def: SchemaDefinition::empty(),
            rules: HashMap::new(),
            hitl_columns: HashSet::new(),
            rollback_cooldown_epochs: default_rollback_cooldown(),
            active_segments: Vec::new(),
            retired_segments: Vec::new(),
        }
    }

    pub fn active_rules(&self) -> HashMap<String, CoercionRule> {
        self.rules
            .iter()
            .filter(|(_, prov)| prov.active && prov.state == RuleState::Active)
            .map(|(col, prov)| (col.clone(), prov.rule.clone()))
            .collect()
    }

    pub fn shadow_rules(&self) -> HashMap<String, CoercionRule> {
        self.rules
            .iter()
            .filter(|(_, prov)| prov.state == RuleState::Shadow)
            .map(|(col, prov)| (col.clone(), prov.rule.clone()))
            .collect()
    }

    pub fn pending_approval_rules(&self) -> HashMap<String, RuleProvenance> {
        self.rules
            .iter()
            .filter(|(_, prov)| prov.state == RuleState::PendingApproval)
            .map(|(col, prov)| (col.clone(), prov.clone()))
            .collect()
    }

    pub fn require_hitl_approval(&mut self, col: String) -> bool {
        self.hitl_columns.insert(col)
    }

    pub fn segments_by_kind(&self, kind: SegmentKind) -> Vec<&SegmentEntry> {
        self.active_segments
            .iter()
            .filter(|s| s.kind == kind)
            .collect()
    }

    pub fn register_segment(&mut self, entry: SegmentEntry) {
        if !self
            .active_segments
            .iter()
            .any(|s| s.segment_id == entry.segment_id)
        {
            self.active_segments.push(entry);
        }
    }

    /// Validates and applies a full `SchemaDefinition` evolution under `self.compatibility_mode`.
    /// Preserves SIDs for existing columns, bumps `schema_def.version`, and syncs `self.schema`.
    pub fn evolve_schema(
        &mut self,
        mut next: SchemaDefinition,
    ) -> Result<bool, Vec<SchemaViolation>> {
        self.schema_def
            .check_compatibility(&next, self.compatibility_mode)?;

        let mut next_sid = self
            .schema_def
            .next_sid()
            .max(self.schema.values().copied().max().unwrap_or(0) + 1);

        for field in &mut next.fields {
            if let Some(existing) = self.schema_def.field(&field.name) {
                field.sid = existing.sid;
            } else if let Some(&sid) = self.schema.get(&field.name) {
                field.sid = sid;
            } else {
                field.sid = next_sid;
                next_sid += 1;
            }
        }

        if next.fields == self.schema_def.fields {
            return Ok(false);
        }

        next.version = self.schema_def.version + 1;
        self.schema_def = next;
        self.schema.clear();
        for field in &self.schema_def.fields {
            self.schema.insert(field.name.clone(), field.sid);
        }
        Ok(true)
    }

    /// Proposes adding or updating a single column under `self.compatibility_mode`.
    pub fn propose_column(
        &mut self,
        name: String,
        field_type: FieldType,
        nullable: bool,
    ) -> Result<bool, Vec<SchemaViolation>> {
        let mut candidate = self.schema_def.clone();
        if let Some(existing) = candidate.fields.iter_mut().find(|f| f.name == name) {
            if existing.field_type == field_type && existing.nullable == nullable {
                return Ok(false);
            }
            existing.field_type = field_type;
            existing.nullable = nullable;
        } else {
            let sid = candidate.next_sid();
            candidate
                .fields
                .push(SchemaField::new(name, field_type, nullable, sid));
        }
        self.evolve_schema(candidate)
    }

    /// Directly promotes a rule to Active (used for immediate promotion or manual override).
    pub fn promote_rule(
        &mut self,
        col: String,
        rule: CoercionRule,
        source_llq: String,
        pass_rate: f64,
    ) -> bool {
        if let Some(existing) = self.rules.get(&col) {
            if existing.active && existing.state == RuleState::Active && existing.rule == rule {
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
                state: RuleState::Active,
                shadow_samples: 0,
                shadow_successes: 0,
                live_samples: 0,
                live_failures: 0,
                rollback_reason: None,
                rolled_back_at_epoch: None,
                approved_by: None,
            },
        );
        true
    }

    /// Registers a newly synthesized rule in Shadow mode before activating on the hot path.
    /// Blocks re-registration of a rolled-back rule until `rollback_cooldown_epochs` have elapsed.
    pub fn register_shadow_rule(
        &mut self,
        col: String,
        rule: CoercionRule,
        source_llq: String,
        pass_rate: f64,
    ) -> bool {
        if let Some(existing) = self.rules.get(&col) {
            if existing.rule == rule {
                if matches!(
                    existing.state,
                    RuleState::Shadow | RuleState::PendingApproval | RuleState::Active
                ) {
                    return false;
                }
                if existing.state == RuleState::RolledBack {
                    if let Some(rb_epoch) = existing.rolled_back_at_epoch {
                        if self.epoch.saturating_sub(rb_epoch) < self.rollback_cooldown_epochs {
                            return false;
                        }
                    }
                }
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
                active: false,
                state: RuleState::Shadow,
                shadow_samples: 0,
                shadow_successes: 0,
                live_samples: 0,
                live_failures: 0,
                rollback_reason: None,
                rolled_back_at_epoch: None,
                approved_by: None,
            },
        );
        true
    }

    /// Records shadow evaluation results. Returns the transitioned `RuleState`
    /// (`Active`, `PendingApproval` if column requires HITL sign-off, or `RolledBack`),
    /// or `None` if still collecting samples.
    pub fn record_shadow_observation(
        &mut self,
        col: &str,
        samples: usize,
        successes: usize,
        min_samples: usize,
        min_pass_rate: f64,
    ) -> Option<RuleState> {
        let target_epoch = self.epoch;
        let requires_hitl = self.hitl_columns.contains(col);
        let prov = self.rules.get_mut(col)?;
        if prov.state != RuleState::Shadow {
            return None;
        }
        prov.shadow_samples += samples;
        prov.shadow_successes += successes;

        if prov.shadow_samples < min_samples {
            return None;
        }

        let rate = prov.shadow_successes as f64 / prov.shadow_samples as f64;
        prov.pass_rate = rate;
        if rate >= min_pass_rate {
            if requires_hitl {
                prov.state = RuleState::PendingApproval;
                prov.active = false;
                prov.rollback_reason = None;
                Some(RuleState::PendingApproval)
            } else {
                prov.state = RuleState::Active;
                prov.active = true;
                prov.promoted_at_epoch = target_epoch;
                prov.rollback_reason = None;
                Some(RuleState::Active)
            }
        } else {
            prov.state = RuleState::RolledBack;
            prov.active = false;
            prov.rolled_back_at_epoch = Some(target_epoch);
            prov.rollback_reason = Some(format!(
                "Shadow validation failed: {:.1}% pass rate ({}/{}) below {:.1}%",
                rate * 100.0,
                prov.shadow_successes,
                prov.shadow_samples,
                min_pass_rate * 100.0
            ));
            Some(RuleState::RolledBack)
        }
    }

    /// Steward sign-off: promotes a `PendingApproval` (or `Shadow`) rule to `Active`.
    pub fn approve_rule(&mut self, col: &str, approver: String) -> bool {
        let target_epoch = self.epoch;
        if let Some(prov) = self.rules.get_mut(col) {
            if matches!(prov.state, RuleState::PendingApproval | RuleState::Shadow) {
                prov.state = RuleState::Active;
                prov.active = true;
                prov.promoted_at_epoch = target_epoch;
                prov.approved_by = Some(approver);
                prov.rollback_reason = None;
                return true;
            }
        }
        false
    }

    /// Steward rejection: moves a `PendingApproval` (or `Shadow`) rule to `RolledBack` with cooldown.
    pub fn reject_rule(&mut self, col: &str, reason: String) -> bool {
        let target_epoch = self.epoch;
        if let Some(prov) = self.rules.get_mut(col) {
            if matches!(prov.state, RuleState::PendingApproval | RuleState::Shadow) {
                prov.state = RuleState::RolledBack;
                prov.active = false;
                prov.rolled_back_at_epoch = Some(target_epoch);
                prov.rollback_reason = Some(format!("Rejected by steward: {}", reason));
                return true;
            }
        }
        false
    }

    /// Records live hot-path telemetry for an Active rule. Returns `true` if the rule
    /// breached `max_failure_rate` and was automatically rolled back.
    pub fn record_live_observation(
        &mut self,
        col: &str,
        samples: usize,
        failures: usize,
        min_samples: usize,
        max_failure_rate: f64,
    ) -> bool {
        let target_epoch = self.epoch;
        let prov = match self.rules.get_mut(col) {
            Some(p) if p.state == RuleState::Active => p,
            _ => return false,
        };
        prov.live_samples += samples;
        prov.live_failures += failures;

        if prov.live_samples < min_samples {
            return false;
        }

        let fail_rate = prov.live_failures as f64 / prov.live_samples as f64;
        if fail_rate > max_failure_rate {
            prov.state = RuleState::RolledBack;
            prov.active = false;
            prov.rolled_back_at_epoch = Some(target_epoch);
            prov.rollback_reason = Some(format!(
                "Auto-rollback on live regression: {:.1}% failure rate ({}/{}) exceeded {:.1}%",
                fail_rate * 100.0,
                prov.live_failures,
                prov.live_samples,
                max_failure_rate * 100.0
            ));
            return true;
        }
        false
    }

    pub fn rollback_rule(&mut self, col: &str) -> bool {
        let target_epoch = self.epoch;
        if let Some(prov) = self.rules.get_mut(col) {
            if prov.active || prov.state != RuleState::RolledBack {
                prov.active = false;
                prov.state = RuleState::RolledBack;
                prov.rolled_back_at_epoch = Some(target_epoch);
                prov.rollback_reason = Some("Manual rollback".to_string());
                return true;
            }
        }
        false
    }

    pub fn swap_compacted_many(
        &mut self,
        consumed_ids: &[String],
        compacted_entries: Vec<SegmentEntry>,
    ) {
        let consumed: HashSet<&str> = consumed_ids.iter().map(|s| s.as_str()).collect();
        self.active_segments
            .retain(|seg| !consumed.contains(seg.segment_id.as_str()));
        for entry in compacted_entries {
            self.register_segment(entry);
        }
        for id in consumed_ids {
            if !self.retired_segments.contains(id) {
                self.retired_segments.push(id.clone());
            }
        }
    }

    pub fn swap_compacted(&mut self, consumed_ids: &[String], compacted_entry: SegmentEntry) {
        self.swap_compacted_many(consumed_ids, vec![compacted_entry]);
    }
}

#[derive(Debug)]
pub enum CatalogError {
    Store(object_store::Error),
    Serde(serde_json::Error),
    EpochConflict { expected: u64, current: u64 },
    EpochNotFound(u64),
    MaxRetriesExceeded(usize),
    SchemaIncompatible(Vec<SchemaViolation>),
}

impl fmt::Display for CatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CatalogError::Store(e) => write!(f, "Catalog object_store error: {}", e),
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
            CatalogError::SchemaIncompatible(violations) => {
                let msgs: Vec<String> = violations.iter().map(|v| v.to_string()).collect();
                write!(f, "Schema compatibility error: {}", msgs.join("; "))
            }
        }
    }
}

impl std::error::Error for CatalogError {}

impl From<object_store::Error> for CatalogError {
    fn from(e: object_store::Error) -> Self {
        CatalogError::Store(e)
    }
}

impl From<serde_json::Error> for CatalogError {
    fn from(e: serde_json::Error) -> Self {
        CatalogError::Serde(e)
    }
}

impl From<Vec<SchemaViolation>> for CatalogError {
    fn from(v: Vec<SchemaViolation>) -> Self {
        CatalogError::SchemaIncompatible(v)
    }
}

#[derive(Debug, Clone)]
pub struct Catalog {
    store: Arc<dyn ObjectStore>,
    manifests_prefix: ObjectPath,
}

impl Catalog {
    pub async fn open(
        store: Arc<dyn ObjectStore>,
        default_key_spec: KeySpec,
    ) -> Result<Self, CatalogError> {
        let catalog = Self {
            store,
            manifests_prefix: ObjectPath::from("manifests"),
        };

        if catalog.latest_epoch().await?.is_none() {
            let initial = CatalogSnapshot::empty(default_key_spec);
            let bytes = Bytes::from(serde_json::to_vec_pretty(&initial)?);
            let path = catalog.manifest_path(0);
            match catalog
                .store
                .put_opts(
                    &path,
                    PutPayload::from(bytes),
                    PutOptions::from(PutMode::Create),
                )
                .await
            {
                Ok(_) => {}
                Err(object_store::Error::AlreadyExists { .. }) => {}
                Err(e) => return Err(CatalogError::Store(e)),
            }
        }

        Ok(catalog)
    }

    pub fn store(&self) -> Arc<dyn ObjectStore> {
        Arc::clone(&self.store)
    }

    fn manifest_path(&self, epoch: u64) -> ObjectPath {
        ObjectPath::from(format!("manifests/manifest_v{:08}.json", epoch))
    }

    fn parse_epoch(file_name: &str) -> Option<u64> {
        let stem = file_name.strip_prefix("manifest_v")?.strip_suffix(".json")?;
        stem.parse::<u64>().ok()
    }

    pub async fn list_epochs(&self) -> Result<Vec<u64>, CatalogError> {
        let metas = self
            .store
            .list(Some(&self.manifests_prefix))
            .try_collect::<Vec<_>>()
            .await?;

        let mut epochs: Vec<u64> = metas
            .iter()
            .filter_map(|m| m.location.filename().and_then(Self::parse_epoch))
            .collect();
        epochs.sort_unstable();
        Ok(epochs)
    }

    pub async fn latest_epoch(&self) -> Result<Option<u64>, CatalogError> {
        Ok(self.list_epochs().await?.into_iter().last())
    }

    pub async fn load_epoch(&self, epoch: u64) -> Result<CatalogSnapshot, CatalogError> {
        let path = self.manifest_path(epoch);
        let result = match self.store.get(&path).await {
            Ok(r) => r,
            Err(object_store::Error::NotFound { .. }) => {
                return Err(CatalogError::EpochNotFound(epoch))
            }
            Err(e) => return Err(CatalogError::Store(e)),
        };
        let bytes = result.bytes().await?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    pub async fn load_latest(&self) -> Result<CatalogSnapshot, CatalogError> {
        let epoch = self
            .latest_epoch()
            .await?
            .ok_or(CatalogError::EpochNotFound(0))?;
        self.load_epoch(epoch).await
    }

    pub async fn commit<F>(
        &self,
        expected_epoch: u64,
        mutate: F,
    ) -> Result<CatalogSnapshot, CatalogError>
    where
        F: FnOnce(&mut CatalogSnapshot) -> Result<(), CatalogError>,
    {
        let current = self.latest_epoch().await?.unwrap_or(0);
        if current != expected_epoch {
            metrics().catalog_conflicts_total.inc();
            return Err(CatalogError::EpochConflict {
                expected: expected_epoch,
                current,
            });
        }

        let mut next = self.load_epoch(expected_epoch).await?;
        next.epoch = expected_epoch + 1;
        mutate(&mut next)?;

        let target_path = self.manifest_path(next.epoch);
        let bytes = Bytes::from(serde_json::to_vec_pretty(&next)?);
        match self
            .store
            .put_opts(
                &target_path,
                PutPayload::from(bytes),
                PutOptions::from(PutMode::Create),
            )
            .await
        {
            Ok(_) => {
                metrics().catalog_commits_total.inc();
                Ok(next)
            }
            Err(object_store::Error::AlreadyExists { .. }) => {
                metrics().catalog_conflicts_total.inc();
                let latest = self.latest_epoch().await?.unwrap_or(next.epoch);
                Err(CatalogError::EpochConflict {
                    expected: expected_epoch,
                    current: latest,
                })
            }
            Err(e) => Err(CatalogError::Store(e)),
        }
    }

    pub async fn commit_with_retry<F>(
        &self,
        max_retries: usize,
        mut mutate: F,
    ) -> Result<CatalogSnapshot, CatalogError>
    where
        F: FnMut(&mut CatalogSnapshot) -> Result<(), CatalogError>,
    {
        for _ in 0..=max_retries {
            let latest = self.load_latest().await?;
            match self.commit(latest.epoch, &mut mutate).await {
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
    use object_store::local::LocalFileSystem;
    use object_store::memory::InMemory;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_local_store(label: &str) -> (Arc<dyn ObjectStore>, PathBuf) {
        let id = TEST_COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "lattice_obj_catalog_test_{}_{}_{}",
            label,
            std::process::id(),
            id
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let store = Arc::new(LocalFileSystem::new_with_prefix(&dir).unwrap());
        (store, dir)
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
            partition: None,
        }
    }

    #[tokio::test]
    async fn bootstraps_epoch_zero_and_fences_stale_writer() {
        let (store, dir) = temp_local_store("fence");
        let catalog = Catalog::open(store, KeySpec::Single("id".to_string()))
            .await
            .unwrap();

        let snap0 = catalog.load_latest().await.unwrap();
        assert_eq!(snap0.epoch, 0);

        let snap1 = catalog
            .commit(0, |s| {
                s.register_segment(dummy_segment("seg_a.lls", SegmentKind::HotLls, 0));
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(snap1.epoch, 1);

        let err = catalog
            .commit(0, |s| {
                s.register_segment(dummy_segment("seg_b.lls", SegmentKind::HotLls, 0));
                Ok(())
            })
            .await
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

    #[tokio::test]
    async fn concurrent_writers_never_lose_segments_with_cas_retry() {
        let (store, dir) = temp_local_store("concurrent");
        let catalog = Arc::new(
            Catalog::open(store, KeySpec::Single("id".to_string()))
                .await
                .unwrap(),
        );

        let mut handles = Vec::new();
        for worker_id in 0..8 {
            let cat = Arc::clone(&catalog);
            handles.push(tokio::spawn(async move {
                cat.commit_with_retry(64, |s| {
                    let seg_name = format!("worker_{}_seg.lls", worker_id);
                    s.register_segment(dummy_segment(&seg_name, SegmentKind::HotLls, s.epoch));
                    Ok(())
                })
                .await
                .unwrap();
            }));
        }

        for h in handles {
            h.await.unwrap();
        }

        let final_snap = catalog.load_latest().await.unwrap();
        assert_eq!(final_snap.epoch, 8);
        assert_eq!(final_snap.active_segments.len(), 8);

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn compaction_swap_preserves_concurrently_appended_segments() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = Catalog::open(store, KeySpec::Single("id".to_string()))
            .await
            .unwrap();

        let snap1 = catalog
            .commit(0, |s| {
                s.register_segment(dummy_segment("seg_1.lls", SegmentKind::HotLls, 0));
                s.register_segment(dummy_segment("seg_2.lls", SegmentKind::HotLls, 0));
                Ok(())
            })
            .await
            .unwrap();

        let consumed: Vec<String> = snap1
            .active_segments
            .iter()
            .map(|s| s.segment_id.clone())
            .collect();

        catalog
            .commit(1, |s| {
                s.register_segment(dummy_segment("seg_3.lls", SegmentKind::HotLls, 1));
                Ok(())
            })
            .await
            .unwrap();

        let snap3 = catalog
            .commit_with_retry(8, |s| {
                let mut compacted = dummy_segment(
                    "data/dt=2026-12-13/compacted_1.parquet",
                    SegmentKind::Parquet,
                    s.epoch,
                );
                compacted.partition = Some("dt=2026-12-13".to_string());
                s.swap_compacted(&consumed, compacted);
                Ok(())
            })
            .await
            .unwrap();

        assert_eq!(snap3.epoch, 3);
        let active_ids: HashSet<&str> = snap3
            .active_segments
            .iter()
            .map(|s| s.segment_id.as_str())
            .collect();
        assert!(active_ids.contains("seg_3.lls"));
        assert!(active_ids.contains("data/dt=2026-12-13/compacted_1.parquet"));
        assert!(!active_ids.contains("seg_1.lls"));
        assert!(!active_ids.contains("seg_2.lls"));
        assert_eq!(snap3.retired_segments.len(), 2);

        let historical = catalog.load_epoch(1).await.unwrap();
        assert_eq!(historical.active_segments.len(), 2);
    }

    #[tokio::test]
    async fn rule_promotion_and_rollback_preserve_provenance() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = Catalog::open(store, KeySpec::Single("id".to_string()))
            .await
            .unwrap();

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
            .await
            .unwrap();

        assert_eq!(
            snap1.active_rules().get("id"),
            Some(&CoercionRule::ExtractLeadingInt)
        );
        assert_eq!(snap1.rules["id"].promoted_at_epoch, 1);

        let snap2 = catalog
            .commit(1, |s| {
                assert!(s.rollback_rule("id"));
                Ok(())
            })
            .await
            .unwrap();

        assert!(snap2.active_rules().is_empty());
        assert_eq!(snap2.rules["id"].source_llq, "seg_1.llq");
        assert!(!snap2.rules["id"].active);
        assert_eq!(snap2.rules["id"].state, RuleState::RolledBack);
    }

    #[tokio::test]
    async fn shadow_rule_promotes_after_clearing_threshold() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = Catalog::open(store, KeySpec::Single("id".to_string()))
            .await
            .unwrap();

        let snap1 = catalog
            .commit(0, |s| {
                assert!(s.register_shadow_rule(
                    "id".to_string(),
                    CoercionRule::ExtractLeadingInt,
                    "seg_1.llq".to_string(),
                    1.0,
                ));
                Ok(())
            })
            .await
            .unwrap();

        assert!(snap1.active_rules().is_empty());
        assert_eq!(
            snap1.shadow_rules().get("id"),
            Some(&CoercionRule::ExtractLeadingInt)
        );

        let snap2 = catalog
            .commit(1, |s| {
                assert_eq!(s.record_shadow_observation("id", 10, 10, 20, 0.95), None);
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(snap2.rules["id"].state, RuleState::Shadow);

        let snap3 = catalog
            .commit(2, |s| {
                assert_eq!(
                    s.record_shadow_observation("id", 15, 15, 20, 0.95),
                    Some(RuleState::Active)
                );
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(snap3.rules["id"].state, RuleState::Active);
        assert_eq!(
            snap3.active_rules().get("id"),
            Some(&CoercionRule::ExtractLeadingInt)
        );
    }

    #[tokio::test]
    async fn active_rule_auto_rolls_back_on_live_regression() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = Catalog::open(store, KeySpec::Single("id".to_string()))
            .await
            .unwrap();

        catalog
            .commit(0, |s| {
                s.promote_rule(
                    "id".to_string(),
                    CoercionRule::ExtractLeadingInt,
                    "seg_1.llq".to_string(),
                    1.0,
                );
                Ok(())
            })
            .await
            .unwrap();

        let snap2 = catalog
            .commit(1, |s| {
                let rolled_back = s.record_live_observation("id", 20, 8, 10, 0.15);
                assert!(rolled_back);
                Ok(())
            })
            .await
            .unwrap();

        assert!(snap2.active_rules().is_empty());
        assert_eq!(snap2.rules["id"].state, RuleState::RolledBack);
        assert!(snap2.rules["id"]
            .rollback_reason
            .as_deref()
            .unwrap_or_default()
            .contains("Auto-rollback on live regression"));
    }

    #[tokio::test]
    async fn atomic_schema_evolution_preserves_historical_versions() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = Catalog::open(store, KeySpec::Single("id".to_string()))
            .await
            .unwrap();

        let snap1 = catalog
            .commit(0, |s| {
                let initial = SchemaDefinition {
                    version: 0,
                    fields: vec![
                        SchemaField::new("id", FieldType::Int64, false, 1),
                        SchemaField::new("name", FieldType::Utf8, true, 2),
                    ],
                };
                assert!(s.evolve_schema(initial)?);
                Ok(())
            })
            .await
            .unwrap();

        assert_eq!(snap1.schema_def.version, 1);
        assert_eq!(snap1.schema.get("id"), Some(&1));
        assert_eq!(snap1.schema.get("name"), Some(&2));

        let snap2 = catalog
            .commit(1, |s| {
                assert!(s.propose_column(
                    "created_at".to_string(),
                    FieldType::TimestampUtc,
                    true,
                )?);
                Ok(())
            })
            .await
            .unwrap();

        assert_eq!(snap2.schema_def.version, 2);
        assert_eq!(snap2.schema_def.fields.len(), 3);
        assert_eq!(snap2.schema.get("created_at"), Some(&3));

        let hist = catalog.load_epoch(1).await.unwrap();
        assert_eq!(hist.schema_def.version, 1);
        assert_eq!(hist.schema_def.fields.len(), 2);
    }

    #[tokio::test]
    async fn incompatible_schema_change_aborts_commit_without_advancing_epoch() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = Catalog::open(store, KeySpec::Single("id".to_string()))
            .await
            .unwrap();

        catalog
            .commit(0, |s| {
                s.propose_column("id".to_string(), FieldType::Int64, false)?;
                s.propose_column("name".to_string(), FieldType::Utf8, true)?;
                Ok(())
            })
            .await
            .unwrap();

        let err = catalog
            .commit(1, |s| {
                s.propose_column("id".to_string(), FieldType::Utf8, false)?;
                Ok(())
            })
            .await
            .unwrap_err();

        assert!(matches!(err, CatalogError::SchemaIncompatible(_)));
        assert_eq!(catalog.latest_epoch().await.unwrap(), Some(1));
    }

    #[tokio::test]
    async fn propose_column_is_idempotent_for_unchanged_types() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = Catalog::open(store, KeySpec::Single("id".to_string()))
            .await
            .unwrap();

        let snap1 = catalog
            .commit(0, |s| {
                assert!(s.propose_column(
                    "amount".to_string(),
                    FieldType::Decimal128 {
                        precision: 12,
                        scale: 2,
                    },
                    true,
                )?);
                assert!(!s.propose_column(
                    "amount".to_string(),
                    FieldType::Decimal128 {
                        precision: 12,
                        scale: 2,
                    },
                    true,
                )?);
                Ok(())
            })
            .await
            .unwrap();

        assert_eq!(snap1.schema_def.version, 1);
        assert_eq!(snap1.schema_def.fields.len(), 1);
    }

    #[tokio::test]
    async fn hitl_column_routes_shadow_rule_to_pending_approval_until_steward_approves() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = Catalog::open(store, KeySpec::Single("id".to_string()))
            .await
            .unwrap();

        catalog
            .commit(0, |s| {
                s.require_hitl_approval("amount".to_string());
                s.register_shadow_rule(
                    "amount".to_string(),
                    CoercionRule::StripCurrencyToInt,
                    "seg_1.llq".to_string(),
                    1.0,
                );
                Ok(())
            })
            .await
            .unwrap();

        let snap2 = catalog
            .commit(1, |s| {
                let state = s.record_shadow_observation("amount", 20, 20, 10, 0.95);
                assert_eq!(state, Some(RuleState::PendingApproval));
                Ok(())
            })
            .await
            .unwrap();

        assert!(snap2.active_rules().is_empty());
        assert_eq!(snap2.pending_approval_rules().len(), 1);

        let snap3 = catalog
            .commit(2, |s| {
                assert!(s.approve_rule("amount", "steward@lattice".to_string()));
                Ok(())
            })
            .await
            .unwrap();

        assert_eq!(
            snap3.active_rules().get("amount"),
            Some(&CoercionRule::StripCurrencyToInt)
        );
        assert_eq!(
            snap3.rules["amount"].approved_by.as_deref(),
            Some("steward@lattice")
        );
    }

    #[tokio::test]
    async fn rollback_cooldown_prevents_rule_flapping_until_window_expires() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = Catalog::open(store, KeySpec::Single("id".to_string()))
            .await
            .unwrap();

        catalog
            .commit(0, |s| {
                s.rollback_cooldown_epochs = 3;
                s.promote_rule(
                    "id".to_string(),
                    CoercionRule::ExtractLeadingInt,
                    "seg_1.llq".to_string(),
                    1.0,
                );
                Ok(())
            })
            .await
            .unwrap();

        catalog
            .commit(1, |s| {
                assert!(s.record_live_observation("id", 20, 10, 10, 0.15));
                Ok(())
            })
            .await
            .unwrap();

        let snap3 = catalog
            .commit(2, |s| {
                assert!(!s.register_shadow_rule(
                    "id".to_string(),
                    CoercionRule::ExtractLeadingInt,
                    "seg_2.llq".to_string(),
                    1.0,
                ));
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(snap3.rules["id"].state, RuleState::RolledBack);

        catalog.commit(3, |_| Ok(())).await.unwrap();

        let snap5 = catalog
            .commit(4, |s| {
                assert!(s.register_shadow_rule(
                    "id".to_string(),
                    CoercionRule::ExtractLeadingInt,
                    "seg_3.llq".to_string(),
                    1.0,
                ));
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(snap5.rules["id"].state, RuleState::Shadow);
    }

    #[tokio::test]
    async fn steward_rejection_moves_pending_rule_to_rolled_back() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = Catalog::open(store, KeySpec::Single("id".to_string()))
            .await
            .unwrap();

        catalog
            .commit(0, |s| {
                s.require_hitl_approval("id".to_string());
                s.register_shadow_rule(
                    "id".to_string(),
                    CoercionRule::ExtractLeadingInt,
                    "seg_1.llq".to_string(),
                    1.0,
                );
                s.record_shadow_observation("id", 15, 15, 10, 0.95);
                Ok(())
            })
            .await
            .unwrap();

        let snap2 = catalog
            .commit(1, |s| {
                assert!(s.reject_rule("id", "Unsafe prefix stripping".to_string()));
                Ok(())
            })
            .await
            .unwrap();

        assert_eq!(snap2.rules["id"].state, RuleState::RolledBack);
        assert!(snap2.rules["id"]
            .rollback_reason
            .as_deref()
            .unwrap_or_default()
            .contains("Unsafe prefix stripping"));
    }
}
