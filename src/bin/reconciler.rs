use bytes::Bytes;
use lattice_lake::catalog::{Catalog, KeySpec, RuleState, SegmentEntry, SegmentKind};
use lattice_lake::object_storage::build_object_store_from_env;
use lattice_lake::router::{RoutingDecision, VectorRouter};
use lattice_lake::sandbox::{validate_rule_on_batch, CoercionRule, SandboxConfig};
use lattice_lake::storage::{PhysicalValue, ShreddedColumn};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::Message;
use serde_json::Value;
use std::collections::HashMap;
use std::fs;
use std::sync::Arc;
use std::time::Instant;

const SHADOW_MIN_SAMPLES: usize = 10;
const SHADOW_MIN_PASS_RATE: f64 = 0.95;
const LIVE_ROLLBACK_MIN_SAMPLES: usize = 10;
const LIVE_ROLLBACK_MAX_FAILURE_RATE: f64 = 0.15;

fn parse_llq_columns(raw: &str) -> HashMap<String, Vec<String>> {
    let mut columns: HashMap<String, Vec<String>> = HashMap::new();

    if let Ok(val) = serde_json::from_str::<Value>(raw) {
        match val {
            Value::Object(map) => {
                for (k, v) in map {
                    match v {
                        Value::Array(items) => {
                            for item in items {
                                if let Some(s) = item.as_str() {
                                    columns.entry(k.clone()).or_default().push(s.to_string());
                                }
                            }
                        }
                        Value::String(s) => {
                            columns.entry(k).or_default().push(s);
                        }
                        _ => {}
                    }
                }
                return columns;
            }
            Value::Array(rows) => {
                for row in rows {
                    if let Value::Object(map) = row {
                        if let (Some(Value::String(path)), Some(Value::String(raw_val))) =
                            (map.get("path"), map.get("raw_value"))
                        {
                            columns.entry(path.clone()).or_default().push(raw_val.clone());
                        } else {
                            for (k, v) in map {
                                if let Some(s) = v.as_str() {
                                    columns.entry(k).or_default().push(s.to_string());
                                }
                            }
                        }
                    }
                }
                return columns;
            }
            _ => {}
        }
    }

    for line in raw.lines().filter(|l| !l.trim().is_empty()) {
        if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(line) {
            for (k, v) in map {
                if let Some(s) = v.as_str() {
                    columns.entry(k).or_default().push(s.to_string());
                }
            }
        }
    }

    columns
}

fn coerce_to_physical(rule: &CoercionRule, raw: &str) -> Option<PhysicalValue> {
    let healed = rule.apply(raw)?;
    match rule {
        CoercionRule::StripCurrencyToInt | CoercionRule::ExtractLeadingInt => {
            healed.parse::<i64>().ok().map(PhysicalValue::Int64)
        }
        CoercionRule::ExtractIsoDate => Some(PhysicalValue::String(healed)),
        CoercionRule::RegexExtract {
            target_type,
            ..
        } => match target_type {
            lattice_lake::sandbox::TargetType::Int64 => {
                healed.parse::<i64>().ok().map(PhysicalValue::Int64)
            }
            lattice_lake::sandbox::TargetType::Float64 => {
                healed.parse::<f64>().ok().map(PhysicalValue::Float64)
            }
            lattice_lake::sandbox::TargetType::Utf8 => Some(PhysicalValue::String(healed)),
        },
    }
}

async fn backfill_llq_segment(
    store: &Arc<dyn ObjectStore>,
    healed_inputs: &[(String, CoercionRule, Vec<String>)],
    global_schema: &HashMap<String, i32>,
) -> (usize, usize, Option<(String, i64, String)>) {
    let mut columns: HashMap<String, ShreddedColumn> = HashMap::new();
    let mut healed_count = 0usize;
    let mut unhealed_count = 0usize;

    for (col_name, rule, raw_values) in healed_inputs {
        let sid = *global_schema.get(col_name).unwrap_or(&-1);
        let mut phys_values = Vec::with_capacity(raw_values.len());
        let mut def_levels = Vec::with_capacity(raw_values.len());
        let mut rep_levels = Vec::with_capacity(raw_values.len());

        for raw in raw_values {
            if let Some(phys) = coerce_to_physical(rule, raw) {
                phys_values.push(phys);
                def_levels.push(1);
                rep_levels.push(0);
                healed_count += 1;
            } else {
                unhealed_count += 1;
            }
        }

        if !phys_values.is_empty() {
            columns.insert(
                col_name.clone(),
                ShreddedColumn {
                    sid,
                    values: phys_values,
                    definition_levels: def_levels,
                    repetition_levels: rep_levels,
                },
            );
        }
    }

    if columns.is_empty() {
        return (0, unhealed_count, None);
    }

    let now_utc = chrono::Utc::now();
    let ts = now_utc.timestamp_millis();
    let partition_key = format!("dt={}", now_utc.format("%Y-%m-%d"));
    let backfill_name = format!("backfill_{}.lls", ts);
    let json = serde_json::to_string(&columns).unwrap();

    store
        .put(
            &ObjectPath::from(backfill_name.as_str()),
            PutPayload::from(Bytes::from(json)),
        )
        .await
        .expect("Failed to write backfill .lls to ObjectStore");

    (healed_count, unhealed_count, Some((backfill_name, ts, partition_key)))
}

#[tokio::main]
async fn main() {
    println!("⚖️ Event-Driven Neurosymbolic Reconciler Booting (Shadow Mode + Auto-Rollback)...");
    let (store, store_desc) =
        build_object_store_from_env().expect("Failed to initialize ObjectStore");
    let catalog = Catalog::open(Arc::clone(&store), KeySpec::Single("id".to_string()))
        .await
        .expect("Failed to open catalog");

    let local_cache_dir = std::env::current_dir().unwrap().join("lakehouse_storage");
    fs::create_dir_all(&local_cache_dir).unwrap();
    let cluster_store = local_cache_dir.join("lattice_clusters.json");

    let mut router =
        VectorRouter::new(&cluster_store, 0.92).expect("Failed to initialize VectorRouter");

    let boot_snap = catalog.load_latest().await.expect("Failed to load manifest");
    println!(
        "🧠 Ready at Epoch {} | Store: {} ({} clusters, {} active rules, {} shadow rules).",
        boot_snap.epoch,
        store_desc,
        router.cluster_count(),
        boot_snap.active_rules().len(),
        boot_snap.shadow_rules().len()
    );

    let consumer: StreamConsumer = ClientConfig::new()
        .set("group.id", "reconciler_group_v2")
        .set("bootstrap.servers", "127.0.0.1:19092")
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .set("topic.metadata.refresh.interval.ms", "1000")
        .create()
        .unwrap();

    consumer
        .subscribe(&["lls_commits", "llq_quarantine"])
        .unwrap();
    println!("📡 Listening to 'lls_commits' and 'llq_quarantine' (manual offset commits)...");

    loop {
        if let Ok(m) = consumer.recv().await {
            if let Some(payload) = m.payload() {
                if let Ok(file_name) = std::str::from_utf8(payload) {
                    let file_name = file_name.trim();
                    let obj_path = ObjectPath::from(file_name);

                    if file_name.ends_with(".llq") {
                        let raw_bytes = match store.get(&obj_path).await {
                            Ok(res) => match res.bytes().await {
                                Ok(b) => b,
                                Err(_) => {
                                    let _ = consumer.commit_message(&m, CommitMode::Sync);
                                    continue;
                                }
                            },
                            Err(_) => {
                                let _ = consumer.commit_message(&m, CommitMode::Sync);
                                continue;
                            }
                        };

                        if let Ok(raw) = std::str::from_utf8(&raw_bytes) {
                            let heal_start = Instant::now();
                            let latest = catalog.load_latest().await.expect("Failed to load manifest");
                            let active_rules = latest.active_rules();
                            let shadow_rules = latest.shadow_rules();
                            let column_batches = parse_llq_columns(raw);

                            let mut direct_promotions: Vec<(String, CoercionRule, f64)> =
                                Vec::new();
                            let mut shadow_registrations: Vec<(String, CoercionRule, f64)> =
                                Vec::new();
                            let mut shadow_observations: Vec<(String, usize, usize)> = Vec::new();
                            let mut live_regressions: Vec<(String, usize, usize)> = Vec::new();
                            let mut healed_inputs: Vec<(String, CoercionRule, Vec<String>)> =
                                Vec::new();
                            let mut had_tier3 = false;

                            for (col, values) in column_batches {
                                let refs: Vec<&str> = values.iter().map(|s| s.as_str()).collect();
                                let batch_n = refs.len();

                                // 1. If an Active rule exists, check for live regression or fast-path heal
                                if let Some(existing_rule) = active_rules.get(&col) {
                                    let report = validate_rule_on_batch(
                                        existing_rule,
                                        &refs,
                                        &[],
                                        &SandboxConfig::default(),
                                    );
                                    let successes =
                                        (report.success_rate * batch_n as f64).round() as usize;
                                    let failures = batch_n.saturating_sub(successes);

                                    if failures > 0 {
                                        live_regressions.push((col.clone(), batch_n, failures));
                                    }

                                    if report.passed {
                                        println!(
                                            "⚡ [Epoch {}] TIER 0 Fast-Path '{}' ({:.1}% pass) -> {} [Zero ML]",
                                            latest.epoch,
                                            col,
                                            report.success_rate * 100.0,
                                            existing_rule.short_name()
                                        );
                                        healed_inputs.push((col, existing_rule.clone(), values));
                                        continue;
                                    }
                                }

                                // 2. Evaluate Shadow rule if one is currently under observation
                                if let Some(shadow_rule) = shadow_rules.get(&col) {
                                    let s_report = validate_rule_on_batch(
                                        shadow_rule,
                                        &refs,
                                        &[],
                                        &SandboxConfig::default(),
                                    );
                                    let s_ok =
                                        (s_report.success_rate * batch_n as f64).round() as usize;
                                    shadow_observations.push((col.clone(), batch_n, s_ok));
                                    println!(
                                        "🌒 [Epoch {}] SHADOW eval '{}' -> {} ({:.1}% pass across {} samples)",
                                        latest.epoch,
                                        col,
                                        shadow_rule.short_name(),
                                        s_report.success_rate * 100.0,
                                        batch_n
                                    );
                                }

                                // 3. Route through Tier 1 / Tier 2 / Tier 3
                                match router.route_batch(&col, &refs, &[]) {
                                    Ok(RoutingDecision::Tier1AutoRouted {
                                        cluster_name,
                                        rule,
                                        similarity,
                                        ..
                                    }) => {
                                        let is_regex =
                                            matches!(rule, CoercionRule::RegexExtract { .. });
                                        let already_tracked = active_rules.get(&col) == Some(&rule)
                                            || shadow_rules.get(&col) == Some(&rule);
                                        println!(
                                            "⚡ [Epoch {}] TIER 1 Auto-Routed '{}' via '{}' ({:.2}%) -> {}",
                                            latest.epoch,
                                            col,
                                            cluster_name,
                                            similarity * 100.0,
                                            rule.short_name()
                                        );
                                        if !already_tracked {
                                            if is_regex {
                                                shadow_registrations.push((
                                                    col.clone(),
                                                    rule.clone(),
                                                    similarity as f64,
                                                ));
                                            } else {
                                                direct_promotions.push((
                                                    col.clone(),
                                                    rule.clone(),
                                                    similarity as f64,
                                                ));
                                            }
                                        }
                                        if !is_regex || active_rules.get(&col) == Some(&rule) {
                                            healed_inputs.push((col, rule, values));
                                        } else {
                                            had_tier3 = true;
                                        }
                                    }
                                    Ok(RoutingDecision::Tier2SelfHealed {
                                        cluster_name,
                                        rule,
                                        report,
                                    }) => {
                                        let is_regex =
                                            matches!(rule, CoercionRule::RegexExtract { .. });
                                        println!(
                                            "✅ [Epoch {}] TIER 2 Self-Healed '{}' ({:.1}% pass) -> {} [Learned '{}']",
                                            latest.epoch,
                                            col,
                                            report.success_rate * 100.0,
                                            rule.short_name(),
                                            cluster_name
                                        );
                                        if is_regex {
                                            shadow_registrations.push((
                                                col.clone(),
                                                rule,
                                                report.success_rate as f64,
                                            ));
                                            had_tier3 = true;
                                        } else {
                                            direct_promotions.push((
                                                col.clone(),
                                                rule.clone(),
                                                report.success_rate as f64,
                                            ));
                                            healed_inputs.push((col, rule, values));
                                        }
                                    }
                                    Ok(RoutingDecision::Tier3Quarantined { reason }) => {
                                        println!(
                                            "🛑 [Epoch {}] TIER 3 Quarantined '{}': {}",
                                            latest.epoch, col, reason
                                        );
                                        had_tier3 = true;
                                    }
                                    Err(e) => {
                                        eprintln!("⚠️ Router error on '{}': {}", col, e);
                                        had_tier3 = true;
                                    }
                                }
                            }

                            let (healed_n, unhealed_n, backfill_meta) = if !healed_inputs.is_empty()
                            {
                                backfill_llq_segment(&store, &healed_inputs, &latest.schema).await
                            } else {
                                (0, 0, None)
                            };

                            let has_state_change = !direct_promotions.is_empty()
                                || !shadow_registrations.is_empty()
                                || !shadow_observations.is_empty()
                                || !live_regressions.is_empty()
                                || backfill_meta.is_some();

                            if has_state_change {
                                let fully_healed =
                                    !had_tier3 && unhealed_n == 0 && backfill_meta.is_some();
                                let new_snap = catalog
                                    .commit_with_retry(16, |s| {
                                        for (col, samples, failures) in &live_regressions {
                                            if s.record_live_observation(
                                                col,
                                                *samples,
                                                *failures,
                                                LIVE_ROLLBACK_MIN_SAMPLES,
                                                LIVE_ROLLBACK_MAX_FAILURE_RATE,
                                            ) {
                                                let reason = s
                                                    .rules
                                                    .get(col)
                                                    .and_then(|p| p.rollback_reason.clone())
                                                    .unwrap_or_default();
                                                println!(
                                                    "⏪ [Epoch {}] AUTO-ROLLBACK '{}' -> {:?}: {}",
                                                    s.epoch,
                                                    col,
                                                    RuleState::RolledBack,
                                                    reason
                                                );
                                            }
                                        }
                                        for (col, rule, pass_rate) in &shadow_registrations {
                                            if s.register_shadow_rule(
                                                col.clone(),
                                                rule.clone(),
                                                file_name.to_string(),
                                                *pass_rate,
                                            ) {
                                                println!(
                                                    "🌒 [Epoch {}] Registered SHADOW rule '{}' -> {}",
                                                    s.epoch,
                                                    col,
                                                    rule.short_name()
                                                );
                                            }
                                        }
                                        for (col, samples, ok) in &shadow_observations {
                                            if let Some(promoted) = s.record_shadow_observation(
                                                col,
                                                *samples,
                                                *ok,
                                                SHADOW_MIN_SAMPLES,
                                                SHADOW_MIN_PASS_RATE,
                                            ) {
                                                println!(
                                                    "🌗 [Epoch {}] Shadow transition for '{}': {}",
                                                    s.epoch,
                                                    col,
                                                    if promoted {
                                                        "PROMOTED -> Active"
                                                    } else {
                                                        "REJECTED -> RolledBack"
                                                    }
                                                );
                                            }
                                        }
                                        for (col, rule, pass_rate) in &direct_promotions {
                                            s.promote_rule(
                                                col.clone(),
                                                rule.clone(),
                                                file_name.to_string(),
                                                *pass_rate,
                                            );
                                        }
                                        if let Some((bf_name, ts, part_key)) = &backfill_meta {
                                            s.register_segment(SegmentEntry {
                                                segment_id: bf_name.clone(),
                                                kind: SegmentKind::BackfillLls,
                                                row_count: healed_n,
                                                min_epoch_rules: s.epoch,
                                                kafka_partition: Some(m.partition()),
                                                kafka_offset_end: Some(m.offset()),
                                                created_at_ms: *ts,
                                                partition: Some(part_key.clone()),
                                            });
                                        }
                                        if fully_healed {
                                            s.active_segments
                                                .retain(|seg| seg.segment_id != file_name);
                                            let llq_owned = file_name.to_string();
                                            if !s.retired_segments.contains(&llq_owned) {
                                                s.retired_segments.push(llq_owned);
                                            }
                                        }
                                        Ok(())
                                    })
                                    .await
                                    .expect("Failed to commit reconciler manifest");

                                if let Some((bf_name, _, _)) = &backfill_meta {
                                    println!(
                                        "♻️  [Epoch {}] BACKFILL: {} row(s) {} -> {} ({} unrecoverable) in {:.2} ms",
                                        new_snap.epoch,
                                        healed_n,
                                        file_name,
                                        bf_name,
                                        unhealed_n,
                                        heal_start.elapsed().as_secs_f64() * 1000.0
                                    );
                                }
                            }
                        }

                        let _ = consumer.commit_message(&m, CommitMode::Sync);
                        continue;
                    }

                    if let Ok(res) = store.get(&obj_path).await {
                        if let Ok(bytes) = res.bytes().await {
                            if let Ok(json_map) =
                                serde_json::from_slice::<HashMap<String, Value>>(&bytes)
                            {
                                let latest =
                                    catalog.load_latest().await.expect("Failed to load manifest");
                                let missing_paths: Vec<String> = json_map
                                    .keys()
                                    .filter(|k| !latest.schema.contains_key(*k))
                                    .cloned()
                                    .collect();

                                if !missing_paths.is_empty() {
                                    let new_snap = catalog
                                        .commit_with_retry(16, |s| {
                                            let mut next_sid =
                                                s.schema.values().copied().max().unwrap_or(0) + 1;
                                            for path in &missing_paths {
                                                if !s.schema.contains_key(path) {
                                                    s.schema.insert(path.clone(), next_sid);
                                                    println!(
                                                        "✨ [Epoch {}] Promoted path: '{}' -> Global SID {}",
                                                        s.epoch, path, next_sid
                                                    );
                                                    next_sid += 1;
                                                }
                                            }
                                            Ok(())
                                        })
                                        .await
                                        .expect("Failed to commit schema promotion");

                                    println!(
                                        "💾 Schema Epoch {} committed! Triggered by {}",
                                        new_snap.epoch, file_name
                                    );
                                }
                            }
                        }
                    }

                    let _ = consumer.commit_message(&m, CommitMode::Sync);
                }
            }
        }
    }
}
