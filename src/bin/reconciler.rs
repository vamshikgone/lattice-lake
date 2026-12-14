use lattice_lake::catalog::{Catalog, KeySpec, SegmentEntry, SegmentKind};
use lattice_lake::router::{RoutingDecision, VectorRouter};
use lattice_lake::sandbox::{validate_rule_on_batch, CoercionRule, SandboxConfig};
use lattice_lake::storage::{PhysicalValue, ShreddedColumn};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::Message;
use serde_json::Value;
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::time::Instant;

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

fn coerce_to_physical(rule: CoercionRule, raw: &str) -> Option<PhysicalValue> {
    let healed = rule.apply(raw)?;
    match rule {
        CoercionRule::StripCurrencyToInt | CoercionRule::ExtractLeadingInt => {
            healed.parse::<i64>().ok().map(PhysicalValue::Int64)
        }
        CoercionRule::ExtractIsoDate => Some(PhysicalValue::String(healed)),
    }
}

/// Heals quarantined columns and writes a clean backfill_*.lls segment.
/// Returns (healed_row_count, unhealed_row_count, Some((filename, timestamp_ms))).
fn backfill_llq_segment(
    storage_path: &Path,
    healed_inputs: &[(String, CoercionRule, Vec<String>)],
    global_schema: &HashMap<String, i32>,
) -> (usize, usize, Option<(String, i64)>) {
    let mut columns: HashMap<String, ShreddedColumn> = HashMap::new();
    let mut healed_count = 0usize;
    let mut unhealed_count = 0usize;

    for (col_name, rule, raw_values) in healed_inputs {
        let sid = *global_schema.get(col_name).unwrap_or(&-1);
        let mut phys_values = Vec::with_capacity(raw_values.len());
        let mut def_levels = Vec::with_capacity(raw_values.len());
        let mut rep_levels = Vec::with_capacity(raw_values.len());

        for raw in raw_values {
            if let Some(phys) = coerce_to_physical(*rule, raw) {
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

    let ts = chrono::Utc::now().timestamp_millis();
    let backfill_name = format!("backfill_{}.lls", ts);
    let backfill_path = storage_path.join(&backfill_name);
    let json = serde_json::to_string(&columns).unwrap();
    fs::write(&backfill_path, json).unwrap();

    (healed_count, unhealed_count, Some((backfill_name, ts)))
}

#[tokio::main]
async fn main() {
    println!("⚖️ Event-Driven Neurosymbolic Reconciler Booting (Catalog-Fenced)...");
    let storage_path = std::env::current_dir().unwrap().join("lakehouse_storage");
    fs::create_dir_all(&storage_path).unwrap();

    let catalog = Catalog::open(&storage_path, KeySpec::Single("id".to_string()))
        .expect("Failed to open catalog");
    let cluster_store = storage_path.join("lattice_clusters.json");

    let mut router =
        VectorRouter::new(&cluster_store, 0.92).expect("Failed to initialize VectorRouter");

    let boot_snap = catalog.load_latest().expect("Failed to load manifest");
    println!(
        "🧠 Ready at Epoch {} ({} persisted clusters, {} active rules, {} schema paths).",
        boot_snap.epoch,
        router.cluster_count(),
        boot_snap.active_rules().len(),
        boot_snap.schema.len()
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
                    let file_path = storage_path.join(file_name);

                    // --- PATH A: Quarantine File (.llq) -> Self-Heal + Atomic Catalog Backfill ---
                    if file_name.ends_with(".llq") {
                        if !file_path.exists() {
                            let _ = consumer.commit_message(&m, CommitMode::Sync);
                            continue;
                        }

                        if let Ok(raw) = fs::read_to_string(&file_path) {
                            let heal_start = Instant::now();
                            let latest = catalog.load_latest().expect("Failed to load manifest");
                            let active_rules = latest.active_rules();
                            let column_batches = parse_llq_columns(&raw);

                            let mut new_rule_promotions: Vec<(String, CoercionRule, f64)> =
                                Vec::new();
                            let mut healed_inputs: Vec<(String, CoercionRule, Vec<String>)> =
                                Vec::new();
                            let mut had_tier3 = false;

                            for (col, values) in column_batches {
                                let refs: Vec<&str> = values.iter().map(|s| s.as_str()).collect();

                                // Tier 0: Zero-ML fast-path using catalog active rules
                                if let Some(&existing_rule) = active_rules.get(&col) {
                                    let report = validate_rule_on_batch(
                                        existing_rule,
                                        &refs,
                                        &[],
                                        &SandboxConfig::default(),
                                    );
                                    if report.passed {
                                        println!(
                                            "⚡ [Epoch {}] TIER 0 Fast-Path '{}' ({:.1}% pass) -> {:?} [Zero ML]",
                                            latest.epoch,
                                            col,
                                            report.success_rate * 100.0,
                                            existing_rule
                                        );
                                        healed_inputs.push((col, existing_rule, values));
                                        continue;
                                    }
                                }

                                match router.route_batch(&col, &refs, &[]) {
                                    Ok(RoutingDecision::Tier1AutoRouted {
                                        cluster_name,
                                        rule,
                                        similarity,
                                        ..
                                    }) => {
                                        let is_new = active_rules.get(&col) != Some(&rule);
                                        println!(
                                            "⚡ [Epoch {}] TIER 1 Auto-Routed '{}' via '{}' ({:.2}%) -> {:?}{}",
                                            latest.epoch,
                                            col,
                                            cluster_name,
                                            similarity * 100.0,
                                            rule,
                                            if is_new { " [NEW RULE]" } else { " [Rule Active]" }
                                        );
                                        if is_new {
                                            new_rule_promotions.push((
                                                col.clone(),
                                                rule,
                                                similarity as f64,
                                            ));
                                        }
                                        healed_inputs.push((col, rule, values));
                                    }
                                    Ok(RoutingDecision::Tier2SelfHealed {
                                        cluster_name,
                                        rule,
                                        report,
                                    }) => {
                                        let is_new = active_rules.get(&col) != Some(&rule);
                                        println!(
                                            "✅ [Epoch {}] TIER 2 Self-Healed '{}' ({:.1}% pass) -> {:?} [Learned '{}']",
                                            latest.epoch,
                                            col,
                                            report.success_rate * 100.0,
                                            rule,
                                            cluster_name
                                        );
                                        if is_new {
                                            new_rule_promotions.push((
                                                col.clone(),
                                                rule,
                                                report.success_rate as f64,
                                            ));
                                        }
                                        healed_inputs.push((col, rule, values));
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

                            // 1. Write backfill .lls file to disk BEFORE catalog commit
                            let (healed_n, unhealed_n, backfill_meta) = if !healed_inputs.is_empty()
                            {
                                backfill_llq_segment(&storage_path, &healed_inputs, &latest.schema)
                            } else {
                                (0, 0, None)
                            };

                            // 2. Atomically promote rules + register backfill + retire .llq in one CAS epoch
                            if !new_rule_promotions.is_empty() || backfill_meta.is_some() {
                                let fully_healed =
                                    !had_tier3 && unhealed_n == 0 && backfill_meta.is_some();
                                let new_snap = catalog
                                    .commit_with_retry(16, |s| {
                                        for (col, rule, pass_rate) in &new_rule_promotions {
                                            s.promote_rule(
                                                col.clone(),
                                                *rule,
                                                file_name.to_string(),
                                                *pass_rate,
                                            );
                                        }
                                        if let Some((bf_name, ts)) = &backfill_meta {
                                            s.register_segment(SegmentEntry {
                                                segment_id: bf_name.clone(),
                                                kind: SegmentKind::BackfillLls,
                                                row_count: healed_n,
                                                min_epoch_rules: s.epoch,
                                                kafka_partition: Some(m.partition()),
                                                kafka_offset_end: Some(m.offset()),
                                                created_at_ms: *ts,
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
                                    .expect("Failed to commit reconciler manifest");

                                if let Some((bf_name, _)) = &backfill_meta {
                                    println!(
                                        "♻️  [Epoch {}] BACKFILL: {} row(s) {} -> {} ({} unrecoverable) in {:.2} ms",
                                        new_snap.epoch,
                                        healed_n,
                                        file_name,
                                        bf_name,
                                        unhealed_n,
                                        heal_start.elapsed().as_secs_f64() * 1000.0
                                    );
                                    if fully_healed {
                                        let healed_path =
                                            storage_path.join(format!("{}.healed", file_name));
                                        let _ = fs::rename(&file_path, healed_path);
                                    }
                                }
                            }
                        }

                        // 3. Commit Kafka offset ONLY after durable catalog visibility
                        let _ = consumer.commit_message(&m, CommitMode::Sync);
                        continue;
                    }

                    // --- PATH B: Standard Commit File -> Atomic Global Schema Promotion ---
                    if let Ok(data) = fs::read_to_string(&file_path) {
                        if let Ok(json_map) = serde_json::from_str::<HashMap<String, Value>>(&data)
                        {
                            let latest = catalog.load_latest().expect("Failed to load manifest");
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
                                    .expect("Failed to commit schema promotion");

                                println!(
                                    "💾 Schema Epoch {} committed! Triggered by {}",
                                    new_snap.epoch, file_name
                                );
                            }
                        }
                    }

                    let _ = consumer.commit_message(&m, CommitMode::Sync);
                }
            }
        }
    }
}
