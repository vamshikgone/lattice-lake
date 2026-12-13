use lattice_lake::router::{RoutingDecision, VectorRouter};
use lattice_lake::sandbox::{validate_rule_on_batch, CoercionRule, SandboxConfig};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::Message;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::time::Instant;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
enum PhysicalValue {
    Int64(i64),
    Float64(f64),
    String(String),
    Boolean(bool),
    Null,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ShreddedColumn {
    sid: i32,
    values: Vec<PhysicalValue>,
    definition_levels: Vec<u8>,
    repetition_levels: Vec<u8>,
}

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

fn load_coercion_rules(path: &Path) -> HashMap<String, CoercionRule> {
    fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

fn load_global_schema(path: &Path) -> HashMap<String, i32> {
    fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

fn coerce_to_physical(rule: CoercionRule, raw: &str) -> Option<PhysicalValue> {
    let healed = rule.apply(raw)?;
    match rule {
        CoercionRule::StripCurrencyToInt | CoercionRule::ExtractLeadingInt => healed
            .parse::<i64>()
            .ok()
            .map(PhysicalValue::Int64),
        CoercionRule::ExtractIsoDate => Some(PhysicalValue::String(healed)),
    }
}

/// Heals quarantined columns with their promoted rules and writes a clean backfill .lls segment.
/// Returns (healed_row_count, unhealed_row_count, backfill_filename).
fn backfill_llq_segment(
    storage_path: &Path,
    healed_inputs: &[(String, CoercionRule, Vec<String>)],
    global_schema: &HashMap<String, i32>,
) -> (usize, usize, Option<String>) {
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

    (healed_count, unhealed_count, Some(backfill_name))
}

#[tokio::main]
async fn main() {
    println!("⚖️ Event-Driven Neurosymbolic Reconciler Booting...");
    let storage_path = std::env::current_dir().unwrap().join("lakehouse_storage");
    fs::create_dir_all(&storage_path).unwrap();

    let cluster_store = storage_path.join("lattice_clusters.json");
    let rules_file = storage_path.join("coercion_rules.json");
    let schema_file = storage_path.join("global_schema.json");

    let mut router = VectorRouter::new(&cluster_store, 0.92)
        .expect("Failed to initialize VectorRouter");
    let mut active_rules = load_coercion_rules(&rules_file);
    let mut global_schema = load_global_schema(&schema_file);
    let mut next_global_sid = global_schema.values().copied().max().unwrap_or(0) + 1;
    let mut epoch = 1;

    println!(
        "🧠 VectorRouter ready ({} persisted clusters, {} active rules, {} schema paths).",
        router.cluster_count(),
        active_rules.len(),
        global_schema.len()
    );

    let consumer: StreamConsumer = ClientConfig::new()
        .set("group.id", "reconciler_group")
        .set("bootstrap.servers", "127.0.0.1:19092")
        .set("auto.offset.reset", "earliest")
        .set("topic.metadata.refresh.interval.ms", "1000")
        .create()
        .unwrap();

    consumer.subscribe(&["lls_commits", "llq_quarantine"]).unwrap();
    println!("📡 Listening to 'lls_commits' and 'llq_quarantine'...");

    loop {
        if let Ok(m) = consumer.recv().await {
            if let Some(payload) = m.payload() {
                if let Ok(file_name) = std::str::from_utf8(payload) {
                    let file_name = file_name.trim();
                    let file_path = storage_path.join(file_name);

                    // --- PATH A: Quarantine File (.llq) -> Self-Heal + Backfill ---
                    if file_name.ends_with(".llq") {
                        if !file_path.exists() {
                            // Already healed & renamed on an earlier pass
                            continue;
                        }

                        if let Ok(raw) = fs::read_to_string(&file_path) {
                            let heal_start = Instant::now();
                            let column_batches = parse_llq_columns(&raw);
                            let mut rules_changed = 0;
                            let mut healed_inputs: Vec<(String, CoercionRule, Vec<String>)> =
                                Vec::new();
                            let mut had_tier3 = false;

                            for (col, values) in column_batches {
                                let refs: Vec<&str> = values.iter().map(|s| s.as_str()).collect();

                                // Tier 0: Validate active rule directly before paying for BERT inference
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
                                            epoch,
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
                                            epoch,
                                            col,
                                            cluster_name,
                                            similarity * 100.0,
                                            rule,
                                            if is_new { " [NEW RULE]" } else { " [Rule Active]" }
                                        );
                                        if is_new {
                                            active_rules.insert(col.clone(), rule);
                                            rules_changed += 1;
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
                                            epoch,
                                            col,
                                            report.success_rate * 100.0,
                                            rule,
                                            cluster_name
                                        );
                                        if is_new {
                                            active_rules.insert(col.clone(), rule);
                                            rules_changed += 1;
                                        }
                                        healed_inputs.push((col, rule, values));
                                    }
                                    Ok(RoutingDecision::Tier3Quarantined { reason }) => {
                                        println!(
                                            "🛑 [Epoch {}] TIER 3 Quarantined '{}': {}",
                                            epoch, col, reason
                                        );
                                        had_tier3 = true;
                                    }
                                    Err(e) => {
                                        eprintln!("⚠️ Router error on '{}': {}", col, e);
                                        had_tier3 = true;
                                    }
                                }
                            }

                            // 1. Idempotent Epoch Promotion
                            if rules_changed > 0 {
                                fs::write(
                                    &rules_file,
                                    serde_json::to_string_pretty(&active_rules).unwrap(),
                                )
                                .unwrap();
                                println!(
                                    "💾 Epoch {} advanced! Promoted {} new rule(s) from {}",
                                    epoch, rules_changed, file_name
                                );
                                epoch += 1;
                            }

                            // 2. Backfill quarantined rows into a clean .lls segment
                            if !healed_inputs.is_empty() {
                                let (healed_n, unhealed_n, backfill_file) =
                                    backfill_llq_segment(&storage_path, &healed_inputs, &global_schema);
                                if let Some(bf_name) = backfill_file {
                                    println!(
                                        "♻️  BACKFILL: Recovered {} row(s) from {} -> {} ({} unrecoverable) in {:.2} ms",
                                        healed_n,
                                        file_name,
                                        bf_name,
                                        unhealed_n,
                                        heal_start.elapsed().as_secs_f64() * 1000.0
                                    );
                                    // Mark .llq as healed if no Tier 3 columns remain
                                    if !had_tier3 && unhealed_n == 0 {
                                        let healed_path =
                                            storage_path.join(format!("{}.healed", file_name));
                                        let _ = fs::rename(&file_path, healed_path);
                                    }
                                }
                            }
                        }
                        continue;
                    }

                    // --- PATH B: Standard Commit File -> Global Schema Promotion ---
                    let mut new_paths_discovered = 0;
                    if let Ok(data) = fs::read_to_string(&file_path) {
                        if let Ok(json_map) = serde_json::from_str::<HashMap<String, Value>>(&data) {
                            for (path, _) in json_map {
                                if !global_schema.contains_key(&path) {
                                    global_schema.insert(path.clone(), next_global_sid);
                                    println!(
                                        "✨ [Epoch {}] Promoted path: '{}' -> Global SID {}",
                                        epoch, path, next_global_sid
                                    );
                                    next_global_sid += 1;
                                    new_paths_discovered += 1;
                                }
                            }
                        }
                    }

                    if new_paths_discovered > 0 {
                        fs::write(
                            &schema_file,
                            serde_json::to_string_pretty(&global_schema).unwrap(),
                        )
                        .unwrap();
                        println!("💾 Epoch {} advanced! Triggered by {}", epoch, file_name);
                        epoch += 1;
                    }
                }
            }
        }
    }
}
