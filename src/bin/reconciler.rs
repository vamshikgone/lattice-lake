use lattice_lake::router::{RoutingDecision, VectorRouter};
use lattice_lake::sandbox::CoercionRule;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::Message;
use serde_json::Value;
use std::collections::HashMap;
use std::fs;
use std::path::Path;

/// Parses a .llq quarantine file into column -> Vec<raw_string_values>.
/// Supports:
///   1. JSON object of column -> array of values: {"price": ["1500_USD", "2000_USD"]}
///   2. JSON array of row objects: [{"price": "1500_USD"}, {"price": "2000_USD"}]
///   3. NDJSON (one JSON object per line)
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

    // Fallback: NDJSON (one JSON object per line)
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

#[tokio::main]
async fn main() {
    println!("⚖️ Event-Driven Neurosymbolic Reconciler Booting...");
    let storage_path = std::env::current_dir().unwrap().join("lakehouse_storage");
    fs::create_dir_all(&storage_path).unwrap();

    let cluster_store = storage_path.join("lattice_clusters.json");
    let rules_file = storage_path.join("coercion_rules.json");

    let mut router = VectorRouter::new(&cluster_store, 0.92)
        .expect("Failed to initialize VectorRouter");
    let mut active_rules = load_coercion_rules(&rules_file);

    println!(
        "🧠 VectorRouter ready ({} persisted clusters, {} active coercion rules).",
        router.cluster_count(),
        active_rules.len()
    );

    let mut global_schema: HashMap<String, i32> = HashMap::new();
    let mut next_global_sid = 1;
    let mut epoch = 1;

    let consumer: StreamConsumer = ClientConfig::new()
        .set("group.id", "reconciler_group")
        .set("bootstrap.servers", "127.0.0.1:19092")
        .set("auto.offset.reset", "earliest")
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

                    // --- PATH A: Quarantine File (.llq) -> Autonomous Self-Healing ---
                    if file_name.ends_with(".llq") {
                        if let Ok(raw) = fs::read_to_string(&file_path) {
                            let column_batches = parse_llq_columns(&raw);
                            let mut rules_promoted = 0;

                            for (col, values) in column_batches {
                                let refs: Vec<&str> = values.iter().map(|s| s.as_str()).collect();
                                match router.route_batch(&col, &refs, &[]) {
                                    Ok(RoutingDecision::Tier1AutoRouted {
                                        cluster_name,
                                        rule,
                                        similarity,
                                        ..
                                    }) => {
                                        println!(
                                            "⚡ [Epoch {}] TIER 1 Auto-Routed '{}' via '{}' ({:.2}%) -> {:?}",
                                            epoch, col, cluster_name, similarity * 100.0, rule
                                        );
                                        active_rules.insert(col, rule);
                                        rules_promoted += 1;
                                    }
                                    Ok(RoutingDecision::Tier2SelfHealed {
                                        cluster_name,
                                        rule,
                                        report,
                                    }) => {
                                        println!(
                                            "✅ [Epoch {}] TIER 2 Self-Healed '{}' ({:.1}% pass) -> {:?} [Learned '{}']",
                                            epoch, col, report.success_rate * 100.0, rule, cluster_name
                                        );
                                        active_rules.insert(col, rule);
                                        rules_promoted += 1;
                                    }
                                    Ok(RoutingDecision::Tier3Quarantined { reason }) => {
                                        println!(
                                            "🛑 [Epoch {}] TIER 3 Quarantined '{}': {}",
                                            epoch, col, reason
                                        );
                                    }
                                    Err(e) => {
                                        eprintln!("⚠️ Router error on '{}': {}", col, e);
                                    }
                                }
                            }

                            if rules_promoted > 0 {
                                fs::write(
                                    &rules_file,
                                    serde_json::to_string_pretty(&active_rules).unwrap(),
                                )
                                .unwrap();
                                println!(
                                    "💾 Epoch {} advanced! Promoted {} coercion rule(s) from {}",
                                    epoch, rules_promoted, file_name
                                );
                                epoch += 1;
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
                        let schema_file = storage_path.join("global_schema.json");
                        fs::write(
                            schema_file,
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
