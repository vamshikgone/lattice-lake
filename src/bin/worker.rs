use bytes::Bytes;
use lattice_lake::sandbox::CoercionRule;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::ObjectStore;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::Message;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use sysinfo::System;
use tokio::time::Instant as TokioInstant;

#[derive(Debug)]
pub struct WorkerMetrics {
    pub total_events_shredded: usize,
    pub total_shred_time_us: u128,
    pub total_commit_time_us: u128,
    pub new_paths_discovered: usize,
    pub total_coerced: usize,
    pub total_quarantined: usize,
}

impl WorkerMetrics {
    pub fn new() -> Self {
        Self {
            total_events_shredded: 0,
            total_shred_time_us: 0,
            total_commit_time_us: 0,
            new_paths_discovered: 0,
            total_coerced: 0,
            total_quarantined: 0,
        }
    }

    pub fn reset_batch(&mut self) {
        self.total_events_shredded = 0;
        self.total_shred_time_us = 0;
        self.total_commit_time_us = 0;
        self.total_coerced = 0;
        self.total_quarantined = 0;
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PhysicalValue {
    Int64(i64),
    Float64(f64),
    String(String),
    Boolean(bool),
    Null,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShreddedColumn {
    pub sid: i32,
    pub values: Vec<PhysicalValue>,
    pub definition_levels: Vec<u8>,
    pub repetition_levels: Vec<u8>,
}

pub struct MicroBatchBuffer {
    pub columns: HashMap<String, ShreddedColumn>,
    next_local_sid: i32,
    pub current_record_index: usize,
    pub quarantine_log: Vec<Value>,
}

impl MicroBatchBuffer {
    pub fn new() -> Self {
        Self {
            columns: HashMap::new(),
            next_local_sid: -1,
            current_record_index: 0,
            quarantine_log: Vec::new(),
        }
    }

    pub fn shred(
        &mut self,
        path: String,
        value: &Value,
        dl: u8,
        rl: u8,
        metrics: &mut WorkerMetrics,
        global_schema: &HashMap<String, i32>,
        rules: &HashMap<String, CoercionRule>,
    ) {
        match value {
            Value::Object(map) => {
                for (key, val) in map {
                    let next_path = if path.is_empty() {
                        key.clone()
                    } else {
                        format!("{}.{}", path, key)
                    };
                    self.shred(next_path, val, dl + 1, rl, metrics, global_schema, rules);
                }
            }
            _ => {
                let _sid = self.get_or_create_sid(&path, metrics, global_schema);
                let col = self.columns.get_mut(&path).unwrap();
                col.definition_levels.push(dl);
                col.repetition_levels.push(rl);

                // --- THE PRESSURE VALVE: Deterministic Hot-Path Coercion & Quarantine ---
                let phys_val = match value {
                    Value::Number(n) if n.is_i64() => PhysicalValue::Int64(n.as_i64().unwrap()),
                    Value::Number(n) if n.is_f64() => PhysicalValue::Float64(n.as_f64().unwrap()),
                    Value::String(s) => {
                        if let Some(rule) = rules.get(&path) {
                            if let Some(healed) = rule.apply(s) {
                                metrics.total_coerced += 1;
                                match rule {
                                    CoercionRule::StripCurrencyToInt | CoercionRule::ExtractLeadingInt => healed
                                        .parse::<i64>()
                                        .map(PhysicalValue::Int64)
                                        .unwrap_or(PhysicalValue::String(healed)),
                                    CoercionRule::ExtractIsoDate => PhysicalValue::String(healed),
                                }
                            } else {
                                metrics.total_quarantined += 1;
                                self.quarantine_log.push(json!({
                                    "path": path,
                                    "error": format!("{:?} Failed", rule),
                                    "raw_value": s
                                }));
                                PhysicalValue::Null
                            }
                        } else if path == "id" {
                            // Semantic drift on 'id' with no promoted rule yet -> Quarantine for Reconciler
                            metrics.total_quarantined += 1;
                            self.quarantine_log.push(json!({
                                "path": path,
                                "error": "TypeMismatch: Expected Int64",
                                "raw_value": s
                            }));
                            PhysicalValue::Null
                        } else {
                            PhysicalValue::String(s.clone())
                        }
                    }
                    Value::Bool(b) => PhysicalValue::Boolean(*b),
                    _ => PhysicalValue::Null,
                };
                col.values.push(phys_val);
            }
        }
    }

    fn get_or_create_sid(
        &mut self,
        path: &String,
        metrics: &mut WorkerMetrics,
        global_schema: &HashMap<String, i32>,
    ) -> i32 {
        if !self.columns.contains_key(path) {
            metrics.new_paths_discovered += 1;
            let sid = if let Some(&global_sid) = global_schema.get(path) {
                global_sid
            } else {
                let local_sid = self.next_local_sid;
                self.next_local_sid -= 1;
                local_sid
            };
            let mut new_col = ShreddedColumn {
                sid,
                values: Vec::new(),
                definition_levels: Vec::new(),
                repetition_levels: Vec::new(),
            };
            for _ in 0..self.current_record_index {
                new_col.values.push(PhysicalValue::Null);
                new_col.definition_levels.push(0);
                new_col.repetition_levels.push(0);
            }
            self.columns.insert(path.clone(), new_col);
        }
        self.columns.get(path).unwrap().sid
    }

    pub fn finalize_record(&mut self) {
        self.current_record_index += 1;
        for col in self.columns.values_mut() {
            while col.values.len() < self.current_record_index {
                col.values.push(PhysicalValue::Null);
                col.definition_levels.push(0);
                col.repetition_levels.push(0);
            }
        }
    }
}

#[tokio::main]
async fn main() {
    let _sys = System::new_all();
    let pid = sysinfo::Pid::from_u32(std::process::id());
    let storage_path = std::env::current_dir().unwrap().join("lakehouse_storage");
    std::fs::create_dir_all(&storage_path).unwrap();
    let s3_mock = Arc::new(LocalFileSystem::new_with_prefix(&storage_path).unwrap());

    let consumer: StreamConsumer = ClientConfig::new()
        .set("group.id", format!("worker_{}", pid.as_u32()))
        .set("bootstrap.servers", "127.0.0.1:19092")
        .set("enable.auto.commit", "true")
        .set("auto.offset.reset", "earliest")
        .create()
        .unwrap();
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", "127.0.0.1:19092")
        .create()
        .unwrap();
    consumer.subscribe(&["json_stream_1"]).unwrap();
    println!("🚀 Worker {} Booted: Pressure Valve Active...", pid.as_u32());

    let mut buffer = MicroBatchBuffer::new();
    let mut metrics = WorkerMetrics::new();
    let mut current_global_schema: HashMap<String, i32> = HashMap::new();
    let mut current_rules: HashMap<String, CoercionRule> = HashMap::new();

    let mut batch_timer = TokioInstant::now();

    loop {
        if let Ok(m) = consumer.recv().await {
            if let Some(payload) = m.payload() {
                if let Ok(parsed_value) = serde_json::from_slice::<Value>(payload) {
                    // Hot-reload latest schema & Reconciler-promoted coercion rules per batch
                    if buffer.current_record_index == 0 {
                        if let Ok(data) =
                            std::fs::read_to_string(storage_path.join("global_schema.json"))
                        {
                            current_global_schema = serde_json::from_str(&data).unwrap_or_default();
                        }
                        if let Ok(rules_data) =
                            std::fs::read_to_string(storage_path.join("coercion_rules.json"))
                        {
                            current_rules = serde_json::from_str(&rules_data).unwrap_or_default();
                        }
                    }

                    let shred_start = Instant::now();
                    buffer.shred(
                        String::new(),
                        &parsed_value,
                        0,
                        0,
                        &mut metrics,
                        &current_global_schema,
                        &current_rules,
                    );
                    buffer.finalize_record();
                    metrics.total_shred_time_us += shred_start.elapsed().as_micros();
                    metrics.total_events_shredded += 1;

                    let elapsed_ms = batch_timer.elapsed().as_millis();
                    if buffer.current_record_index >= 1000 || elapsed_ms >= 100 {
                        let timestamp = chrono::Utc::now().timestamp_millis();
                        let lls_name = format!("segment_{}.lls", timestamp);
                        let llq_name = format!("segment_{}.llq", timestamp);

                        let commit_start = Instant::now();

                        // 1. Write main shredded segment
                        let shredded_json = serde_json::to_string(&buffer.columns).unwrap();
                        s3_mock
                            .put(
                                &Path::from(lls_name.as_str()),
                                Bytes::from(shredded_json).into(),
                            )
                            .await
                            .unwrap();

                        // 2. Write quarantine segment & notify Reconciler on 'llq_quarantine'
                        let mut quarantine_indicator = "";
                        if !buffer.quarantine_log.is_empty() {
                            let llq_json =
                                serde_json::to_string_pretty(&buffer.quarantine_log).unwrap();
                            s3_mock
                                .put(
                                    &Path::from(llq_name.as_str()),
                                    Bytes::from(llq_json).into(),
                                )
                                .await
                                .unwrap();
                            let _ = producer
                                .send(
                                    FutureRecord::to("lls_commits")
                                        .payload(&llq_name)
                                        .key("quarantine"),
                                    std::time::Duration::from_secs(0),
                                )
                                .await;
                            quarantine_indicator = " | 🚨 Wrote & Published .llq";
                        }

                        metrics.total_commit_time_us += commit_start.elapsed().as_micros();
                        let _ = producer
                            .send(
                                FutureRecord::to("lls_commits")
                                    .payload(&lls_name)
                                    .key("commit"),
                                std::time::Duration::from_secs(0),
                            )
                            .await;

                        println!(
                            "📊 BATCH: {} rows ({} coerced, {} quarantined) | {} µs shred | 💾 {}{}",
                            metrics.total_events_shredded,
                            metrics.total_coerced,
                            metrics.total_quarantined,
                            metrics.total_shred_time_us,
                            lls_name,
                            quarantine_indicator
                        );

                        buffer.columns.clear();
                        buffer.quarantine_log.clear();
                        buffer.current_record_index = 0;
                        buffer.next_local_sid = -1;
                        metrics.reset_batch();
                        batch_timer = TokioInstant::now();
                    }
                }
            }
        }
    }
}
