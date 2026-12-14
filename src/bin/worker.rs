use bytes::Bytes;
use lattice_lake::catalog::{Catalog, KeySpec, SegmentEntry, SegmentKind};
use lattice_lake::object_storage::build_object_store_from_env;
use lattice_lake::sandbox::{CoercionRule, TargetType};
use lattice_lake::storage::{PhysicalValue, ShreddedColumn};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{Message, Offset, TopicPartitionList};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::{Instant as TokioInstant, MissedTickBehavior};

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

                let phys_val = match value {
                    Value::Number(n) if n.is_i64() => PhysicalValue::Int64(n.as_i64().unwrap()),
                    Value::Number(n) if n.is_f64() => PhysicalValue::Float64(n.as_f64().unwrap()),
                    Value::String(s) => {
                        if let Some(rule) = rules.get(&path) {
                            if let Some(healed) = rule.apply(s) {
                                metrics.total_coerced += 1;
                                match rule {
                                    CoercionRule::StripCurrencyToInt
                                    | CoercionRule::ExtractLeadingInt => healed
                                        .parse::<i64>()
                                        .map(PhysicalValue::Int64)
                                        .unwrap_or(PhysicalValue::String(healed)),
                                    CoercionRule::ExtractIsoDate => PhysicalValue::String(healed),
                                CoercionRule::RegexExtract { target_type, .. } => match target_type {
                                    TargetType::Int64 => healed
                                        .parse::<i64>()
                                        .map(PhysicalValue::Int64)
                                        .unwrap_or(PhysicalValue::String(healed)),
                                    TargetType::Float64 => healed
                                        .parse::<f64>()
                                        .map(PhysicalValue::Float64)
                                        .unwrap_or(PhysicalValue::String(healed)),
                                    TargetType::Utf8 => PhysicalValue::String(healed),
                                },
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

    pub fn clear(&mut self) {
        self.columns.clear();
        self.quarantine_log.clear();
        self.current_record_index = 0;
        self.next_local_sid = -1;
    }
}

#[allow(clippy::too_many_arguments)]
async fn flush_batch(
    buffer: &mut MicroBatchBuffer,
    metrics: &mut WorkerMetrics,
    pending_offsets: &mut HashMap<i32, i64>,
    batch_rule_epoch: u64,
    last_ts: &mut i64,
    store: &Arc<dyn ObjectStore>,
    catalog: &Catalog,
    consumer: &StreamConsumer,
    producer: &FutureProducer,
    reason: &str,
) {
    if buffer.current_record_index == 0 {
        return;
    }

    let now_utc = chrono::Utc::now();
    let now_ms = now_utc.timestamp_millis();
    let timestamp = if now_ms <= *last_ts { *last_ts + 1 } else { now_ms };
    *last_ts = timestamp;
    let partition_key = format!("dt={}", now_utc.format("%Y-%m-%d"));

    let lls_name = format!("segment_{}.lls", timestamp);
    let llq_name = format!("segment_{}.llq", timestamp);
    let has_quarantine = !buffer.quarantine_log.is_empty();
    let row_count = metrics.total_events_shredded;
    let quarantine_count = buffer.quarantine_log.len();
    let (partition, offset_end) = pending_offsets
        .iter()
        .next()
        .map(|(&p, &o)| (Some(p), Some(o)))
        .unwrap_or((None, None));

    let commit_start = Instant::now();

    // 1. Write main shredded segment to ObjectStore
    let shredded_json = serde_json::to_string(&buffer.columns).unwrap();
    store
        .put(
            &ObjectPath::from(lls_name.as_str()),
            PutPayload::from(Bytes::from(shredded_json)),
        )
        .await
        .expect("Failed to write .lls segment to ObjectStore");

    // 2. Write quarantine segment if any records drifted
    let mut quarantine_indicator = "";
    if has_quarantine {
        let llq_json = serde_json::to_string_pretty(&buffer.quarantine_log).unwrap();
        store
            .put(
                &ObjectPath::from(llq_name.as_str()),
                PutPayload::from(Bytes::from(llq_json)),
            )
            .await
            .expect("Failed to write .llq segment to ObjectStore");
        quarantine_indicator = " | 🚨 Registered & Published .llq";
    }

    // 3. Atomic Catalog CAS commit BEFORE advancing Kafka offsets
    let committed_snap = catalog
        .commit_with_retry(16, |s| {
            s.register_segment(SegmentEntry {
                segment_id: lls_name.clone(),
                kind: SegmentKind::HotLls,
                row_count,
                min_epoch_rules: batch_rule_epoch,
                kafka_partition: partition,
                kafka_offset_end: offset_end,
                created_at_ms: timestamp,
                partition: Some(partition_key.clone()),
            });
            if has_quarantine {
                s.register_segment(SegmentEntry {
                    segment_id: llq_name.clone(),
                    kind: SegmentKind::Quarantine,
                    row_count: quarantine_count,
                    min_epoch_rules: batch_rule_epoch,
                    kafka_partition: partition,
                    kafka_offset_end: offset_end,
                    created_at_ms: timestamp,
                    partition: Some(partition_key.clone()),
                });
            }
            Ok(())
        })
        .await
        .expect("Failed to commit worker batch to catalog");

    // 4. Commit Kafka offsets ONLY after durable catalog visibility
    if !pending_offsets.is_empty() {
        let mut tpl = TopicPartitionList::new();
        for (&part, &off) in pending_offsets.iter() {
            tpl.add_partition_offset("json_stream_1", part, Offset::Offset(off + 1))
                .expect("Failed to build TopicPartitionList");
        }
        consumer
            .commit(&tpl, CommitMode::Sync)
            .expect("Failed to commit Kafka offsets");
    }

    // 5. Notify Reconciler
    if has_quarantine {
        let _ = producer
            .send(
                FutureRecord::to("llq_quarantine")
                    .payload(&llq_name)
                    .key("quarantine"),
                Duration::from_secs(0),
            )
            .await;
    }
    let _ = producer
        .send(
            FutureRecord::to("lls_commits")
                .payload(&lls_name)
                .key("commit"),
            Duration::from_secs(0),
        )
        .await;

    metrics.total_commit_time_us += commit_start.elapsed().as_micros();

    println!(
        "📊 [Epoch {} | rules@{} | {} | flush={}] BATCH: {} rows ({} coerced, {} quarantined) | {} µs shred | 💾 {}{}",
        committed_snap.epoch,
        batch_rule_epoch,
        partition_key,
        reason,
        metrics.total_events_shredded,
        metrics.total_coerced,
        metrics.total_quarantined,
        metrics.total_shred_time_us,
        lls_name,
        quarantine_indicator
    );

    buffer.clear();
    metrics.reset_batch();
    pending_offsets.clear();
}

#[tokio::main]
async fn main() {
    let pid = std::process::id();
    let (store, store_desc) =
        build_object_store_from_env().expect("Failed to initialize ObjectStore");
    let catalog = Catalog::open(Arc::clone(&store), KeySpec::Single("id".to_string()))
        .await
        .expect("Failed to open catalog");

    let consumer: StreamConsumer = ClientConfig::new()
        .set("group.id", "lattice_worker_v2")
        .set("bootstrap.servers", "127.0.0.1:19092")
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .create()
        .unwrap();
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", "127.0.0.1:19092")
        .create()
        .unwrap();
    consumer.subscribe(&["json_stream_1"]).unwrap();

    let boot_snap = catalog.load_latest().await.expect("Failed to load manifest");
    println!(
        "🚀 Worker (pid {}) Booted at Epoch {} | Store: {}",
        pid, boot_snap.epoch, store_desc
    );

    let mut buffer = MicroBatchBuffer::new();
    let mut metrics = WorkerMetrics::new();
    let mut current_rules: HashMap<String, CoercionRule> = boot_snap.active_rules();
    let mut current_global_schema: HashMap<String, i32> = boot_snap.schema;
    let mut batch_rule_epoch: u64 = boot_snap.epoch;
    let mut last_ts: i64 = 0;
    let mut pending_offsets: HashMap<i32, i64> = HashMap::new();

    let mut batch_timer = TokioInstant::now();
    let mut flush_ticker = tokio::time::interval(Duration::from_millis(100));
    flush_ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            msg_res = consumer.recv() => {
                if let Ok(m) = msg_res {
                    if let Some(payload) = m.payload() {
                        if let Ok(parsed_value) = serde_json::from_slice::<Value>(payload) {
                            if buffer.current_record_index == 0 {
                                if let Ok(snap) = catalog.load_latest().await {
                                    batch_rule_epoch = snap.epoch;
                                    current_rules = snap.active_rules();
                                    current_global_schema = snap.schema;
                                }
                                batch_timer = TokioInstant::now();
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

                            pending_offsets
                                .entry(m.partition())
                                .and_modify(|off| *off = (*off).max(m.offset()))
                                .or_insert(m.offset());

                            if buffer.current_record_index >= 1000 {
                                flush_batch(
                                    &mut buffer,
                                    &mut metrics,
                                    &mut pending_offsets,
                                    batch_rule_epoch,
                                    &mut last_ts,
                                    &store,
                                    &catalog,
                                    &consumer,
                                    &producer,
                                    "size",
                                )
                                .await;
                                batch_timer = TokioInstant::now();
                            }
                        }
                    }
                }
            }
            _ = flush_ticker.tick() => {
                if buffer.current_record_index > 0 && batch_timer.elapsed().as_millis() >= 100 {
                    flush_batch(
                        &mut buffer,
                        &mut metrics,
                        &mut pending_offsets,
                        batch_rule_epoch,
                        &mut last_ts,
                        &store,
                        &catalog,
                        &consumer,
                        &producer,
                        "idle",
                    )
                    .await;
                    batch_timer = TokioInstant::now();
                }
            }
            _ = tokio::signal::ctrl_c() => {
                println!(
                    "\n🛑 SIGINT received — draining {} buffered record(s)...",
                    buffer.current_record_index
                );
                if buffer.current_record_index > 0 {
                    flush_batch(
                        &mut buffer,
                        &mut metrics,
                        &mut pending_offsets,
                        batch_rule_epoch,
                        &mut last_ts,
                        &store,
                        &catalog,
                        &consumer,
                        &producer,
                        "shutdown",
                    )
                    .await;
                }
                println!("✅ Worker drained cleanly. Exiting.");
                break;
            }
        }
    }
}
