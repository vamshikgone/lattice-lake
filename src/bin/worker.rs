use bytes::Bytes;
use lattice_lake::catalog::{Catalog, KeySpec, SegmentEntry, SegmentKind};
use lattice_lake::dlq::{emit_dlq_event, DlqEvent};
use lattice_lake::object_storage::build_object_store_from_env;
use lattice_lake::observability::{init_tracing, metrics, new_trace_id, spawn_metrics_server};
use lattice_lake::sandbox::{CoercionRule, TargetType};
use lattice_lake::schema::{FieldType, SchemaDefinition};
use lattice_lake::storage::{json_to_physical_value, PhysicalValue, ShreddedColumn};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::{Header, OwnedHeaders};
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
    pub shadow_passes: usize,
    pub shadow_failures: usize,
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
            shadow_passes: 0,
            shadow_failures: 0,
        }
    }

    pub fn reset_batch(&mut self) {
        self.total_events_shredded = 0;
        self.total_shred_time_us = 0;
        self.total_commit_time_us = 0;
        self.total_coerced = 0;
        self.total_quarantined = 0;
        self.shadow_passes = 0;
        self.shadow_failures = 0;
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
        batch_metrics: &mut WorkerMetrics,
        global_schema: &HashMap<String, i32>,
        schema_def: &SchemaDefinition,
        rules: &HashMap<String, CoercionRule>,
        shadow_rules: &HashMap<String, CoercionRule>,
    ) {
        let expected_field_type = schema_def.field(&path).map(|f| &f.field_type);
        let treat_as_nested_struct = matches!(expected_field_type, Some(FieldType::Struct(_)));

        match value {
            Value::Object(map) if !treat_as_nested_struct => {
                for (key, val) in map {
                    let next_path = if path.is_empty() {
                        key.clone()
                    } else {
                        format!("{}.{}", path, key)
                    };
                    self.shred(
                        next_path,
                        val,
                        dl + 1,
                        rl,
                        batch_metrics,
                        global_schema,
                        schema_def,
                        rules,
                        shadow_rules,
                    );
                }
            }
            _ => {
                let _sid = self.get_or_create_sid(&path, batch_metrics, global_schema);
                let col = self.columns.get_mut(&path).unwrap();
                col.definition_levels.push(dl);
                col.repetition_levels.push(rl);

                let phys_val = match value {
                    Value::Number(n) if n.is_i64() => PhysicalValue::Int64(n.as_i64().unwrap()),
                    Value::Number(n) if n.is_f64() => PhysicalValue::Float64(n.as_f64().unwrap()),
                    Value::String(s) => {
                        if let Some(shadow_rule) = shadow_rules.get(&path) {
                            if shadow_rule.apply(s).is_some() {
                                batch_metrics.shadow_passes += 1;
                                metrics()
                                    .shadow_eval_total
                                    .with_label_values(&[
                                        path.as_str(),
                                        &shadow_rule.short_name(),
                                        "pass",
                                    ])
                                    .inc();
                            } else {
                                batch_metrics.shadow_failures += 1;
                                metrics()
                                    .shadow_eval_total
                                    .with_label_values(&[
                                        path.as_str(),
                                        &shadow_rule.short_name(),
                                        "fail",
                                    ])
                                    .inc();
                            }
                        }
                        if let Some(rule) = rules.get(&path) {
                            if let Some(healed) = rule.apply(s) {
                                batch_metrics.total_coerced += 1;
                                metrics()
                                    .rule_applied_total
                                    .with_label_values(&[path.as_str(), &rule.short_name()])
                                    .inc();
                                match rule {
                                    CoercionRule::StripCurrencyToInt
                                    | CoercionRule::ExtractLeadingInt => healed
                                        .parse::<i64>()
                                        .map(PhysicalValue::Int64)
                                        .unwrap_or(PhysicalValue::String(healed)),
                                    CoercionRule::ExtractIsoDate => PhysicalValue::String(healed),
                                    CoercionRule::RegexExtract { target_type, .. } | CoercionRule::Pipeline { target_type, .. } => {
                                        match target_type {
                                            TargetType::Int64 => healed
                                                .parse::<i64>()
                                                .map(PhysicalValue::Int64)
                                                .unwrap_or(PhysicalValue::String(healed)),
                                            TargetType::Float64 => healed
                                                .parse::<f64>()
                                                .map(PhysicalValue::Float64)
                                                .unwrap_or(PhysicalValue::String(healed)),
                                            TargetType::Utf8 => PhysicalValue::String(healed),
                                        }
                                    }
                                }
                            } else {
                                batch_metrics.total_quarantined += 1;
                                metrics()
                                    .quarantined_total
                                    .with_label_values(&[path.as_str(), "rule_failed"])
                                    .inc();
                                self.quarantine_log.push(json!({
                                    "path": path,
                                    "error": format!("{:?} Failed", rule),
                                    "raw_value": s
                                }));
                                PhysicalValue::Null
                            }
                        } else if path == "id" {
                            batch_metrics.total_quarantined += 1;
                            metrics()
                                .quarantined_total
                                .with_label_values(&[path.as_str(), "type_mismatch"])
                                .inc();
                            self.quarantine_log.push(json!({
                                "path": path,
                                "error": "TypeMismatch: Expected Int64",
                                "raw_value": s
                            }));
                            PhysicalValue::Null
                        } else if let Some(exp_ty) = expected_field_type {
                            match json_to_physical_value(value, Some(exp_ty)) {
                                Ok(pv) => pv,
                                Err(reason) => {
                                    batch_metrics.total_quarantined += 1;
                                    metrics()
                                        .quarantined_total
                                        .with_label_values(&[path.as_str(), "schema_type_mismatch"])
                                        .inc();
                                    self.quarantine_log.push(json!({
                                        "path": path,
                                        "error": format!("SchemaTypeMismatch: {}", reason),
                                        "raw_value": s
                                    }));
                                    PhysicalValue::Null
                                }
                            }
                        } else {
                            PhysicalValue::String(s.clone())
                        }
                    }
                    Value::Bool(b) => PhysicalValue::Boolean(*b),
                    Value::Array(_) | Value::Object(_) => {
                        match json_to_physical_value(value, expected_field_type) {
                            Ok(pv) => pv,
                            Err(reason) => {
                                batch_metrics.total_quarantined += 1;
                                metrics()
                                    .quarantined_total
                                    .with_label_values(&[path.as_str(), "schema_type_mismatch"])
                                    .inc();
                                self.quarantine_log.push(json!({
                                    "path": path,
                                    "error": format!("SchemaTypeMismatch: {}", reason),
                                    "raw_value": value.to_string()
                                }));
                                PhysicalValue::Null
                            }
                        }
                    }
                    _ => PhysicalValue::Null,
                };
                col.values.push(phys_val);
            }
        }
    }

    fn get_or_create_sid(
        &mut self,
        path: &String,
        batch_metrics: &mut WorkerMetrics,
        global_schema: &HashMap<String, i32>,
    ) -> i32 {
        if !self.columns.contains_key(path) {
            batch_metrics.new_paths_discovered += 1;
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
    batch_metrics: &mut WorkerMetrics,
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

    let trace_id = new_trace_id();
    let now_utc = chrono::Utc::now();
    let now_ms = now_utc.timestamp_millis();
    let timestamp = if now_ms <= *last_ts { *last_ts + 1 } else { now_ms };
    *last_ts = timestamp;
    let partition_key = format!("dt={}", now_utc.format("%Y-%m-%d"));

    let lls_name = format!("segment_{}.lls", timestamp);
    let llq_name = format!("segment_{}.llq", timestamp);
    let has_quarantine = !buffer.quarantine_log.is_empty();
    let row_count = batch_metrics.total_events_shredded;
    let quarantine_count = buffer.quarantine_log.len();
    let (partition, offset_end) = pending_offsets
        .iter()
        .next()
        .map(|(&p, &o)| (Some(p), Some(o)))
        .unwrap_or((None, None));

    let commit_start = Instant::now();

    let shredded_json = serde_json::to_string(&buffer.columns).unwrap();
    store
        .put(
            &ObjectPath::from(lls_name.as_str()),
            PutPayload::from(Bytes::from(shredded_json)),
        )
        .await
        .expect("Failed to write .lls segment to ObjectStore");

    if has_quarantine {
        let llq_json = serde_json::to_string_pretty(&buffer.quarantine_log).unwrap();
        store
            .put(
                &ObjectPath::from(llq_name.as_str()),
                PutPayload::from(Bytes::from(llq_json)),
            )
            .await
            .expect("Failed to write .llq segment to ObjectStore");
    }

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

    if has_quarantine {
        let headers = OwnedHeaders::new().insert(Header {
            key: "trace_id",
            value: Some(trace_id.as_str()),
        });
        let _ = producer
            .send(
                FutureRecord::to("llq_quarantine")
                    .payload(&llq_name)
                    .key("quarantine")
                    .headers(headers),
                Duration::from_secs(0),
            )
            .await;
    }
    let commit_headers = OwnedHeaders::new().insert(Header {
        key: "trace_id",
        value: Some(trace_id.as_str()),
    });
    let _ = producer
        .send(
            FutureRecord::to("lls_commits")
                .payload(&lls_name)
                .key("commit")
                .headers(commit_headers),
            Duration::from_secs(0),
        )
        .await;

    batch_metrics.total_commit_time_us += commit_start.elapsed().as_micros();
    metrics()
        .events_shredded_total
        .inc_by(batch_metrics.total_events_shredded as u64);
    metrics()
        .shred_latency_us
        .observe(batch_metrics.total_shred_time_us as f64);

    let pending_lls = committed_snap
        .active_segments
        .iter()
        .filter(|s| matches!(s.kind, SegmentKind::HotLls | SegmentKind::BackfillLls))
        .count() as i64;
    metrics().compaction_pending_segments.set(pending_lls);

    tracing::info!(
        trace_id = %trace_id,
        epoch = committed_snap.epoch,
        rules_epoch = batch_rule_epoch,
        partition = %partition_key,
        segment_id = %lls_name,
        quarantine_segment = if has_quarantine { llq_name.as_str() } else { "" },
        flush_reason = reason,
        rows = batch_metrics.total_events_shredded,
        coerced = batch_metrics.total_coerced,
        quarantined = batch_metrics.total_quarantined,
        shadow_passes = batch_metrics.shadow_passes,
        shadow_failures = batch_metrics.shadow_failures,
        shred_us = batch_metrics.total_shred_time_us,
        commit_us = batch_metrics.total_commit_time_us,
        "batch committed"
    );

    buffer.clear();
    batch_metrics.reset_batch();
    pending_offsets.clear();
}

#[tokio::main]
async fn main() {
    init_tracing("worker");
    let metrics_port: u16 = std::env::var("LATTICE_METRICS_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(9101);
    let _metrics_handle = spawn_metrics_server(metrics_port);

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
    tracing::info!(
        pid = pid,
        epoch = boot_snap.epoch,
        store = %store_desc,
        metrics_port = metrics_port,
        "worker booted"
    );

    let mut buffer = MicroBatchBuffer::new();
    let mut batch_metrics = WorkerMetrics::new();
    let mut current_rules: HashMap<String, CoercionRule> = boot_snap.active_rules();
    let mut current_shadow_rules: HashMap<String, CoercionRule> = boot_snap.shadow_rules();
    let mut current_global_schema: HashMap<String, i32> = boot_snap.schema;
    let mut current_schema_def: SchemaDefinition = boot_snap.schema_def;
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
                        match serde_json::from_slice::<Value>(payload) {
                            Ok(parsed_value) => {
                                if buffer.current_record_index == 0 {
                                    if let Ok(snap) = catalog.load_latest().await {
                                        batch_rule_epoch = snap.epoch;
                                        current_rules = snap.active_rules();
                                        current_shadow_rules = snap.shadow_rules();
                                        current_global_schema = snap.schema;
                                        current_schema_def = snap.schema_def;
                                    }
                                    batch_timer = TokioInstant::now();
                                }

                                let shred_start = Instant::now();
                                buffer.shred(
                                    String::new(),
                                    &parsed_value,
                                    0,
                                    0,
                                    &mut batch_metrics,
                                    &current_global_schema,
                                    &current_schema_def,
                                    &current_rules,
                                    &current_shadow_rules,
                                );
                                buffer.finalize_record();
                                batch_metrics.total_shred_time_us += shred_start.elapsed().as_micros();
                                batch_metrics.total_events_shredded += 1;

                                pending_offsets
                                    .entry(m.partition())
                                    .and_modify(|off| *off = (*off).max(m.offset()))
                                    .or_insert(m.offset());

                                if buffer.current_record_index >= 1000 {
                                    flush_batch(
                                        &mut buffer,
                                        &mut batch_metrics,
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
                            Err(parse_err) => {
                                let dlq_evt = DlqEvent {
                                    trace_id: new_trace_id(),
                                    timestamp_ms: chrono::Utc::now().timestamp_millis(),
                                    source: "worker".to_string(),
                                    epoch: batch_rule_epoch,
                                    segment_id: None,
                                    column: None,
                                    raw_payload: String::from_utf8_lossy(payload).into_owned(),
                                    error: format!("MalformedJsonPayload: {}", parse_err),
                                    attempted_rules: Vec::new(),
                                    kafka_partition: Some(m.partition()),
                                    kafka_offset: Some(m.offset()),
                                };
                                let _ = emit_dlq_event(&store, Some(&producer), &dlq_evt).await;
                                pending_offsets
                                    .entry(m.partition())
                                    .and_modify(|off| *off = (*off).max(m.offset()))
                                    .or_insert(m.offset());
                            }
                        }
                    }
                }
            }
            _ = flush_ticker.tick() => {
                if buffer.current_record_index > 0 && batch_timer.elapsed().as_millis() >= 100 {
                    flush_batch(
                        &mut buffer,
                        &mut batch_metrics,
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
                tracing::info!(
                    buffered_records = buffer.current_record_index,
                    "SIGINT received, draining buffer"
                );
                if buffer.current_record_index > 0 {
                    flush_batch(
                        &mut buffer,
                        &mut batch_metrics,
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
                tracing::info!("worker drained cleanly, exiting");
                break;
            }
        }
    }
}
