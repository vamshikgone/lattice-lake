use bytes::Bytes;
use lattice_lake::catalog::{Catalog, CatalogError, KeySpec, RuleState, SegmentEntry, SegmentKind};
use lattice_lake::dlq::{emit_dlq_event, DlqEvent};
use lattice_lake::object_storage::build_object_store_from_env;
use lattice_lake::observability::{init_tracing, metrics, new_trace_id, spawn_metrics_server};
use lattice_lake::router::{RoutingDecision, VectorRouter};
use lattice_lake::sandbox::{validate_rule_on_batch, CoercionRule, SandboxConfig};
use lattice_lake::storage::{infer_column_field_type, PhysicalValue, ShreddedColumn};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::{BorrowedMessage, Headers};
use rdkafka::producer::FutureProducer;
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

fn extract_trace_id(m: &BorrowedMessage<'_>) -> String {
    if let Some(headers) = m.headers() {
        for idx in 0..headers.count() {
            let h = headers.get(idx);
            if h.key == "trace_id" {
                if let Some(val) = h.value {
                    if let Ok(s) = std::str::from_utf8(val) {
                        if !s.is_empty() {
                            return s.to_string();
                        }
                    }
                }
            }
        }
    }
    new_trace_id()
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

fn coerce_to_physical(rule: &CoercionRule, raw: &str) -> Option<PhysicalValue> {
    let healed = rule.apply(raw)?;
    match rule {
        CoercionRule::StripCurrencyToInt | CoercionRule::ExtractLeadingInt => {
            healed.parse::<i64>().ok().map(PhysicalValue::Int64)
        }
        CoercionRule::ExtractIsoDate => Some(PhysicalValue::String(healed)),
        CoercionRule::RegexExtract { target_type, .. } | CoercionRule::Pipeline { target_type, .. } => match target_type {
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
    init_tracing("reconciler");
    let metrics_port: u16 = std::env::var("LATTICE_METRICS_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(9102);
    let _metrics_handle = spawn_metrics_server(metrics_port);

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
    if let Err(e) = router.sync_from_object_store(&store).await {
        tracing::warn!(error = %e, "failed to sync clusters from ObjectStore on boot");
    }

    let boot_snap = catalog.load_latest().await.expect("Failed to load manifest");
    tracing::info!(
        epoch = boot_snap.epoch,
        store = %store_desc,
        clusters = router.cluster_count(),
        active_rules = boot_snap.active_rules().len(),
        shadow_rules = boot_snap.shadow_rules().len(),
        metrics_port = metrics_port,
        "reconciler booted"
    );

    let consumer: StreamConsumer = ClientConfig::new()
        .set("group.id", "reconciler_group_v2")
        .set("bootstrap.servers", "127.0.0.1:19092")
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .set("topic.metadata.refresh.interval.ms", "1000")
        .create()
        .unwrap();

    let dlq_producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", "127.0.0.1:19092")
        .create()
        .unwrap();

    consumer
        .subscribe(&["lls_commits", "llq_quarantine"])
        .unwrap();

    loop {
        if let Ok(m) = consumer.recv().await {
            let trace_id = extract_trace_id(&m);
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
                                let mut attempted: Vec<String> = Vec::new();

                                if let Some(existing_rule) = active_rules.get(&col) {
                                    attempted.push(existing_rule.short_name());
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
                                        metrics()
                                            .routing_tier_total
                                            .with_label_values(&["tier0", col.as_str()])
                                            .inc();
                                        tracing::info!(
                                            trace_id = %trace_id,
                                            epoch = latest.epoch,
                                            segment_id = file_name,
                                            column = %col,
                                            rule = %existing_rule.short_name(),
                                            pass_rate = report.success_rate,
                                            "tier0 fast-path healed"
                                        );
                                        healed_inputs.push((col, existing_rule.clone(), values));
                                        continue;
                                    }
                                }

                                if let Some(shadow_rule) = shadow_rules.get(&col) {
                                    attempted.push(shadow_rule.short_name());
                                    let s_report = validate_rule_on_batch(
                                        shadow_rule,
                                        &refs,
                                        &[],
                                        &SandboxConfig::default(),
                                    );
                                    let s_ok =
                                        (s_report.success_rate * batch_n as f64).round() as usize;
                                    shadow_observations.push((col.clone(), batch_n, s_ok));
                                    tracing::info!(
                                        trace_id = %trace_id,
                                        epoch = latest.epoch,
                                        column = %col,
                                        rule = %shadow_rule.short_name(),
                                        samples = batch_n,
                                        pass_rate = s_report.success_rate,
                                        "shadow rule evaluated"
                                    );
                                }

                                match router.route_batch(&col, &refs, &[]) {
                                    Ok(RoutingDecision::Tier1AutoRouted {
                                        cluster_name,
                                        rule,
                                        similarity,
                                        ..
                                    }) => {
                                        metrics()
                                            .routing_tier_total
                                            .with_label_values(&["tier1", col.as_str()])
                                            .inc();
                                        let is_regex =
                                            matches!(rule, CoercionRule::RegexExtract { .. });
                                        let already_tracked = active_rules.get(&col) == Some(&rule)
                                            || shadow_rules.get(&col) == Some(&rule);
                                        tracing::info!(
                                            trace_id = %trace_id,
                                            epoch = latest.epoch,
                                            column = %col,
                                            cluster = %cluster_name,
                                            similarity = similarity,
                                            rule = %rule.short_name(),
                                            "tier1 auto-routed"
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
                                        metrics()
                                            .routing_tier_total
                                            .with_label_values(&["tier2", col.as_str()])
                                            .inc();
                                        let is_regex =
                                            matches!(rule, CoercionRule::RegexExtract { .. });
                                        if let Err(e) = router.sync_to_object_store(&store).await {
                                            tracing::warn!(
                                                trace_id = %trace_id,
                                                error = %e,
                                                "failed to persist learned cluster to ObjectStore"
                                            );
                                        }
                                        tracing::info!(
                                            trace_id = %trace_id,
                                            epoch = latest.epoch,
                                            column = %col,
                                            cluster = %cluster_name,
                                            rule = %rule.short_name(),
                                            pass_rate = report.success_rate,
                                            "tier2 self-healed"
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
                                        metrics()
                                            .routing_tier_total
                                            .with_label_values(&["tier3", col.as_str()])
                                            .inc();
                                        had_tier3 = true;
                                        let dlq_evt = DlqEvent {
                                            trace_id: trace_id.clone(),
                                            timestamp_ms: chrono::Utc::now().timestamp_millis(),
                                            source: "reconciler".to_string(),
                                            epoch: latest.epoch,
                                            segment_id: Some(file_name.to_string()),
                                            column: Some(col.clone()),
                                            raw_payload: serde_json::to_string(&values)
                                                .unwrap_or_default(),
                                            error: reason,
                                            attempted_rules: attempted,
                                            kafka_partition: Some(m.partition()),
                                            kafka_offset: Some(m.offset()),
                                        };
                                        let _ = emit_dlq_event(
                                            &store,
                                            Some(&dlq_producer),
                                            &dlq_evt,
                                        )
                                        .await;
                                    }
                                    Err(e) => {
                                        metrics()
                                            .routing_tier_total
                                            .with_label_values(&["tier3", col.as_str()])
                                            .inc();
                                        had_tier3 = true;
                                        let dlq_evt = DlqEvent {
                                            trace_id: trace_id.clone(),
                                            timestamp_ms: chrono::Utc::now().timestamp_millis(),
                                            source: "reconciler".to_string(),
                                            epoch: latest.epoch,
                                            segment_id: Some(file_name.to_string()),
                                            column: Some(col.clone()),
                                            raw_payload: serde_json::to_string(&values)
                                                .unwrap_or_default(),
                                            error: format!("RouterError: {}", e),
                                            attempted_rules: attempted,
                                            kafka_partition: Some(m.partition()),
                                            kafka_offset: Some(m.offset()),
                                        };
                                        let _ = emit_dlq_event(
                                            &store,
                                            Some(&dlq_producer),
                                            &dlq_evt,
                                        )
                                        .await;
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
                                                metrics()
                                                    .rule_lifecycle_total
                                                    .with_label_values(&["rolled_back", col.as_str()])
                                                    .inc();
                                                let reason = s
                                                    .rules
                                                    .get(col)
                                                    .and_then(|p| p.rollback_reason.clone())
                                                    .unwrap_or_default();
                                                tracing::warn!(
                                                    trace_id = %trace_id,
                                                    epoch = s.epoch,
                                                    column = %col,
                                                    state = ?RuleState::RolledBack,
                                                    reason = %reason,
                                                    "rule auto-rolled back on live regression"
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
                                                metrics()
                                                    .rule_lifecycle_total
                                                    .with_label_values(&[
                                                        "shadow_registered",
                                                        col.as_str(),
                                                    ])
                                                    .inc();
                                                tracing::info!(
                                                    trace_id = %trace_id,
                                                    epoch = s.epoch,
                                                    column = %col,
                                                    rule = %rule.short_name(),
                                                    "shadow rule registered"
                                                );
                                            }
                                        }
                                        for (col, samples, ok) in &shadow_observations {
                                            if let Some(next_state) = s.record_shadow_observation(
                                                col,
                                                *samples,
                                                *ok,
                                                SHADOW_MIN_SAMPLES,
                                                SHADOW_MIN_PASS_RATE,
                                            ) {
                                                let evt = match next_state {
                                                    RuleState::Active => "promoted",
                                                    RuleState::PendingApproval => "pending_approval",
                                                    _ => "rolled_back",
                                                };
                                                metrics()
                                                    .rule_lifecycle_total
                                                    .with_label_values(&[evt, col.as_str()])
                                                    .inc();
                                                tracing::info!(
                                                    trace_id = %trace_id,
                                                    epoch = s.epoch,
                                                    column = %col,
                                                    transition = evt,
                                                    "shadow rule state transitioned"
                                                );
                                            }
                                        }
                                        for (col, rule, pass_rate) in &direct_promotions {
                                            if s.promote_rule(
                                                col.clone(),
                                                rule.clone(),
                                                file_name.to_string(),
                                                *pass_rate,
                                            ) {
                                                metrics()
                                                    .rule_lifecycle_total
                                                    .with_label_values(&["promoted", col.as_str()])
                                                    .inc();
                                            }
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

                                let heal_ms = heal_start.elapsed().as_secs_f64() * 1000.0;
                                metrics().embedding_latency_ms.observe(heal_ms);

                                if let Some((bf_name, _, _)) = &backfill_meta {
                                    tracing::info!(
                                        trace_id = %trace_id,
                                        epoch = new_snap.epoch,
                                        source_llq = file_name,
                                        backfill_segment = %bf_name,
                                        healed_rows = healed_n,
                                        unrecoverable_rows = unhealed_n,
                                        latency_ms = heal_ms,
                                        "quarantine backfill committed"
                                    );
                                }
                            }
                        }

                        let _ = consumer.commit_message(&m, CommitMode::Sync);
                        continue;
                    }

                    if let Ok(res) = store.get(&obj_path).await {
                        if let Ok(bytes) = res.bytes().await {
                            if let Ok(col_map) =
                                serde_json::from_slice::<HashMap<String, ShreddedColumn>>(&bytes)
                            {
                                let latest =
                                    catalog.load_latest().await.expect("Failed to load manifest");
                                let mut proposed_cols: Vec<(String, lattice_lake::schema::FieldType)> =
                                    Vec::new();
                                for (col_name, col_data) in &col_map {
                                    if let Some(inferred_ty) = infer_column_field_type(col_data) {
                                        let needs_update = match latest.schema_def.field(col_name) {
                                            None => true,
                                            Some(existing) => existing.field_type != inferred_ty,
                                        };
                                        if needs_update {
                                            proposed_cols.push((col_name.clone(), inferred_ty));
                                        }
                                    }
                                }

                                if !proposed_cols.is_empty() {
                                    match catalog
                                        .commit_with_retry(16, |s| {
                                            for (col_name, ft) in &proposed_cols {
                                                s.propose_column(col_name.clone(), ft.clone(), true)?;
                                            }
                                            Ok(())
                                        })
                                        .await
                                    {
                                        Ok(new_snap) => {
                                            tracing::info!(
                                                trace_id = %trace_id,
                                                epoch = new_snap.epoch,
                                                schema_version = new_snap.schema_def.version,
                                                segment_id = file_name,
                                                promoted_cols = proposed_cols.len(),
                                                "typed schema evolution committed"
                                            );
                                        }
                                        Err(CatalogError::SchemaIncompatible(violations)) => {
                                            let err_msg = violations
                                                .iter()
                                                .map(|v| v.to_string())
                                                .collect::<Vec<_>>()
                                                .join("; ");
                                            let dlq_evt = DlqEvent {
                                                trace_id: trace_id.clone(),
                                                timestamp_ms: chrono::Utc::now().timestamp_millis(),
                                                source: "reconciler".to_string(),
                                                epoch: latest.epoch,
                                                segment_id: Some(file_name.to_string()),
                                                column: proposed_cols.first().map(|(c, _)| c.clone()),
                                                raw_payload: serde_json::to_string(&proposed_cols)
                                                    .unwrap_or_default(),
                                                error: format!("SchemaIncompatible: {}", err_msg),
                                                attempted_rules: Vec::new(),
                                                kafka_partition: Some(m.partition()),
                                                kafka_offset: Some(m.offset()),
                                            };
                                            let _ = emit_dlq_event(
                                                &store,
                                                Some(&dlq_producer),
                                                &dlq_evt,
                                            )
                                            .await;
                                        }
                                        Err(e) => {
                                            tracing::error!(
                                                trace_id = %trace_id,
                                                error = %e,
                                                "failed to commit schema promotion"
                                            );
                                        }
                                    }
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
