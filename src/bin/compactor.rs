use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use lattice_lake::catalog::{Catalog, KeySpec, SegmentEntry, SegmentKind};
use lattice_lake::object_storage::build_object_store_from_env;
use lattice_lake::observability::{init_tracing, metrics, new_trace_id};
use lattice_lake::storage::{
    columns_to_record_batch, infer_unified_schema, PhysicalValue, ShreddedColumn,
};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

fn extract_timestamp(file_name: &str) -> u128 {
    Path::new(file_name)
        .file_stem()
        .and_then(|s| s.to_str())
        .and_then(|s| s.rsplit('_').next())
        .and_then(|num| num.parse::<u128>().ok())
        .unwrap_or(0)
}

fn canonical_key_part(val: &PhysicalValue) -> Option<String> {
    match val {
        PhysicalValue::Int64(n) => Some(format!("i:{:020}", n)),
        PhysicalValue::Float64(f) => Some(format!("f:{}", f.to_bits())),
        PhysicalValue::String(s) => Some(format!("s:{}", s)),
        PhysicalValue::Boolean(b) => Some(format!("b:{}", b)),
        PhysicalValue::Decimal128 { value, scale, .. } => Some(format!("d:{}:{}", value, scale)),
        PhysicalValue::TimestampMicros(us) => Some(format!("ts:{:020}", us)),
        PhysicalValue::Date32(days) => Some(format!("dt:{:010}", days)),
        PhysicalValue::Binary(b) => Some(format!("bin:{:x?}", b)),
        PhysicalValue::List(_) | PhysicalValue::Struct(_) | PhysicalValue::Null => None,
    }
}

fn extract_row_key(
    key_spec: &KeySpec,
    columns: &HashMap<String, ShreddedColumn>,
    row_idx: usize,
) -> Option<String> {
    match key_spec {
        KeySpec::Single(col) => columns
            .get(col)
            .and_then(|c| c.values.get(row_idx))
            .and_then(canonical_key_part),
        KeySpec::Composite(cols) => {
            let mut parts = Vec::with_capacity(cols.len());
            for col in cols {
                let part = columns
                    .get(col)
                    .and_then(|c| c.values.get(row_idx))
                    .and_then(canonical_key_part)?;
                parts.push(part);
            }
            Some(parts.join("|"))
        }
        KeySpec::AppendOnly => None,
    }
}

fn encode_snappy_parquet(batch: &RecordBatch) -> Result<Bytes, parquet::errors::ParquetError> {
    let mut buf = Vec::new();
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))?;
    writer.write(batch)?;
    writer.close()?;
    Ok(Bytes::from(buf))
}

#[tokio::main]
async fn main() {
    init_tracing("compactor");
    let trace_id = new_trace_id();
    let (store, store_desc) =
        build_object_store_from_env().expect("Failed to initialize ObjectStore");
    let catalog = Catalog::open(Arc::clone(&store), KeySpec::Single("id".to_string()))
        .await
        .expect("Failed to open catalog");

    let snapshot = catalog.load_latest().await.expect("Failed to load manifest");
    let target_segments: Vec<SegmentEntry> = snapshot
        .active_segments
        .iter()
        .filter(|s| matches!(s.kind, SegmentKind::HotLls | SegmentKind::BackfillLls))
        .cloned()
        .collect();

    if target_segments.is_empty() {
        println!(
            "✅ Epoch {} ({}): No uncompacted .lls segments registered in catalog.",
            snapshot.epoch, store_desc
        );
        return;
    }

    metrics().compaction_pending_segments.set(target_segments.len() as i64);
    let default_part = format!("dt={}", chrono::Utc::now().format("%Y-%m-%d"));
    let mut by_partition: BTreeMap<String, Vec<SegmentEntry>> = BTreeMap::new();
    for seg in target_segments {
        let part = seg
            .partition
            .clone()
            .unwrap_or_else(|| default_part.clone());
        by_partition.entry(part).or_default().push(seg);
    }

    let start_time = Instant::now();
    let mut total_input_bytes = 0usize;
    let mut total_output_bytes = 0usize;
    let mut total_raw_rows = 0usize;
    let mut total_output_rows = 0usize;
    let mut consumed_ids: Vec<String> = Vec::new();
    let mut compacted_entries: Vec<SegmentEntry> = Vec::new();

    println!(
        "📦 [Epoch {} | {}] Compacting across {} partition(s) | KeySpec: {:?}",
        snapshot.epoch,
        store_desc,
        by_partition.len(),
        snapshot.key_spec
    );

    let mut ts = chrono::Utc::now().timestamp_millis();

    for (part_key, mut segs) in by_partition {
        segs.sort_by_key(|s| extract_timestamp(&s.segment_id));

        let mut column_sids: HashMap<String, i32> = HashMap::new();
        let mut all_columns: HashSet<String> = HashSet::new();
        let mut dedup_rows: BTreeMap<String, HashMap<String, PhysicalValue>> = BTreeMap::new();
        let mut append_rows: Vec<HashMap<String, PhysicalValue>> = Vec::new();

        for seg in &segs {
            consumed_ids.push(seg.segment_id.clone());
            let bytes = store
                .get(&ObjectPath::from(seg.segment_id.as_str()))
                .await
                .unwrap_or_else(|e| panic!("Missing catalog segment {}: {}", seg.segment_id, e))
                .bytes()
                .await
                .expect("Failed to read segment bytes");
            total_input_bytes += bytes.len();

            let columns: HashMap<String, ShreddedColumn> = serde_json::from_slice(&bytes).unwrap();
            for (col_name, col_data) in &columns {
                all_columns.insert(col_name.clone());
                column_sids.entry(col_name.clone()).or_insert(col_data.sid);
            }

            let row_count = columns.values().map(|c| c.values.len()).max().unwrap_or(0);
            total_raw_rows += row_count;

            for i in 0..row_count {
                if snapshot.key_spec == KeySpec::AppendOnly {
                    let mut row = HashMap::new();
                    for (col_name, col_data) in &columns {
                        if let Some(val) = col_data.values.get(i) {
                            row.insert(col_name.clone(), val.clone());
                        }
                    }
                    append_rows.push(row);
                } else if let Some(pk) = extract_row_key(&snapshot.key_spec, &columns, i) {
                    let row_entry = dedup_rows.entry(pk).or_default();
                    for (col_name, col_data) in &columns {
                        if let Some(val) = col_data.values.get(i) {
                            if !matches!(val, PhysicalValue::Null)
                                || !row_entry.contains_key(col_name)
                            {
                                row_entry.insert(col_name.clone(), val.clone());
                            }
                        }
                    }
                }
            }
        }

        let final_rows: Vec<HashMap<String, PhysicalValue>> =
            if snapshot.key_spec == KeySpec::AppendOnly {
                append_rows
            } else {
                dedup_rows.into_values().collect()
            };

        let unique_count = final_rows.len();
        total_output_rows += unique_count;

        let mut compacted_columns: HashMap<String, ShreddedColumn> = HashMap::new();
        for col_name in &all_columns {
            compacted_columns.insert(
                col_name.clone(),
                ShreddedColumn {
                    sid: *column_sids.get(col_name).unwrap_or(&-1),
                    values: Vec::with_capacity(unique_count),
                    definition_levels: Vec::with_capacity(unique_count),
                    repetition_levels: Vec::with_capacity(unique_count),
                },
            );
        }

        for row in &final_rows {
            for (col_name, col_vec) in compacted_columns.iter_mut() {
                match row.get(col_name) {
                    Some(val) if !matches!(val, PhysicalValue::Null) => {
                        col_vec.values.push(val.clone());
                        col_vec.definition_levels.push(1);
                        col_vec.repetition_levels.push(0);
                    }
                    _ => {
                        col_vec.values.push(PhysicalValue::Null);
                        col_vec.definition_levels.push(0);
                        col_vec.repetition_levels.push(0);
                    }
                }
            }
        }

        let schema = infer_unified_schema(&[compacted_columns.clone()]);
        let batch = columns_to_record_batch(&compacted_columns, &schema)
            .expect("Failed to build Arrow RecordBatch");

        let parquet_bytes = encode_snappy_parquet(&batch).expect("Failed to encode Parquet");
        total_output_bytes += parquet_bytes.len();

        ts += 1;
        let parquet_key = format!("data/{}/compacted_{}.parquet", part_key, ts);
        store
            .put(
                &ObjectPath::from(parquet_key.as_str()),
                PutPayload::from(parquet_bytes),
            )
            .await
            .expect("Failed to upload Parquet to ObjectStore");

        compacted_entries.push(SegmentEntry {
            segment_id: parquet_key,
            kind: SegmentKind::Parquet,
            row_count: unique_count,
            min_epoch_rules: snapshot.epoch,
            kafka_partition: None,
            kafka_offset_end: None,
            created_at_ms: ts,
            partition: Some(part_key),
        });
    }

    let ratio = if total_output_bytes > 0 {
        total_input_bytes as f64 / total_output_bytes as f64
    } else {
        0.0
    };
    let removed = total_raw_rows.saturating_sub(total_output_rows);

    let elapsed_ms = start_time.elapsed().as_secs_f64() * 1000.0;
    metrics().compaction_duration_ms.observe(elapsed_ms);
    let new_snap = catalog
        .commit_with_retry(16, |s| {
            s.swap_compacted_many(&consumed_ids, compacted_entries.clone());
            Ok(())
        })
        .await
        .expect("Failed to commit compaction manifest");

    println!(
        "⚙️ Compaction Math Complete. Raw Rows: {} | Output Rows: {} | Duplicates/Nulls Removed: {}",
        total_raw_rows, total_output_rows, removed
    );
    tracing::info!(trace_id = %trace_id, from_epoch = snapshot.epoch, to_epoch = new_snap.epoch, files = compacted_entries.len(), retired = consumed_ids.len(), ratio = ratio, duration_ms = elapsed_ms, "compaction committed");
    let table_loc = lattice_lake::iceberg::table_location_from_env();
    match lattice_lake::iceberg::export_iceberg_v2_snapshot(&store, &new_snap, &table_loc).await {
        Ok(ice) => {
            tracing::info!(
                trace_id = %trace_id,
                epoch = new_snap.epoch,
                metadata_path = %ice.metadata_path,
                data_files = ice.data_files,
                total_records = ice.total_records,
                "iceberg v2 snapshot exported"
            );
            println!(
                "🧊 Iceberg v2 snapshot {} exported -> {}/{} ({} file(s), {} rows)",
                ice.snapshot_id, table_loc, ice.metadata_path, ice.data_files, ice.total_records
            );
        }
        Err(e) => {
            tracing::warn!(trace_id = %trace_id, error = %e, "failed to export Iceberg v2 metadata");
            eprintln!("⚠️  Iceberg v2 export failed: {}", e);
        }
    }
    println!(
        "✅ Epoch {} -> {} committed in {} ms. Wrote {} partitioned Parquet file(s) ({:.2} KB -> {:.2} KB, {:.1}x compression). Retired {} segment(s).",
        snapshot.epoch,
        new_snap.epoch,
        start_time.elapsed().as_millis(),
        compacted_entries.len(),
        total_input_bytes as f64 / 1024.0,
        total_output_bytes as f64 / 1024.0,
        ratio,
        consumed_ids.len()
    );
}
