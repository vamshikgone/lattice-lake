use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::time::Instant;

use lattice_lake::catalog::{Catalog, KeySpec, SegmentEntry, SegmentKind};
use lattice_lake::storage::{
    columns_to_record_batch, infer_unified_schema, write_parquet, PhysicalValue, ShreddedColumn,
};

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
        PhysicalValue::Null => None,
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

#[tokio::main]
async fn main() {
    println!("🧹 Booting LatticeLake LSM Compactor (Catalog-Fenced Parquet Engine)...");
    let storage_path = std::env::current_dir().unwrap().join("lakehouse_storage");
    let catalog = Catalog::open(&storage_path, KeySpec::Single("id".to_string()))
        .expect("Failed to open catalog");

    // Phase 1: Snapshot exact uncompacted segments at current epoch
    let snapshot = catalog.load_latest().expect("Failed to load latest manifest");
    let mut target_segments: Vec<SegmentEntry> = snapshot
        .active_segments
        .iter()
        .filter(|s| matches!(s.kind, SegmentKind::HotLls | SegmentKind::BackfillLls))
        .cloned()
        .collect();

    if target_segments.is_empty() {
        println!(
            "✅ Epoch {}: No uncompacted .lls segments registered in catalog.",
            snapshot.epoch
        );
        return;
    }

    target_segments.sort_by_key(|s| extract_timestamp(&s.segment_id));

    let mut input_bytes = 0u64;
    for seg in &target_segments {
        let p = storage_path.join(&seg.segment_id);
        input_bytes += fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
    }

    println!(
        "📦 [Epoch {}] Snapshotted {} segment(s) ({:.2} KB) | KeySpec: {:?}",
        snapshot.epoch,
        target_segments.len(),
        input_bytes as f64 / 1024.0,
        snapshot.key_spec
    );
    let start_time = Instant::now();

    // Phase 2: Merge / deduplicate in memory according to KeySpec
    let mut column_sids: HashMap<String, i32> = HashMap::new();
    let mut all_columns: HashSet<String> = HashSet::new();
    let mut total_raw_rows = 0usize;

    let mut dedup_rows: BTreeMap<String, HashMap<String, PhysicalValue>> = BTreeMap::new();
    let mut append_rows: Vec<HashMap<String, PhysicalValue>> = Vec::new();

    for seg in &target_segments {
        let file_path = storage_path.join(&seg.segment_id);
        let data = fs::read_to_string(&file_path)
            .unwrap_or_else(|e| panic!("Missing catalog segment {}: {}", seg.segment_id, e));
        let columns: HashMap<String, ShreddedColumn> = serde_json::from_str(&data).unwrap();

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
                        if !matches!(val, PhysicalValue::Null) || !row_entry.contains_key(col_name) {
                            row_entry.insert(col_name.clone(), val.clone());
                        }
                    }
                }
            }
        }
    }

    let final_rows: Vec<HashMap<String, PhysicalValue>> = if snapshot.key_spec == KeySpec::AppendOnly
    {
        append_rows
    } else {
        dedup_rows.into_values().collect()
    };

    let unique_count = final_rows.len();
    let removed = total_raw_rows.saturating_sub(unique_count);
    println!(
        "⚙️ Compaction Math Complete. Raw Rows: {} | Output Rows: {} | Duplicates/Nulls Removed: {}",
        total_raw_rows, unique_count, removed
    );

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

    let ts = chrono::Utc::now().timestamp_millis();
    let parquet_name = format!("compacted_{}.parquet", ts);
    let parquet_path = storage_path.join(&parquet_name);
    write_parquet(&parquet_path, &batch).expect("Failed to write Parquet file");

    let output_bytes = fs::metadata(&parquet_path).map(|m| m.len()).unwrap_or(0);
    let ratio = if output_bytes > 0 {
        input_bytes as f64 / output_bytes as f64
    } else {
        0.0
    };

    // Phase 3: Atomic CAS swap in Catalog (preserves any segments appended mid-compaction)
    let consumed_ids: Vec<String> = target_segments
        .iter()
        .map(|s| s.segment_id.clone())
        .collect();

    let new_snap = catalog
        .commit_with_retry(16, |s| {
            let entry = SegmentEntry {
                segment_id: parquet_name.clone(),
                kind: SegmentKind::Parquet,
                row_count: unique_count,
                min_epoch_rules: s.epoch,
                kafka_partition: None,
                kafka_offset_end: None,
                created_at_ms: ts,
            };
            s.swap_compacted(&consumed_ids, entry);
            Ok(())
        })
        .expect("Failed to commit compaction manifest");

    println!(
        "✅ Epoch {} -> {} committed in {} ms. Wrote {} ({:.2} KB, {:.1}x compression). Retired {} segment(s) (preserved on disk for time-travel).",
        snapshot.epoch,
        new_snap.epoch,
        start_time.elapsed().as_millis(),
        parquet_name,
        output_bytes as f64 / 1024.0,
        ratio,
        consumed_ids.len()
    );
}
