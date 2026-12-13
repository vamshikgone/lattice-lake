use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::time::Instant;

use lattice_lake::storage::{
    columns_to_record_batch, infer_unified_schema, write_parquet, PhysicalValue, ShreddedColumn,
};

fn extract_timestamp(path: &Path) -> u128 {
    path.file_stem()
        .and_then(|s| s.to_str())
        .and_then(|s| s.rsplit('_').next())
        .and_then(|num| num.parse::<u128>().ok())
        .unwrap_or(0)
}

#[tokio::main]
async fn main() {
    println!("🧹 Booting LatticeLake LSM Compactor (Parquet Engine)...");
    let storage_path = std::env::current_dir().unwrap().join("lakehouse_storage");

    let mut lls_files = vec![];
    let mut input_bytes = 0u64;
    if let Ok(entries) = fs::read_dir(&storage_path) {
        for entry in entries.flatten() {
            let file_name = entry.file_name().into_string().unwrap();
            if file_name.ends_with(".lls") {
                input_bytes += entry.metadata().map(|m| m.len()).unwrap_or(0);
                lls_files.push(entry.path());
            }
        }
    }

    if lls_files.is_empty() {
        println!("✅ No uncompacted .lls files found. Lake is clean.");
        return;
    }

    lls_files.sort_by_key(|p| extract_timestamp(p));
    println!(
        "📦 Found {} .lls file(s) ({:.2} KB) to compact into Apache Parquet.",
        lls_files.len(),
        input_bytes as f64 / 1024.0
    );
    let start_time = Instant::now();

    let mut deduplicated_rows: HashMap<i64, HashMap<String, PhysicalValue>> = HashMap::new();
    let mut column_sids: HashMap<String, i32> = HashMap::new();
    let mut all_columns: HashSet<String> = HashSet::new();
    let mut total_raw_rows = 0usize;

    for file_path in &lls_files {
        let data = fs::read_to_string(file_path).unwrap();
        let columns: HashMap<String, ShreddedColumn> = serde_json::from_str(&data).unwrap();

        for (col_name, col_data) in &columns {
            all_columns.insert(col_name.clone());
            column_sids.entry(col_name.clone()).or_insert(col_data.sid);
        }

        if let Some(id_col) = columns.get("id") {
            let row_count = id_col.values.len();
            total_raw_rows += row_count;

            for i in 0..row_count {
                if let PhysicalValue::Int64(pk) = &id_col.values[i] {
                    let row_entry = deduplicated_rows.entry(*pk).or_default();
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
    }

    let duplicates_removed = total_raw_rows.saturating_sub(deduplicated_rows.len());
    println!(
        "⚙️ Compaction Math Complete. Raw Rows: {} | Unique Rows: {} | Duplicates/Nulls Removed: {}",
        total_raw_rows,
        deduplicated_rows.len(),
        duplicates_removed
    );

    let mut compacted_columns: HashMap<String, ShreddedColumn> = HashMap::new();
    for col_name in &all_columns {
        compacted_columns.insert(
            col_name.clone(),
            ShreddedColumn {
                sid: *column_sids.get(col_name).unwrap_or(&-1),
                values: Vec::with_capacity(deduplicated_rows.len()),
                definition_levels: Vec::with_capacity(deduplicated_rows.len()),
                repetition_levels: Vec::with_capacity(deduplicated_rows.len()),
            },
        );
    }

    let mut sorted_pks: Vec<i64> = deduplicated_rows.keys().copied().collect();
    sorted_pks.sort_unstable();

    for pk in sorted_pks {
        let row = &deduplicated_rows[&pk];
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

    // Dynamically infer Arrow schema and flush Snappy-compressed Parquet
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

    for file_path in &lls_files {
        fs::remove_file(file_path).unwrap();
    }

    println!(
        "✅ Compaction finished in {} ms. Wrote {} ({:.2} KB, {:.1}x compression) and deleted {} .lls file(s).",
        start_time.elapsed().as_millis(),
        parquet_name,
        output_bytes as f64 / 1024.0,
        ratio,
        lls_files.len()
    );
}
