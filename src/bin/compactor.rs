use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::time::Instant;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum PhysicalValue {
    Int64(i64),
    Float64(f64),
    String(String),
    Boolean(bool),
    Null,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ShreddedColumn {
    pub sid: i32,
    pub values: Vec<PhysicalValue>,
    pub definition_levels: Vec<u8>,
    pub repetition_levels: Vec<u8>,
}

fn extract_timestamp(path: &Path) -> u128 {
    path.file_stem()
        .and_then(|s| s.to_str())
        .and_then(|s| s.rsplit('_').next())
        .and_then(|num| num.parse::<u128>().ok())
        .unwrap_or(0)
}

#[tokio::main]
async fn main() {
    println!("🧹 Booting LatticeLake LSM Compactor...");
    let storage_path = std::env::current_dir().unwrap().join("lakehouse_storage");

    let mut lls_files = vec![];
    if let Ok(entries) = fs::read_dir(&storage_path) {
        for entry in entries.flatten() {
            let file_name = entry.file_name().into_string().unwrap();
            if file_name.ends_with(".lls") && !file_name.starts_with("compacted_") {
                lls_files.push(entry.path());
            }
        }
    }

    if lls_files.is_empty() {
        println!("✅ No uncompacted files found. Lake is clean.");
        return;
    }

    // Sort by embedded numeric timestamp so segment_* and backfill_* replay in true chronological order
    lls_files.sort_by_key(|p| extract_timestamp(p));

    println!("📦 Found {} micro-batch/backfill files to compact.", lls_files.len());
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
                    // Merge columns into the existing primary-key row so backfill segments don't wipe other columns
                    let row_entry = deduplicated_rows.entry(*pk).or_default();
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
    }

    let duplicates_removed = total_raw_rows.saturating_sub(deduplicated_rows.len());
    println!(
        "⚙️ Compaction Math Complete. Raw Rows: {} | Unique Rows: {} | Duplicates/Nulls Removed: {}",
        total_raw_rows,
        deduplicated_rows.len(),
        duplicates_removed
    );

    // Re-shred deduplicated rows into a single compacted_*.lls segment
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

    let ts = chrono::Utc::now().timestamp_millis();
    let compacted_name = format!("compacted_{}.lls", ts);
    let compacted_path = storage_path.join(&compacted_name);
    fs::write(&compacted_path, serde_json::to_string(&compacted_columns).unwrap()).unwrap();

    for file_path in &lls_files {
        fs::remove_file(file_path).unwrap();
    }

    println!(
        "✅ Compaction finished in {} ms. Wrote {} and deleted {} micro-batches.",
        start_time.elapsed().as_millis(),
        compacted_name,
        lls_files.len()
    );
}
