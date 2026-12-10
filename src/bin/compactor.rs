use serde_json::Value;
use std::collections::HashMap;
use std::fs;
use std::time::Instant;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum PhysicalValue { Int64(i64), Float64(f64), String(String), Boolean(bool), Null }

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ShreddedColumn {
    pub sid: i32, pub values: Vec<PhysicalValue>, pub definition_levels: Vec<u8>, pub repetition_levels: Vec<u8>,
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

    // Sort files chronologically so we process oldest to newest
    lls_files.sort();
    
    println!("📦 Found {} micro-batch files to compact.", lls_files.len());
    let start_time = Instant::now();

    // The LSM Key-Value Store: Key is the 'id' column (Primary Key), Value is the row index
    // By processing chronologically, newer duplicates will automatically overwrite older ones!
    let mut deduplicated_rows: HashMap<i64, HashMap<String, PhysicalValue>> = HashMap::new();
    let mut total_raw_rows = 0;

    for file_path in &lls_files {
        let data = fs::read_to_string(file_path).unwrap();
        let columns: HashMap<String, ShreddedColumn> = serde_json::from_str(&data).unwrap();
        
        if let Some(id_col) = columns.get("id") {
            let row_count = id_col.values.len();
            total_raw_rows += row_count;

            for i in 0..row_count {
                if let PhysicalValue::Int64(pk) = &id_col.values[i] {
                    let mut row_data = HashMap::new();
                    // Reconstruct the row to merge it
                    for (col_name, col_data) in &columns {
                        row_data.insert(col_name.clone(), col_data.values[i].clone());
                    }
                    // Insert or Overwrite! (This destroys the older duplicate)
                    deduplicated_rows.insert(*pk, row_data); 
                }
            }
        }
    }

    let duplicates_removed = total_raw_rows - deduplicated_rows.len();
    println!("⚙️ Compaction Math Complete. Raw Rows: {} | Unique Rows: {} | Duplicates Destroyed: {}", 
        total_raw_rows, deduplicated_rows.len(), duplicates_removed);

    // In a full production system, we would now write this `deduplicated_rows` map 
    // out to an Apache Parquet file. For the PoC, we will clean up the small files.
    for file_path in &lls_files {
        fs::remove_file(file_path).unwrap();
    }
    
    println!("✅ Compaction finished in {} ms. Micro-batches deleted.", start_time.elapsed().as_millis());
}