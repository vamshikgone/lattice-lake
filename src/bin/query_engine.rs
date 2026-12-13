use std::collections::HashMap;
use std::fs;
use std::sync::Arc;
use std::time::Instant;

use datafusion::datasource::MemTable;
use datafusion::prelude::*;
use lattice_lake::storage::{columns_to_record_batch, infer_unified_schema, ShreddedColumn};

#[tokio::main]
async fn main() -> datafusion::error::Result<()> {
    println!("🔍 Booting LatticeLake DataFusion SQL Engine (Dynamic Schema)...");
    let start = Instant::now();
    let storage_path = std::env::current_dir().unwrap().join("lakehouse_storage");

    let mut parquet_files = vec![];
    let mut lls_files = vec![];

    if let Ok(entries) = fs::read_dir(&storage_path) {
        for entry in entries.flatten() {
            let file_name = entry.file_name().into_string().unwrap();
            if file_name.ends_with(".parquet") {
                parquet_files.push(entry.path());
            } else if file_name.ends_with(".lls") {
                lls_files.push(entry.path());
            }
        }
    }

    if parquet_files.is_empty() && lls_files.is_empty() {
        println!("❌ No .parquet or .lls segments found in lakehouse_storage/.");
        return Ok(());
    }

    let ctx = SessionContext::new();

    // Register native Parquet if compacted files exist (zero-copy + predicate pushdown)
    if !parquet_files.is_empty() && lls_files.is_empty() {
        ctx.register_parquet(
            "lattice_lake",
            storage_path.to_str().unwrap(),
            ParquetReadOptions::default(),
        )
        .await?;
        println!(
            "🚀 Registered {} native Apache Parquet file(s) in {:.2} ms.",
            parquet_files.len(),
            start.elapsed().as_secs_f64() * 1000.0
        );
    } else {
        // Dynamic schema inference across hot uncompacted .lls segments
        let mut parsed_segments: Vec<HashMap<String, ShreddedColumn>> = Vec::new();
        for path in &lls_files {
            let data = fs::read_to_string(path).unwrap();
            let columns: HashMap<String, ShreddedColumn> = serde_json::from_str(&data).unwrap();
            parsed_segments.push(columns);
        }

        let schema = infer_unified_schema(&parsed_segments);
        let mut batches = Vec::with_capacity(parsed_segments.len());
        let mut total_rows = 0usize;

        for seg in &parsed_segments {
            let batch = columns_to_record_batch(seg, &schema)?;
            total_rows += batch.num_rows();
            batches.push(batch);
        }

        let mem_table = MemTable::try_new(schema, vec![batches])?;
        ctx.register_table("lattice_lake", Arc::new(mem_table))?;
        println!(
            "⚡ Dynamically loaded {} rows from {} hot .lls segment(s) in {:.2} ms.",
            total_rows,
            lls_files.len(),
            start.elapsed().as_secs_f64() * 1000.0
        );

        if !parquet_files.is_empty() {
            ctx.register_parquet(
                "lattice_lake_compacted",
                storage_path.to_str().unwrap(),
                ParquetReadOptions::default(),
            )
            .await?;
            println!(
                "ℹ️ Also registered {} compacted Parquet file(s) as 'lattice_lake_compacted'.",
                parquet_files.len()
            );
        }
    }

    // Print dynamically discovered schema
    let df = ctx.table("lattice_lake").await?;
    let fields: Vec<String> = df
        .schema()
        .fields()
        .iter()
        .map(|f| format!("{}: {:?}", f.name(), f.data_type()))
        .collect();
    println!("📐 Inferred Schema: [{}]", fields.join(", "));

    println!("\n📊 Query 1: Total Row Count");
    ctx.sql("SELECT COUNT(*) AS total_rows FROM lattice_lake")
        .await?
        .show()
        .await?;

    if df.schema().field_with_unqualified_name("id").is_ok() {
        println!("\n📊 Query 2: Self-Healed Int64 ID Integrity");
        ctx.sql("SELECT COUNT(id) AS valid_ids, MIN(id) AS min_id, MAX(id) AS max_id FROM lattice_lake")
            .await?
            .show()
            .await?;
    }

    println!("\n📊 Query 3: Sample Records (Dynamic Columns)");
    ctx.sql("SELECT * FROM lattice_lake ORDER BY id LIMIT 5")
        .await?
        .show()
        .await?;

    Ok(())
}
