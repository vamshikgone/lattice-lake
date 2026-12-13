use std::collections::HashMap;
use std::fs;
use std::sync::Arc;
use serde::{Deserialize, Serialize};
use datafusion::prelude::*;
use datafusion::datasource::MemTable;
use arrow::array::{Int64Array, StringArray, BooleanArray, ArrayRef};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PhysicalValue { Int64(i64), Float64(f64), String(String), Boolean(bool), Null }

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShreddedColumn {
    pub sid: i32, pub values: Vec<PhysicalValue>, pub definition_levels: Vec<u8>, pub repetition_levels: Vec<u8>,
}

#[tokio::main]
async fn main() -> datafusion::error::Result<()> {
    println!("🔍 Booting LatticeLake DataFusion SQL Engine...");
    
    let storage_path = std::env::current_dir().unwrap().join("lakehouse_storage");
    
    // 1. Read the Snapshot Catalog (Our Source of Truth)
    let schema_file = storage_path.join("global_schema.json");
    if !schema_file.exists() {
        println!("❌ No global_schema.json found. Run the ingestion cluster first.");
        return Ok(());
    }
    
    // For this PoC, we will manually define the Arrow Schema we expect based on our load generator
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("mutation_10000", DataType::Boolean, true),
    ]));

    let mut batches = vec![];
    let mut total_rows_loaded = 0;

    // 2. Scan the Snapshot Files (In a real system, the snapshot JSON tells us exactly which files to read)
    if let Ok(entries) = fs::read_dir(&storage_path) {
        for entry in entries.flatten() {
            let file_name = entry.file_name().into_string().unwrap();
            
            if file_name.ends_with(".lls") {
                let data = fs::read_to_string(entry.path()).unwrap();
                let columns: HashMap<String, ShreddedColumn> = serde_json::from_str(&data).unwrap();
                
                // 3. Assemble the Arrow RecordBatch from our custom .lls format
                let mut arrow_columns: Vec<ArrayRef> = vec![];
                
                // Construct ID column
                let mut id_builder = arrow::array::Int64Builder::new();
                if let Some(col) = columns.get("id") {
                    for val in &col.values {
                        match val { PhysicalValue::Int64(n) => id_builder.append_value(*n), _ => id_builder.append_null() }
                    }
                    total_rows_loaded += col.values.len();
                }
                arrow_columns.push(Arc::new(id_builder.finish()));

                // Construct Name column (null-pad for column-only backfill_*.lls segments)
                let mut name_builder = arrow::array::StringBuilder::new();
                if let Some(col) = columns.get("name") {
                    for val in &col.values {
                        match val { PhysicalValue::String(s) => name_builder.append_value(s), _ => name_builder.append_null() }
                    }
                } else if let Some(col) = columns.get("id") {
                    for _ in 0..col.values.len() { name_builder.append_null(); }
                }
                arrow_columns.push(Arc::new(name_builder.finish()));

                // Construct Mutation column
                let mut mut_builder = arrow::array::BooleanBuilder::new();
                if let Some(col) = columns.get("mutation_10000") {
                    for val in &col.values {
                        match val { PhysicalValue::Boolean(b) => mut_builder.append_value(*b), _ => mut_builder.append_null() }
                    }
                } else if let Some(col) = columns.get("id") {
                    // Backfill nulls if this file doesn't have the mutation column
                    for _ in 0..col.values.len() { mut_builder.append_null(); }
                }
                arrow_columns.push(Arc::new(mut_builder.finish()));

                let batch = RecordBatch::try_new(schema.clone(), arrow_columns)?;
                batches.push(batch);
            }
        }
    }

    println!("⚡ Loaded {} rows from proprietary .lls storage into Apache Arrow Memory.", total_rows_loaded);

    // 4. Register the In-Memory Table with DataFusion
    let ctx = SessionContext::new();
    let mem_table = MemTable::try_new(schema, vec![batches])?;
    ctx.register_table("lattice_lake", Arc::new(mem_table))?;

    // 5. Execute SQL Queries
    println!("\n📊 Query 1: Total Count");
    ctx.sql("SELECT COUNT(*) as total_users FROM lattice_lake").await?.show().await?;

    println!("\n📊 Query 2: Finding the Chaos Mutation (Schema Evolution Check)");
    ctx.sql("SELECT id, name, mutation_10000 FROM lattice_lake WHERE mutation_10000 = true").await?.show().await?;

    println!("\n📊 Query 3: Self-Healed / Backfilled IDs Sample (Non-Null Int64 IDs)");
    ctx.sql("SELECT COUNT(id) as valid_ids, MIN(id) as min_id, MAX(id) as max_id FROM lattice_lake").await?.show().await?;

    Ok(())
}