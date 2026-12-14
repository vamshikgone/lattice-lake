use std::collections::HashMap;
use std::fs::{self, File};
use std::sync::Arc;
use std::time::Instant;

use arrow::array::{new_null_array, ArrayRef};
use arrow::datatypes::Schema;
use arrow::record_batch::{RecordBatch, RecordBatchReader};
use datafusion::datasource::MemTable;
use datafusion::prelude::*;
use lattice_lake::catalog::{Catalog, KeySpec, SegmentKind};
use lattice_lake::storage::{columns_to_record_batch, infer_unified_schema, ShreddedColumn};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

fn parse_epoch_arg() -> Option<u64> {
    let args: Vec<String> = std::env::args().collect();
    args.windows(2)
        .find(|w| w[0] == "--epoch")
        .and_then(|w| w[1].parse::<u64>().ok())
}

fn align_batch_to_schema(
    batch: &RecordBatch,
    target_schema: &Arc<Schema>,
) -> arrow::error::Result<RecordBatch> {
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target_schema.fields().len());
    for field in target_schema.fields() {
        if let Ok(idx) = batch.schema().index_of(field.name()) {
            cols.push(batch.column(idx).clone());
        } else {
            cols.push(new_null_array(field.data_type(), batch.num_rows()));
        }
    }
    RecordBatch::try_new(target_schema.clone(), cols)
}

#[tokio::main]
async fn main() -> datafusion::error::Result<()> {
    println!("🔍 Booting LatticeLake DataFusion SQL Engine (Snapshot-Isolated)...");
    let start = Instant::now();
    let storage_path = std::env::current_dir().unwrap().join("lakehouse_storage");
    let catalog = Catalog::open(&storage_path, KeySpec::Single("id".to_string()))
        .expect("Failed to open catalog");

    let snapshot = match parse_epoch_arg() {
        Some(ep) => {
            println!("🕰️ Time-Travel Mode: Loading Epoch {}", ep);
            catalog
                .load_epoch(ep)
                .unwrap_or_else(|e| panic!("Could not load epoch {}: {}", ep, e))
        }
        None => catalog
            .load_latest()
            .expect("Failed to load latest manifest"),
    };

    let parquet_segs = snapshot.segments_by_kind(SegmentKind::Parquet);
    let lls_segs: Vec<_> = snapshot
        .active_segments
        .iter()
        .filter(|s| matches!(s.kind, SegmentKind::HotLls | SegmentKind::BackfillLls))
        .collect();

    if parquet_segs.is_empty() && lls_segs.is_empty() {
        println!(
            "ℹ️ Epoch {} has 0 readable segments ({} active quarantine files).",
            snapshot.epoch,
            snapshot.segments_by_kind(SegmentKind::Quarantine).len()
        );
        return Ok(());
    }

    let mut raw_batches: Vec<RecordBatch> = Vec::new();
    let mut schemas: Vec<Schema> = Vec::new();

    // 1. Read only exact Parquet files committed in this snapshot
    for seg in &parquet_segs {
        let file = File::open(storage_path.join(&seg.segment_id))
            .unwrap_or_else(|e| panic!("Missing Parquet segment {}: {}", seg.segment_id, e));
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .expect("Failed to read Parquet footer")
            .build()
            .expect("Failed to build Parquet reader");
        schemas.push((*reader.schema()).clone());
        for batch_res in reader {
            raw_batches.push(batch_res?);
        }
    }

    // 2. Read only exact HotLls / BackfillLls files committed in this snapshot
    if !lls_segs.is_empty() {
        let mut parsed_lls: Vec<HashMap<String, ShreddedColumn>> = Vec::new();
        for seg in &lls_segs {
            let data = fs::read_to_string(storage_path.join(&seg.segment_id))
                .unwrap_or_else(|e| panic!("Missing .lls segment {}: {}", seg.segment_id, e));
            let cols: HashMap<String, ShreddedColumn> = serde_json::from_str(&data).unwrap();
            parsed_lls.push(cols);
        }
        let lls_schema = infer_unified_schema(&parsed_lls);
        schemas.push((*lls_schema).clone());
        for cols in &parsed_lls {
            raw_batches.push(columns_to_record_batch(cols, &lls_schema)?);
        }
    }

    // 3. Unify schemas across Parquet + .lls and align all batches
    let unified_schema = Arc::new(Schema::try_merge(schemas)?);
    let mut aligned_batches = Vec::with_capacity(raw_batches.len());
    let mut total_rows = 0usize;
    for batch in &raw_batches {
        let aligned = align_batch_to_schema(batch, &unified_schema)?;
        total_rows += aligned.num_rows();
        aligned_batches.push(aligned);
    }

    let ctx = SessionContext::new();
    let mem_table = MemTable::try_new(unified_schema.clone(), vec![aligned_batches])?;
    ctx.register_table("lattice_lake", Arc::new(mem_table))?;

    println!(
        "🚀 [Epoch {}] Loaded {} rows ({} Parquet, {} hot .lls) in {:.2} ms.",
        snapshot.epoch,
        total_rows,
        parquet_segs.len(),
        lls_segs.len(),
        start.elapsed().as_secs_f64() * 1000.0
    );

    let fields: Vec<String> = unified_schema
        .fields()
        .iter()
        .map(|f| format!("{}: {:?}", f.name(), f.data_type()))
        .collect();
    println!("📐 Snapshot Schema: [{}]", fields.join(", "));

    println!("\n📊 Query 1: Total Row Count");
    ctx.sql("SELECT COUNT(*) AS total_rows FROM lattice_lake")
        .await?
        .show()
        .await?;

    if unified_schema.field_with_name("id").is_ok() {
        println!("\n📊 Query 2: Self-Healed Int64 ID Integrity");
        ctx.sql("SELECT COUNT(id) AS valid_ids, MIN(id) AS min_id, MAX(id) AS max_id FROM lattice_lake")
            .await?
            .show()
            .await?;
    }

    println!("\n📊 Query 3: Sample Records");
    ctx.sql("SELECT * FROM lattice_lake ORDER BY id LIMIT 5")
        .await?
        .show()
        .await?;

    Ok(())
}
