use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use arrow::array::{new_null_array, ArrayRef};
use arrow::datatypes::Schema;
use arrow::record_batch::{RecordBatch, RecordBatchReader};
use datafusion::datasource::MemTable;
use datafusion::prelude::*;
use lattice_lake::catalog::{Catalog, KeySpec, SegmentEntry, SegmentKind};
use lattice_lake::object_storage::build_object_store_from_env;
use lattice_lake::observability::{init_tracing, metrics, new_trace_id};
use lattice_lake::storage::{columns_to_record_batch, infer_unified_schema, ShreddedColumn};
use object_store::path::Path as ObjectPath;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

fn parse_arg(flag: &str) -> Option<String> {
    let args: Vec<String> = std::env::args().collect();
    args.windows(2)
        .find(|w| w[0] == flag)
        .map(|w| w[1].clone())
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
    init_tracing("query_engine");
    let trace_id = new_trace_id();
    let start = Instant::now();
    let (store, store_desc) =
        build_object_store_from_env().expect("Failed to initialize ObjectStore");
    let catalog = Catalog::open(Arc::clone(&store), KeySpec::Single("id".to_string()))
        .await
        .expect("Failed to open catalog");

    let snapshot = match parse_arg("--epoch").and_then(|s| s.parse::<u64>().ok()) {
        Some(ep) => {
            println!("🕰️ Time-Travel Mode: Loading Epoch {}", ep);
            catalog
                .load_epoch(ep)
                .await
                .unwrap_or_else(|e| panic!("Could not load epoch {}: {}", ep, e))
        }
        None => catalog
            .load_latest()
            .await
            .expect("Failed to load latest manifest"),
    };

    let partition_filter = parse_arg("--partition");
    let all_readable: Vec<&SegmentEntry> = snapshot
        .active_segments
        .iter()
        .filter(|s| {
            matches!(
                s.kind,
                SegmentKind::Parquet | SegmentKind::HotLls | SegmentKind::BackfillLls
            )
        })
        .collect();

    let mut pruned_count = 0usize;
    let mut parquet_segs: Vec<&SegmentEntry> = Vec::new();
    let mut lls_segs: Vec<&SegmentEntry> = Vec::new();

    for seg in all_readable {
        if let Some(ref target_part) = partition_filter {
            if seg.partition.as_deref() != Some(target_part.as_str()) {
                pruned_count += 1;
                continue;
            }
        }
        match seg.kind {
            SegmentKind::Parquet => parquet_segs.push(seg),
            SegmentKind::HotLls | SegmentKind::BackfillLls => lls_segs.push(seg),
            SegmentKind::Quarantine => {}
        }
    }

    if let Some(ref part) = partition_filter {
        println!(
            "✂️ Partition Pruning ('{}'): skipped {} segment(s), reading {} Parquet + {} .lls",
            part,
            pruned_count,
            parquet_segs.len(),
            lls_segs.len()
        );
    }

    if parquet_segs.is_empty() && lls_segs.is_empty() {
        println!(
            "ℹ️ Epoch {} ({}) has 0 matching readable segments.",
            snapshot.epoch, store_desc
        );
        return Ok(());
    }

    metrics().query_segments_pruned_total.inc_by(pruned_count as u64);
    metrics().query_segments_scanned_total.inc_by((parquet_segs.len() + lls_segs.len()) as u64);
    let mut raw_batches: Vec<RecordBatch> = Vec::new();
    let mut schemas: Vec<Schema> = Vec::new();

    for seg in &parquet_segs {
        let bytes = store
            .get(&ObjectPath::from(seg.segment_id.as_str()))
            .await
            .unwrap_or_else(|e| panic!("Missing Parquet segment {}: {}", seg.segment_id, e))
            .bytes()
            .await
            .expect("Failed to read Parquet bytes");
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("Failed to read Parquet footer")
            .build()
            .expect("Failed to build Parquet reader");
        schemas.push((*reader.schema()).clone());
        for batch_res in reader {
            raw_batches.push(batch_res?);
        }
    }

    if !lls_segs.is_empty() {
        let mut parsed_lls: Vec<HashMap<String, ShreddedColumn>> = Vec::new();
        for seg in &lls_segs {
            let bytes = store
                .get(&ObjectPath::from(seg.segment_id.as_str()))
                .await
                .unwrap_or_else(|e| panic!("Missing .lls segment {}: {}", seg.segment_id, e))
                .bytes()
                .await
                .expect("Failed to read .lls bytes");
            let cols: HashMap<String, ShreddedColumn> = serde_json::from_slice(&bytes).unwrap();
            parsed_lls.push(cols);
        }
        let lls_schema = infer_unified_schema(&parsed_lls);
        schemas.push((*lls_schema).clone());
        for cols in &parsed_lls {
            raw_batches.push(columns_to_record_batch(cols, &lls_schema)?);
        }
    }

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

    let load_ms = start.elapsed().as_secs_f64() * 1000.0;
    metrics().query_latency_ms.observe(load_ms);
    tracing::info!(trace_id = %trace_id, epoch = snapshot.epoch, rows = total_rows, parquet_segments = parquet_segs.len(), lls_segments = lls_segs.len(), pruned_segments = pruned_count, latency_ms = load_ms, "query snapshot loaded");
    println!(
        "🚀 [Epoch {} | {}] Loaded {} rows ({} Parquet, {} hot .lls) in {:.2} ms.",
        snapshot.epoch,
        store_desc,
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
