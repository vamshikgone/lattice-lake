use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use lattice_lake::schema::{FieldType, SchemaDefinition, SchemaField};
use lattice_lake::storage::{columns_to_record_batch, PhysicalValue, ShreddedColumn};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

#[derive(Clone)]
struct SourceRow {
    id: i64,
    region: String,
    amount_cents: Option<i128>,
}

fn build_segment_columns(rows: &[SourceRow]) -> HashMap<String, ShreddedColumn> {
    let mut cols = HashMap::new();
    let n = rows.len();

    cols.insert(
        "id".to_string(),
        ShreddedColumn {
            sid: 1,
            values: rows.iter().map(|r| PhysicalValue::Int64(r.id)).collect(),
            definition_levels: vec![1; n],
            repetition_levels: vec![0; n],
        },
    );
    cols.insert(
        "region".to_string(),
        ShreddedColumn {
            sid: 2,
            values: rows
                .iter()
                .map(|r| PhysicalValue::String(r.region.clone()))
                .collect(),
            definition_levels: vec![1; n],
            repetition_levels: vec![0; n],
        },
    );
    cols.insert(
        "amount".to_string(),
        ShreddedColumn {
            sid: 3,
            values: rows
                .iter()
                .map(|r| match r.amount_cents {
                    Some(c) => PhysicalValue::Decimal128 {
                        value: c,
                        precision: 12,
                        scale: 2,
                    },
                    None => PhysicalValue::Null,
                })
                .collect(),
            definition_levels: vec![1; n],
            repetition_levels: vec![0; n],
        },
    );
    cols
}

fn format_cents(cents: i128) -> String {
    let neg = cents < 0;
    let abs = cents.unsigned_abs();
    let whole = abs / 100;
    let frac = abs % 100;
    if neg {
        format!("-{}.{:02}", whole, frac)
    } else {
        format!("{}.{:02}", whole, frac)
    }
}

#[tokio::test]
async fn differential_sql_matches_independent_rust_reference_across_parquet_and_lls() {
    let schema_def = SchemaDefinition {
        version: 1,
        fields: vec![
            SchemaField::new("id", FieldType::Int64, false, 1),
            SchemaField::new("region", FieldType::Utf8, false, 2),
            SchemaField::new(
                "amount",
                FieldType::Decimal128 {
                    precision: 12,
                    scale: 2,
                },
                true,
                3,
            ),
        ],
    };
    let arrow_schema = Arc::new(schema_def.to_arrow_schema());

    // Generate 500 deterministic rows across 4 regions, including NULLs and negative adjustments
    let regions = ["us-east", "us-west", "eu-central", "ap-south"];
    let mut all_rows: Vec<SourceRow> = Vec::with_capacity(500);
    for i in 1..=500i64 {
        let region = regions[(i as usize) % regions.len()].to_string();
        let amount_cents = if i % 17 == 0 {
            None
        } else if i % 11 == 0 {
            Some(-((i as i128) * 13))
        } else {
            Some((i as i128) * 125 + 7)
        };
        all_rows.push(SourceRow {
            id: i,
            region,
            amount_cents,
        });
    }

    // Split: first 350 rows -> compacted Snappy Parquet; remaining 150 rows -> hot .lls batch
    let parquet_rows = &all_rows[..350];
    let hot_lls_rows = &all_rows[350..];

    let parquet_batch =
        columns_to_record_batch(&build_segment_columns(parquet_rows), &arrow_schema).unwrap();
    let mut parquet_buf = Vec::new();
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let mut writer = ArrowWriter::try_new(&mut parquet_buf, arrow_schema.clone(), Some(props)).unwrap();
    writer.write(&parquet_batch).unwrap();
    writer.close().unwrap();

    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet_buf))
        .unwrap()
        .build()
        .unwrap();
    let mut partitions: Vec<Vec<RecordBatch>> = vec![reader.map(|r| r.unwrap()).collect()];

    // Uncompacted hot .lls segment added as a second partition
    let hot_batch =
        columns_to_record_batch(&build_segment_columns(hot_lls_rows), &arrow_schema).unwrap();
    partitions.push(vec![hot_batch]);

    // Independent pure-Rust reference computation
    let expected_total_rows = all_rows.len() as i64;
    let expected_non_null_amt = all_rows.iter().filter(|r| r.amount_cents.is_some()).count() as i64;
    let expected_min_id = all_rows.iter().map(|r| r.id).min().unwrap();
    let expected_max_id = all_rows.iter().map(|r| r.id).max().unwrap();
    let expected_total_cents: i128 = all_rows.iter().filter_map(|r| r.amount_cents).sum();

    let mut expected_by_region: BTreeMap<String, (i64, i128)> = BTreeMap::new();
    for r in &all_rows {
        let entry = expected_by_region.entry(r.region.clone()).or_insert((0, 0));
        entry.0 += 1;
        if let Some(c) = r.amount_cents {
            entry.1 += c;
        }
    }

    // Execute DataFusion SQL over the hybrid Parquet + .lls MemTable
    let ctx = SessionContext::new();
    let table = MemTable::try_new(arrow_schema, partitions).unwrap();
    ctx.register_table("hybrid_lake", Arc::new(table)).unwrap();

    // Check 1: Global aggregates
    let global_df = ctx
        .sql(
            "SELECT COUNT(*) AS cnt, COUNT(amount) AS non_null_amt, \
             MIN(id) AS min_id, MAX(id) AS max_id, \
             CAST(SUM(amount) AS VARCHAR) AS total_amt \
             FROM hybrid_lake",
        )
        .await
        .unwrap();
    let global_res = global_df.collect().await.unwrap();
    let batch = &global_res[0];

    let got_cnt = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
    let got_non_null = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
    let got_min_id = batch.column(2).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
    let got_max_id = batch.column(3).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
    let got_total_amt = batch.column(4).as_any().downcast_ref::<StringArray>().unwrap().value(0);

    assert_eq!(got_cnt, expected_total_rows);
    assert_eq!(got_non_null, expected_non_null_amt);
    assert_eq!(got_min_id, expected_min_id);
    assert_eq!(got_max_id, expected_max_id);
    assert_eq!(got_total_amt, format_cents(expected_total_cents));

    // Check 2: GROUP BY region aggregates
    let group_df = ctx
        .sql(
            "SELECT region, COUNT(*) AS cnt, CAST(SUM(amount) AS VARCHAR) AS region_sum \
             FROM hybrid_lake \
             GROUP BY region \
             ORDER BY region ASC",
        )
        .await
        .unwrap();
    let group_batches = group_df.collect().await.unwrap();

    let mut got_by_region: BTreeMap<String, (i64, String)> = BTreeMap::new();
    for gb in &group_batches {
        let reg_col = gb.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let cnt_col = gb.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        let sum_col = gb.column(2).as_any().downcast_ref::<StringArray>().unwrap();
        for row in 0..gb.num_rows() {
            got_by_region.insert(
                reg_col.value(row).to_string(),
                (cnt_col.value(row), sum_col.value(row).to_string()),
            );
        }
    }

    assert_eq!(got_by_region.len(), expected_by_region.len());
    for (region, (exp_cnt, exp_cents)) in &expected_by_region {
        let (got_r_cnt, got_r_sum) = &got_by_region[region];
        assert_eq!(*got_r_cnt, *exp_cnt, "row count mismatch for region {}", region);
        assert_eq!(
            *got_r_sum,
            format_cents(*exp_cents),
            "decimal sum mismatch for region {}",
            region
        );
    }
}
