use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use lattice_lake::catalog::{Catalog, KeySpec, SegmentEntry, SegmentKind};
use lattice_lake::iceberg::export_iceberg_v2_snapshot;
use lattice_lake::object_storage::scope_store_to_table;
use lattice_lake::sandbox::{probe_batch, SandboxConfig};
use lattice_lake::schema::{FieldType, SchemaDefinition, SchemaField};
use lattice_lake::storage::{columns_to_record_batch, PhysicalValue, ShreddedColumn};
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use serde_json::Value as JsonValue;

fn encode_parquet(
    cols: &HashMap<String, ShreddedColumn>,
    schema_def: &SchemaDefinition,
) -> Vec<u8> {
    let arrow_schema = Arc::new(schema_def.to_arrow_schema());
    let batch = columns_to_record_batch(cols, &arrow_schema).unwrap();
    let mut buf = Vec::new();
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let mut writer = ArrowWriter::try_new(&mut buf, arrow_schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    buf
}

#[tokio::test]
async fn multi_table_erp_drift_heals_and_exports_isolated_iceberg_v2_tables() {
    let base_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

    // --- TABLE 1: orders (SAP_ORD-<id>_v2 drift -> Int64) ---
    let orders_store = scope_store_to_table(Arc::clone(&base_store), "orders");
    let orders_cat = Catalog::open(Arc::clone(&orders_store), KeySpec::Single("order_id".into()))
        .await
        .unwrap();

    let dirty_orders = ["SAP_ORD-1001_v2", "SAP_ORD-1002_v2", "SAP_ORD-1003_v2"];
    let order_report = probe_batch(&dirty_orders, &["100", "200"], &SandboxConfig::default())
        .expect("orders AffixStripInt64 pipeline should pass sandbox");

    let healed_order_ids: Vec<PhysicalValue> = dirty_orders
        .iter()
        .map(|raw| PhysicalValue::Int64(order_report.rule.apply(raw).unwrap().parse().unwrap()))
        .collect();

    let orders_schema = SchemaDefinition {
        version: 0,
        fields: vec![SchemaField::new("order_id", FieldType::Int64, false, 1)],
    };
    let mut order_cols = HashMap::new();
    order_cols.insert(
        "order_id".to_string(),
        ShreddedColumn {
            sid: 1,
            values: healed_order_ids,
            definition_levels: vec![1; 3],
            repetition_levels: vec![0; 3],
        },
    );
    let order_pq = encode_parquet(&order_cols, &orders_schema);
    let order_pq_path = "data/dt=2026-12-20/orders_compacted.parquet";
    orders_store
        .put(&ObjectPath::from(order_pq_path), PutPayload::from(Bytes::from(order_pq)))
        .await
        .unwrap();

    let orders_snap = orders_cat
        .commit(0, |s| {
            s.evolve_schema(orders_schema.clone())?;
            s.register_segment(SegmentEntry {
                segment_id: order_pq_path.to_string(),
                kind: SegmentKind::Parquet,
                row_count: 3,
                min_epoch_rules: 1,
                kafka_partition: None,
                kafka_offset_end: None,
                created_at_ms: 1,
                partition: Some("dt=2026-12-20".into()),
            });
            Ok(())
        })
        .await
        .unwrap();
    let orders_ice =
        export_iceberg_v2_snapshot(&orders_store, &orders_snap, "s3://erp-lake/tables/orders")
            .await
            .unwrap();

    // --- TABLE 2: shipments (US slash dates -> ISO YYYY-MM-DD) ---
    let ship_store = scope_store_to_table(Arc::clone(&base_store), "shipments");
    let ship_cat = Catalog::open(Arc::clone(&ship_store), KeySpec::Single("ship_date".into()))
        .await
        .unwrap();

    let dirty_dates = ["12/17/2026", "12/18/2026", "12/19/2026"];
    let date_report = probe_batch(&dirty_dates, &["2026-01-01", "2026-06-15"], &SandboxConfig::default())
        .expect("shipments UsSlashDateToIso pipeline should pass sandbox");

    let healed_dates: Vec<PhysicalValue> = dirty_dates
        .iter()
        .map(|raw| PhysicalValue::String(date_report.rule.apply(raw).unwrap()))
        .collect();
    assert_eq!(
        healed_dates[0],
        PhysicalValue::String("2026-12-17".to_string())
    );

    let ship_schema = SchemaDefinition {
        version: 0,
        fields: vec![SchemaField::new("ship_date", FieldType::Utf8, false, 1)],
    };
    let mut ship_cols = HashMap::new();
    ship_cols.insert(
        "ship_date".to_string(),
        ShreddedColumn {
            sid: 1,
            values: healed_dates,
            definition_levels: vec![1; 3],
            repetition_levels: vec![0; 3],
        },
    );
    let ship_pq = encode_parquet(&ship_cols, &ship_schema);
    let ship_pq_path = "data/dt=2026-12-20/shipments_compacted.parquet";
    ship_store
        .put(&ObjectPath::from(ship_pq_path), PutPayload::from(Bytes::from(ship_pq)))
        .await
        .unwrap();

    let ship_snap = ship_cat
        .commit(0, |s| {
            s.evolve_schema(ship_schema.clone())?;
            s.register_segment(SegmentEntry {
                segment_id: ship_pq_path.to_string(),
                kind: SegmentKind::Parquet,
                row_count: 3,
                min_epoch_rules: 1,
                kafka_partition: None,
                kafka_offset_end: None,
                created_at_ms: 2,
                partition: Some("dt=2026-12-20".into()),
            });
            Ok(())
        })
        .await
        .unwrap();
    let ship_ice =
        export_iceberg_v2_snapshot(&ship_store, &ship_snap, "s3://erp-lake/tables/shipments")
            .await
            .unwrap();

    // --- TABLE 3: invoices (accounting negative currency -> Float64) ---
    let inv_store = scope_store_to_table(Arc::clone(&base_store), "invoices");
    let inv_cat = Catalog::open(Arc::clone(&inv_store), KeySpec::Single("amount".into()))
        .await
        .unwrap();

    let dirty_amounts = ["($1,250.50)", "($42.75)", "$300.00"];
    let amt_report = probe_batch(&dirty_amounts, &["10.25", "-50.00"], &SandboxConfig::default())
        .expect("invoices AccountingCurrencyFloat64 pipeline should pass sandbox");

    let healed_amounts: Vec<PhysicalValue> = dirty_amounts
        .iter()
        .map(|raw| PhysicalValue::Float64(amt_report.rule.apply(raw).unwrap().parse().unwrap()))
        .collect();
    assert_eq!(healed_amounts[0], PhysicalValue::Float64(-1250.50));

    let inv_schema = SchemaDefinition {
        version: 0,
        fields: vec![SchemaField::new("amount", FieldType::Float64, false, 1)],
    };
    let mut inv_cols = HashMap::new();
    inv_cols.insert(
        "amount".to_string(),
        ShreddedColumn {
            sid: 1,
            values: healed_amounts,
            definition_levels: vec![1; 3],
            repetition_levels: vec![0; 3],
        },
    );
    let inv_pq = encode_parquet(&inv_cols, &inv_schema);
    let inv_pq_path = "data/dt=2026-12-20/invoices_compacted.parquet";
    inv_store
        .put(&ObjectPath::from(inv_pq_path), PutPayload::from(Bytes::from(inv_pq)))
        .await
        .unwrap();

    let inv_snap = inv_cat
        .commit(0, |s| {
            s.evolve_schema(inv_schema.clone())?;
            s.register_segment(SegmentEntry {
                segment_id: inv_pq_path.to_string(),
                kind: SegmentKind::Parquet,
                row_count: 3,
                min_epoch_rules: 1,
                kafka_partition: None,
                kafka_offset_end: None,
                created_at_ms: 3,
                partition: Some("dt=2026-12-20".into()),
            });
            Ok(())
        })
        .await
        .unwrap();
    let inv_ice =
        export_iceberg_v2_snapshot(&inv_store, &inv_snap, "s3://erp-lake/tables/invoices")
            .await
            .unwrap();

    // Verify all 3 Iceberg v2 metadata files exist under isolated base_store prefixes
    for (table, meta_rel, expected_loc) in [
        ("orders", &orders_ice.metadata_path, "s3://erp-lake/tables/orders"),
        ("shipments", &ship_ice.metadata_path, "s3://erp-lake/tables/shipments"),
        ("invoices", &inv_ice.metadata_path, "s3://erp-lake/tables/invoices"),
    ] {
        let full_key = format!("tables/{}/{}", table, meta_rel);
        let bytes = base_store
            .get(&ObjectPath::from(full_key.as_str()))
            .await
            .expect("Isolated Iceberg metadata must exist under tables/<name>/")
            .bytes()
            .await
            .unwrap();
        let meta: JsonValue = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(meta["format-version"], 2);
        assert_eq!(meta["location"], expected_loc);
        assert_eq!(meta["current-snapshot-id"], 1);
    }
}
