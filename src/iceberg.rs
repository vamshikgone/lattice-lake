use std::sync::Arc;

use anyhow::{Context, Result};
use apache_avro::types::{Record, Value};
use apache_avro::{Schema as AvroSchema, Writer as AvroWriter};
use bytes::Bytes;
use chrono::Utc;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use serde_json::{json, Value as JsonValue};
use uuid::Uuid;

use crate::catalog::{CatalogSnapshot, SegmentKind};
use crate::schema::{FieldType, SchemaDefinition};

const MANIFEST_ENTRY_AVRO_SCHEMA: &str = r#"{
  "type": "record",
  "name": "manifest_entry",
  "fields": [
    {"name": "status", "type": "int", "field-id": 0},
    {"name": "snapshot_id", "type": ["null", "long"], "default": null, "field-id": 1},
    {"name": "sequence_number", "type": ["null", "long"], "default": null, "field-id": 3},
    {"name": "file_sequence_number", "type": ["null", "long"], "default": null, "field-id": 4},
    {
      "name": "data_file",
      "type": {
        "type": "record",
        "name": "r2",
        "fields": [
          {"name": "content", "type": "int", "field-id": 134},
          {"name": "file_path", "type": "string", "field-id": 100},
          {"name": "file_format", "type": "string", "field-id": 101},
          {
            "name": "partition",
            "type": {
              "type": "record",
              "name": "r102",
              "fields": []
            },
            "field-id": 102
          },
          {"name": "record_count", "type": "long", "field-id": 103},
          {"name": "file_size_in_bytes", "type": "long", "field-id": 104}
        ]
      },
      "field-id": 2
    }
  ]
}"#;

const MANIFEST_LIST_AVRO_SCHEMA: &str = r#"{
  "type": "record",
  "name": "manifest_file",
  "fields": [
    {"name": "manifest_path", "type": "string", "field-id": 500},
    {"name": "manifest_length", "type": "long", "field-id": 501},
    {"name": "partition_spec_id", "type": "int", "field-id": 502},
    {"name": "content", "type": "int", "field-id": 517},
    {"name": "sequence_number", "type": "long", "field-id": 515},
    {"name": "min_sequence_number", "type": "long", "field-id": 516},
    {"name": "added_snapshot_id", "type": "long", "field-id": 503},
    {"name": "added_files_count", "type": "int", "field-id": 504},
    {"name": "existing_files_count", "type": "int", "field-id": 505},
    {"name": "deleted_files_count", "type": "int", "field-id": 506},
    {"name": "added_rows_count", "type": "long", "field-id": 512},
    {"name": "existing_rows_count", "type": "long", "field-id": 513},
    {"name": "deleted_rows_count", "type": "long", "field-id": 514}
  ]
}"#;

#[derive(Debug, Clone)]
pub struct IcebergExportResult {
    pub metadata_path: String,
    pub manifest_list_path: String,
    pub manifest_path: String,
    pub snapshot_id: i64,
    pub data_files: usize,
    pub total_records: i64,
    pub total_bytes: i64,
}

pub fn field_type_to_iceberg_json(ft: &FieldType) -> JsonValue {
    match ft {
        FieldType::Int64 => json!("long"),
        FieldType::Float64 => json!("double"),
        FieldType::Utf8 => json!("string"),
        FieldType::Boolean => json!("boolean"),
        FieldType::TimestampUtc => json!("timestamptz"),
        FieldType::Date32 => json!("date"),
        FieldType::Binary => json!("binary"),
        FieldType::Decimal128 { precision, scale } => {
            json!(format!("decimal({},{})", precision, scale))
        }
        FieldType::List(inner) => json!({
            "type": "list",
            "element-id": 1000,
            "element-required": false,
            "element": field_type_to_iceberg_json(inner)
        }),
        FieldType::Struct(children) => {
            let fields: Vec<JsonValue> = children
                .iter()
                .map(|c| {
                    json!({
                        "id": c.sid,
                        "name": c.name,
                        "required": !c.nullable,
                        "type": field_type_to_iceberg_json(&c.field_type)
                    })
                })
                .collect();
            json!({
                "type": "struct",
                "fields": fields
            })
        }
    }
}

fn build_iceberg_schema_json(schema_def: &SchemaDefinition, fallback: &std::collections::HashMap<String, i32>) -> (JsonValue, i32) {
    if !schema_def.fields.is_empty() {
        let mut last_id = 0i32;
        let fields: Vec<JsonValue> = schema_def
            .fields
            .iter()
            .map(|f| {
                last_id = last_id.max(f.sid);
                json!({
                    "id": f.sid,
                    "name": f.name,
                    "required": !f.nullable,
                    "type": field_type_to_iceberg_json(&f.field_type)
                })
            })
            .collect();
        (
            json!({
                "type": "struct",
                "schema-id": 0,
                "fields": fields
            }),
            last_id,
        )
    } else {
        let mut pairs: Vec<(&String, &i32)> = fallback.iter().collect();
        pairs.sort_by_key(|(_, sid)| **sid);
        let mut last_id = 0i32;
        let fields: Vec<JsonValue> = pairs
            .into_iter()
            .map(|(name, sid)| {
                last_id = last_id.max(*sid);
                json!({
                    "id": *sid,
                    "name": name,
                    "required": false,
                    "type": "string"
                })
            })
            .collect();
        (
            json!({
                "type": "struct",
                "schema-id": 0,
                "fields": fields
            }),
            last_id,
        )
    }
}


/// Derives the canonical Iceberg table location URI from environment variables,
/// appending `/tables/<LATTICE_TABLE>` when multi-table isolation is enabled.
pub fn table_location_from_env() -> String {
    let backend = std::env::var("LATTICE_STORAGE_BACKEND")
        .unwrap_or_else(|_| "local".to_string())
        .to_lowercase();
    let base = if backend == "s3" {
        let bucket =
            std::env::var("LATTICE_S3_BUCKET").unwrap_or_else(|_| "lattice-lake".to_string());
        format!("s3://{}", bucket.trim_matches('/'))
    } else {
        let dir = std::env::var("LATTICE_STORAGE_DIR")
            .unwrap_or_else(|_| "lakehouse_storage".to_string());
        let abs = std::fs::canonicalize(&dir)
            .unwrap_or_else(|_| std::path::PathBuf::from(&dir));
        format!("file://{}", abs.to_string_lossy())
    };

    if let Some(table) = crate::object_storage::current_table_name() {
        format!("{}/tables/{}", base.trim_end_matches('/'), table)
    } else {
        base
    }
}

fn join_location(base: &str, rel: &str) -> String {
    format!("{}/{}", base.trim_end_matches('/'), rel.trim_start_matches('/'))
}

/// Exports the active compacted Parquet segments of a `CatalogSnapshot` as a spec-compliant
/// Apache Iceberg v2 snapshot (`metadata/v<epoch>.metadata.json`, Avro manifest list, Avro
/// manifest file, and `metadata/version-hint.text`).
pub async fn export_iceberg_v2_snapshot(
    store: &Arc<dyn ObjectStore>,
    snapshot: &CatalogSnapshot,
    table_location: &str,
) -> Result<IcebergExportResult> {
    let parquet_segments = snapshot.segments_by_kind(SegmentKind::Parquet);
    let snapshot_id = (snapshot.epoch.max(1)) as i64;
    let seq_num = snapshot_id;
    let now_ms = Utc::now().timestamp_millis();

    let (iceberg_schema, last_col_id) =
        build_iceberg_schema_json(&snapshot.schema_def, &snapshot.schema);
    let iceberg_schema_str = serde_json::to_string(&iceberg_schema)?;

    // 1. Collect exact file sizes from ObjectStore and build Avro Manifest File
    let manifest_schema =
        AvroSchema::parse_str(MANIFEST_ENTRY_AVRO_SCHEMA).context("parse manifest Avro schema")?;
    let mut manifest_writer = AvroWriter::new(&manifest_schema, Vec::new());
    manifest_writer.add_user_metadata("schema".to_string(), iceberg_schema_str.as_bytes())?;
    manifest_writer.add_user_metadata("partition-spec".to_string(), b"[]")?;
    manifest_writer.add_user_metadata("partition-spec-id".to_string(), b"0")?;
    manifest_writer.add_user_metadata("format-version".to_string(), b"2")?;
    manifest_writer.add_user_metadata("content".to_string(), b"data")?;

    let mut total_records: i64 = 0;
    let mut total_bytes: i64 = 0;

    for seg in &parquet_segments {
        let obj_path = ObjectPath::from(seg.segment_id.as_str());
        let meta = store
            .head(&obj_path)
            .await
            .with_context(|| format!("head Parquet segment {}", seg.segment_id))?;
        let file_size = meta.size as i64;
        let rec_count = seg.row_count as i64;
        total_records += rec_count;
        total_bytes += file_size;

        let full_file_uri = join_location(table_location, &seg.segment_id);

        let data_file_val = Value::Record(vec![
            ("content".to_string(), Value::Int(0)),
            ("file_path".to_string(), Value::String(full_file_uri)),
            ("file_format".to_string(), Value::String("PARQUET".to_string())),
            ("partition".to_string(), Value::Record(vec![])),
            ("record_count".to_string(), Value::Long(rec_count)),
            ("file_size_in_bytes".to_string(), Value::Long(file_size)),
        ]);

        let mut entry = Record::new(&manifest_schema).context("manifest_entry record")?;
        entry.put("status", Value::Int(1)); // 1 = ADDED
        entry.put("snapshot_id", Value::Union(1, Box::new(Value::Long(snapshot_id))));
        entry.put("sequence_number", Value::Union(1, Box::new(Value::Long(seq_num))));
        entry.put("file_sequence_number", Value::Union(1, Box::new(Value::Long(seq_num))));
        entry.put("data_file", data_file_val);
        manifest_writer.append(entry)?;
    }

    let manifest_bytes = manifest_writer.into_inner()?;
    let manifest_len = manifest_bytes.len() as i64;
    let manifest_rel = format!("metadata/{}-m0.avro", Uuid::new_v4());
    let manifest_uri = join_location(table_location, &manifest_rel);

    store
        .put(
            &ObjectPath::from(manifest_rel.as_str()),
            PutPayload::from(Bytes::from(manifest_bytes)),
        )
        .await?;

    // 2. Build Avro Manifest List
    let list_schema =
        AvroSchema::parse_str(MANIFEST_LIST_AVRO_SCHEMA).context("parse manifest list schema")?;
    let mut list_writer = AvroWriter::new(&list_schema, Vec::new());
    list_writer.add_user_metadata("snapshot-id".to_string(), snapshot_id.to_string().as_bytes())?;
    list_writer.add_user_metadata("sequence-number".to_string(), seq_num.to_string().as_bytes())?;
    list_writer.add_user_metadata("format-version".to_string(), b"2")?;

    let mut list_entry = Record::new(&list_schema).context("manifest_file record")?;
    list_entry.put("manifest_path", Value::String(manifest_uri));
    list_entry.put("manifest_length", Value::Long(manifest_len));
    list_entry.put("partition_spec_id", Value::Int(0));
    list_entry.put("content", Value::Int(0)); // 0 = DATA
    list_entry.put("sequence_number", Value::Long(seq_num));
    list_entry.put("min_sequence_number", Value::Long(seq_num));
    list_entry.put("added_snapshot_id", Value::Long(snapshot_id));
    list_entry.put("added_files_count", Value::Int(parquet_segments.len() as i32));
    list_entry.put("existing_files_count", Value::Int(0));
    list_entry.put("deleted_files_count", Value::Int(0));
    list_entry.put("added_rows_count", Value::Long(total_records));
    list_entry.put("existing_rows_count", Value::Long(0));
    list_entry.put("deleted_rows_count", Value::Long(0));
    list_writer.append(list_entry)?;

    let list_bytes = list_writer.into_inner()?;
    let manifest_list_rel = format!("metadata/snap-{}-1-{}.avro", snapshot_id, Uuid::new_v4());
    let manifest_list_uri = join_location(table_location, &manifest_list_rel);

    store
        .put(
            &ObjectPath::from(manifest_list_rel.as_str()),
            PutPayload::from(Bytes::from(list_bytes)),
        )
        .await?;

    // 3. Preserve existing table-uuid & snapshot history if version-hint.text exists
    let mut table_uuid = Uuid::new_v4().to_string();
    let mut snapshots: Vec<JsonValue> = Vec::new();
    let mut snapshot_log: Vec<JsonValue> = Vec::new();

    if let Ok(hint_res) = store.get(&ObjectPath::from("metadata/version-hint.text")).await {
        if let Ok(hint_bytes) = hint_res.bytes().await {
            let prev_ver = String::from_utf8_lossy(&hint_bytes).trim().to_string();
            let prev_meta_path = ObjectPath::from(format!("metadata/v{}.metadata.json", prev_ver));
            if let Ok(prev_res) = store.get(&prev_meta_path).await {
                if let Ok(prev_bytes) = prev_res.bytes().await {
                    if let Ok(prev_json) = serde_json::from_slice::<JsonValue>(&prev_bytes) {
                        if let Some(u) = prev_json.get("table-uuid").and_then(|v| v.as_str()) {
                            table_uuid = u.to_string();
                        }
                        if let Some(arr) = prev_json.get("snapshots").and_then(|v| v.as_array()) {
                            snapshots = arr.clone();
                        }
                        if let Some(arr) = prev_json.get("snapshot-log").and_then(|v| v.as_array()) {
                            snapshot_log = arr.clone();
                        }
                    }
                }
            }
        }
    }

    let parent_snapshot_id = snapshots
        .last()
        .and_then(|s| s.get("snapshot-id"))
        .and_then(|v| v.as_i64());

    let mut snap_obj = json!({
        "sequence-number": seq_num,
        "snapshot-id": snapshot_id,
        "timestamp-ms": now_ms,
        "summary": {
            "operation": "overwrite",
            "added-data-files": parquet_segments.len().to_string(),
            "added-records": total_records.to_string(),
            "total-data-files": parquet_segments.len().to_string(),
            "total-records": total_records.to_string(),
            "total-files-size": total_bytes.to_string()
        },
        "manifest-list": manifest_list_uri,
        "schema-id": 0
    });
    if let Some(parent_id) = parent_snapshot_id {
        if parent_id != snapshot_id {
            snap_obj["parent-snapshot-id"] = json!(parent_id);
        }
    }

    // Replace if re-exporting same snapshot_id, else append
    snapshots.retain(|s| s.get("snapshot-id").and_then(|v| v.as_i64()) != Some(snapshot_id));
    snapshots.push(snap_obj);
    snapshot_log.push(json!({
        "timestamp-ms": now_ms,
        "snapshot-id": snapshot_id
    }));

    let name_mapping_entries: Vec<JsonValue> = iceberg_schema["fields"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter_map(|f| {
            let id = f.get("id")?.as_i64()?;
            let name = f.get("name")?.as_str()?;
            Some(json!({ "field-id": id, "names": [name] }))
        })
        .collect();
    let name_mapping_json = serde_json::to_string(&name_mapping_entries)?;

    let metadata_json = json!({
        "format-version": 2,
        "table-uuid": table_uuid,
        "location": table_location.trim_end_matches('/'),
        "last-sequence-number": seq_num,
        "last-updated-ms": now_ms,
        "last-column-id": last_col_id,
        "current-schema-id": 0,
        "schemas": [iceberg_schema],
        "default-spec-id": 0,
        "partition-specs": [{
            "spec-id": 0,
            "fields": []
        }],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{
            "order-id": 0,
            "fields": []
        }],
        "properties": {
            "write.format.default": "parquet",
            "write.parquet.compression-codec": "snappy",
            "lattice.catalog.epoch": snapshot.epoch.to_string(),
            "schema.name-mapping.default": name_mapping_json
        },
        "current-snapshot-id": snapshot_id,
        "snapshots": snapshots,
        "snapshot-log": snapshot_log,
        "metadata-log": []
    });

    let metadata_rel = format!("metadata/v{}.metadata.json", snapshot.epoch);
    let metadata_bytes = serde_json::to_vec_pretty(&metadata_json)?;
    store
        .put(
            &ObjectPath::from(metadata_rel.as_str()),
            PutPayload::from(Bytes::from(metadata_bytes)),
        )
        .await?;

    store
        .put(
            &ObjectPath::from("metadata/version-hint.text"),
            PutPayload::from(Bytes::from(snapshot.epoch.to_string())),
        )
        .await?;

    Ok(IcebergExportResult {
        metadata_path: metadata_rel,
        manifest_list_path: manifest_list_rel,
        manifest_path: manifest_rel,
        snapshot_id,
        data_files: parquet_segments.len(),
        total_records,
        total_bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{Catalog, KeySpec, SegmentEntry};
    use crate::schema::SchemaField;
    use apache_avro::Reader as AvroReader;
    use object_store::memory::InMemory;

    #[test]
    fn maps_all_lattice_field_types_to_iceberg_v2_types() {
        assert_eq!(field_type_to_iceberg_json(&FieldType::Int64), json!("long"));
        assert_eq!(field_type_to_iceberg_json(&FieldType::Float64), json!("double"));
        assert_eq!(field_type_to_iceberg_json(&FieldType::Utf8), json!("string"));
        assert_eq!(field_type_to_iceberg_json(&FieldType::Boolean), json!("boolean"));
        assert_eq!(field_type_to_iceberg_json(&FieldType::TimestampUtc), json!("timestamptz"));
        assert_eq!(field_type_to_iceberg_json(&FieldType::Date32), json!("date"));
        assert_eq!(field_type_to_iceberg_json(&FieldType::Binary), json!("binary"));
        assert_eq!(
            field_type_to_iceberg_json(&FieldType::Decimal128 { precision: 12, scale: 2 }),
            json!("decimal(12,2)")
        );
    }

    #[tokio::test]
    async fn iceberg_v2_export_writes_valid_metadata_and_avro_manifests() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = Catalog::open(Arc::clone(&store), KeySpec::Single("id".to_string()))
            .await
            .unwrap();

        let pq_rel = "data/dt=2026-12-17/compacted_1.parquet";
        let dummy_pq = vec![0u8; 4096];
        store
            .put(&ObjectPath::from(pq_rel), PutPayload::from(Bytes::from(dummy_pq)))
            .await
            .unwrap();

        let snap = catalog
            .commit(0, |s| {
                s.evolve_schema(SchemaDefinition {
                    version: 0,
                    fields: vec![
                        SchemaField::new("id", FieldType::Int64, false, 1),
                        SchemaField::new("name", FieldType::Utf8, true, 2),
                    ],
                })?;
                s.register_segment(SegmentEntry {
                    segment_id: pq_rel.to_string(),
                    kind: SegmentKind::Parquet,
                    row_count: 30_000,
                    min_epoch_rules: 1,
                    kafka_partition: None,
                    kafka_offset_end: None,
                    created_at_ms: 1797479385000,
                    partition: Some("dt=2026-12-17".to_string()),
                });
                Ok(())
            })
            .await
            .unwrap();

        let res = export_iceberg_v2_snapshot(&store, &snap, "s3://lattice-lake")
            .await
            .unwrap();

        assert_eq!(res.snapshot_id, 1);
        assert_eq!(res.data_files, 1);
        assert_eq!(res.total_records, 30_000);
        assert_eq!(res.total_bytes, 4096);

        // Verify version-hint.text
        let hint = store
            .get(&ObjectPath::from("metadata/version-hint.text"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&hint), "1");

        // Verify metadata.json
        let meta_bytes = store
            .get(&ObjectPath::from(res.metadata_path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let meta: JsonValue = serde_json::from_slice(&meta_bytes).unwrap();
        assert_eq!(meta["format-version"], 2);
        assert_eq!(meta["current-snapshot-id"], 1);
        assert_eq!(meta["schemas"][0]["fields"][0]["id"], 1);
        assert_eq!(meta["schemas"][0]["fields"][0]["type"], "long");

        // Verify Avro Manifest List decodes cleanly
        let list_bytes = store
            .get(&ObjectPath::from(res.manifest_list_path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let list_reader = AvroReader::new(&list_bytes[..]).unwrap();
        let list_rows: Vec<_> = list_reader.map(|r| r.unwrap()).collect();
        assert_eq!(list_rows.len(), 1);

        // Verify Avro Manifest File decodes cleanly
        let mf_bytes = store
            .get(&ObjectPath::from(res.manifest_path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let mf_reader = AvroReader::new(&mf_bytes[..]).unwrap();
        let mf_rows: Vec<_> = mf_reader.map(|r| r.unwrap()).collect();
        assert_eq!(mf_rows.len(), 1);
    }
}
