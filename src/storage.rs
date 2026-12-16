use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float64Builder,
    Int64Builder, ListArray, StringBuilder, StructArray, TimestampMicrosecondBuilder,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::schema::FieldType;

const UNIX_EPOCH_DAYS_OFFSET: i32 = 719_163;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PhysicalValue {
    Int64(i64),
    Float64(f64),
    String(String),
    Boolean(bool),
    Decimal128 {
        value: i128,
        precision: u8,
        scale: i8,
    },
    TimestampMicros(i64),
    Date32(i32),
    Binary(Vec<u8>),
    List(Vec<PhysicalValue>),
    Struct(BTreeMap<String, PhysicalValue>),
    Null,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShreddedColumn {
    pub sid: i32,
    pub values: Vec<PhysicalValue>,
    pub definition_levels: Vec<u8>,
    pub repetition_levels: Vec<u8>,
}

/// Parses a decimal string or JSON number into a scaled `i128` for `Decimal128(precision, scale)`.
pub fn parse_decimal_i128(raw: &str, scale: i8) -> Result<i128, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("empty decimal string".to_string());
    }
    let (neg, unsigned) = if let Some(rest) = trimmed.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix('+') {
        (false, rest)
    } else {
        (false, trimmed)
    };

    let mut parts = unsigned.split('.');
    let int_part = parts.next().unwrap_or("");
    let frac_part = parts.next().unwrap_or("");
    if parts.next().is_some() {
        return Err(format!("invalid decimal '{}'", raw));
    }
    if int_part.is_empty() && frac_part.is_empty() {
        return Err(format!("invalid decimal '{}'", raw));
    }
    if !int_part.chars().all(|c| c.is_ascii_digit())
        || !frac_part.chars().all(|c| c.is_ascii_digit())
    {
        return Err(format!("non-digit in decimal '{}'", raw));
    }

    let scale_usize = scale.max(0) as usize;
    if frac_part.len() > scale_usize {
        return Err(format!(
            "decimal '{}' exceeds scale {}",
            raw, scale_usize
        ));
    }

    let padded_frac = format!("{:0<width$}", frac_part, width = scale_usize);
    let combined = format!("{}{}", if int_part.is_empty() { "0" } else { int_part }, padded_frac);
    let mag: i128 = combined
        .parse()
        .map_err(|e| format!("decimal overflow '{}': {}", raw, e))?;
    Ok(if neg { -mag } else { mag })
}

/// Parses an ISO-8601 `YYYY-MM-DD` date string into Arrow `Date32` (days since 1970-01-01).
pub fn parse_iso_date32(s: &str) -> Result<i32, String> {
    use chrono::Datelike;
    let d = chrono::NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d")
        .map_err(|e| format!("invalid Date32 '{}': {}", s, e))?;
    Ok(d.num_days_from_ce() - UNIX_EPOCH_DAYS_OFFSET)
}

/// Parses an RFC-3339 timestamp string into UTC microseconds since Unix epoch.
pub fn parse_rfc3339_micros(s: &str) -> Result<i64, String> {
    let dt = chrono::DateTime::parse_from_rfc3339(s.trim())
        .map_err(|e| format!("invalid TimestampUtc '{}': {}", s, e))?;
    Ok(dt.timestamp_micros())
}

/// Converts a JSON `Value` into a typed `PhysicalValue`, strictly enforcing `expected` when provided.
pub fn json_to_physical_value(
    value: &Value,
    expected: Option<&FieldType>,
) -> Result<PhysicalValue, String> {
    if value.is_null() {
        return Ok(PhysicalValue::Null);
    }

    if let Some(ft) = expected {
        return match ft {
            FieldType::Int64 => match value {
                Value::Number(n) if n.is_i64() => Ok(PhysicalValue::Int64(n.as_i64().unwrap())),
                _ => Err(format!("Expected Int64, got {}", value)),
            },
            FieldType::Float64 => match value {
                Value::Number(n) if n.is_f64() => Ok(PhysicalValue::Float64(n.as_f64().unwrap())),
                Value::Number(n) if n.is_i64() => {
                    Ok(PhysicalValue::Float64(n.as_i64().unwrap() as f64))
                }
                _ => Err(format!("Expected Float64, got {}", value)),
            },
            FieldType::Utf8 => match value {
                Value::String(s) => Ok(PhysicalValue::String(s.clone())),
                _ => Err(format!("Expected Utf8, got {}", value)),
            },
            FieldType::Boolean => match value {
                Value::Bool(b) => Ok(PhysicalValue::Boolean(*b)),
                _ => Err(format!("Expected Boolean, got {}", value)),
            },
            FieldType::Decimal128 { precision, scale } => match value {
                Value::String(s) => Ok(PhysicalValue::Decimal128 {
                    value: parse_decimal_i128(s, *scale)?,
                    precision: *precision,
                    scale: *scale,
                }),
                Value::Number(n) => Ok(PhysicalValue::Decimal128 {
                    value: parse_decimal_i128(&n.to_string(), *scale)?,
                    precision: *precision,
                    scale: *scale,
                }),
                _ => Err(format!("Expected Decimal128({},{}), got {}", precision, scale, value)),
            },
            FieldType::TimestampUtc => match value {
                Value::String(s) => Ok(PhysicalValue::TimestampMicros(parse_rfc3339_micros(s)?)),
                Value::Number(n) if n.is_i64() => {
                    Ok(PhysicalValue::TimestampMicros(n.as_i64().unwrap()))
                }
                _ => Err(format!("Expected TimestampUtc, got {}", value)),
            },
            FieldType::Date32 => match value {
                Value::String(s) => Ok(PhysicalValue::Date32(parse_iso_date32(s)?)),
                _ => Err(format!("Expected Date32, got {}", value)),
            },
            FieldType::Binary => match value {
                Value::String(s) => Ok(PhysicalValue::Binary(s.as_bytes().to_vec())),
                _ => Err(format!("Expected Binary, got {}", value)),
            },
            FieldType::List(elem_ty) => match value {
                Value::Array(items) => {
                    let mut out = Vec::with_capacity(items.len());
                    for item in items {
                        out.push(json_to_physical_value(item, Some(elem_ty))?);
                    }
                    Ok(PhysicalValue::List(out))
                }
                _ => Err(format!("Expected List, got {}", value)),
            },
            FieldType::Struct(fields) => match value {
                Value::Object(map) => {
                    let mut out = BTreeMap::new();
                    for f in fields {
                        if let Some(v) = map.get(&f.name) {
                            out.insert(
                                f.name.clone(),
                                json_to_physical_value(v, Some(&f.field_type))?,
                            );
                        } else if f.nullable {
                            out.insert(f.name.clone(), PhysicalValue::Null);
                        } else {
                            return Err(format!("Missing non-nullable struct field '{}'", f.name));
                        }
                    }
                    Ok(PhysicalValue::Struct(out))
                }
                _ => Err(format!("Expected Struct, got {}", value)),
            },
        };
    }

    // Untyped fallback inference
    match value {
        Value::Bool(b) => Ok(PhysicalValue::Boolean(*b)),
        Value::Number(n) if n.is_i64() => Ok(PhysicalValue::Int64(n.as_i64().unwrap())),
        Value::Number(n) if n.is_f64() => Ok(PhysicalValue::Float64(n.as_f64().unwrap())),
        Value::String(s) => Ok(PhysicalValue::String(s.clone())),
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(json_to_physical_value(item, None)?);
            }
            Ok(PhysicalValue::List(out))
        }
        Value::Object(map) => {
            let mut out = BTreeMap::new();
            for (k, v) in map {
                out.insert(k.clone(), json_to_physical_value(v, None)?);
            }
            Ok(PhysicalValue::Struct(out))
        }
        _ => Ok(PhysicalValue::Null),
    }
}

pub fn value_arrow_type(val: &PhysicalValue) -> Option<DataType> {
    match val {
        PhysicalValue::Int64(_) => Some(DataType::Int64),
        PhysicalValue::Float64(_) => Some(DataType::Float64),
        PhysicalValue::String(_) => Some(DataType::Utf8),
        PhysicalValue::Boolean(_) => Some(DataType::Boolean),
        PhysicalValue::Decimal128 {
            precision, scale, ..
        } => Some(DataType::Decimal128(*precision, *scale)),
        PhysicalValue::TimestampMicros(_) => {
            Some(DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())))
        }
        PhysicalValue::Date32(_) => Some(DataType::Date32),
        PhysicalValue::Binary(_) => Some(DataType::Binary),
        PhysicalValue::List(items) => {
            let elem_dt = items
                .iter()
                .find_map(value_arrow_type)
                .unwrap_or(DataType::Utf8);
            Some(DataType::List(Arc::new(Field::new("item", elem_dt, true))))
        }
        PhysicalValue::Struct(map) => {
            let fields: Vec<Field> = map
                .iter()
                .map(|(k, v)| {
                    Field::new(k, value_arrow_type(v).unwrap_or(DataType::Utf8), true)
                })
                .collect();
            Some(DataType::Struct(Fields::from(fields)))
        }
        PhysicalValue::Null => None,
    }
}

/// Promotes two Arrow types to a safe common type when merging across segments.
fn merge_types(a: &DataType, b: &DataType) -> DataType {
    if a == b {
        return a.clone();
    }
    match (a, b) {
        (DataType::Int64, DataType::Float64) | (DataType::Float64, DataType::Int64) => {
            DataType::Float64
        }
        (DataType::Decimal128(p1, s1), DataType::Decimal128(p2, s2)) if s1 == s2 => {
            DataType::Decimal128((*p1).max(*p2), *s1)
        }
        _ => DataType::Utf8,
    }
}

/// Infers a `FieldType` from a `ShreddedColumn` for schema catalog proposals.
pub fn infer_column_field_type(col: &ShreddedColumn) -> Option<FieldType> {
    let mut merged: Option<DataType> = None;
    for val in &col.values {
        if let Some(dt) = value_arrow_type(val) {
            merged = Some(match merged.take() {
                Some(existing) => merge_types(&existing, &dt),
                None => dt,
            });
        }
    }
    merged.and_then(|dt| FieldType::from_arrow(&dt).ok())
}

/// Dynamically infers a unified Arrow Schema from one or more .lls segment column maps.
pub fn infer_unified_schema(segments: &[HashMap<String, ShreddedColumn>]) -> Arc<Schema> {
    let mut col_types: BTreeMap<String, Option<DataType>> = BTreeMap::new();

    for segment in segments {
        for (col_name, col_data) in segment {
            let entry = col_types.entry(col_name.clone()).or_insert(None);
            for val in &col_data.values {
                if let Some(dt) = value_arrow_type(val) {
                    *entry = Some(match entry.take() {
                        Some(existing) => merge_types(&existing, &dt),
                        None => dt,
                    });
                }
            }
        }
    }

    let fields: Vec<Field> = col_types
        .into_iter()
        .map(|(name, dt)| Field::new(name, dt.unwrap_or(DataType::Utf8), true))
        .collect();

    Arc::new(Schema::new(fields))
}

fn build_array_from_values(
    dt: &DataType,
    values: &[Option<&PhysicalValue>],
) -> Result<ArrayRef, ArrowError> {
    let n = values.len();
    match dt {
        DataType::Int64 => {
            let mut b = Int64Builder::with_capacity(n);
            for v in values {
                match v {
                    Some(PhysicalValue::Int64(x)) => b.append_value(*x),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float64 => {
            let mut b = Float64Builder::with_capacity(n);
            for v in values {
                match v {
                    Some(PhysicalValue::Float64(x)) => b.append_value(*x),
                    Some(PhysicalValue::Int64(x)) => b.append_value(*x as f64),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Boolean => {
            let mut b = BooleanBuilder::with_capacity(n);
            for v in values {
                match v {
                    Some(PhysicalValue::Boolean(x)) => b.append_value(*x),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Decimal128(precision, scale) => {
            let mut b = Decimal128Builder::with_capacity(n)
                .with_data_type(DataType::Decimal128(*precision, *scale));
            for v in values {
                match v {
                    Some(PhysicalValue::Decimal128 {
                        value,
                        scale: v_scale,
                        ..
                    }) if v_scale == scale => b.append_value(*value),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            let mut b = TimestampMicrosecondBuilder::with_capacity(n)
                .with_data_type(DataType::Timestamp(TimeUnit::Microsecond, tz.clone()));
            for v in values {
                match v {
                    Some(PhysicalValue::TimestampMicros(us)) => b.append_value(*us),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Date32 => {
            let mut b = Date32Builder::with_capacity(n);
            for v in values {
                match v {
                    Some(PhysicalValue::Date32(days)) => b.append_value(*days),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Binary => {
            let mut b = BinaryBuilder::new();
            for v in values {
                match v {
                    Some(PhysicalValue::Binary(bytes)) => b.append_value(bytes),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::List(elem_field) => {
            let mut offsets: Vec<i32> = Vec::with_capacity(n + 1);
            offsets.push(0);
            let mut flat_elems: Vec<Option<&PhysicalValue>> = Vec::new();
            let mut validity: Vec<bool> = Vec::with_capacity(n);

            for v in values {
                match v {
                    Some(PhysicalValue::List(items)) => {
                        validity.push(true);
                        for item in items {
                            if matches!(item, PhysicalValue::Null) {
                                flat_elems.push(None);
                            } else {
                                flat_elems.push(Some(item));
                            }
                        }
                        offsets.push(flat_elems.len() as i32);
                    }
                    _ => {
                        validity.push(false);
                        offsets.push(flat_elems.len() as i32);
                    }
                }
            }

            let child_array = build_array_from_values(elem_field.data_type(), &flat_elems)?;
            let list_arr = ListArray::try_new(
                elem_field.clone(),
                OffsetBuffer::new(offsets.into()),
                child_array,
                if validity.iter().all(|&b| b) { None } else { Some(NullBuffer::from(validity)) },
            )?;
            Ok(Arc::new(list_arr))
        }
        DataType::Struct(fields) => {
            let mut validity: Vec<bool> = Vec::with_capacity(n);
            for v in values {
                match v {
                    Some(PhysicalValue::Struct(_)) => validity.push(true),
                    _ => validity.push(false),
                }
            }

            let mut child_arrays: Vec<ArrayRef> = Vec::with_capacity(fields.len());
            for f in fields.iter() {
                let mut child_vals: Vec<Option<&PhysicalValue>> = Vec::with_capacity(n);
                for v in values {
                    match v {
                        Some(PhysicalValue::Struct(map)) => match map.get(f.name()) {
                            Some(PhysicalValue::Null) | None => child_vals.push(None),
                            Some(cv) => child_vals.push(Some(cv)),
                        },
                        _ => child_vals.push(None),
                    }
                }
                child_arrays.push(build_array_from_values(f.data_type(), &child_vals)?);
            }

            let struct_arr = StructArray::try_new(fields.clone(), child_arrays, if validity.iter().all(|&b| b) { None } else { Some(NullBuffer::from(validity)) })?;
            Ok(Arc::new(struct_arr))
        }
        _ => {
            let mut b = StringBuilder::new();
            for v in values {
                match v {
                    Some(PhysicalValue::String(s)) => b.append_value(s),
                    Some(PhysicalValue::Int64(x)) => b.append_value(x.to_string()),
                    Some(PhysicalValue::Float64(x)) => b.append_value(x.to_string()),
                    Some(PhysicalValue::Boolean(x)) => b.append_value(x.to_string()),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
    }
}

/// Converts a single .lls column map into an Arrow RecordBatch conforming to `schema`,
/// null-padding any missing columns (e.g. column-only backfill segments).
pub fn columns_to_record_batch(
    columns: &HashMap<String, ShreddedColumn>,
    schema: &Arc<Schema>,
) -> Result<RecordBatch, ArrowError> {
    let row_count = columns.values().map(|c| c.values.len()).max().unwrap_or(0);
    let mut arrow_columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());

    for field in schema.fields() {
        let col_opt = columns.get(field.name());
        let mut refs: Vec<Option<&PhysicalValue>> = Vec::with_capacity(row_count);
        for i in 0..row_count {
            match col_opt.and_then(|c| c.values.get(i)) {
                Some(PhysicalValue::Null) | None => refs.push(None),
                Some(v) => refs.push(Some(v)),
            }
        }
        arrow_columns.push(build_array_from_values(field.data_type(), &refs)?);
    }

    RecordBatch::try_new(schema.clone(), arrow_columns)
}

/// Writes an Arrow RecordBatch to a Snappy-compressed Apache Parquet file.
pub fn write_parquet(
    path: &Path,
    batch: &RecordBatch,
) -> Result<(), Box<dyn std::error::Error>> {
    let file = File::create(path)?;
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props))?;
    writer.write(batch)?;
    writer.close()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{SchemaDefinition, SchemaField};
    use bytes::Bytes;
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use serde_json::json;

    #[tokio::test]
    async fn decimal_timestamp_date_and_nested_types_roundtrip_parquet_and_datafusion() {
        let schema_def = SchemaDefinition {
            version: 1,
            fields: vec![
                SchemaField::new("id", FieldType::Int64, false, 1),
                SchemaField::new(
                    "amount",
                    FieldType::Decimal128 {
                        precision: 12,
                        scale: 2,
                    },
                    true,
                    2,
                ),
                SchemaField::new("event_ts", FieldType::TimestampUtc, true, 3),
                SchemaField::new("event_date", FieldType::Date32, true, 4),
                SchemaField::new(
                    "scores",
                    FieldType::List(Box::new(FieldType::Int64)),
                    true,
                    5,
                ),
                SchemaField::new(
                    "meta",
                    FieldType::Struct(vec![
                        SchemaField::new("city", FieldType::Utf8, true, 1),
                        SchemaField::new("zip", FieldType::Int64, true, 2),
                    ]),
                    true,
                    6,
                ),
            ],
        };

        let rows = vec![
            json!({
                "id": 1,
                "amount": "123.45",
                "event_ts": "2026-12-15T10:30:00Z",
                "event_date": "2026-12-15",
                "scores": [10, 20, 30],
                "meta": {"city": "Austin", "zip": 78701}
            }),
            json!({
                "id": 2,
                "amount": "76.55",
                "event_ts": "2026-12-15T11:00:00Z",
                "event_date": "2026-12-15",
                "scores": [5, 15],
                "meta": {"city": "Seattle", "zip": 98101}
            }),
        ];

        let mut cols: HashMap<String, ShreddedColumn> = HashMap::new();
        for f in &schema_def.fields {
            let mut vals = Vec::new();
            for r in &rows {
                let pv = json_to_physical_value(&r[&f.name], Some(&f.field_type)).unwrap();
                vals.push(pv);
            }
            cols.insert(
                f.name.clone(),
                ShreddedColumn {
                    sid: f.sid,
                    values: vals,
                    definition_levels: vec![1; rows.len()],
                    repetition_levels: vec![0; rows.len()],
                },
            );
        }

        // Convert to Arrow RecordBatch and write Snappy Parquet in memory
        let arrow_schema = Arc::new(schema_def.to_arrow_schema());
        let batch = columns_to_record_batch(&cols, &arrow_schema).unwrap();

        let mut parquet_buf = Vec::new();
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();
        let mut writer = ArrowWriter::try_new(&mut parquet_buf, batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        // Read back from Parquet and verify exact Arrow DataTypes
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet_buf))
            .unwrap()
            .build()
            .unwrap();
        let read_batches: Vec<RecordBatch> = reader.map(|r| r.unwrap()).collect();
        let read_schema = read_batches[0].schema();
        assert_eq!(
            read_schema.field_with_name("amount").unwrap().data_type(),
            &DataType::Decimal128(12, 2)
        );
        assert_eq!(
            read_schema.field_with_name("event_ts").unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
        assert_eq!(
            read_schema.field_with_name("event_date").unwrap().data_type(),
            &DataType::Date32
        );
        assert!(matches!(
            read_schema.field_with_name("scores").unwrap().data_type(),
            DataType::List(_)
        ));
        assert!(matches!(
            read_schema.field_with_name("meta").unwrap().data_type(),
            DataType::Struct(_)
        ));

        // Query via DataFusion SQL and verify Decimal SUM = 200.00 and row count = 2
        let ctx = SessionContext::new();
        let table = MemTable::try_new(read_schema, vec![read_batches]).unwrap();
        ctx.register_table("typed_lake", Arc::new(table)).unwrap();

        let df = ctx
            .sql("SELECT COUNT(*) AS cnt, CAST(SUM(amount) AS VARCHAR) AS total_amt FROM typed_lake")
            .await
            .unwrap();
        let res = df.collect().await.unwrap();
        let cnt = res[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap()
            .value(0);
        let total_amt = res[0]
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap()
            .value(0);
        assert_eq!(cnt, 2);
        assert_eq!(total_amt, "200.00");
    }

    #[test]
    fn json_to_physical_rejects_incompatible_type() {
        let err = json_to_physical_value(&json!("not_an_int"), Some(&FieldType::Int64)).unwrap_err();
        assert!(err.contains("Expected Int64"));
    }
}
