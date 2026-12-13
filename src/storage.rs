use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PhysicalValue {
    Int64(i64),
    Float64(f64),
    String(String),
    Boolean(bool),
    Null,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShreddedColumn {
    pub sid: i32,
    pub values: Vec<PhysicalValue>,
    pub definition_levels: Vec<u8>,
    pub repetition_levels: Vec<u8>,
}

fn value_arrow_type(val: &PhysicalValue) -> Option<DataType> {
    match val {
        PhysicalValue::Int64(_) => Some(DataType::Int64),
        PhysicalValue::Float64(_) => Some(DataType::Float64),
        PhysicalValue::String(_) => Some(DataType::Utf8),
        PhysicalValue::Boolean(_) => Some(DataType::Boolean),
        PhysicalValue::Null => None,
    }
}

/// Promotes two Arrow types to a safe common type when schema drift occurs across segments.
fn merge_types(a: &DataType, b: &DataType) -> DataType {
    if a == b {
        return a.clone();
    }
    match (a, b) {
        (DataType::Int64, DataType::Float64) | (DataType::Float64, DataType::Int64) => {
            DataType::Float64
        }
        _ => DataType::Utf8,
    }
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
        let array: ArrayRef = match field.data_type() {
            DataType::Int64 => {
                let mut b = Int64Builder::with_capacity(row_count);
                for i in 0..row_count {
                    match col_opt.and_then(|c| c.values.get(i)) {
                        Some(PhysicalValue::Int64(n)) => b.append_value(*n),
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Float64 => {
                let mut b = Float64Builder::with_capacity(row_count);
                for i in 0..row_count {
                    match col_opt.and_then(|c| c.values.get(i)) {
                        Some(PhysicalValue::Float64(f)) => b.append_value(*f),
                        Some(PhysicalValue::Int64(n)) => b.append_value(*n as f64),
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Boolean => {
                let mut b = BooleanBuilder::with_capacity(row_count);
                for i in 0..row_count {
                    match col_opt.and_then(|c| c.values.get(i)) {
                        Some(PhysicalValue::Boolean(v)) => b.append_value(*v),
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            _ => {
                let mut b = StringBuilder::new();
                for i in 0..row_count {
                    match col_opt.and_then(|c| c.values.get(i)) {
                        Some(PhysicalValue::String(s)) => b.append_value(s),
                        Some(PhysicalValue::Int64(n)) => b.append_value(n.to_string()),
                        Some(PhysicalValue::Float64(f)) => b.append_value(f.to_string()),
                        Some(PhysicalValue::Boolean(v)) => b.append_value(v.to_string()),
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
        };
        arrow_columns.push(array);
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
