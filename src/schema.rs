use arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompatibilityMode {
    Backward,
    Forward,
    Full,
    None,
}

impl Default for CompatibilityMode {
    fn default() -> Self {
        CompatibilityMode::Backward
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FieldType {
    Int64,
    Float64,
    Utf8,
    Boolean,
    Decimal128 { precision: u8, scale: i8 },
    TimestampUtc,
    Date32,
    Binary,
    List(Box<FieldType>),
    Struct(Vec<SchemaField>),
}

impl FieldType {
    pub fn to_arrow(&self) -> DataType {
        match self {
            FieldType::Int64 => DataType::Int64,
            FieldType::Float64 => DataType::Float64,
            FieldType::Utf8 => DataType::Utf8,
            FieldType::Boolean => DataType::Boolean,
            FieldType::Decimal128 { precision, scale } => DataType::Decimal128(*precision, *scale),
            FieldType::TimestampUtc => {
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            }
            FieldType::Date32 => DataType::Date32,
            FieldType::Binary => DataType::Binary,
            FieldType::List(elem) => {
                DataType::List(Arc::new(Field::new("item", elem.to_arrow(), true)))
            }
            FieldType::Struct(fields) => {
                let arrow_fields: Vec<Field> = fields.iter().map(|f| f.to_arrow()).collect();
                DataType::Struct(Fields::from(arrow_fields))
            }
        }
    }

    pub fn from_arrow(dt: &DataType) -> Result<Self, String> {
        match dt {
            DataType::Int64 => Ok(FieldType::Int64),
            DataType::Float64 => Ok(FieldType::Float64),
            DataType::Utf8 | DataType::LargeUtf8 => Ok(FieldType::Utf8),
            DataType::Boolean => Ok(FieldType::Boolean),
            DataType::Decimal128(precision, scale) => Ok(FieldType::Decimal128 {
                precision: *precision,
                scale: *scale,
            }),
            DataType::Timestamp(_, _) => Ok(FieldType::TimestampUtc),
            DataType::Date32 => Ok(FieldType::Date32),
            DataType::Binary | DataType::LargeBinary => Ok(FieldType::Binary),
            DataType::List(field) => Ok(FieldType::List(Box::new(Self::from_arrow(
                field.data_type(),
            )?))),
            DataType::Struct(fields) => {
                let mut out = Vec::with_capacity(fields.len());
                for (idx, f) in fields.iter().enumerate() {
                    out.push(SchemaField {
                        name: f.name().clone(),
                        field_type: Self::from_arrow(f.data_type())?,
                        nullable: f.is_nullable(),
                        sid: (idx + 1) as i32,
                    });
                }
                Ok(FieldType::Struct(out))
            }
            other => Err(format!("Unsupported Arrow DataType: {:?}", other)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaField {
    pub name: String,
    pub field_type: FieldType,
    pub nullable: bool,
    pub sid: i32,
}

impl SchemaField {
    pub fn new(name: impl Into<String>, field_type: FieldType, nullable: bool, sid: i32) -> Self {
        Self {
            name: name.into(),
            field_type,
            nullable,
            sid,
        }
    }

    pub fn to_arrow(&self) -> Field {
        Field::new(&self.name, self.field_type.to_arrow(), self.nullable)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SchemaViolation {
    ColumnRemoved {
        path: String,
    },
    NonNullableColumnAdded {
        path: String,
    },
    NonNullableColumnRemoved {
        path: String,
    },
    NullabilityNarrowed {
        path: String,
    },
    NullabilityWidened {
        path: String,
    },
    TypeIncompatible {
        path: String,
        old_type: FieldType,
        new_type: FieldType,
    },
}

impl fmt::Display for SchemaViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SchemaViolation::ColumnRemoved { path } => {
                write!(f, "Column '{}' was removed", path)
            }
            SchemaViolation::NonNullableColumnAdded { path } => {
                write!(f, "Non-nullable column '{}' was added", path)
            }
            SchemaViolation::NonNullableColumnRemoved { path } => {
                write!(f, "Non-nullable column '{}' was removed", path)
            }
            SchemaViolation::NullabilityNarrowed { path } => {
                write!(f, "Column '{}' narrowed from nullable to non-nullable", path)
            }
            SchemaViolation::NullabilityWidened { path } => {
                write!(f, "Column '{}' widened from non-nullable to nullable", path)
            }
            SchemaViolation::TypeIncompatible {
                path,
                old_type,
                new_type,
            } => write!(
                f,
                "Incompatible type change on '{}': {:?} -> {:?}",
                path, old_type, new_type
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaDefinition {
    pub version: u64,
    pub fields: Vec<SchemaField>,
}

impl Default for SchemaDefinition {
    fn default() -> Self {
        Self::empty()
    }
}

impl SchemaDefinition {
    pub fn empty() -> Self {
        Self {
            version: 0,
            fields: Vec::new(),
        }
    }

    pub fn field(&self, name: &str) -> Option<&SchemaField> {
        self.fields.iter().find(|f| f.name == name)
    }

    pub fn next_sid(&self) -> i32 {
        self.fields.iter().map(|f| f.sid).max().unwrap_or(0) + 1
    }

    pub fn to_arrow_schema(&self) -> Schema {
        let arrow_fields: Vec<Field> = self.fields.iter().map(|f| f.to_arrow()).collect();
        Schema::new(arrow_fields)
    }

    pub fn from_arrow_schema(schema: &Schema, version: u64) -> Result<Self, String> {
        let mut fields = Vec::with_capacity(schema.fields().len());
        for (idx, f) in schema.fields().iter().enumerate() {
            fields.push(SchemaField {
                name: f.name().clone(),
                field_type: FieldType::from_arrow(f.data_type())?,
                nullable: f.is_nullable(),
                sid: (idx + 1) as i32,
            });
        }
        Ok(Self { version, fields })
    }

    /// Checks whether evolving from `self` (old) to `next` (new) satisfies `mode`.
    pub fn check_compatibility(
        &self,
        next: &SchemaDefinition,
        mode: CompatibilityMode,
    ) -> Result<(), Vec<SchemaViolation>> {
        if mode == CompatibilityMode::None || self.fields.is_empty() {
            return Ok(());
        }

        let mut violations = Vec::new();
        match mode {
            CompatibilityMode::None => {}
            CompatibilityMode::Backward => {
                check_fields_backward("", &self.fields, &next.fields, &mut violations);
            }
            CompatibilityMode::Forward => {
                check_fields_forward("", &self.fields, &next.fields, &mut violations);
            }
            CompatibilityMode::Full => {
                check_fields_backward("", &self.fields, &next.fields, &mut violations);
                check_fields_forward("", &self.fields, &next.fields, &mut violations);
            }
        }

        if violations.is_empty() {
            Ok(())
        } else {
            Err(violations)
        }
    }
}

fn join_path(prefix: &str, name: &str) -> String {
    if prefix.is_empty() {
        name.to_string()
    } else {
        format!("{}.{}", prefix, name)
    }
}

fn check_fields_backward(
    prefix: &str,
    old_fields: &[SchemaField],
    new_fields: &[SchemaField],
    violations: &mut Vec<SchemaViolation>,
) {
    let old_map: HashMap<&str, &SchemaField> =
        old_fields.iter().map(|f| (f.name.as_str(), f)).collect();
    let new_map: HashMap<&str, &SchemaField> =
        new_fields.iter().map(|f| (f.name.as_str(), f)).collect();

    // Every old column must remain present and compatible
    for old in old_fields {
        let path = join_path(prefix, &old.name);
        match new_map.get(old.name.as_str()) {
            None => violations.push(SchemaViolation::ColumnRemoved { path }),
            Some(new) => {
                if old.nullable && !new.nullable {
                    violations.push(SchemaViolation::NullabilityNarrowed { path: path.clone() });
                }
                check_type_backward(&path, &old.field_type, &new.field_type, violations);
            }
        }
    }

    // Newly added columns must be nullable so old data can be read with NULL defaults
    for new in new_fields {
        if !old_map.contains_key(new.name.as_str()) && !new.nullable {
            violations.push(SchemaViolation::NonNullableColumnAdded {
                path: join_path(prefix, &new.name),
            });
        }
    }
}

fn check_fields_forward(
    prefix: &str,
    old_fields: &[SchemaField],
    new_fields: &[SchemaField],
    violations: &mut Vec<SchemaViolation>,
) {
    let new_map: HashMap<&str, &SchemaField> =
        new_fields.iter().map(|f| (f.name.as_str(), f)).collect();

    // Old reader reading new data: non-nullable old columns cannot be removed or widened to nullable
    for old in old_fields {
        let path = join_path(prefix, &old.name);
        match new_map.get(old.name.as_str()) {
            None => {
                if !old.nullable {
                    violations.push(SchemaViolation::NonNullableColumnRemoved { path });
                }
            }
            Some(new) => {
                if !old.nullable && new.nullable {
                    violations.push(SchemaViolation::NullabilityWidened { path: path.clone() });
                }
                check_type_forward(&path, &old.field_type, &new.field_type, violations);
            }
        }
    }
}

fn check_type_backward(
    path: &str,
    old_ty: &FieldType,
    new_ty: &FieldType,
    violations: &mut Vec<SchemaViolation>,
) {
    if old_ty == new_ty {
        return;
    }
    match (old_ty, new_ty) {
        (
            FieldType::Decimal128 {
                precision: p1,
                scale: s1,
            },
            FieldType::Decimal128 {
                precision: p2,
                scale: s2,
            },
        ) if s1 == s2 && p2 >= p1 => {}
        (FieldType::List(e1), FieldType::List(e2)) => {
            check_type_backward(&format!("{}[]", path), e1, e2, violations);
        }
        (FieldType::Struct(f1), FieldType::Struct(f2)) => {
            check_fields_backward(path, f1, f2, violations);
        }
        _ => violations.push(SchemaViolation::TypeIncompatible {
            path: path.to_string(),
            old_type: old_ty.clone(),
            new_type: new_ty.clone(),
        }),
    }
}

fn check_type_forward(
    path: &str,
    old_ty: &FieldType,
    new_ty: &FieldType,
    violations: &mut Vec<SchemaViolation>,
) {
    if old_ty == new_ty {
        return;
    }
    match (old_ty, new_ty) {
        (
            FieldType::Decimal128 {
                precision: p1,
                scale: s1,
            },
            FieldType::Decimal128 {
                precision: p2,
                scale: s2,
            },
        ) if s1 == s2 && p1 >= p2 => {}
        (FieldType::List(e1), FieldType::List(e2)) => {
            check_type_forward(&format!("{}[]", path), e1, e2, violations);
        }
        (FieldType::Struct(f1), FieldType::Struct(f2)) => {
            check_fields_forward(path, f1, f2, violations);
        }
        _ => violations.push(SchemaViolation::TypeIncompatible {
            path: path.to_string(),
            old_type: old_ty.clone(),
            new_type: new_ty.clone(),
        }),
    }
}

fn is_iso_date(s: &str) -> bool {
    if s.len() != 10 {
        return false;
    }
    let b = s.as_bytes();
    b[4] == b'-'
        && b[7] == b'-'
        && s[0..4].chars().all(|c| c.is_ascii_digit())
        && s[5..7].chars().all(|c| c.is_ascii_digit())
        && s[8..10].chars().all(|c| c.is_ascii_digit())
        && chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok()
}

/// Infers a typed `FieldType` from a JSON value (supporting Date32, TimestampUtc, List, and Struct).
pub fn infer_field_type(value: &Value) -> Option<FieldType> {
    match value {
        Value::Null => None,
        Value::Bool(_) => Some(FieldType::Boolean),
        Value::Number(n) => {
            if n.is_i64() {
                Some(FieldType::Int64)
            } else {
                Some(FieldType::Float64)
            }
        }
        Value::String(s) => {
            let trimmed = s.trim();
            if is_iso_date(trimmed) {
                Some(FieldType::Date32)
            } else if trimmed.len() >= 20 && chrono::DateTime::parse_from_rfc3339(trimmed).is_ok() {
                Some(FieldType::TimestampUtc)
            } else {
                Some(FieldType::Utf8)
            }
        }
        Value::Array(items) => {
            let elem_ty = items
                .iter()
                .find_map(infer_field_type)
                .unwrap_or(FieldType::Utf8);
            Some(FieldType::List(Box::new(elem_ty)))
        }
        Value::Object(map) => {
            let mut fields = Vec::with_capacity(map.len());
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            for (idx, k) in keys.into_iter().enumerate() {
                let ft = infer_field_type(&map[k]).unwrap_or(FieldType::Utf8);
                fields.push(SchemaField::new(k.clone(), ft, true, (idx + 1) as i32));
            }
            Some(FieldType::Struct(fields))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn base_schema() -> SchemaDefinition {
        SchemaDefinition {
            version: 1,
            fields: vec![
                SchemaField::new("id", FieldType::Int64, false, 1),
                SchemaField::new("name", FieldType::Utf8, true, 2),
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
        }
    }

    #[test]
    fn adding_nullable_column_is_backward_compatible() {
        let old = base_schema();
        let mut next = old.clone();
        next.version = 2;
        next.fields
            .push(SchemaField::new("created_at", FieldType::TimestampUtc, true, 4));

        assert!(old
            .check_compatibility(&next, CompatibilityMode::Backward)
            .is_ok());
        assert!(old
            .check_compatibility(&next, CompatibilityMode::Full)
            .is_ok());
    }

    #[test]
    fn adding_non_nullable_column_fails_backward() {
        let old = base_schema();
        let mut next = old.clone();
        next.fields
            .push(SchemaField::new("tenant_id", FieldType::Utf8, false, 4));

        let errs = old
            .check_compatibility(&next, CompatibilityMode::Backward)
            .unwrap_err();
        assert!(errs.contains(&SchemaViolation::NonNullableColumnAdded {
            path: "tenant_id".to_string()
        }));
    }

    #[test]
    fn changing_int64_to_utf8_and_removing_column_fail_backward() {
        let old = base_schema();
        let next = SchemaDefinition {
            version: 2,
            fields: vec![
                SchemaField::new("id", FieldType::Utf8, false, 1),
                // "name" removed
                SchemaField::new(
                    "amount",
                    FieldType::Decimal128 {
                        precision: 18,
                        scale: 2,
                    },
                    true,
                    3,
                ),
            ],
        };

        let errs = old
            .check_compatibility(&next, CompatibilityMode::Backward)
            .unwrap_err();
        assert!(errs.contains(&SchemaViolation::TypeIncompatible {
            path: "id".to_string(),
            old_type: FieldType::Int64,
            new_type: FieldType::Utf8,
        }));
        assert!(errs.contains(&SchemaViolation::ColumnRemoved {
            path: "name".to_string(),
        }));
        // Decimal precision widening (12,2) -> (18,2) should NOT produce a violation
        assert_eq!(errs.len(), 2);
    }

    #[test]
    fn forward_and_full_compatibility_matrix() {
        let old = base_schema();
        // Removing nullable column "name": allowed in Forward, rejected in Backward & Full
        let mut removed_nullable = old.clone();
        removed_nullable.fields.retain(|f| f.name != "name");

        assert!(old
            .check_compatibility(&removed_nullable, CompatibilityMode::Forward)
            .is_ok());
        assert!(old
            .check_compatibility(&removed_nullable, CompatibilityMode::Backward)
            .is_err());
        assert!(old
            .check_compatibility(&removed_nullable, CompatibilityMode::Full)
            .is_err());

        // Removing non-nullable column "id": rejected in Forward as well
        let mut removed_required = old.clone();
        removed_required.fields.retain(|f| f.name != "id");
        assert!(old
            .check_compatibility(&removed_required, CompatibilityMode::Forward)
            .is_err());
    }

    #[test]
    fn nested_struct_and_list_roundtrip_arrow_and_check_compatibility() {
        let old = SchemaDefinition {
            version: 1,
            fields: vec![
                SchemaField::new("id", FieldType::Int64, false, 1),
                SchemaField::new("tags", FieldType::List(Box::new(FieldType::Utf8)), true, 2),
                SchemaField::new(
                    "meta",
                    FieldType::Struct(vec![SchemaField::new("region", FieldType::Utf8, true, 1)]),
                    true,
                    3,
                ),
            ],
        };

        // Round-trip through Arrow Schema
        let arrow_schema = old.to_arrow_schema();
        let roundtripped = SchemaDefinition::from_arrow_schema(&arrow_schema, 1).unwrap();
        assert_eq!(roundtripped, old);

        // Adding nullable nested field in Struct passes Backward
        let mut good_next = old.clone();
        if let FieldType::Struct(ref mut nested) = good_next.fields[2].field_type {
            nested.push(SchemaField::new("tier", FieldType::Int64, true, 2));
        }
        assert!(old
            .check_compatibility(&good_next, CompatibilityMode::Backward)
            .is_ok());

        // Breaking nested List element type Utf8 -> Int64 fails Backward
        let mut bad_next = old.clone();
        bad_next.fields[1].field_type = FieldType::List(Box::new(FieldType::Int64));
        let errs = old
            .check_compatibility(&bad_next, CompatibilityMode::Backward)
            .unwrap_err();
        assert!(errs.contains(&SchemaViolation::TypeIncompatible {
            path: "tags[]".to_string(),
            old_type: FieldType::Utf8,
            new_type: FieldType::Int64,
        }));
    }

    #[test]
    fn infers_date_timestamp_list_and_struct_from_json() {
        assert_eq!(infer_field_type(&json!("2026-12-15")), Some(FieldType::Date32));
        assert_eq!(
            infer_field_type(&json!("2026-12-15T10:30:00Z")),
            Some(FieldType::TimestampUtc)
        );
        assert_eq!(
            infer_field_type(&json!([1, 2, 3])),
            Some(FieldType::List(Box::new(FieldType::Int64)))
        );
        assert!(matches!(
            infer_field_type(&json!({"city": "Austin", "zip": 78701})),
            Some(FieldType::Struct(_))
        ));
    }
}
