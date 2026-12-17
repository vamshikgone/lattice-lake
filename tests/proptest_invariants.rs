use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use lattice_lake::sandbox::CoercionRule;
use lattice_lake::schema::{CompatibilityMode, FieldType, SchemaDefinition, SchemaField};
use lattice_lake::storage::{
    columns_to_record_batch, parse_decimal_i128, PhysicalValue, ShreddedColumn,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use proptest::prelude::*;

fn arb_scalar_field_type() -> impl Strategy<Value = FieldType> {
    prop_oneof![
        Just(FieldType::Int64),
        Just(FieldType::Float64),
        Just(FieldType::Utf8),
        Just(FieldType::Boolean),
        Just(FieldType::TimestampUtc),
        Just(FieldType::Date32),
        Just(FieldType::Binary),
        (1u8..=18u8, 0i8..=4i8)
            .prop_filter("precision must exceed scale", |(p, s)| (*p as i8) > *s)
            .prop_map(|(precision, scale)| FieldType::Decimal128 { precision, scale }),
    ]
}

fn arb_schema_def() -> impl Strategy<Value = SchemaDefinition> {
    prop::collection::vec((arb_scalar_field_type(), any::<bool>()), 1..=8).prop_map(|items| {
        let fields = items
            .into_iter()
            .enumerate()
            .map(|(i, (ft, nullable))| SchemaField::new(format!("col_{}", i), ft, nullable, (i + 1) as i32))
            .collect();
        SchemaDefinition { version: 1, fields }
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn schema_compatibility_is_reflexive_for_all_modes(schema in arb_schema_def()) {
        for mode in [
            CompatibilityMode::Backward,
            CompatibilityMode::Forward,
            CompatibilityMode::Full,
            CompatibilityMode::None,
        ] {
            prop_assert!(schema.check_compatibility(&schema, mode).is_ok());
        }
    }

    #[test]
    fn adding_nullable_column_always_passes_and_non_nullable_fails_backward(
        base in arb_schema_def(),
        new_ty in arb_scalar_field_type(),
    ) {
        let next_sid = base.next_sid();

        let mut with_nullable = base.clone();
        with_nullable.fields.push(SchemaField::new("extra_col", new_ty.clone(), true, next_sid));
        prop_assert!(base.check_compatibility(&with_nullable, CompatibilityMode::Backward).is_ok());
        prop_assert!(base.check_compatibility(&with_nullable, CompatibilityMode::Full).is_ok());

        let mut with_required = base.clone();
        with_required.fields.push(SchemaField::new("extra_col", new_ty, false, next_sid));
        prop_assert!(base.check_compatibility(&with_required, CompatibilityMode::Backward).is_err());
    }

    #[test]
    fn decimal_precision_widening_is_backward_compatible_and_shrinking_is_not(
        p1 in 4u8..=18u8,
        p2 in 4u8..=18u8,
        scale in 0i8..=3i8,
    ) {
        let old = SchemaDefinition {
            version: 1,
            fields: vec![SchemaField::new(
                "amt",
                FieldType::Decimal128 { precision: p1, scale },
                true,
                1,
            )],
        };
        let next = SchemaDefinition {
            version: 2,
            fields: vec![SchemaField::new(
                "amt",
                FieldType::Decimal128 { precision: p2, scale },
                true,
                1,
            )],
        };

        let res = old.check_compatibility(&next, CompatibilityMode::Backward);
        if p2 >= p1 {
            prop_assert!(res.is_ok());
        } else {
            prop_assert!(res.is_err());
        }
    }

    #[test]
    fn arrow_schema_roundtrip_preserves_definition(schema in arb_schema_def()) {
        let arrow_schema = schema.to_arrow_schema();
        let roundtripped = SchemaDefinition::from_arrow_schema(&arrow_schema, schema.version).unwrap();
        prop_assert_eq!(roundtripped, schema);
    }

    #[test]
    fn parse_decimal_i128_matches_exact_scaled_integer(
        neg in any::<bool>(),
        whole in 0u64..1_000_000u64,
        frac in 0u32..100u32,
    ) {
        let sign = if neg && (whole > 0 || frac > 0) { "-" } else { "" };
        let raw = format!("{}{}.{:02}", sign, whole, frac);
        let parsed = parse_decimal_i128(&raw, 2).unwrap();
        let expected_mag = (whole as i128) * 100 + (frac as i128);
        let expected = if sign == "-" { -expected_mag } else { expected_mag };
        prop_assert_eq!(parsed, expected);
    }

    #[test]
    fn parquet_roundtrip_preserves_row_count_and_types(
        ids in prop::collection::vec(prop::option::of(any::<i64>()), 1..=64),
        flags in prop::collection::vec(prop::option::of(any::<bool>()), 1..=64),
        cents in prop::collection::vec(prop::option::of(-100_000i128..=100_000i128), 1..=64),
    ) {
        let row_count = ids.len().min(flags.len()).min(cents.len());
        let schema_def = SchemaDefinition {
            version: 1,
            fields: vec![
                SchemaField::new("id", FieldType::Int64, true, 1),
                SchemaField::new("flag", FieldType::Boolean, true, 2),
                SchemaField::new("amount", FieldType::Decimal128 { precision: 12, scale: 2 }, true, 3),
            ],
        };

        let mut cols: HashMap<String, ShreddedColumn> = HashMap::new();
        cols.insert(
            "id".to_string(),
            ShreddedColumn {
                sid: 1,
                values: ids[..row_count]
                    .iter()
                    .map(|v| v.map(PhysicalValue::Int64).unwrap_or(PhysicalValue::Null))
                    .collect(),
                definition_levels: vec![1; row_count],
                repetition_levels: vec![0; row_count],
            },
        );
        cols.insert(
            "flag".to_string(),
            ShreddedColumn {
                sid: 2,
                values: flags[..row_count]
                    .iter()
                    .map(|v| v.map(PhysicalValue::Boolean).unwrap_or(PhysicalValue::Null))
                    .collect(),
                definition_levels: vec![1; row_count],
                repetition_levels: vec![0; row_count],
            },
        );
        cols.insert(
            "amount".to_string(),
            ShreddedColumn {
                sid: 3,
                values: cents[..row_count]
                    .iter()
                    .map(|v| {
                        v.map(|c| PhysicalValue::Decimal128 {
                            value: c,
                            precision: 12,
                            scale: 2,
                        })
                        .unwrap_or(PhysicalValue::Null)
                    })
                    .collect(),
                definition_levels: vec![1; row_count],
                repetition_levels: vec![0; row_count],
            },
        );

        let arrow_schema = Arc::new(schema_def.to_arrow_schema());
        let batch = columns_to_record_batch(&cols, &arrow_schema).unwrap();
        prop_assert_eq!(batch.num_rows(), row_count);

        let mut buf = Vec::new();
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();
        let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(buf))
            .unwrap()
            .build()
            .unwrap();
        let mut total_rows = 0usize;
        for b in reader {
            let b = b.unwrap();
            prop_assert_eq!(b.schema(), arrow_schema.clone());
            total_rows += b.num_rows();
        }
        prop_assert_eq!(total_rows, row_count);
    }

    #[test]
    fn coercion_builtins_are_strictly_idempotent(
        raw in prop_oneof![
            "[0-9]{1,8}[A-Za-z_ -]{0,8}",
            "(\\$|USD |EUR )[0-9]{1,8}( USD| EUR)?",
            "[12][0-9]{3}-[01][0-9]-[0-3][0-9](T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z)?",
            ".{0,24}",
        ]
    ) {
        for rule in CoercionRule::builtins() {
            if let Some(once) = rule.apply(&raw) {
                let twice = rule.apply(&once);
                prop_assert_eq!(
                    twice.as_deref(),
                    Some(once.as_str()),
                    "Rule {:?} was not idempotent on input {:?}",
                    rule,
                    raw
                );
            }
        }
    }

    #[test]
    fn extract_leading_int_never_hijacks_iso_dates(
        year in 1970u32..=2099u32,
        month in 1u32..=12u32,
        day in 1u32..=28u32,
        suffix in prop_oneof![Just(""), Just("T12:34:56Z"), Just(" 00:00:00")],
    ) {
        let date = format!("{:04}-{:02}-{:02}", year, month, day);
        let full = format!("{}{}", date, suffix);
        prop_assert_eq!(CoercionRule::ExtractLeadingInt.apply(&full), None);
        prop_assert_eq!(CoercionRule::ExtractIsoDate.apply(&full), Some(date));
    }

    #[test]
    fn strip_currency_extracts_exact_non_negative_integer(
        val in 0u64..1_000_000_000u64,
        fmt_idx in 0usize..4usize,
    ) {
        let raw = match fmt_idx {
            0 => format!("${}", val),
            1 => format!("USD {}", val),
            2 => format!("{} EUR", val),
            _ => format!("  ${} USD  ", val),
        };
        prop_assert_eq!(
            CoercionRule::StripCurrencyToInt.apply(&raw),
            Some(val.to_string())
        );
    }
}
