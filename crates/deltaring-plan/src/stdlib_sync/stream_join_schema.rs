//! Schema parsing, configured left/right fallback builders, prefix collision checks,
//! and config validation helpers for [`StreamJoinCartridge`].
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_core::CoreError;

use crate::error::PlanError;
use crate::stdlib_sync::stream_join::StreamJoinConfig;

const MAX_BLOOM_BITS_PER_VNODE: usize = 16_777_216;

fn parse_time_unit(s: &str) -> Option<TimeUnit> {
    match s.trim() {
        "Second" => Some(TimeUnit::Second),
        "Millisecond" => Some(TimeUnit::Millisecond),
        "Microsecond" => Some(TimeUnit::Microsecond),
        "Nanosecond" => Some(TimeUnit::Nanosecond),
        _ => None,
    }
}

fn parse_timestamp_type(other: &str) -> Option<DataType> {
    if let Some(inner) = other.strip_prefix("Timestamptz(").and_then(|s| s.strip_suffix(')')) {
        return parse_time_unit(inner).map(|u| DataType::Timestamp(u, Some(Arc::from("UTC"))));
    }
    let inner = other.strip_prefix("Timestamp(")?.strip_suffix(')')?;
    let Some((unit_s, tz_s)) = inner.split_once(',') else {
        return parse_time_unit(inner).map(|u| DataType::Timestamp(u, None));
    };
    let unit = parse_time_unit(unit_s)?;
    let tz_raw = tz_s.trim();
    if tz_raw == "None" {
        return Some(DataType::Timestamp(unit, None));
    }
    let unwrapped = match tz_raw.strip_prefix("Some(") {
        Some(rest) => rest.strip_suffix(')')?.trim(),
        None => tz_raw,
    };
    let tz = match unwrapped.strip_prefix('"') {
        Some(rest) => rest.strip_suffix('"')?,
        None => unwrapped,
    };
    (!tz.trim().is_empty()).then(|| DataType::Timestamp(unit, Some(Arc::from(tz))))
}

/// Parses a canonical Arrow type name supported by `StreamJoinConfig::{left,right}_*_types`.
pub(crate) fn parse_canonical_arrow_type(name: &str) -> Result<DataType, String> {
    match name.trim() {
        "Boolean" => Ok(DataType::Boolean), "Int8" => Ok(DataType::Int8), "Int16" => Ok(DataType::Int16),
        "Int32" => Ok(DataType::Int32), "Int64" => Ok(DataType::Int64), "UInt8" => Ok(DataType::UInt8),
        "UInt16" => Ok(DataType::UInt16), "UInt32" => Ok(DataType::UInt32), "UInt64" => Ok(DataType::UInt64),
        "Float32" => Ok(DataType::Float32), "Float64" => Ok(DataType::Float64),
        "Utf8View" => Ok(DataType::Utf8View), "BinaryView" => Ok(DataType::BinaryView), "Date32" => Ok(DataType::Date32),
        "Time64(Microsecond)" => Ok(DataType::Time64(TimeUnit::Microsecond)),
        "Timestamptz" => Ok(DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))),
        other => {
            if let Some(ts) = parse_timestamp_type(other) { return Ok(ts); }
            if let Some((p_s, s_s)) = other.strip_prefix("Decimal128(").and_then(|s| s.strip_suffix(')')).and_then(|i| i.split_once(',')) {
                if let (Ok(p), Ok(s)) = (p_s.trim().parse::<u8>(), s_s.trim().parse::<i8>()) {
                    if (1..=38).contains(&p) && (-38..=(p as i8)).contains(&s) { return Ok(DataType::Decimal128(p, s)); }
                }
            }
            Err(format!("unsupported stream_join canonical type entry '{other}'"))
        }
    }
}

/// Validates and builds the optional pre-right fallback schema from `right_value_columns` and `right_value_types`.
pub(crate) fn build_configured_right_schema(cols: &[String], types: &[String]) -> Result<Option<SchemaRef>, String> {
    if types.is_empty() { return Ok(None); }
    if types.len() != cols.len() {
        return Err(format!("stream_join right_value_types length ({}) must match right_value_columns length ({})", types.len(), cols.len()));
    }
    let fields = cols.iter().zip(types.iter())
        .map(|(col, ty)| Ok(Arc::new(Field::new(col, parse_canonical_arrow_type(ty)?, true))))
        .collect::<Result<Vec<_>, String>>()?;
    Ok(Some(Arc::new(Schema::new(fields))))
}

/// Validates and builds the optional pre-left fallback schema from `left_column_names` and `left_column_types`.
pub(crate) fn build_configured_left_schema(cols: &[String], types: &[String]) -> Result<Option<SchemaRef>, String> {
    if cols.is_empty() && types.is_empty() { return Ok(None); }
    if cols.len() != types.len() {
        return Err(format!(
            "stream_join left_column_types length ({}) must match left_column_names length ({})",
            types.len(),
            cols.len()
        ));
    }
    let mut seen = BTreeSet::new();
    let mut fields = Vec::with_capacity(cols.len());
    for (col, ty) in cols.iter().zip(types.iter()) {
        if col.trim().is_empty() || !seen.insert(col.as_str()) {
            return Err(format!("invalid or duplicate stream_join left_column_names column '{col}'"));
        }
        fields.push(Arc::new(Field::new(col, parse_canonical_arrow_type(ty)?, true)));
    }
    Ok(Some(Arc::new(Schema::new(fields))))
}

/// Validates `StreamJoinConfig` invariants and pre-builds optional configured left/right schemas.
pub(crate) fn validate_stream_join_config(
    config: &StreamJoinConfig,
) -> Result<(Option<SchemaRef>, Option<SchemaRef>), PlanError> {
    validate_unique_non_empty(&config.key_columns, "key_columns")?;
    validate_unique_non_empty(&config.left_pk_columns, "left_pk_columns")?;
    validate_unique_non_empty(&config.right_pk_columns, "right_pk_columns")?;
    validate_unique_non_empty(&config.right_value_columns, "right_value_columns")?;
    let configured_left = build_configured_left_schema(&config.left_column_names, &config.left_column_types)
        .map_err(PlanError::ExprEval)?;
    let configured_right = build_configured_right_schema(&config.right_value_columns, &config.right_value_types)
        .map_err(PlanError::ExprEval)?;
    if config.output_prefix.trim().is_empty() || config.side_column.as_deref().is_some_and(|s| s.trim().is_empty()) {
        return Err(PlanError::ExprEval("stream_join output_prefix and side_column must be non-empty".into()));
    }
    if config.right_table_id.is_none() && config.side_column.is_none() {
        return Err(PlanError::ExprEval("stream_join requires right_table_id or side_column".into()));
    }
    if config.bloom_bits_per_vnode == 0 || config.bloom_bits_per_vnode > MAX_BLOOM_BITS_PER_VNODE {
        return Err(PlanError::ExprEval(format!("stream_join bloom_bits_per_vnode must be in 1..={MAX_BLOOM_BITS_PER_VNODE}")));
    }
    if config.max_emit_rows_per_batch == 0 || config.max_emit_bytes_per_batch == 0 || config.state_ttl.is_some_and(|t| t < 0) {
        return Err(PlanError::ExprEval("stream_join budgets must be >= 1 and state_ttl >= 0".into()));
    }
    Ok((configured_left, configured_right))
}

/// Extracts a projected `Schema` containing only `indices` from `src_schema`.
pub(crate) fn extract_projected_schema(src_schema: &Schema, indices: &[usize]) -> SchemaRef {
    Arc::new(Schema::new(indices.iter().map(|&i| Arc::new(src_schema.field(i).clone())).collect::<Vec<_>>()))
}

/// Promotes every field of `schema` to `nullable = true` for canonical DLQ-safe output.
pub(crate) fn promote_nullable_schema(schema: &Schema) -> SchemaRef {
    let fields: Vec<Arc<Field>> = schema.fields().iter()
        .map(|f| Arc::new(Field::new(f.name(), f.data_type().clone(), true).with_metadata(f.metadata().clone())))
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// Builds a nullable `Schema` where each right value column is prefixed with `output_prefix`.
pub(crate) fn build_prefixed_nullable_schema(right_val_schema: &Schema, output_prefix: &str) -> SchemaRef {
    let fields: Vec<Arc<Field>> = right_val_schema.fields().iter()
        .map(|f| Arc::new(Field::new(format!("{output_prefix}{}", f.name()), f.data_type().clone(), true).with_metadata(f.metadata().clone())))
        .collect();
    Arc::new(Schema::new(fields))
}

/// Rejects any column name collision between `left_schema` and prefixed `right_val_schema`.
pub(crate) fn check_prefix_collisions(
    left_schema: &Schema,
    right_val_schema: &Schema,
    output_prefix: &str,
) -> Result<(), CoreError> {
    for f in right_val_schema.fields() {
        let prefixed = format!("{output_prefix}{}", f.name());
        if left_schema.index_of(&prefixed).is_ok() {
            return Err(CoreError::SchemaConflict {
                reason: format!(
                    "stream_join output column '{prefixed}' collides with existing left column"
                ),
            });
        }
    }
    Ok(())
}

/// Validates that a `StreamJoinConfig` column list is non-empty and free of blanks/duplicates.
pub(crate) fn validate_unique_non_empty(cols: &[String], label: &str) -> Result<(), PlanError> {
    if cols.is_empty() {
        return Err(PlanError::ExprEval(format!("stream_join requires at least one column in {label}")));
    }
    let mut seen = BTreeSet::new();
    for col in cols {
        if col.trim().is_empty() || !seen.insert(col.as_str()) {
            return Err(PlanError::ExprEval(format!("invalid or duplicate stream_join {label} column '{col}'")));
        }
    }
    Ok(())
}

/// Derives the nullable left target schema; when a separate-table Right batch arrives before any
/// Left batch, prefers `configured_left` so downstream projections see complete left columns.
pub(crate) fn derive_left_target_schema(
    handles_left: Option<&SchemaRef>,
    configured_left: Option<&SchemaRef>,
    src_schema: &SchemaRef,
    key_indices: &[usize],
    unified: bool,
    frame_is_right: bool,
) -> SchemaRef {
    match handles_left.or(configured_left) {
        Some(ls) => promote_nullable_schema(ls),
        None if !unified && frame_is_right => {
            promote_nullable_schema(&extract_projected_schema(src_schema, key_indices))
        }
        None => promote_nullable_schema(src_schema),
    }
}

/// Cached validated schema pair avoiding repeated `check_prefix_collisions` & schema rebuilds.
pub(crate) struct CachedJoinSchemas {
    pub(crate) left_target: SchemaRef,
    pub(crate) right_val: SchemaRef,
    pub(crate) nullable_rvs: SchemaRef,
    pub(crate) prefixed_schema: SchemaRef,
    pub(crate) combined_schema: SchemaRef,
}

pub(crate) fn resolve_validated_join_schemas<'a>(
    cache: &'a mut Option<CachedJoinSchemas>,
    left_target: &SchemaRef,
    right_val: &SchemaRef,
    output_prefix: &str,
) -> Result<&'a CachedJoinSchemas, CoreError> {
    let hit = cache.as_ref().is_some_and(|c| {
        (Arc::ptr_eq(&c.left_target, left_target) || c.left_target.fields() == left_target.fields())
            && (Arc::ptr_eq(&c.right_val, right_val) || c.right_val.fields() == right_val.fields())
    });
    if !hit {
        check_prefix_collisions(left_target, right_val, output_prefix)?;
        let nullable_rvs = promote_nullable_schema(right_val);
        let prefixed_schema = build_prefixed_nullable_schema(right_val, output_prefix);
        let mut fields: Vec<Arc<Field>> = left_target.fields().iter().cloned().collect();
        fields.extend(prefixed_schema.fields().iter().cloned());
        let combined_schema = Arc::new(Schema::new_with_metadata(fields, left_target.metadata().clone()));
        *cache = Some(CachedJoinSchemas {
            left_target: Arc::clone(left_target),
            right_val: Arc::clone(right_val),
            nullable_rvs,
            prefixed_schema,
            combined_schema,
        });
    }
    Ok(cache.as_ref().expect("cached join schemas"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_arrow_type_parser_supports_extended_types_and_rejects_bare_decimal() {
        assert_eq!(parse_canonical_arrow_type("Int8").unwrap(), DataType::Int8);
        assert_eq!(parse_canonical_arrow_type("Int16").unwrap(), DataType::Int16);
        assert_eq!(parse_canonical_arrow_type("UInt8").unwrap(), DataType::UInt8);
        assert_eq!(parse_canonical_arrow_type("UInt16").unwrap(), DataType::UInt16);
        assert_eq!(parse_canonical_arrow_type("UInt32").unwrap(), DataType::UInt32);
        assert_eq!(parse_canonical_arrow_type("UInt64").unwrap(), DataType::UInt64);
        assert_eq!(parse_canonical_arrow_type("Date32").unwrap(), DataType::Date32);
        assert_eq!(parse_canonical_arrow_type("Time64(Microsecond)").unwrap(), DataType::Time64(TimeUnit::Microsecond));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Second)").unwrap(), DataType::Timestamp(TimeUnit::Second, None));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Millisecond)").unwrap(), DataType::Timestamp(TimeUnit::Millisecond, None));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Microsecond)").unwrap(), DataType::Timestamp(TimeUnit::Microsecond, None));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Nanosecond)").unwrap(), DataType::Timestamp(TimeUnit::Nanosecond, None));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Millisecond, None)").unwrap(), DataType::Timestamp(TimeUnit::Millisecond, None));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Microsecond, None)").unwrap(), DataType::Timestamp(TimeUnit::Microsecond, None));
        assert_eq!(parse_canonical_arrow_type("Timestamptz").unwrap(), DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))));
        assert_eq!(parse_canonical_arrow_type("Timestamptz(Millisecond)").unwrap(), DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))));
        assert_eq!(parse_canonical_arrow_type("Timestamptz(Microsecond)").unwrap(), DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Millisecond, UTC)").unwrap(), DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Microsecond, UTC)").unwrap(), DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Microsecond, Some(\"UTC\"))").unwrap(), DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Nanosecond, America/New_York)").unwrap(), DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("America/New_York"))));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Second, Some(\"+08:00\"))").unwrap(), DataType::Timestamp(TimeUnit::Second, Some(Arc::from("+08:00"))));
        assert_eq!(parse_canonical_arrow_type("Decimal128(10, 2)").unwrap(), DataType::Decimal128(10, 2));
        assert_eq!(parse_canonical_arrow_type("Decimal128(38,0)").unwrap(), DataType::Decimal128(38, 0));
        assert_eq!(parse_canonical_arrow_type("Decimal128(5, -1)").unwrap(), DataType::Decimal128(5, -1));
        assert_eq!(parse_canonical_arrow_type("Decimal128(38, -38)").unwrap(), DataType::Decimal128(38, -38));

        assert!(parse_canonical_arrow_type("Timestamp(Bogus)").is_err());
        assert!(parse_canonical_arrow_type("Timestamp(Microsecond, )").is_err());
        assert!(parse_canonical_arrow_type("Timestamp(Microsecond, Some(\"\"))").is_err());
        assert!(parse_canonical_arrow_type("Timestamp(Microsecond, Some(\"UTC\")").is_err());
        assert!(parse_canonical_arrow_type("Decimal128").is_err());
        assert!(parse_canonical_arrow_type("Decimal128(0, 0)").is_err());
        assert!(parse_canonical_arrow_type("Decimal128(39, 2)").is_err());
        assert!(parse_canonical_arrow_type("Decimal128(5, -39)").is_err());
        assert!(parse_canonical_arrow_type("Decimal128(5, 6)").is_err());
    }
}
