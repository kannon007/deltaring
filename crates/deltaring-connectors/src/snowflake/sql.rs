//! Snowflake SQL Quoting, Bidirectional Type Mapping, DDL & DML/COPY Builders (`snowflake::sql`).

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::{Array, Float32Array, Float64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::{
    extract_logical_type, with_logical_type, ColumnEvolution, ConnectorError, LogicalType,
};

use crate::formats::columnar::write_arrow_cell_text;

pub use crate::snowflake::decode::{
    decode_sf_rows_to_delta_batch, format_watermark_sql_literal, parse_snowflake_timestamp,
    try_format_watermark_sql_literal,
};

/// Internal staging column storing DBSP Z-set operation (`0=upsert, 1=delete`).
pub const SF_STAGING_OP_COLUMN: &str = "_dr_op";
/// Internal staging column storing monotonic per-epoch row order for `QUALIFY ROW_NUMBER()` dedup.
pub const SF_STAGING_SEQ_COLUMN: &str = "_dr_seq";
/// Hard Snowflake limit on items inside a single `IN (...)` predicate.
pub(crate) const SF_MAX_IN_LIST_ITEMS: usize = 16_384;

/// Safely double-quotes a Snowflake SQL identifier (`"` escaped as `""`).
pub fn quote_snowflake_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// Formats a fully-qualified Snowflake `"DB"."SCHEMA"."TABLE"` reference.
pub fn qualify_table(db: &str, schema: &str, table: &str) -> String {
    format!("{}.{}.{}", quote_snowflake_ident(db), quote_snowflake_ident(schema), quote_snowflake_ident(table))
}

/// Escapes a string value for a Snowflake single-quoted SQL literal (safe against `\` and `'`).
pub fn escape_sql_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"), '\'' => out.push_str("''"), '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"), '\t' => out.push_str("\\t"), '\0' => out.push_str("\\0"),
            c => out.push(c),
        }
    }
    out
}

/// Sanitizes a label into a safe ASCII `[A-Za-z0-9_-]` Snowflake/S3 token.
pub fn sanitize_stage_token(raw: &str) -> String {
    raw.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' }).collect()
}

fn is_plain_sf_ident(seg: &str) -> bool {
    !seg.is_empty()
        && (seg.as_bytes()[0].is_ascii_alphabetic() || seg.as_bytes()[0] == b'_')
        && seg.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$'))
}

fn is_valid_stage_subpath(pfx: &str) -> bool {
    !pfx.is_empty()
        && !pfx.split('/').any(|s| s.is_empty() || s == "." || s == "..")
        && pfx.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/'))
}

/// Strictly validates a Snowflake `@[db.schema.]stage[/prefix]` reference and returns the
/// canonical `@...` SQL token (prevents SQL injection in `COPY INTO` and `LIST @stage`).
pub fn validate_stage_location(external_stage: &str, stage_prefix: &str) -> Result<String, ConnectorError> {
    let raw = external_stage.trim().trim_start_matches('@').trim_end_matches('/');
    if raw.is_empty() || raw.contains('\r') || raw.contains('\n') || raw.contains('\0') {
        return Err(ConnectorError::InvalidInput("Snowflake external_stage must be non-empty".into()));
    }
    let (stage_part, inline_pfx) = match raw.split_once('/') {
        Some((s, p)) => (s, Some(p.trim_matches('/'))),
        None => (raw, None),
    };
    let segs: Vec<&str> = stage_part.split('.').collect();
    if segs.is_empty() || segs.len() > 3 || !segs.iter().all(|s| is_plain_sf_ident(s)) {
        return Err(ConnectorError::InvalidInput("Snowflake external_stage contains invalid identifier characters".into()));
    }
    let mut loc = format!("@{}", segs.join("."));
    if let Some(ip) = inline_pfx.filter(|s| !s.is_empty()) {
        if !is_valid_stage_subpath(ip) { return Err(ConnectorError::InvalidInput("Snowflake external_stage contains invalid prefix".into())); }
        loc.push('/'); loc.push_str(ip);
    }
    let extra = stage_prefix.trim().trim_matches('/');
    if !extra.is_empty() {
        if !is_valid_stage_subpath(extra) { return Err(ConnectorError::InvalidInput("Snowflake stage_prefix contains invalid path characters".into())); }
        loc.push('/'); loc.push_str(extra);
    }
    Ok(loc)
}

/// Validates `external_stage` and renders `LIST @<stage>` safely for live doctor checks.
pub fn render_list_stage_sql(external_stage: &str) -> Result<String, ConnectorError> {
    Ok(format!("LIST {}", validate_stage_location(external_stage, "")?))
}

pub fn is_variant_field(field: &Field) -> bool {
    matches!(extract_logical_type(field), Some(LogicalType::Json | LogicalType::Bson | LogicalType::Variant))
        || matches!(field.data_type(), DataType::Struct(_) | DataType::List(_) | DataType::LargeList(_) | DataType::Map(_, _))
}

/// Maps an Arrow [`Field`] (including DeltaRing [`LogicalType`] metadata) to a Snowflake DDL type.
pub fn arrow_field_to_snowflake_sql(field: &Field) -> String {
    match extract_logical_type(field) {
        Some(LogicalType::Json | LogicalType::Bson | LogicalType::Variant) => "VARIANT".into(),
        Some(LogicalType::Varchar(n)) => format!("VARCHAR({n})"),
        Some(LogicalType::Char(n)) => format!("CHAR({n})"),
        Some(LogicalType::TimestampLtz) => "TIMESTAMP_LTZ".into(),
        Some(LogicalType::UInt64) => "NUMBER(20,0)".into(),
        Some(LogicalType::DecimalVar) => "NUMBER(38,9)".into(),
        _ => arrow_type_to_snowflake_sql(field.data_type()),
    }
}

/// Maps a bare Arrow [`DataType`] to a Snowflake DDL type.
pub fn arrow_type_to_snowflake_sql(dt: &DataType) -> String {
    match dt {
        DataType::Boolean => "BOOLEAN".into(),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => "NUMBER(38,0)".into(),
        DataType::Float32 | DataType::Float64 => "FLOAT".into(),
        DataType::Decimal128(p, s) => format!("NUMBER({},{})", (*p).clamp(1, 38), (*s).clamp(0, *p as i8)),
        DataType::Date32 | DataType::Date64 => "DATE".into(),
        DataType::Time32(_) | DataType::Time64(_) => "TIME".into(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP_TZ".into(),
        DataType::Timestamp(_, None) => "TIMESTAMP_NTZ".into(),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => "BINARY".into(),
        DataType::Struct(_) | DataType::List(_) | DataType::LargeList(_) | DataType::Map(_, _) => "VARIANT".into(),
        _ => "VARCHAR".into(),
    }
}

/// Maps a Snowflake `INFORMATION_SCHEMA` or SQL REST `rowType` column definition into an Arrow [`Field`].
pub fn snowflake_type_to_arrow_field(
    name: &str, raw_type: &str, precision: Option<u8>, scale: Option<i8>, nullable: bool,
) -> Field {
    let trimmed = raw_type.trim();
    let (base, inline_p, inline_s) = match trimmed.split_once('(') {
        Some((b, rest)) => {
            let mut it = rest.trim_end_matches(')').split(',').map(str::trim);
            (b.trim().to_ascii_uppercase(), it.next().and_then(|x| x.parse().ok()), it.next().and_then(|x| x.parse().ok()))
        }
        None => (trimmed.to_ascii_uppercase(), None, None),
    };
    let (eff_p, eff_s) = (precision.or(inline_p).unwrap_or(38).clamp(1, 38), scale.or(inline_s).unwrap_or(0));
    match base.as_str() {
        "NUMBER" | "NUMERIC" | "DECIMAL" | "FIXED" | "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "BYTEINT" => {
            let dt = if eff_s > 0 {
                DataType::Decimal128(eff_p, eff_s.min(eff_p as i8))
            } else if eff_p == 20 {
                DataType::UInt64
            } else {
                DataType::Int64
            };
            Field::new(name, dt, nullable)
        }
        "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "DOUBLE PRECISION" | "REAL" => Field::new(name, DataType::Float64, nullable),
        "BOOLEAN" => Field::new(name, DataType::Boolean, nullable),
        "BINARY" | "VARBINARY" => Field::new(name, DataType::BinaryView, nullable),
        "DATE" => Field::new(name, DataType::Date32, nullable),
        "TIME" => Field::new(name, DataType::Time64(TimeUnit::Microsecond), nullable),
        "TIMESTAMP_NTZ" => Field::new(name, DataType::Timestamp(TimeUnit::Microsecond, None), nullable),
        "TIMESTAMP_TZ" | "TIMESTAMP" => Field::new(name, DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), nullable),
        "TIMESTAMP_LTZ" => with_logical_type(Field::new(name, DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), nullable), LogicalType::TimestampLtz),
        "VARIANT" | "OBJECT" | "ARRAY" => with_logical_type(Field::new(name, DataType::Utf8View, nullable), LogicalType::Variant),
        _ => Field::new(name, DataType::Utf8View, nullable),
    }
}

/// Builds an `INFORMATION_SCHEMA.COLUMNS` reflection query for online DDL & canonical case discovery.
pub fn build_inspect_columns_sql(db: &str, schema: &str, table: &str) -> String {
    format!(
        "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, NUMERIC_PRECISION, NUMERIC_SCALE, TABLE_SCHEMA, TABLE_NAME \
         FROM {}.INFORMATION_SCHEMA.COLUMNS \
         WHERE UPPER(TABLE_SCHEMA) = UPPER('{}') AND UPPER(TABLE_NAME) = UPPER('{}') \
         ORDER BY ORDINAL_POSITION",
        quote_snowflake_ident(db), escape_sql_string(schema), escape_sql_string(table)
    )
}

/// Parses rows returned by [`build_inspect_columns_sql`] into an Arrow [`SchemaRef`].
pub fn parse_info_schema_columns(rows: &[Vec<Option<String>>]) -> Option<SchemaRef> {
    let fields: Vec<Field> = rows.iter().filter_map(|r| {
        let name = r.first().and_then(|c| c.as_deref()).filter(|s| !s.is_empty())?;
        let dt = r.get(1).and_then(|c| c.as_deref()).unwrap_or("VARCHAR");
        let nullable = !r.get(2).and_then(|c| c.as_deref()).is_some_and(|s| s.eq_ignore_ascii_case("NO"));
        let prec = r.get(3).and_then(|c| c.as_deref()).and_then(|s| s.parse().ok());
        let scale = r.get(4).and_then(|c| c.as_deref()).and_then(|s| s.parse().ok());
        Some(snowflake_type_to_arrow_field(name, dt, prec, scale, nullable))
    }).collect();
    (!fields.is_empty()).then(|| Arc::new(Schema::new(fields)))
}

/// Extracts optional canonical `(TABLE_SCHEMA, TABLE_NAME)` returned by [`build_inspect_columns_sql`].
pub(crate) fn parse_info_schema_table_names(rows: &[Vec<Option<String>>]) -> Option<(String, String)> {
    let first = rows.first()?;
    let sch = first.get(5).and_then(|c| c.as_deref()).filter(|s| !s.is_empty())?;
    let tbl = first.get(6).and_then(|c| c.as_deref()).filter(|s| !s.is_empty())?;
    Some((sch.to_string(), tbl.to_string()))
}

/// Renders `CREATE [TRANSIENT] TABLE IF NOT EXISTS` DDL for Snowflake.
pub fn render_create_table_sql(
    db: &str, schema: &str, table: &str, arrow_schema: &Schema, pk_columns: &[String], transient: bool,
) -> String {
    let mut defs: Vec<String> = arrow_schema.fields().iter().map(|f| {
        let nn = if f.is_nullable() { "" } else { " NOT NULL" };
        format!("{} {}{nn}", quote_snowflake_ident(f.name()), arrow_field_to_snowflake_sql(f))
    }).collect();
    if !pk_columns.is_empty() {
        let pks = pk_columns.iter().map(|k| quote_snowflake_ident(k)).collect::<Vec<_>>().join(", ");
        defs.push(format!("PRIMARY KEY ({pks})"));
    }
    let kind = if transient { "TRANSIENT TABLE" } else { "TABLE" };
    format!("CREATE {kind} IF NOT EXISTS {} ({})", qualify_table(db, schema, table), defs.join(", "))
}

fn sf_logical_type_compatible(lt: LogicalType, to: &DataType) -> bool {
    match lt {
        LogicalType::Varchar(_) | LogicalType::Char(_) | LogicalType::DecimalVar => false,
        LogicalType::UInt64 => matches!(to, DataType::UInt64),
        LogicalType::TimestampLtz => matches!(to, DataType::Timestamp(_, Some(_))),
        LogicalType::Json | LogicalType::Bson | LogicalType::Variant => matches!(to, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View),
        _ => true,
    }
}

/// Renders `ALTER TABLE` evolution statements for Snowflake online DDL.
pub fn render_evolve_table_sql(db: &str, schema: &str, table: &str, actions: &[ColumnEvolution]) -> Vec<String> {
    render_evolve_table_sql_with_schema(db, schema, table, None, actions)
}

/// Renders `ALTER TABLE` evolution statements while preserving compatible [`LogicalType`] metadata on `WidenType`.
pub fn render_evolve_table_sql_with_schema(
    db: &str, schema: &str, table: &str, existing: Option<&Schema>, actions: &[ColumnEvolution],
) -> Vec<String> {
    let fq = qualify_table(db, schema, table);
    actions.iter().map(|act| match act {
        ColumnEvolution::AddColumn { field } => format!("ALTER TABLE {fq} ADD COLUMN {} {}", quote_snowflake_ident(field.name()), arrow_field_to_snowflake_sql(field)),
        ColumnEvolution::DropColumn { name } => format!("ALTER TABLE {fq} DROP COLUMN {}", quote_snowflake_ident(name)),
        ColumnEvolution::RenameColumn { from, to } => format!("ALTER TABLE {fq} RENAME COLUMN {} TO {}", quote_snowflake_ident(from), quote_snowflake_ident(to)),
        ColumnEvolution::RelaxNullable { name } => format!("ALTER TABLE {fq} ALTER COLUMN {} DROP NOT NULL", quote_snowflake_ident(name)),
        ColumnEvolution::WidenType { name, to, .. } => {
            let mut f = Field::new(name, to.clone(), true);
            if let Some(orig) = existing.and_then(|s| s.field_with_name(name).ok().or_else(|| s.fields().iter().find(|c| c.name().eq_ignore_ascii_case(name)).map(Arc::as_ref))) {
                if extract_logical_type(orig).is_some_and(|lt| sf_logical_type_compatible(lt, to)) { f.set_metadata(orig.metadata().clone()); }
            }
            format!("ALTER TABLE {fq} ALTER COLUMN {} SET DATA TYPE {}", quote_snowflake_ident(name), arrow_field_to_snowflake_sql(&f))
        }
        ColumnEvolution::WidenLength { name, to, .. } => format!("ALTER TABLE {fq} ALTER COLUMN {} SET DATA TYPE VARCHAR({to})", quote_snowflake_ident(name)),
    }).collect()
}

/// Formats an Arrow cell into a safe Snowflake SQL literal (`wrap_variant`: wrap JSON in `PARSE_JSON`).
pub fn format_arrow_sql_literal(arr: &dyn Array, row: usize, field: &Field, wrap_variant: bool) -> Result<String, ConnectorError> {
    if arr.is_null(row) { return Ok("NULL".into()); }
    match arr.data_type() {
        DataType::Float32 if !arr.as_any().downcast_ref::<Float32Array>().unwrap().value(row).is_finite() => return Ok("NULL".into()),
        DataType::Float64 if !arr.as_any().downcast_ref::<Float64Array>().unwrap().value(row).is_finite() => return Ok("NULL".into()),
        _ => {}
    }
    let mut txt = String::new();
    if !write_arrow_cell_text(&mut txt, arr, row)? { return Ok("NULL".into()); }
    Ok(match arr.data_type() {
        DataType::Boolean => if txt == "true" { "TRUE".into() } else { "FALSE".into() },
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        | DataType::Float32 | DataType::Float64 | DataType::Decimal128(_, _) => txt,
        DataType::Date32 | DataType::Date64 => format!("DATE '{}'", escape_sql_string(&txt)),
        DataType::Time32(_) | DataType::Time64(_) => format!("TIME '{}'", escape_sql_string(&txt)),
        DataType::Timestamp(_, tz) => format!("{}('{}')", if tz.is_some() { "TO_TIMESTAMP_TZ" } else { "TO_TIMESTAMP_NTZ" }, escape_sql_string(&txt)),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => format!("TO_BINARY('{}', 'HEX')", txt.strip_prefix("0x").unwrap_or(&txt)),
        _ if wrap_variant && is_variant_field(field) => format!("PARSE_JSON('{}')", escape_sql_string(&txt)),
        _ => format!("'{}'", escape_sql_string(&txt)),
    })
}

/// Renders a batched multi-row `INSERT INTO` statement (`SELECT ... FROM VALUES` if VARIANT present).
pub fn render_insert_values_sql(db: &str, schema: &str, table: &str, fields: &[Arc<Field>], rows_sql: &[Vec<String>]) -> String {
    let fq = qualify_table(db, schema, table);
    let cols = fields.iter().map(|f| quote_snowflake_ident(f.name())).collect::<Vec<_>>().join(", ");
    let vals = rows_sql.iter().map(|r| format!("({})", r.join(", "))).collect::<Vec<_>>().join(", ");
    if fields.iter().any(|f| is_variant_field(f)) {
        let sel = fields.iter().enumerate().map(|(i, f)| {
            if is_variant_field(f) { format!("PARSE_JSON(${})", i + 1) } else { format!("${}", i + 1) }
        }).collect::<Vec<_>>().join(", ");
        format!("INSERT INTO {fq} ({cols}) SELECT {sel} FROM VALUES {vals}")
    } else {
        format!("INSERT INTO {fq} ({cols}) VALUES {vals}")
    }
}

/// Renders an atomic `MERGE INTO ... USING (SELECT ... FROM VALUES ...) AS s` statement for `direct_sql`.
pub fn render_direct_merge_sql(
    db: &str, schema: &str, table: &str, fields: &[Arc<Field>], pk_columns: &[String], rows_sql: &[(Vec<String>, i8)],
) -> String {
    let fq = qualify_table(db, schema, table);
    let mut sel: Vec<String> = fields.iter().enumerate().map(|(i, f)| {
        let q = quote_snowflake_ident(f.name());
        if is_variant_field(f) { format!("PARSE_JSON(${}) AS {q}", i + 1) } else { format!("${} AS {q}", i + 1) }
    }).collect();
    sel.push(format!("${} AS \"{SF_STAGING_OP_COLUMN}\"", fields.len() + 1));
    let vals = rows_sql.iter().map(|(c, op)| format!("({}, {op})", c.join(", "))).collect::<Vec<_>>().join(", ");
    render_merge_body(&fq, &format!("(SELECT {} FROM VALUES {vals})", sel.join(", ")), fields, pk_columns)
}

/// Renders an atomic, deduplicating `MERGE INTO` from a transient staging table containing `_dr_op`
/// (`0=upsert, 1=delete`) and monotonic `_dr_seq`, casting staged columns to target SQL types.
pub fn render_stage_merge_sql(
    db: &str, schema: &str, target_table: &str, stg_table: &str, fields: &[Arc<Field>], pk_columns: &[String],
) -> String {
    let fq_stg = qualify_table(db, schema, stg_table);
    let part_pks = pk_columns.iter().map(|pk| quote_snowflake_ident(pk)).collect::<Vec<_>>().join(", ");
    let mut proj: Vec<String> = fields.iter().map(|f| {
        let q = quote_snowflake_ident(f.name());
        format!("{q}::{} AS {q}", arrow_field_to_snowflake_sql(f))
    }).collect();
    proj.push(format!("\"{SF_STAGING_OP_COLUMN}\""));
    let dedup_src = format!(
        "(SELECT {} FROM {fq_stg} QUALIFY ROW_NUMBER() OVER (PARTITION BY {part_pks} ORDER BY \"{SF_STAGING_SEQ_COLUMN}\" DESC) = 1)",
        proj.join(", ")
    );
    render_merge_body(&qualify_table(db, schema, target_table), &dedup_src, fields, pk_columns)
}

fn render_merge_body(fq_target: &str, using_src: &str, fields: &[Arc<Field>], pk_columns: &[String]) -> String {
    let on = pk_columns.iter().map(|pk| {
        let q = quote_snowflake_ident(pk);
        format!("EQUAL_NULL(t.{q}, s.{q})")
    }).collect::<Vec<_>>().join(" AND ");
    let non_pks: Vec<String> = fields.iter()
        .filter(|f| !pk_columns.iter().any(|pk| pk == f.name()))
        .map(|f| { let q = quote_snowflake_ident(f.name()); format!("t.{q} = s.{q}") })
        .collect();
    let ins_cols = fields.iter().map(|f| quote_snowflake_ident(f.name())).collect::<Vec<_>>().join(", ");
    let ins_vals = fields.iter().map(|f| format!("s.{}", quote_snowflake_ident(f.name()))).collect::<Vec<_>>().join(", ");
    let upd = if non_pks.is_empty() { String::new() } else { format!(" WHEN MATCHED AND s.\"{SF_STAGING_OP_COLUMN}\" = 0 THEN UPDATE SET {}", non_pks.join(", ")) };
    format!(
        "MERGE INTO {fq_target} AS t USING {using_src} AS s ON {on} \
         WHEN MATCHED AND s.\"{SF_STAGING_OP_COLUMN}\" = 1 THEN DELETE{upd} \
         WHEN NOT MATCHED AND s.\"{SF_STAGING_OP_COLUMN}\" = 0 THEN INSERT ({ins_cols}) VALUES ({ins_vals})"
    )
}

/// Renders a batched `DELETE FROM` by primary key tuple(s) for `direct_sql` delete-only chunks.
pub fn render_delete_by_key_sql(db: &str, schema: &str, table: &str, pk_columns: &[String], pk_tuples: &[Vec<String>]) -> String {
    let fq = qualify_table(db, schema, table);
    if pk_columns.len() == 1 {
        let vals = pk_tuples.iter().map(|t| t[0].as_str()).collect::<Vec<_>>().join(", ");
        format!("DELETE FROM {fq} WHERE {} IN ({vals})", quote_snowflake_ident(&pk_columns[0]))
    } else {
        let lhs = pk_columns.iter().map(|k| quote_snowflake_ident(k)).collect::<Vec<_>>().join(", ");
        let rhs = pk_tuples.iter().map(|t| format!("({})", t.join(", "))).collect::<Vec<_>>().join(", ");
        format!("DELETE FROM {fq} WHERE ({lhs}) IN ({rhs})")
    }
}

pub fn try_render_copy_into_parquet_typed_sql(
    db: &str, schema: &str, table: &str, external_stage: &str, stage_prefix: &str, fields: &[Arc<Field>],
) -> Result<String, ConnectorError> {
    if fields.is_empty() { return try_render_copy_into_parquet_sql(db, schema, table, external_stage, stage_prefix); }
    let mut loc = validate_stage_location(external_stage, stage_prefix)?;
    if !stage_prefix.trim().trim_matches('/').is_empty() { loc.push('/'); }
    let cols = fields.iter().map(|f| quote_snowflake_ident(f.name())).collect::<Vec<_>>().join(", ");
    let exprs = fields.iter().map(|f| {
        let q = quote_snowflake_ident(f.name());
        if is_variant_field(f) && matches!(f.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) {
            format!("PARSE_JSON($1:{q}::VARCHAR)")
        } else {
            format!("$1:{q}::{}", arrow_field_to_snowflake_sql(f))
        }
    }).collect::<Vec<_>>().join(", ");
    Ok(format!("COPY INTO {} ({cols}) FROM (SELECT {exprs} FROM {loc}) FILE_FORMAT = (TYPE = PARQUET)", qualify_table(db, schema, table)))
}

/// Validates stage/prefix and renders Snowflake Parquet `COPY INTO ... FROM @stage/prefix/` SQL.
pub fn try_render_copy_into_parquet_sql(db: &str, schema: &str, table: &str, external_stage: &str, stage_prefix: &str) -> Result<String, ConnectorError> {
    let mut loc = validate_stage_location(external_stage, stage_prefix)?;
    if !stage_prefix.trim().trim_matches('/').is_empty() { loc.push('/'); }
    Ok(format!("COPY INTO {} FROM {loc} FILE_FORMAT = (TYPE = PARQUET) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE", qualify_table(db, schema, table)))
}

/// Renders Snowflake Parquet `COPY INTO ... FROM @stage/prefix/` SQL (quotes/sanitizes unsafe input
/// defensively when called directly without prior validation).
pub fn render_copy_into_parquet_sql(db: &str, schema: &str, table: &str, external_stage: &str, stage_prefix: &str) -> String {
    if let Ok(sql) = try_render_copy_into_parquet_sql(db, schema, table, external_stage, stage_prefix) {
        return sql;
    }
    let stg = quote_snowflake_ident(external_stage.trim().trim_start_matches('@'));
    let pfx: Vec<String> = stage_prefix.trim().trim_matches('/').split('/')
        .filter(|s| !s.is_empty() && *s != "." && *s != "..").map(sanitize_stage_token).collect();
    let loc = if pfx.is_empty() { format!("@{stg}") } else { format!("@{stg}/{}/", pfx.join("/")) };
    format!("COPY INTO {} FROM {loc} FILE_FORMAT = (TYPE = PARQUET) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE", qualify_table(db, schema, table))
}
