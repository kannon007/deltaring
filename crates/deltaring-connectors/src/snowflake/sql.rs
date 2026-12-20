//! Snowflake SQL Quoting, Bidirectional Type Mapping, DDL, DML/COPY Builders & REST Row Decoder
//! (`snowflake::sql`).

#![forbid(unsafe_code)]

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::{Array, Float32Array, Float64Array, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::{
    extract_logical_type, with_logical_type, ColumnEvolution, ConnectorError, LogicalType,
};
use deltaring_core::{civil_from_days, DeltaBatch, DlqErrorCode, FrameEnvelope, LazyDlqBuilder};

use crate::formats::columnar::{write_arrow_cell_text, ColumnBuilder};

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
            let dt = if eff_s > 0 { DataType::Decimal128(eff_p, eff_s.min(eff_p as i8)) } else { DataType::Int64 };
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

/// Builds an `INFORMATION_SCHEMA.COLUMNS` reflection query for online DDL & schema discovery.
pub fn build_inspect_columns_sql(db: &str, schema: &str, table: &str) -> String {
    format!(
        "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, NUMERIC_PRECISION, NUMERIC_SCALE \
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

/// Renders `ALTER TABLE` evolution statements for Snowflake online DDL.
pub fn render_evolve_table_sql(db: &str, schema: &str, table: &str, actions: &[ColumnEvolution]) -> Vec<String> {
    let fq = qualify_table(db, schema, table);
    actions.iter().map(|act| match act {
        ColumnEvolution::AddColumn { field } => format!("ALTER TABLE {fq} ADD COLUMN {} {}", quote_snowflake_ident(field.name()), arrow_field_to_snowflake_sql(field)),
        ColumnEvolution::DropColumn { name } => format!("ALTER TABLE {fq} DROP COLUMN {}", quote_snowflake_ident(name)),
        ColumnEvolution::RenameColumn { from, to } => format!("ALTER TABLE {fq} RENAME COLUMN {} TO {}", quote_snowflake_ident(from), quote_snowflake_ident(to)),
        ColumnEvolution::RelaxNullable { name } => format!("ALTER TABLE {fq} ALTER COLUMN {} DROP NOT NULL", quote_snowflake_ident(name)),
        ColumnEvolution::WidenType { name, to, .. } => format!("ALTER TABLE {fq} ALTER COLUMN {} SET DATA TYPE {}", quote_snowflake_ident(name), arrow_type_to_snowflake_sql(to)),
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
        DataType::Time64(TimeUnit::Microsecond) => format!("TIME '{}'", escape_sql_string(&txt)),
        DataType::Timestamp(_, tz) => format!("{}('{}')", if tz.is_some() { "TO_TIMESTAMP_TZ" } else { "TO_TIMESTAMP_NTZ" }, escape_sql_string(&txt)),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => format!("TO_BINARY('{}', 'HEX')", txt.strip_prefix("0x").unwrap_or(&txt)),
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
    sel.push(format!("${} AS \"_dr_op\"", fields.len() + 1));
    let vals = rows_sql.iter().map(|(c, op)| format!("({}, {op})", c.join(", "))).collect::<Vec<_>>().join(", ");
    render_merge_body(&fq, &format!("(SELECT {} FROM VALUES {vals})", sel.join(", ")), fields, pk_columns)
}

/// Renders an atomic `MERGE INTO` from a transient staging table containing `_dr_op` (`0=upsert, 1=delete`).
pub fn render_stage_merge_sql(
    db: &str, schema: &str, target_table: &str, stg_table: &str, fields: &[Arc<Field>], pk_columns: &[String],
) -> String {
    render_merge_body(&qualify_table(db, schema, target_table), &qualify_table(db, schema, stg_table), fields, pk_columns)
}

fn render_merge_body(fq_target: &str, using_src: &str, fields: &[Arc<Field>], pk_columns: &[String]) -> String {
    let on = pk_columns.iter().map(|pk| { let q = quote_snowflake_ident(pk); format!("t.{q} = s.{q}") }).collect::<Vec<_>>().join(" AND ");
    let non_pks: Vec<String> = fields.iter().filter(|f| !pk_columns.iter().any(|pk| pk.eq_ignore_ascii_case(f.name())))
        .map(|f| { let q = quote_snowflake_ident(f.name()); format!("t.{q} = s.{q}") }).collect();
    let ins_cols = fields.iter().map(|f| quote_snowflake_ident(f.name())).collect::<Vec<_>>().join(", ");
    let ins_vals = fields.iter().map(|f| format!("s.{}", quote_snowflake_ident(f.name()))).collect::<Vec<_>>().join(", ");
    let upd = if non_pks.is_empty() { String::new() } else { format!(" WHEN MATCHED AND s.\"_dr_op\" = 0 THEN UPDATE SET {}", non_pks.join(", ")) };
    format!("MERGE INTO {fq_target} AS t USING {using_src} AS s ON {on} WHEN MATCHED AND s.\"_dr_op\" = 1 THEN DELETE{upd} WHEN NOT MATCHED AND s.\"_dr_op\" = 0 THEN INSERT ({ins_cols}) VALUES ({ins_vals})")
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

/// Renders Snowflake Parquet `COPY INTO ... FROM @stage/prefix` SQL.
pub fn render_copy_into_parquet_sql(db: &str, schema: &str, table: &str, external_stage: &str, stage_prefix: &str) -> String {
    let (stg, pfx) = (external_stage.trim().trim_start_matches('@').trim_end_matches('/'), stage_prefix.trim().trim_matches('/'));
    let loc = if pfx.is_empty() { format!("@{stg}") } else { format!("@{stg}/{pfx}") };
    format!("COPY INTO {} FROM {loc} FILE_FORMAT = (TYPE = PARQUET) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE", qualify_table(db, schema, table))
}

/// Formats a Snowflake watermark cursor value for `WHERE "wm" > ...` according to its Arrow type.
pub fn format_watermark_sql_literal(raw: &str, dt: &DataType) -> String {
    let s = raw.trim();
    match dt {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        | DataType::Float32 | DataType::Float64 | DataType::Decimal128(_, _) => s.to_string(),
        DataType::Date32 | DataType::Date64 => match s.parse::<i64>() {
            Ok(days) => { let (y, m, d) = civil_from_days(days); format!("DATE '{y:04}-{m:02}-{d:02}'") }
            Err(_) => format!("DATE '{}'", escape_sql_string(s)),
        },
        DataType::Timestamp(_, tz) => {
            let iso = parse_snowflake_timestamp(s, TimeUnit::Microsecond).map(|us| format_timestamp_us_iso(us, tz.is_some())).unwrap_or_else(|| s.to_string());
            format!("{}('{}')", if tz.is_some() { "TO_TIMESTAMP_TZ" } else { "TO_TIMESTAMP_NTZ" }, escape_sql_string(&iso))
        }
        _ => format!("'{}'", escape_sql_string(s)),
    }
}

fn parse_sec_frac_nanos(raw: &str) -> Option<(bool, i128, i128)> {
    let (neg, body) = match raw.as_bytes().first()? { b'-' => (true, &raw[1..]), b'+' => (false, &raw[1..]), _ => (false, raw) };
    let (sec_str, frac_str) = match body.split_once('.') { Some((a, b)) => (a, Some(b)), None => (body, None) };
    if sec_str.is_empty() || !sec_str.bytes().all(|b| b.is_ascii_digit()) { return None; }
    let secs = sec_str.parse::<i128>().ok()?;
    let mut nanos = 0i128;
    if let Some(f) = frac_str {
        if f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()) { return None; }
        let mut scale = 100_000_000i128;
        for b in f.bytes().take(9) { nanos += i128::from(b - b'0') * scale; scale /= 10; }
    }
    Some((neg, secs, nanos))
}

/// Parses Snowflake SQL REST v2 epoch-seconds timestamps (`"1704067200.123456000"` or
/// `"1704067200.123456000 1440"`) using exact integer arithmetic.
pub fn parse_snowflake_timestamp(raw: &str, unit: TimeUnit) -> Option<i64> {
    let s = raw.trim();
    if s.is_empty() || s.contains(['T', 't']) || s.get(4..5) == Some("-") { return None; }
    let (epoch_part, tz_part) = match s.split_once(' ') { Some((a, b)) => (a, Some(b.trim())), None => (s, None) };
    if let Some(tz) = tz_part { tz.parse::<i32>().ok()?; }
    let (neg, secs, nanos) = parse_sec_frac_nanos(epoch_part)?;
    let signed_ns = { let m = secs.checked_mul(1_000_000_000)?.checked_add(nanos)?; if neg { -m } else { m } };
    let scaled = match unit {
        TimeUnit::Second => if neg { -secs } else { secs },
        TimeUnit::Millisecond => signed_ns / 1_000_000,
        TimeUnit::Microsecond => signed_ns / 1_000,
        TimeUnit::Nanosecond => signed_ns,
    };
    i64::try_from(scaled).ok()
}

fn format_timestamp_us_iso(us: i64, has_tz: bool) -> String {
    let (secs, rem_us) = (us.div_euclid(1_000_000), us.rem_euclid(1_000_000) as u32);
    let (y, m, d) = civil_from_days(secs.div_euclid(86_400));
    let rem = secs.rem_euclid(86_400) as u32;
    let mut out = String::with_capacity(32);
    let _ = write!(&mut out, "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}", rem / 3600, (rem % 3600) / 60, rem % 60);
    if rem_us > 0 { let _ = write!(&mut out, ".{rem_us:06}"); }
    if has_tz { out.push('Z'); }
    out
}

/// Decodes Snowflake SQL REST API v2 `data: [[Option<String>]]` directly into a typed [`DeltaBatch`]
/// with strict per-row `1-bit dlq_mask` error isolation (never batch-killing on malformed cells).
pub fn decode_sf_rows_to_delta_batch(
    rows: &[Vec<Option<String>>], schema: &SchemaRef, pipeline_id: u32, epoch_id: u64, seq: u32,
) -> Result<DeltaBatch, ConnectorError> {
    let ncols = schema.fields().len();
    let mut builders: Vec<ColumnBuilder> = schema.fields().iter().map(|f| ColumnBuilder::new(f.data_type(), rows.len())).collect::<Result<_, _>>()?;
    let mut dlq = LazyDlqBuilder::new(rows.len());
    for (r_idx, row) in rows.iter().enumerate() {
        let mut dirty = row.len() != ncols;
        for (c_idx, b) in builders.iter_mut().enumerate() {
            match row.get(c_idx).and_then(|c| c.as_deref()) {
                None => b.append_null(),
                Some(raw) => if !append_sf_cell(b, raw) { dirty = true; },
            }
        }
        if dirty { dlq.mark_dirty(r_idx, DlqErrorCode::ParseError); }
    }
    let (mut arrays, mut out_fields) = (Vec::with_capacity(ncols), Vec::with_capacity(ncols));
    for (f, b) in schema.fields().iter().zip(builders) {
        let arr = b.finish();
        let nullable = f.is_nullable() || arr.null_count() > 0;
        out_fields.push(Arc::new(Field::new(f.name(), arr.data_type().clone(), nullable).with_metadata(f.metadata().clone())));
        arrays.push(arr);
    }
    let out_schema = Arc::new(Schema::new_with_metadata(out_fields, schema.metadata().clone()));
    let payload = RecordBatch::try_new_with_options(out_schema, arrays, &RecordBatchOptions::new().with_row_count(Some(rows.len())))?;
    let (dlq_mask, dlq_entries) = dlq.finish();
    let env = FrameEnvelope::new_data(pipeline_id, 1, 0, epoch_id, 0, seq, rows.len() as u32);
    let mut db = DeltaBatch::try_new(env, payload, dlq_mask, None)?;
    db.dlq_entries = dlq_entries;
    Ok(db)
}

fn append_sf_cell(builder: &mut ColumnBuilder, raw: &str) -> bool {
    match builder {
        ColumnBuilder::Timestamp { unit, values, .. } => match parse_snowflake_timestamp(raw, *unit) {
            Some(v) => { values.push(Some(v)); true }
            None => builder.append_str(raw),
        },
        ColumnBuilder::Time64Us(b) => {
            if !raw.contains(':') {
                if let Some((false, secs, nanos)) = parse_sec_frac_nanos(raw.trim()) {
                    if (0..86_400).contains(&secs) { b.append_value((secs * 1_000_000 + nanos / 1_000) as i64); return true; }
                }
            }
            builder.append_str(raw)
        }
        ColumnBuilder::BinaryView(b) => {
            let t = raw.trim();
            let s = t.strip_prefix("0x").or_else(|| t.strip_prefix("0X")).or_else(|| t.strip_prefix("\\x")).unwrap_or(t);
            match hex::decode(s) { Ok(bytes) => { b.append_value(&bytes); true } Err(_) => { b.append_null(); false } }
        }
        _ => builder.append_str(raw),
    }
}
