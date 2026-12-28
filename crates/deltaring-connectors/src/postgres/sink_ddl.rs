//! PostgreSQL `LogicalType`-aware DDL & Long-Tail Cast Renderer (`sink_ddl`).

use std::borrow::Cow;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::{extract_logical_type, ColumnEvolution, LogicalType};

use crate::pg_wal::pg_types::PG_OID_META_KEY;
use crate::pg_wal::wire::PgWalError;

/// Optional Arrow `Field` metadata key carrying an explicit PostgreSQL extension/long-tail type
/// name (e.g. `"citext"`, `"vector"`, `"vector(1536)"`, `"macaddr"`, `"int4[]"`, `"tstzrange"`).
pub const PG_TYPE_NAME_META_KEY: &str = "deltaring:pg_type";

/// Maps built-in PostgreSQL long-tail type OIDs (MAC, interval, money, bit/varbit, full-text
/// search, arrays, and range types) to canonical `pg_catalog.*` SQL type names.
pub fn long_tail_pg_oid_type(oid: u32) -> Option<&'static str> {
    Some(match oid {
        19 => "pg_catalog.name",
        600 => "pg_catalog.point",
        601 => "pg_catalog.lseg",
        602 => "pg_catalog.path",
        603 => "pg_catalog.box",
        604 => "pg_catalog.polygon",
        628 => "pg_catalog.line",
        718 => "pg_catalog.circle",
        774 => "pg_catalog.macaddr8",
        790 => "pg_catalog.money",
        829 => "pg_catalog.macaddr",
        1000 => "pg_catalog.bool[]",
        1001 => "pg_catalog.bytea[]",
        1005 => "pg_catalog.int2[]",
        1007 => "pg_catalog.int4[]",
        1009 => "pg_catalog.text[]",
        1015 => "pg_catalog.varchar[]",
        1016 => "pg_catalog.int8[]",
        1021 => "pg_catalog.float4[]",
        1022 => "pg_catalog.float8[]",
        1182 => "pg_catalog.date[]",
        1185 => "pg_catalog.timestamptz[]",
        1186 => "pg_catalog.interval",
        1231 => "pg_catalog.numeric[]",
        1560 => "pg_catalog.bit",
        1562 => "pg_catalog.varbit",
        2951 => "pg_catalog.uuid[]",
        3220 => "pg_catalog.pg_lsn",
        3614 => "pg_catalog.tsvector",
        3615 => "pg_catalog.tsquery",
        3807 => "pg_catalog.jsonb[]",
        3904 => "pg_catalog.int4range",
        3906 => "pg_catalog.numrange",
        3908 => "pg_catalog.tsrange",
        3910 => "pg_catalog.tstzrange",
        3912 => "pg_catalog.daterange",
        3926 => "pg_catalog.int8range",
        _ => return None,
    })
}

fn parse_positive_type_dim(raw: &str, prefix: &str) -> Option<u32> {
    let inner = raw.strip_prefix(prefix)?.strip_suffix(')')?.trim();
    if inner.is_empty() || !inner.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    inner.parse::<u32>().ok().filter(|&d| d > 0)
}

/// Validates and normalizes an explicit `deltaring:pg_type` long-tail/extension type name via
/// a strict allowlist (zero SQL injection surface).
pub fn canonical_long_tail_pg_type_name(raw: &str) -> Option<String> {
    let lower = raw.trim().to_ascii_lowercase();
    let norm = lower
        .strip_prefix("pg_catalog.")
        .or_else(|| lower.strip_prefix("public."))
        .unwrap_or(&lower);
    let exact: &'static str = match norm {
        "name" => "pg_catalog.name",
        "point" => "pg_catalog.point",
        "lseg" => "pg_catalog.lseg",
        "path" => "pg_catalog.path",
        "box" => "pg_catalog.box",
        "polygon" => "pg_catalog.polygon",
        "line" => "pg_catalog.line",
        "circle" => "pg_catalog.circle",
        "pg_lsn" => "pg_catalog.pg_lsn",
        "macaddr" => "pg_catalog.macaddr",
        "macaddr8" => "pg_catalog.macaddr8",
        "interval" => "pg_catalog.interval",
        "money" => "pg_catalog.money",
        "bit" => "pg_catalog.bit",
        "varbit" | "bit varying" => "pg_catalog.varbit",
        "tsvector" => "pg_catalog.tsvector",
        "tsquery" => "pg_catalog.tsquery",
        "bool[]" | "boolean[]" | "_bool" => "pg_catalog.bool[]",
        "bytea[]" | "_bytea" => "pg_catalog.bytea[]",
        "int2[]" | "smallint[]" | "_int2" => "pg_catalog.int2[]",
        "int4[]" | "integer[]" | "int[]" | "_int4" => "pg_catalog.int4[]",
        "int8[]" | "bigint[]" | "_int8" => "pg_catalog.int8[]",
        "text[]" | "_text" => "pg_catalog.text[]",
        "varchar[]" | "character varying[]" | "_varchar" => "pg_catalog.varchar[]",
        "float4[]" | "real[]" | "_float4" => "pg_catalog.float4[]",
        "float8[]" | "double precision[]" | "_float8" => "pg_catalog.float8[]",
        "numeric[]" | "_numeric" => "pg_catalog.numeric[]",
        "date[]" | "_date" => "pg_catalog.date[]",
        "timestamptz[]" | "_timestamptz" => "pg_catalog.timestamptz[]",
        "uuid[]" | "_uuid" => "pg_catalog.uuid[]",
        "jsonb[]" | "_jsonb" => "pg_catalog.jsonb[]",
        "int4range" => "pg_catalog.int4range",
        "int8range" => "pg_catalog.int8range",
        "numrange" => "pg_catalog.numrange",
        "tsrange" => "pg_catalog.tsrange",
        "tstzrange" => "pg_catalog.tstzrange",
        "daterange" => "pg_catalog.daterange",
        "citext" => "citext",
        "vector" => "vector",
        "halfvec" => "halfvec",
        "sparsevec" => "sparsevec",
        _ => {
            if let Some(n) = parse_positive_type_dim(norm, "vector(") {
                return Some(format!("vector({n})"));
            }
            if let Some(n) = parse_positive_type_dim(norm, "halfvec(") {
                return Some(format!("halfvec({n})"));
            }
            if let Some(n) = parse_positive_type_dim(norm, "bit(") {
                return Some(format!("pg_catalog.bit({n})"));
            }
            if let Some(n) = parse_positive_type_dim(norm, "varbit(")
                .or_else(|| parse_positive_type_dim(norm, "bit varying("))
            {
                return Some(format!("pg_catalog.varbit({n})"));
            }
            return None;
        }
    };
    Some(exact.to_string())
}

#[inline]
fn explicit_pg_type_name(field: &Field) -> Option<String> {
    field.metadata().get(PG_TYPE_NAME_META_KEY).and_then(|r| canonical_long_tail_pg_type_name(r))
}

/// Resolves a long-tail PostgreSQL type name from `deltaring:pg_type` or `deltaring:pg_oid` metadata.
pub fn long_tail_pg_type(field: &Field) -> Option<String> {
    if let Some(ty) = explicit_pg_type_name(field) { return Some(ty); }
    field.metadata().get(PG_OID_META_KEY).and_then(|v| v.parse::<u32>().ok()).and_then(long_tail_pg_oid_type).map(str::to_string)
}

/// Resolves the explicit `::...` cast suffix for a PostgreSQL text SQL literal, honoring target
/// schema metadata across all standard and long-tail PG/extension types.
pub(crate) fn pg_text_literal_cast_suffix(
    field: &Field,
    target_field: Option<&Field>,
) -> Cow<'static, str> {
    let eff = target_field.unwrap_or(field);
    let eff_lt = extract_logical_type(eff);
    let eff_oid = eff.metadata().get(PG_OID_META_KEY).and_then(|v| v.parse::<u32>().ok());
    let base: &'static str = match (eff_lt, eff_oid) {
        (Some(LogicalType::Uuid), _) | (_, Some(2950)) => "::pg_catalog.uuid",
        (_, Some(114)) => "::pg_catalog.json",
        (Some(LogicalType::Json | LogicalType::Bson | LogicalType::Variant), _) | (_, Some(3802)) => "::pg_catalog.jsonb",
        (Some(LogicalType::TimeTz), _) | (_, Some(1266)) => "::pg_catalog.timetz",
        (Some(LogicalType::TimestampLtz), _) | (_, Some(1184)) => "::pg_catalog.timestamptz",
        (_, Some(650)) => "::pg_catalog.cidr",
        (Some(LogicalType::Inet), _) | (_, Some(869)) => "::pg_catalog.inet",
        (Some(LogicalType::Xml), _) | (_, Some(142)) => "::pg_catalog.xml",
        (Some(LogicalType::DecimalVar | LogicalType::UInt64), _) | (_, Some(1700)) => "::pg_catalog.numeric",
        _ => "",
    };
    if !base.is_empty() {
        return Cow::Borrowed(base);
    }
    if let Some(ty) = long_tail_pg_type(eff) {
        return Cow::Owned(format!("::{ty}"));
    }
    if eff_oid.is_some_and(|oid| oid >= 16_384) {
        if target_field.is_some() {
            if let Some(ty) = long_tail_pg_type(field) { return Cow::Owned(format!("::{ty}")); }
        }
        return Cow::Borrowed("");
    }
    use DataType as D;
    Cow::Borrowed(match field.data_type() {
        D::Decimal128(_, _) => "::pg_catalog.numeric",
        D::Date32 | D::Date64 => "::pg_catalog.date",
        D::Time32(_) | D::Time64(_) => "::pg_catalog.time",
        D::Timestamp(_, Some(tz)) if !tz.is_empty() => "::pg_catalog.timestamptz",
        D::Timestamp(_, _) => "::pg_catalog.timestamp",
        _ => "",
    })
}

/// Normalizes a newly created or evolved PostgreSQL field so source-only `deltaring:pg_oid` tags
/// (e.g. PG source `JSON` OID 114, `OID` 26, or `CIDR` 650) do not masquerade as created DDL types
/// (`JSONB`, `BIGINT`, `INET`), while preserving long-tail PG OIDs that `field_to_pg_sql` created verbatim.
pub(crate) fn normalize_pg_created_field(f: &Field) -> Field {
    let mut meta = f.metadata().clone();
    let keep_oid = meta.get(PG_OID_META_KEY).and_then(|v| v.parse::<u32>().ok()).is_some_and(|oid| {
        long_tail_pg_oid_type(oid).is_some()
            && (extract_logical_type(f).is_none() || matches!(oid, 600..=604 | 628 | 718))
    });
    if !keep_oid { meta.remove(PG_OID_META_KEY); }
    Field::new(f.name(), f.data_type().clone(), f.is_nullable()).with_metadata(meta)
}

/// Normalizes a newly created PostgreSQL target schema via [`normalize_pg_created_field`] and PK nullability.
pub(crate) fn normalize_created_pg_schema(schema: &Schema, pk_columns: &[String]) -> SchemaRef {
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|f| {
            let nf = normalize_pg_created_field(f);
            let not_null = pk_columns.contains(f.name()) || !f.is_nullable();
            Field::new(nf.name(), nf.data_type().clone(), !not_null).with_metadata(nf.metadata().clone())
        })
        .collect();
    Arc::new(Schema::new(fields))
}

pub(crate) fn target_cast_type(batch_field: &Field, target_field: Option<&Field>) -> Result<String, PgWalError> {
    let eff = target_field.unwrap_or(batch_field);
    let eff_oid = eff.metadata().get(PG_OID_META_KEY).and_then(|v| v.parse::<u32>().ok());
    match eff_oid {
        Some(26) => return Ok("pg_catalog.oid".into()),
        Some(114) => return Ok("pg_catalog.json".into()),
        Some(650) => return Ok("pg_catalog.cidr".into()),
        _ => {}
    }
    if let Some(ty) = long_tail_pg_type(eff) {
        return Ok(ty);
    }
    if target_field.is_some() && eff_oid.is_some_and(|oid| oid >= 16_384) {
        if let Some(ty) = long_tail_pg_type(batch_field) { return Ok(ty); }
    }
    field_to_pg_sql(eff)
}

pub(crate) fn quote_pg_ident(ident: &str) -> Result<String, PgWalError> {
    if ident.is_empty() || ident.as_bytes().contains(&0) {
        return Err(PgWalError::Protocol(format!("invalid PostgreSQL identifier '{ident}'")));
    }
    Ok(format!("\"{}\"", ident.replace('"', "\"\"")))
}

pub(crate) fn validate_txn_label(label: &str) -> Result<&str, PgWalError> {
    if label.is_empty()
        || label.len() > 128
        || !label.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b':'))
    {
        return Err(PgWalError::Protocol(format!("unsafe PG transaction label '{label}'")));
    }
    Ok(label)
}

/// Maps an Arrow [`Field`] (honoring [`LogicalType`] & long-tail PG metadata) to its PostgreSQL DDL type.
pub fn field_to_pg_sql(field: &Field) -> Result<String, PgWalError> {
    use DataType as D;
    if let Some(ty) = long_tail_pg_type(field) {
        return Ok(ty);
    }
    if let Some(lt) = extract_logical_type(field) {
        return Ok(match lt {
            LogicalType::Varchar(n) => format!("VARCHAR({})", n.max(1)),
            LogicalType::Char(n) => format!("CHAR({})", n.max(1)),
            LogicalType::UInt64 => "NUMERIC(20, 0)".into(),
            LogicalType::DecimalVar => "NUMERIC".into(),
            LogicalType::Uuid => "UUID".into(),
            LogicalType::Json | LogicalType::Bson | LogicalType::Variant => "JSONB".into(),
            LogicalType::TimeTz => "TIMETZ".into(),
            LogicalType::TimestampLtz => "TIMESTAMPTZ".into(),
            LogicalType::Inet => "INET".into(),
            LogicalType::Xml => "XML".into(),
            LogicalType::Geometry => match field.data_type() {
                D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_) => "BYTEA".into(),
                _ => "TEXT".into(),
            },
        });
    }
    Ok(match field.data_type() {
        D::Boolean => "BOOLEAN".into(),
        D::Int8 | D::Int16 | D::UInt8 => "SMALLINT".into(),
        D::Int32 | D::UInt16 => "INTEGER".into(),
        D::Int64 | D::UInt32 => "BIGINT".into(),
        D::UInt64 => "NUMERIC(20, 0)".into(),
        D::Float32 => "REAL".into(),
        D::Float64 => "DOUBLE PRECISION".into(),
        D::Decimal128(p, s) if (1..=38).contains(p) && *s >= 0 && (*s as u8) <= *p => format!("NUMERIC({p}, {s})"),
        D::Date32 | D::Date64 => "DATE".into(),
        D::Time32(_) | D::Time64(_) => "TIME".into(),
        D::Timestamp(_, Some(tz)) if !tz.is_empty() => "TIMESTAMPTZ".into(),
        D::Timestamp(_, _) => "TIMESTAMP".into(),
        D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_) => "BYTEA".into(),
        D::Utf8 | D::LargeUtf8 | D::Utf8View => "TEXT".into(),
        D::List(item) | D::LargeList(item) => match item.data_type() {
            D::Boolean => "pg_catalog.bool[]".into(),
            D::Int8 | D::Int16 | D::UInt8 => "pg_catalog.int2[]".into(),
            D::Int32 | D::UInt16 => "pg_catalog.int4[]".into(),
            D::Int64 | D::UInt32 => "pg_catalog.int8[]".into(),
            D::Float32 => "pg_catalog.float4[]".into(),
            D::Float64 => "pg_catalog.float8[]".into(),
            D::Utf8 | D::LargeUtf8 | D::Utf8View => "pg_catalog.text[]".into(),
            D::Binary | D::LargeBinary | D::BinaryView => "pg_catalog.bytea[]".into(),
            other => return Err(PgWalError::Protocol(format!("unsupported Arrow List element type for PG DDL: {other:?}"))),
        },
        other => return Err(PgWalError::Protocol(format!("unsupported Arrow DataType for PostgreSQL DDL: {other:?}"))),
    })
}

pub fn render_pg_create_table_sql(
    namespace: &str,
    table: &str,
    schema: &Schema,
    pk_columns: &[String],
) -> Result<String, PgWalError> {
    if schema.fields().is_empty() {
        return Err(PgWalError::Protocol("cannot render PG CREATE TABLE with zero columns".into()));
    }
    let (qns, qtbl) = (quote_pg_ident(namespace)?, quote_pg_ident(table)?);
    let mut defs = Vec::with_capacity(schema.fields().len() + 1);
    for f in schema.fields() {
        let (qn, ty) = (quote_pg_ident(f.name())?, field_to_pg_sql(f)?);
        let nn = if pk_columns.contains(f.name()) || !f.is_nullable() { " NOT NULL" } else { "" };
        defs.push(format!("{qn} {ty}{nn}"));
    }
    if !pk_columns.is_empty() {
        let mut qpks = Vec::with_capacity(pk_columns.len());
        for pk in pk_columns {
            if schema.index_of(pk).is_err() {
                return Err(PgWalError::Protocol(format!("PK column '{pk}' missing from PG schema")));
            }
            qpks.push(quote_pg_ident(pk)?);
        }
        defs.push(format!("PRIMARY KEY ({})", qpks.join(", ")));
    }
    Ok(format!("CREATE TABLE IF NOT EXISTS {qns}.{qtbl} ({})", defs.join(", ")))
}

pub fn render_pg_alter_table_sql(
    namespace: &str,
    table: &str,
    actions: &[ColumnEvolution],
) -> Result<Vec<String>, PgWalError> {
    let (qns, qtbl) = (quote_pg_ident(namespace)?, quote_pg_ident(table)?);
    let mut stmts = Vec::with_capacity(actions.len());
    for act in actions {
        match act {
            ColumnEvolution::AddColumn { field } => {
                let (qn, ty) = (quote_pg_ident(field.name())?, field_to_pg_sql(field)?);
                stmts.push(format!("ALTER TABLE {qns}.{qtbl} ADD COLUMN {qn} {ty}"));
            }
            ColumnEvolution::WidenType { name, to, .. } => {
                let (qn, ty) = (quote_pg_ident(name)?, field_to_pg_sql(&Field::new(name, to.clone(), true))?);
                stmts.push(format!("ALTER TABLE {qns}.{qtbl} ALTER COLUMN {qn} TYPE {ty}"));
            }
            ColumnEvolution::WidenLength { name, to, .. } => {
                let qn = quote_pg_ident(name)?;
                stmts.push(format!("ALTER TABLE {qns}.{qtbl} ALTER COLUMN {qn} TYPE VARCHAR({to})"));
            }
            ColumnEvolution::RenameColumn { from, to } => {
                let (qf, qt) = (quote_pg_ident(from)?, quote_pg_ident(to)?);
                stmts.push(format!("ALTER TABLE {qns}.{qtbl} RENAME COLUMN {qf} TO {qt}"));
            }
            ColumnEvolution::RelaxNullable { name } => {
                let qn = quote_pg_ident(name)?;
                stmts.push(format!("ALTER TABLE {qns}.{qtbl} ALTER COLUMN {qn} DROP NOT NULL"));
            }
            ColumnEvolution::DropColumn { name } => {
                let qn = quote_pg_ident(name)?;
                stmts.push(format!("ALTER TABLE {qns}.{qtbl} DROP COLUMN {qn}"));
            }
        }
    }
    Ok(stmts)
}
