//! PostgreSQL `LogicalType`-aware DDL Renderer (`sink_ddl`).

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::{extract_logical_type, ColumnEvolution, LogicalType};

use crate::pg_wal::pg_types::PG_OID_META_KEY;
use crate::pg_wal::wire::PgWalError;

/// Normalizes a newly created PostgreSQL target schema so source-only `deltaring:pg_oid` tags
/// (e.g. PG source `JSON` OID 114 or `OID` 26) do not masquerade as created DDL types (`JSONB`, `BIGINT`).
pub(crate) fn normalize_created_pg_schema(schema: &Schema, pk_columns: &[String]) -> SchemaRef {
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|f| {
            let mut meta = f.metadata().clone();
            meta.remove(PG_OID_META_KEY);
            let not_null = pk_columns.contains(f.name()) || !f.is_nullable();
            Field::new(f.name(), f.data_type().clone(), !not_null).with_metadata(meta)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

pub(crate) fn target_cast_type(batch_field: &Field, target_field: Option<&Field>) -> Result<String, PgWalError> {
    let eff = target_field.unwrap_or(batch_field);
    match eff.metadata().get(PG_OID_META_KEY).and_then(|v| v.parse::<u32>().ok()) {
        Some(26) => return Ok("pg_catalog.oid".into()),
        Some(114) => return Ok("pg_catalog.json".into()),
        Some(650) => return Ok("pg_catalog.cidr".into()),
        _ => {}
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

/// Maps an Arrow [`Field`] (honoring [`LogicalType`]) to its PostgreSQL DDL column type.
pub fn field_to_pg_sql(field: &Field) -> Result<String, PgWalError> {
    use DataType as D;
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
        D::Decimal128(p, s) if (1..=38).contains(p) && *s >= 0 && (*s as u8) <= *p => {
            format!("NUMERIC({p}, {s})")
        }
        D::Date32 | D::Date64 => "DATE".into(),
        D::Time32(_) | D::Time64(_) => "TIME".into(),
        D::Timestamp(_, Some(tz)) if !tz.is_empty() => "TIMESTAMPTZ".into(),
        D::Timestamp(_, _) => "TIMESTAMP".into(),
        D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_) => "BYTEA".into(),
        D::Utf8 | D::LargeUtf8 | D::Utf8View => "TEXT".into(),
        other => {
            return Err(PgWalError::Protocol(format!(
                "unsupported Arrow DataType for PostgreSQL DDL: {other:?}"
            )));
        }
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
        let qn = quote_pg_ident(f.name())?;
        let ty = field_to_pg_sql(f)?;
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
                let qn = quote_pg_ident(field.name())?;
                let ty = field_to_pg_sql(field)?;
                stmts.push(format!("ALTER TABLE {qns}.{qtbl} ADD COLUMN {qn} {ty}"));
            }
            ColumnEvolution::WidenType { name, to, .. } => {
                let qn = quote_pg_ident(name)?;
                let ty = field_to_pg_sql(&Field::new(name, to.clone(), true))?;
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
