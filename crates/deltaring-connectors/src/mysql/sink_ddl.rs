//! MySQL 8.0 DDL Renderer (`CREATE TABLE` & Online `ALTER TABLE`).

use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{extract_logical_type, ColumnEvolution, LogicalType};

use super::source::quote_mysql_ident;
use super::wire::MysqlError;

pub fn field_to_mysql_sql(field: &Field) -> Result<String, MysqlError> {
    use DataType as D;
    if let Some(lt) = extract_logical_type(field) {
        return Ok(match lt {
            LogicalType::Varchar(n) => {
                if n <= 16_383 { format!("VARCHAR({})", n.max(1)) } else { "LONGTEXT".into() }
            }
            LogicalType::Char(n) => format!("CHAR({})", n.clamp(1, 255)),
            LogicalType::UInt64 => "BIGINT UNSIGNED".into(),
            LogicalType::DecimalVar => "DECIMAL(65, 18)".into(),
            LogicalType::Uuid => "CHAR(36)".into(),
            LogicalType::Json | LogicalType::Bson | LogicalType::Variant => "JSON".into(),
            LogicalType::TimeTz => "VARCHAR(64)".into(),
            LogicalType::TimestampLtz => "DATETIME(6)".into(),
            LogicalType::Inet => "VARCHAR(64)".into(),
            LogicalType::Xml => "LONGTEXT".into(),
            LogicalType::Geometry => match field.data_type() {
                D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_) => "LONGBLOB".into(),
                _ => "LONGTEXT".into(),
            },
        });
    }
    Ok(match field.data_type() {
        D::Boolean => "TINYINT(1)".into(),
        D::Int8 => "TINYINT".into(),
        D::UInt8 => "TINYINT UNSIGNED".into(),
        D::Int16 => "SMALLINT".into(),
        D::UInt16 => "SMALLINT UNSIGNED".into(),
        D::Int32 => "INT".into(),
        D::UInt32 => "INT UNSIGNED".into(),
        D::Int64 => "BIGINT".into(),
        D::UInt64 => "BIGINT UNSIGNED".into(),
        D::Float32 => "FLOAT".into(),
        D::Float64 => "DOUBLE".into(),
        D::Decimal128(p, s) if (1..=38).contains(p) && (0..=30).contains(s) && (*s as u8) <= *p => format!("DECIMAL({p}, {s})"),
        D::Decimal128(p, s) if (1..=38).contains(p) && (31..=38).contains(s) && (*s as u8) <= *p => "VARCHAR(64)".into(),
        D::Date32 => "DATE".into(),
        D::Date64 => "DATETIME(3)".into(),
        D::Time32(_) | D::Time64(_) => "TIME(6)".into(),
        D::Timestamp(_, _) => "DATETIME(6)".into(),
        D::FixedSizeBinary(n) if (1..=255).contains(n) => format!("BINARY({n})"),
        D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_) => "LONGBLOB".into(),
        D::Utf8 | D::LargeUtf8 | D::Utf8View => "TEXT".into(),
        other => return Err(MysqlError::Protocol(format!("unsupported Arrow type for MySQL DDL: {other:?}"))),
    })
}

pub fn render_mysql_create_table_sql(
    db: &str,
    table: &str,
    schema: &Schema,
    pk_columns: &[String],
) -> Result<String, MysqlError> {
    if schema.fields().is_empty() {
        return Err(MysqlError::Protocol("cannot render MySQL CREATE TABLE with 0 columns".into()));
    }
    let (qdb, qtbl) = (quote_mysql_ident(db)?, quote_mysql_ident(table)?);
    let max_pk_chars = (768usize / pk_columns.len().max(1)).clamp(1, 255);
    let max_pk_bytes = (3072usize / pk_columns.len().max(1)).clamp(1, 768);
    let mut inline_row_bytes = 0usize;
    let mut defs = Vec::with_capacity(schema.fields().len() + 1);

    for f in schema.fields() {
        let qn = quote_mysql_ident(f.name())?;
        let is_pk = pk_columns.iter().any(|k| k.eq_ignore_ascii_case(f.name()));
        let mut ty = field_to_mysql_sql(f)?;
        if is_pk {
            if matches!(ty.as_str(), "TEXT" | "LONGTEXT") {
                ty = format!("VARCHAR({max_pk_chars})");
            } else if ty == "LONGBLOB" {
                ty = format!("VARBINARY({max_pk_bytes})");
            } else if let Some(n) = ty.strip_prefix("VARCHAR(").and_then(|r| r.strip_suffix(')')).and_then(|s| s.parse::<usize>().ok()) {
                if n > max_pk_chars {
                    ty = format!("VARCHAR({max_pk_chars})");
                }
            }
        } else if let Some(n) = ty.strip_prefix("VARCHAR(").and_then(|r| r.strip_suffix(')')).and_then(|s| s.parse::<usize>().ok()) {
            if inline_row_bytes + n * 4 > 48_000 {
                ty = "LONGTEXT".into();
            } else {
                inline_row_bytes += n * 4;
            }
        }
        let nn = if is_pk || !f.is_nullable() { " NOT NULL" } else { " NULL" };
        defs.push(format!("{qn} {ty}{nn}"));
    }
    if !pk_columns.is_empty() {
        let mut qpks = Vec::with_capacity(pk_columns.len());
        for pk in pk_columns {
            if !schema.fields().iter().any(|f| f.name().eq_ignore_ascii_case(pk)) {
                return Err(MysqlError::Protocol(format!("PK column '{pk}' missing from MySQL schema")));
            }
            qpks.push(quote_mysql_ident(pk)?);
        }
        defs.push(format!("PRIMARY KEY ({})", qpks.join(", ")));
    }
    Ok(format!("CREATE TABLE IF NOT EXISTS {qdb}.{qtbl} ({}) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4", defs.join(", ")))
}

pub fn render_mysql_alter_table_sql(
    db: &str,
    table: &str,
    target_schema: Option<&Schema>,
    pk_columns: &[String],
    actions: &[ColumnEvolution],
) -> Result<Vec<String>, MysqlError> {
    let (qdb, qtbl) = (quote_mysql_ident(db)?, quote_mysql_ident(table)?);
    let mut stmts = Vec::with_capacity(actions.len());
    let preserve_nullability = |col_name: &str| -> &'static str {
        let is_pk = pk_columns.iter().any(|k| k.eq_ignore_ascii_case(col_name));
        let is_nn = target_schema
            .and_then(|ts| ts.fields().iter().find(|f| f.name().eq_ignore_ascii_case(col_name)))
            .is_some_and(|f| !f.is_nullable());
        if is_pk || is_nn { "NOT NULL" } else { "NULL" }
    };
    for act in actions {
        match act {
            ColumnEvolution::AddColumn { field } => {
                stmts.push(format!("ALTER TABLE {qdb}.{qtbl} ADD COLUMN {} {} NULL", quote_mysql_ident(field.name())?, field_to_mysql_sql(field)?));
            }
            ColumnEvolution::WidenType { name, to, .. } => {
                let nn = preserve_nullability(name);
                let ty = field_to_mysql_sql(&Field::new(name, to.clone(), nn == "NULL"))?;
                stmts.push(format!("ALTER TABLE {qdb}.{qtbl} MODIFY COLUMN {} {ty} {nn}", quote_mysql_ident(name)?));
            }
            ColumnEvolution::WidenLength { name, to, .. } => {
                let nn = preserve_nullability(name);
                let ty = if *to <= 8_000 { format!("VARCHAR({to})") } else { "LONGTEXT".into() };
                stmts.push(format!("ALTER TABLE {qdb}.{qtbl} MODIFY COLUMN {} {ty} {nn}", quote_mysql_ident(name)?));
            }
            ColumnEvolution::RenameColumn { from, to } => {
                stmts.push(format!("ALTER TABLE {qdb}.{qtbl} RENAME COLUMN {} TO {}", quote_mysql_ident(from)?, quote_mysql_ident(to)?));
            }
            ColumnEvolution::RelaxNullable { name } => {
                let f = target_schema
                    .and_then(|ts| ts.fields().iter().find(|f| f.name().eq_ignore_ascii_case(name)))
                    .ok_or_else(|| MysqlError::Protocol(format!("RelaxNullable requires target_schema for '{name}'")))?;
                let ty = field_to_mysql_sql(f)?;
                stmts.push(format!("ALTER TABLE {qdb}.{qtbl} MODIFY COLUMN {} {ty} NULL", quote_mysql_ident(name)?));
            }
            ColumnEvolution::DropColumn { name } => {
                stmts.push(format!("ALTER TABLE {qdb}.{qtbl} DROP COLUMN {}", quote_mysql_ident(name)?));
            }
        }
    }
    Ok(stmts)
}
