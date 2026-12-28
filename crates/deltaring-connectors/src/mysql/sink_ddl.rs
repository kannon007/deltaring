//! MySQL & Derivative DDL Renderer (`CREATE TABLE` & Online `ALTER TABLE`).

use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{extract_logical_type, ColumnEvolution, LogicalType};

use super::compat::MysqlServerCapabilities;
use super::source::quote_mysql_ident;
use super::wire::MysqlError;

pub fn field_to_mysql_sql(field: &Field) -> Result<String, MysqlError> {
    field_to_mysql_sql_with_caps(field, MysqlServerCapabilities::default())
}

pub fn field_to_mysql_sql_with_caps(
    field: &Field,
    caps: MysqlServerCapabilities,
) -> Result<String, MysqlError> {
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
            LogicalType::Json | LogicalType::Bson | LogicalType::Variant => {
                if caps.supports_json_type { "JSON" } else { "LONGTEXT" }.into()
            }
            LogicalType::TimeTz => "VARCHAR(64)".into(),
            LogicalType::TimestampLtz => {
                if caps.supports_fsp_temporal { "DATETIME(6)" } else { "DATETIME" }.into()
            }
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
        D::Date64 => if caps.supports_fsp_temporal { "DATETIME(3)" } else { "DATETIME" }.into(),
        D::Time32(_) | D::Time64(_) => if caps.supports_fsp_temporal { "TIME(6)" } else { "TIME" }.into(),
        D::Timestamp(_, _) => if caps.supports_fsp_temporal { "DATETIME(6)" } else { "DATETIME" }.into(),
        D::FixedSizeBinary(n) if (1..=255).contains(n) => format!("BINARY({n})"),
        D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_) => "LONGBLOB".into(),
        D::Utf8 | D::LargeUtf8 | D::Utf8View => "TEXT".into(),
        other => return Err(MysqlError::Protocol(format!("unsupported Arrow type for MySQL DDL: {other:?}"))),
    })
}

fn clamp_mysql_pk_type(mut ty: String, caps: MysqlServerCapabilities, pk_len: usize) -> String {
    let pk_len = pk_len.max(1);
    let max_pk_bytes = (caps.max_index_key_bytes / pk_len).clamp(1, 768);
    let max_pk_chars = ((caps.max_index_key_bytes / 4) / pk_len).clamp(1, 255);
    if matches!(ty.as_str(), "TEXT" | "LONGTEXT") {
        ty = format!("VARCHAR({max_pk_chars})");
    } else if ty == "LONGBLOB" {
        ty = format!("VARBINARY({max_pk_bytes})");
    } else if let Some(n) = ty.strip_prefix("VARCHAR(").and_then(|r| r.strip_suffix(')')).and_then(|s| s.parse::<usize>().ok()) {
        if n > max_pk_chars {
            ty = format!("VARCHAR({max_pk_chars})");
        }
    } else if let Some(n) = ty.strip_prefix("CHAR(").and_then(|r| r.strip_suffix(')')).and_then(|s| s.parse::<usize>().ok()) {
        if n > max_pk_chars {
            ty = format!("CHAR({max_pk_chars})");
        }
    }
    ty
}

pub fn render_mysql_create_table_sql(
    db: &str,
    table: &str,
    schema: &Schema,
    pk_columns: &[String],
) -> Result<String, MysqlError> {
    render_mysql_create_table_sql_with_caps(db, table, schema, pk_columns, MysqlServerCapabilities::default())
}

pub fn render_mysql_create_table_sql_with_caps(
    db: &str,
    table: &str,
    schema: &Schema,
    pk_columns: &[String],
    caps: MysqlServerCapabilities,
) -> Result<String, MysqlError> {
    if schema.fields().is_empty() {
        return Err(MysqlError::Protocol("cannot render MySQL CREATE TABLE with 0 columns".into()));
    }
    let (qdb, qtbl) = (quote_mysql_ident(db)?, quote_mysql_ident(table)?);
    let mut inline_row_bytes = 0usize;
    let mut defs = Vec::with_capacity(schema.fields().len() + 1);

    for f in schema.fields() {
        let qn = quote_mysql_ident(f.name())?;
        let is_pk = pk_columns.iter().any(|k| k.eq_ignore_ascii_case(f.name()));
        let mut ty = field_to_mysql_sql_with_caps(f, caps)?;
        if is_pk {
            ty = clamp_mysql_pk_type(ty, caps, pk_columns.len());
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
    render_mysql_alter_table_sql_with_caps(db, table, target_schema, pk_columns, actions, MysqlServerCapabilities::default())
}

pub fn render_mysql_alter_table_sql_with_caps(
    db: &str,
    table: &str,
    target_schema: Option<&Schema>,
    pk_columns: &[String],
    actions: &[ColumnEvolution],
    caps: MysqlServerCapabilities,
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
    for (idx, act) in actions.iter().enumerate() {
        match act {
            ColumnEvolution::AddColumn { field } => {
                stmts.push(format!(
                    "ALTER TABLE {qdb}.{qtbl} ADD COLUMN {} {} NULL",
                    quote_mysql_ident(field.name())?,
                    field_to_mysql_sql_with_caps(field, caps)?,
                ));
            }
            ColumnEvolution::WidenType { name, to, .. } => {
                let nn = preserve_nullability(name);
                let ty = field_to_mysql_sql_with_caps(&Field::new(name, to.clone(), nn == "NULL"), caps)?;
                stmts.push(format!("ALTER TABLE {qdb}.{qtbl} MODIFY COLUMN {} {ty} {nn}", quote_mysql_ident(name)?));
            }
            ColumnEvolution::WidenLength { name, to, .. } => {
                let nn = preserve_nullability(name);
                let ty = if *to <= 8_000 { format!("VARCHAR({to})") } else { "LONGTEXT".into() };
                stmts.push(format!("ALTER TABLE {qdb}.{qtbl} MODIFY COLUMN {} {ty} {nn}", quote_mysql_ident(name)?));
            }
            ColumnEvolution::RenameColumn { from, to } => {
                let (qfrom, qto) = (quote_mysql_ident(from)?, quote_mysql_ident(to)?);
                if caps.supports_rename_column {
                    stmts.push(format!("ALTER TABLE {qdb}.{qtbl} RENAME COLUMN {qfrom} TO {qto}"));
                } else {
                    let (ty, nn) = resolve_folded_change_def(
                        target_schema, &actions[..idx], from, to, pk_columns, caps,
                    )?;
                    stmts.push(format!("ALTER TABLE {qdb}.{qtbl} CHANGE COLUMN {qfrom} {qto} {ty} {nn}"));
                }
            }
            ColumnEvolution::RelaxNullable { name } => {
                let f = target_schema
                    .and_then(|ts| ts.fields().iter().find(|f| f.name().eq_ignore_ascii_case(name)))
                    .ok_or_else(|| MysqlError::Protocol(format!("RelaxNullable requires target_schema for '{name}'")))?;
                let ty = field_to_mysql_sql_with_caps(f, caps)?;
                stmts.push(format!("ALTER TABLE {qdb}.{qtbl} MODIFY COLUMN {} {ty} NULL", quote_mysql_ident(name)?));
            }
            ColumnEvolution::DropColumn { name } => {
                stmts.push(format!("ALTER TABLE {qdb}.{qtbl} DROP COLUMN {}", quote_mysql_ident(name)?));
            }
        }
    }
    Ok(stmts)
}

struct FoldedColDef {
    name: String,
    field: Field,
    nullable: bool,
    sql_type_override: Option<String>,
}

fn resolve_folded_change_def(
    target_schema: Option<&Schema>,
    prior_actions: &[ColumnEvolution],
    from: &str,
    to: &str,
    pk_columns: &[String],
    caps: MysqlServerCapabilities,
) -> Result<(String, &'static str), MysqlError> {
    let mut cols: Vec<FoldedColDef> = target_schema
        .map(|ts| {
            ts.fields()
                .iter()
                .map(|f| FoldedColDef {
                    name: f.name().clone(),
                    field: f.as_ref().clone(),
                    nullable: f.is_nullable(),
                    sql_type_override: None,
                })
                .collect()
        })
        .unwrap_or_default();
    for prev in prior_actions {
        match prev {
            ColumnEvolution::AddColumn { field } => cols.push(FoldedColDef {
                name: field.name().clone(),
                field: field.clone(),
                nullable: true,
                sql_type_override: None,
            }),
            ColumnEvolution::WidenType { name, to: new_dt, .. } => {
                if let Some(c) = cols.iter_mut().find(|c| c.name.eq_ignore_ascii_case(name)) {
                    let next_f = Field::new(&c.name, new_dt.clone(), c.nullable);
                    c.sql_type_override = Some(field_to_mysql_sql_with_caps(&next_f, caps)?);
                    c.field = next_f;
                }
            }
            ColumnEvolution::WidenLength { name, to: new_len, .. } => {
                if let Some(c) = cols.iter_mut().find(|c| c.name.eq_ignore_ascii_case(name)) {
                    c.sql_type_override = Some(if *new_len <= 8_000 {
                        format!("VARCHAR({new_len})")
                    } else {
                        "LONGTEXT".into()
                    });
                }
            }
            ColumnEvolution::RelaxNullable { name } => {
                if let Some(c) = cols.iter_mut().find(|c| c.name.eq_ignore_ascii_case(name)) {
                    c.nullable = true;
                }
            }
            ColumnEvolution::RenameColumn { from: pf, to: pt } => {
                if let Some(c) = cols.iter_mut().find(|c| c.name.eq_ignore_ascii_case(pf)) {
                    c.name = pt.clone();
                }
            }
            ColumnEvolution::DropColumn { name } => {
                cols.retain(|c| !c.name.eq_ignore_ascii_case(name));
            }
        }
    }
    let col = cols
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(from))
        .or_else(|| cols.iter().find(|c| c.name.eq_ignore_ascii_case(to)))
        .ok_or_else(|| {
            MysqlError::Protocol(format!(
                "CHANGE COLUMN fallback for RenameColumn '{from}' -> '{to}' on {} {}.{}.{} requires column definition in target_schema",
                caps.flavor, caps.version.0, caps.version.1, caps.version.2
            ))
        })?;
    let is_pk = pk_columns
        .iter()
        .any(|k| k.eq_ignore_ascii_case(from) || k.eq_ignore_ascii_case(to));
    let mut ty = match col.sql_type_override {
        Some(ref s) => s.clone(),
        None => field_to_mysql_sql_with_caps(&col.field, caps)?,
    };
    if is_pk {
        ty = clamp_mysql_pk_type(ty, caps, pk_columns.len());
    }
    let nn = if is_pk || !col.nullable { "NOT NULL" } else { "NULL" };
    Ok((ty, nn))
}
