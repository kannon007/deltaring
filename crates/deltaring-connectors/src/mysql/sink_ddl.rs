//! MySQL & Derivative DDL Renderer (`CREATE TABLE` & Online `ALTER TABLE`).

use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    extract_logical_type, with_logical_type, ColumnEvolution, LogicalType, LOGICAL_TYPE_META_KEY,
};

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
    let mut cols = init_folded_cols(target_schema, pk_columns);
    let mut stmts = Vec::with_capacity(actions.len());
    for act in actions {
        match act {
            ColumnEvolution::AddColumn { field } => {
                stmts.push(format!(
                    "ALTER TABLE {qdb}.{qtbl} ADD COLUMN {} {} NULL",
                    quote_mysql_ident(field.name())?,
                    field_to_mysql_sql_with_caps(field, caps)?,
                ));
                cols.push(FoldedColDef {
                    name: field.name().clone(),
                    field: field.clone(),
                    nullable: true,
                    is_pk: pk_columns.iter().any(|k| k.eq_ignore_ascii_case(field.name())),
                    sql_type_override: None,
                });
            }
            ColumnEvolution::WidenType { name, to, .. } => {
                let is_pk_name = pk_columns.iter().any(|k| k.eq_ignore_ascii_case(name));
                let col_pos = cols.iter().position(|c| c.name.eq_ignore_ascii_case(name));
                let (is_pk, nullable, next_f) = match col_pos {
                    Some(i) => {
                        let c = &cols[i];
                        let mut meta = c.field.metadata().clone();
                        if extract_logical_type(&c.field).is_some_and(|lt| !mysql_logical_type_compatible(lt, to)) {
                            meta.remove(LOGICAL_TYPE_META_KEY);
                        }
                        let f = Field::new(&c.name, to.clone(), c.nullable).with_metadata(meta);
                        (c.is_pk || is_pk_name, c.nullable, f)
                    }
                    None => (is_pk_name, true, Field::new(name, to.clone(), true)),
                };
                let mut ty = field_to_mysql_sql_with_caps(&next_f, caps)?;
                if is_pk { ty = clamp_mysql_pk_type(ty, caps, pk_columns.len()); }
                let nn = if is_pk || !nullable { "NOT NULL" } else { "NULL" };
                stmts.push(format!("ALTER TABLE {qdb}.{qtbl} MODIFY COLUMN {} {ty} {nn}", quote_mysql_ident(name)?));
                if let Some(i) = col_pos {
                    cols[i].sql_type_override = Some(ty);
                    cols[i].field = next_f;
                    cols[i].is_pk = is_pk;
                }
            }
            ColumnEvolution::WidenLength { name, to, .. } => {
                let is_pk_name = pk_columns.iter().any(|k| k.eq_ignore_ascii_case(name));
                let col_pos = cols.iter().position(|c| c.name.eq_ignore_ascii_case(name));
                let (is_pk, nullable) = match col_pos {
                    Some(i) => (cols[i].is_pk || is_pk_name, cols[i].nullable),
                    None => (is_pk_name, true),
                };
                let mut ty = if *to <= 8_000 { format!("VARCHAR({to})") } else { "LONGTEXT".into() };
                if is_pk { ty = clamp_mysql_pk_type(ty, caps, pk_columns.len()); }
                let nn = if is_pk || !nullable { "NOT NULL" } else { "NULL" };
                stmts.push(format!("ALTER TABLE {qdb}.{qtbl} MODIFY COLUMN {} {ty} {nn}", quote_mysql_ident(name)?));
                if let Some(i) = col_pos {
                    cols[i].sql_type_override = Some(ty);
                    cols[i].field = if *to <= 8_000 {
                        with_logical_type(cols[i].field.clone(), LogicalType::Varchar(*to))
                    } else {
                        let mut meta = cols[i].field.metadata().clone();
                        meta.remove(LOGICAL_TYPE_META_KEY);
                        cols[i].field.clone().with_metadata(meta)
                    };
                    cols[i].is_pk = is_pk;
                }
            }
            ColumnEvolution::RenameColumn { from, to } => {
                let (qfrom, qto) = (quote_mysql_ident(from)?, quote_mysql_ident(to)?);
                let col_pos = cols
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(from))
                    .or_else(|| cols.iter().position(|c| c.name.eq_ignore_ascii_case(to)));
                if caps.supports_rename_column {
                    stmts.push(format!("ALTER TABLE {qdb}.{qtbl} RENAME COLUMN {qfrom} TO {qto}"));
                } else {
                    let i = col_pos.ok_or_else(|| {
                        MysqlError::Protocol(format!(
                            "CHANGE COLUMN fallback for RenameColumn '{from}' -> '{to}' on {} {}.{}.{} requires column definition in target_schema",
                            caps.flavor, caps.version.0, caps.version.1, caps.version.2
                        ))
                    })?;
                    let is_pk = cols[i].is_pk
                        || pk_columns.iter().any(|k| k.eq_ignore_ascii_case(from) || k.eq_ignore_ascii_case(to));
                    let (ty, nn) = format_folded_col_def(&cols[i], is_pk, pk_columns.len(), caps)?;
                    stmts.push(format!("ALTER TABLE {qdb}.{qtbl} CHANGE COLUMN {qfrom} {qto} {ty} {nn}"));
                }
                if let Some(i) = col_pos {
                    cols[i].is_pk = cols[i].is_pk
                        || pk_columns.iter().any(|k| k.eq_ignore_ascii_case(from) || k.eq_ignore_ascii_case(to));
                    cols[i].name = to.clone();
                }
            }
            ColumnEvolution::RelaxNullable { name } => {
                let i = cols
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| MysqlError::Protocol(format!("RelaxNullable requires target_schema for '{name}'")))?;
                let (ty, _) = format_folded_col_def(&cols[i], cols[i].is_pk, pk_columns.len(), caps)?;
                stmts.push(format!("ALTER TABLE {qdb}.{qtbl} MODIFY COLUMN {} {ty} NULL", quote_mysql_ident(name)?));
                cols[i].nullable = true;
            }
            ColumnEvolution::DropColumn { name } => {
                stmts.push(format!("ALTER TABLE {qdb}.{qtbl} DROP COLUMN {}", quote_mysql_ident(name)?));
                cols.retain(|c| !c.name.eq_ignore_ascii_case(name));
            }
        }
    }
    Ok(stmts)
}

struct FoldedColDef {
    name: String,
    field: Field,
    nullable: bool,
    is_pk: bool,
    sql_type_override: Option<String>,
}

fn init_folded_cols(target_schema: Option<&Schema>, pk_columns: &[String]) -> Vec<FoldedColDef> {
    target_schema
        .map(|ts| {
            ts.fields()
                .iter()
                .map(|f| FoldedColDef {
                    name: f.name().clone(),
                    field: f.as_ref().clone(),
                    nullable: f.is_nullable(),
                    is_pk: pk_columns.iter().any(|k| k.eq_ignore_ascii_case(f.name())),
                    sql_type_override: None,
                })
                .collect()
        })
        .unwrap_or_default()
}

fn mysql_logical_type_compatible(lt: LogicalType, to: &DataType) -> bool {
    match lt {
        LogicalType::Varchar(_) | LogicalType::Char(_) | LogicalType::DecimalVar | LogicalType::Uuid => false,
        LogicalType::UInt64 => matches!(to, DataType::UInt64),
        LogicalType::TimestampLtz => matches!(to, DataType::Timestamp(_, Some(_))),
        LogicalType::Json | LogicalType::Bson | LogicalType::Variant | LogicalType::Xml | LogicalType::TimeTz | LogicalType::Inet => {
            matches!(to, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
        }
        LogicalType::Geometry => matches!(
            to,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_)
                | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ),
    }
}

fn format_folded_col_def(
    col: &FoldedColDef,
    is_pk: bool,
    pk_len: usize,
    caps: MysqlServerCapabilities,
) -> Result<(String, &'static str), MysqlError> {
    let mut ty = match col.sql_type_override {
        Some(ref s) => s.clone(),
        None => field_to_mysql_sql_with_caps(&col.field, caps)?,
    };
    if is_pk {
        ty = clamp_mysql_pk_type(ty, caps, pk_len);
    }
    let nn = if is_pk || !col.nullable { "NOT NULL" } else { "NULL" };
    Ok((ty, nn))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r7_rl_1_widen_type_strips_incompatible_logical_meta_and_widen_length_updates_field() {
        let base = Schema::new(vec![
            with_logical_type(Field::new("v", DataType::Utf8, true), LogicalType::Varchar(16)),
            with_logical_type(Field::new("c", DataType::Utf8, true), LogicalType::Char(10)),
            with_logical_type(Field::new("d", DataType::Decimal128(18, 4), true), LogicalType::DecimalVar),
            with_logical_type(Field::new("j", DataType::Utf8, true), LogicalType::Json),
        ]);
        let caps8 = MysqlServerCapabilities::from_handshake("8.0.36");
        let stmts = render_mysql_alter_table_sql_with_caps(
            "db",
            "t",
            Some(&base),
            &[],
            &[
                ColumnEvolution::WidenType { name: "v".into(), from: DataType::Utf8, to: DataType::Utf8View },
                ColumnEvolution::WidenType { name: "c".into(), from: DataType::Utf8, to: DataType::Utf8View },
                ColumnEvolution::WidenType { name: "d".into(), from: DataType::Decimal128(18, 4), to: DataType::Decimal128(38, 4) },
                ColumnEvolution::WidenType { name: "j".into(), from: DataType::Utf8, to: DataType::LargeUtf8 },
            ],
            caps8,
        )
        .unwrap();
        assert_eq!(stmts[0], "ALTER TABLE `db`.`t` MODIFY COLUMN `v` TEXT NULL");
        assert_eq!(stmts[1], "ALTER TABLE `db`.`t` MODIFY COLUMN `c` TEXT NULL");
        assert_eq!(stmts[2], "ALTER TABLE `db`.`t` MODIFY COLUMN `d` DECIMAL(38, 4) NULL");
        assert_eq!(stmts[3], "ALTER TABLE `db`.`t` MODIFY COLUMN `j` JSON NULL");

        let base2 = Schema::new(vec![
            with_logical_type(Field::new("a", DataType::Utf8, false), LogicalType::Varchar(16)),
        ]);
        let stmts57 = render_mysql_alter_table_sql_with_caps(
            "db",
            "t",
            Some(&base2),
            &[],
            &[
                ColumnEvolution::WidenLength { name: "a".into(), from: 16, to: 100 },
                ColumnEvolution::RenameColumn { from: "a".into(), to: "b".into() },
                ColumnEvolution::WidenType { name: "b".into(), from: DataType::Utf8, to: DataType::Utf8View },
            ],
            MysqlServerCapabilities::from_handshake("5.7.44"),
        )
        .unwrap();
        assert_eq!(stmts57[0], "ALTER TABLE `db`.`t` MODIFY COLUMN `a` VARCHAR(100) NOT NULL");
        assert_eq!(stmts57[1], "ALTER TABLE `db`.`t` CHANGE COLUMN `a` `b` VARCHAR(100) NOT NULL");
        assert_eq!(stmts57[2], "ALTER TABLE `db`.`t` MODIFY COLUMN `b` TEXT NOT NULL");
    }
}
