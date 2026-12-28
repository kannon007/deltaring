//! `LogicalType`-aware StarRocks / Apache Doris DDL Renderer & Reflection Trait (`olap_ddl`).

use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::{
    extract_logical_type, ColumnEvolution, LogicalType, OlapDateGranularitySpec,
    OlapDatePartitionSpec, TableId, LOGICAL_TYPE_META_KEY,
};

pub use crate::olap::olap_source::extract_batch_date_days;

use crate::error::LakehouseError;
use crate::olap::olap_reflect::{parse_olap_describe_table, OlapDescribeRow, OlapKeyModel};

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum OlapDialect {
    StarRocks,
    Doris,
}

impl OlapDialect {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::StarRocks => "starrocks",
            Self::Doris => "doris",
        }
    }
}

/// Pluggable SQL DDL & live catalog reflection executor for StarRocks / Apache Doris FE endpoints.
pub trait OlapDdlExecutor {
    fn execute_ddl(&mut self, sql: &str) -> Result<(), LakehouseError>;
    /// Optional live `DESCRIBE db.table` query returning raw OLAP column metadata rows.
    fn describe_table(
        &mut self,
        _database: &str,
        _table: &str,
    ) -> Result<Option<Vec<OlapDescribeRow>>, LakehouseError> {
        Ok(None)
    }
    /// Optional live `DESCRIBE db.table ALL` reflection returning column rows and exact OLAP key model.
    fn describe_table_with_key_model(
        &mut self,
        database: &str,
        table: &str,
    ) -> Result<Option<(Vec<OlapDescribeRow>, OlapKeyModel)>, LakehouseError> {
        Ok(self.describe_table(database, table)?.map(|rows| (rows, OlapKeyModel::LegacyInfer)))
    }
    /// Optional live `DESCRIBE` reflection preventing restart amnesia (automatically uses [`Self::describe_table`]).
    fn inspect_existing_schema(
        &mut self,
        database: &str,
        table: &str,
    ) -> Result<Option<SchemaRef>, LakehouseError> {
        match self.describe_table(database, table)? {
            Some(rows) => {
                let spec = parse_olap_describe_table(TableId::new(database, table), &rows)?;
                Ok(Some(spec.schema))
            }
            None => Ok(None),
        }
    }
}

fn validate_olap_ident(ident: &str) -> Result<&str, LakehouseError> {
    if ident.is_empty()
        || !ident.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        || ident.as_bytes()[0].is_ascii_digit()
    {
        return Err(LakehouseError::InvalidInput(format!("invalid OLAP SQL identifier '{ident}'")));
    }
    Ok(ident)
}

pub(crate) fn is_valid_olap_hash_or_key_field(f: &Field) -> bool {
    !matches!(f.data_type(), DataType::Float32 | DataType::Float64 | DataType::Binary | DataType::LargeBinary | DataType::BinaryView)
}

/// Maps an Arrow [`Field`] (honoring [`LogicalType`]) to its native StarRocks / Doris SQL column type.
/// When `is_key_or_hash` is true, unbounded strings map to `VARCHAR(1024)` instead of `STRING`
/// because Apache Doris forbids `STRING` in `UNIQUE KEY`, `DUPLICATE KEY`, and `HASH(...)`.
pub fn field_to_olap_sql(
    field: &Field,
    dialect: OlapDialect,
    is_key_or_hash: bool,
) -> Result<String, LakehouseError> {
    if let Some(lt) = extract_logical_type(field) {
        match lt {
            LogicalType::Varchar(n) => return Ok(format!("VARCHAR({})", n.max(1))),
            LogicalType::Char(n) => return Ok(format!("CHAR({})", n.clamp(1, 255))),
            LogicalType::Uuid => return Ok("VARCHAR(64)".into()),
            LogicalType::UInt64 => return Ok("DECIMAL(20, 0)".into()),
            LogicalType::Json | LogicalType::Bson | LogicalType::Variant if !is_key_or_hash => {
                return Ok("JSON".into());
            }
            _ => {}
        }
    }
    if is_key_or_hash
        && matches!(
            field.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
    {
        return Ok("VARCHAR(1024)".into());
    }
    arrow_type_to_olap_sql(field.data_type(), dialect)
}

pub fn arrow_type_to_olap_sql(dt: &DataType, dialect: OlapDialect) -> Result<String, LakehouseError> {
    use DataType as D;
    Ok(match dt {
        D::Boolean => "BOOLEAN".into(),
        D::Int8 => "TINYINT".into(),
        D::Int16 => "SMALLINT".into(),
        D::Int32 | D::UInt8 | D::UInt16 => "INT".into(),
        D::Int64 | D::UInt32 => "BIGINT".into(),
        D::UInt64 => "DECIMAL(20, 0)".into(),
        D::Float32 => "FLOAT".into(),
        D::Float64 => "DOUBLE".into(),
        D::Decimal128(p, s) if (1..=38).contains(p) && *s >= 0 && (*s as u8) <= *p => {
            format!("DECIMAL({p}, {s})")
        }
        D::Date32 | D::Date64 => "DATE".into(),
        D::Timestamp(TimeUnit::Second, _) => "DATETIME".into(),
        D::Timestamp(TimeUnit::Millisecond, _) => match dialect {
            OlapDialect::Doris => "DATETIME(3)".into(),
            OlapDialect::StarRocks => "DATETIME".into(),
        },
        D::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _) => match dialect {
            OlapDialect::Doris => "DATETIME(6)".into(),
            OlapDialect::StarRocks => "DATETIME".into(),
        },
        D::Time32(_) | D::Time64(_) | D::Utf8 | D::LargeUtf8 | D::Utf8View => "STRING".into(),
        D::Binary | D::LargeBinary | D::BinaryView => match dialect {
            OlapDialect::StarRocks => "VARBINARY".into(),
            OlapDialect::Doris => "STRING".into(),
        },
        other => {
            return Err(LakehouseError::InvalidInput(format!(
                "unsupported Arrow DataType for OLAP SQL: {other:?}"
            )));
        }
    })
}

pub fn render_olap_create_table_sql(
    dialect: OlapDialect,
    database: &str,
    table: &str,
    schema: &Schema,
    pk_columns: &[String],
) -> Result<String, LakehouseError> {
    render_olap_create_table_sql_with_partition(dialect, database, table, schema, pk_columns, None)
}

/// Renders StarRocks / Doris `CREATE TABLE` with optional `PARTITION BY RANGE` + dynamic_partition properties.
pub fn render_olap_create_table_sql_with_partition(
    dialect: OlapDialect,
    database: &str,
    table: &str,
    schema: &Schema,
    pk_columns: &[String],
    date_partition: Option<&OlapDatePartitionSpec>,
) -> Result<String, LakehouseError> {
    let (db, tbl) = (validate_olap_ident(database)?, validate_olap_ident(table)?);
    if schema.fields().is_empty() {
        return Err(LakehouseError::InvalidInput(
            "cannot render OLAP CREATE TABLE with zero columns".into(),
        ));
    }
    let mut key_cols: Vec<&str> = Vec::with_capacity(pk_columns.len());
    for k in pk_columns {
        let vk = validate_olap_ident(k)?;
        let f = schema
            .field_with_name(vk)
            .map_err(|_| LakehouseError::InvalidInput(format!("pk column '{vk}' missing from schema")))?;
        if !is_valid_olap_hash_or_key_field(f) {
            return Err(LakehouseError::InvalidInput(format!(
                "pk column '{vk}' type {:?} cannot be an OLAP key",
                f.data_type()
            )));
        }
        key_cols.push(vk);
    }

    let dist_col = if let Some(&first_pk) = key_cols.first() {
        first_pk
    } else {
        schema
            .fields()
            .iter()
            .find(|f| is_valid_olap_hash_or_key_field(f))
            .map(|f| f.name().as_str())
            .ok_or_else(|| {
                LakehouseError::InvalidInput(
                    "keyless OLAP table has no valid non-float/non-binary distribution column".into(),
                )
            })?
    };

    let mut ordered: Vec<&Field> = Vec::with_capacity(schema.fields().len());
    if !key_cols.is_empty() {
        for &k in &key_cols {
            ordered.push(schema.field_with_name(k).expect("validated"));
        }
        for f in schema.fields() {
            if !key_cols.contains(&f.name().as_str()) {
                ordered.push(f.as_ref());
            }
        }
    } else {
        ordered.push(schema.field_with_name(dist_col).expect("validated"));
        for f in schema.fields() {
            if f.name().as_str() != dist_col {
                ordered.push(f.as_ref());
            }
        }
    }

    let mut cols_sql = Vec::with_capacity(ordered.len());
    for f in &ordered {
        let name = validate_olap_ident(f.name())?;
        let is_key = key_cols.contains(&name) || name == dist_col;
        let sql_ty = field_to_olap_sql(f, dialect, is_key)?;
        let null_kw = if key_cols.contains(&name) || !f.is_nullable() { "NOT NULL" } else { "NULL" };
        cols_sql.push(format!("`{name}` {sql_ty} {null_kw}"));
    }

    let key_clause = if key_cols.is_empty() {
        format!("DUPLICATE KEY(`{dist_col}`)")
    } else {
        let joined = key_cols.iter().map(|c| format!("`{c}`")).collect::<Vec<_>>().join(", ");
        match dialect {
            OlapDialect::StarRocks => format!("PRIMARY KEY({joined})"),
            OlapDialect::Doris => format!("UNIQUE KEY({joined})"),
        }
    };
    let mut prop_items: Vec<String> = match dialect {
        OlapDialect::StarRocks => vec![r#""replication_num" = "1""#.into()],
        OlapDialect::Doris if !key_cols.is_empty() => vec![
            r#""enable_unique_key_merge_on_write" = "true""#.into(),
            r#""replication_num" = "1""#.into(),
        ],
        OlapDialect::Doris => vec![r#""replication_num" = "1""#.into()],
    };
    let part_clause = if let Some(dp) = date_partition {
        let pcol = validate_olap_ident(&dp.column)?;
        schema.field_with_name(pcol).map_err(|_| {
            LakehouseError::InvalidInput(format!("OLAP partition column '{pcol}' missing from schema"))
        })?;
        let unit = match dp.granularity {
            OlapDateGranularitySpec::Day => "DAY",
            OlapDateGranularitySpec::Month => "MONTH",
        };
        prop_items.push(r#""dynamic_partition.enable" = "true""#.into());
        prop_items.push(format!(r#""dynamic_partition.time_unit" = "{unit}""#));
        prop_items.push(format!(r#""dynamic_partition.end" = "{}""#, dp.precreate_units.max(1)));
        prop_items.push(r#""dynamic_partition.prefix" = "p""#.into());
        prop_items.push(r#""dynamic_partition.buckets" = "4""#.into());
        if let Some(ret) = dp.retention_units {
            prop_items.push(format!(r#""dynamic_partition.start" = "-{ret}""#));
        }
        format!(" PARTITION BY RANGE(`{pcol}`) ()")
    } else {
        String::new()
    };
    Ok(format!(
        "CREATE TABLE IF NOT EXISTS `{db}`.`{tbl}` ({}) {}{part_clause} DISTRIBUTED BY HASH(`{dist_col}`) BUCKETS AUTO PROPERTIES ({})",
        cols_sql.join(", "),
        key_clause,
        prop_items.join(", ")
    ))
}

/// Detects StarRocks / Doris Stream Load missing-partition errors that can be healed via `ALTER TABLE ADD PARTITION`.
pub fn is_missing_partition_error(msg: &str) -> bool {
    let low = msg.to_ascii_lowercase();
    low.contains("no partition for this tuple")
        || low.contains("partition not found")
        || low.contains("has no partition")
}

/// Renders `ALTER TABLE ... ADD PARTITION IF NOT EXISTS` for a single day or month boundary.
pub fn render_olap_add_date_partition_sql(
    database: &str,
    table: &str,
    granularity: OlapDateGranularitySpec,
    date_days: i64,
) -> Result<String, LakehouseError> {
    let (db, tbl) = (validate_olap_ident(database)?, validate_olap_ident(table)?);
    let (y, m, d) = crate::olap::olap_source::olap_civil_from_days(date_days);
    match granularity {
        OlapDateGranularitySpec::Day => {
            let (ny, nm, nd) = crate::olap::olap_source::olap_civil_from_days(date_days + 1);
            Ok(format!(
                "ALTER TABLE `{db}`.`{tbl}` ADD PARTITION IF NOT EXISTS `p{y:04}{m:02}{d:02}` \
                 VALUES [(\"{y:04}-{m:02}-{d:02}\"), (\"{ny:04}-{nm:02}-{nd:02}\"))"
            ))
        }
        OlapDateGranularitySpec::Month => {
            let (ny, nm) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
            Ok(format!(
                "ALTER TABLE `{db}`.`{tbl}` ADD PARTITION IF NOT EXISTS `p{y:04}{m:02}` \
                 VALUES [(\"{y:04}-{m:02}-01\"), (\"{ny:04}-{nm:02}-01\"))"
            ))
        }
    }
}

fn logical_type_compatible(lt: LogicalType, to: &DataType) -> bool {
    match lt {
        LogicalType::Varchar(_) | LogicalType::Char(_) | LogicalType::Uuid => false,
        LogicalType::UInt64 => matches!(to, DataType::UInt64),
        LogicalType::Json | LogicalType::Bson | LogicalType::Variant => {
            matches!(to, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
        }
        _ => true,
    }
}

pub fn render_olap_alter_table_sql(
    dialect: OlapDialect,
    database: &str,
    table: &str,
    existing: Option<&Schema>,
    actions: &[ColumnEvolution],
) -> Result<Vec<String>, LakehouseError> {
    render_olap_alter_table_sql_with_keys(dialect, database, table, existing, &[], actions)
}

/// Renders online OLAP `ALTER TABLE` statements, preserving `VARCHAR(1024)` for Doris/StarRocks
/// key or hash columns and dropping incompatible `LogicalType` metadata on `WidenType`.
fn find_field_ci<'a>(existing: Option<&'a Schema>, name: &str) -> Option<&'a Field> {
    existing?.fields().iter().find(|f| f.name().eq_ignore_ascii_case(name)).map(std::sync::Arc::as_ref)
}

pub fn render_olap_alter_table_sql_with_keys(
    dialect: OlapDialect,
    database: &str,
    table: &str,
    existing: Option<&Schema>,
    key_or_hash_cols: &[String],
    actions: &[ColumnEvolution],
) -> Result<Vec<String>, LakehouseError> {
    let (db, tbl) = (validate_olap_ident(database)?, validate_olap_ident(table)?);
    let is_key = |col: &str| key_or_hash_cols.iter().any(|k| k.eq_ignore_ascii_case(col));
    let mut stmts = Vec::with_capacity(actions.len());
    for act in actions {
        match act {
            ColumnEvolution::AddColumn { field } => {
                let name = validate_olap_ident(field.name())?;
                let sql_ty = field_to_olap_sql(field, dialect, false)?;
                stmts.push(format!("ALTER TABLE `{db}`.`{tbl}` ADD COLUMN `{name}` {sql_ty} NULL"));
            }
            ColumnEvolution::WidenType { name, to, .. } => {
                let cname = validate_olap_ident(name)?;
                let orig = find_field_ci(existing, cname);
                let mut tmp = Field::new(cname, to.clone(), orig.is_none_or(|f| f.is_nullable()));
                if let Some(o) = orig {
                    let mut meta = o.metadata().clone();
                    if extract_logical_type(o).is_some_and(|lt| !logical_type_compatible(lt, to)) {
                        meta.remove(LOGICAL_TYPE_META_KEY);
                    }
                    tmp.set_metadata(meta);
                }
                let sql_ty = field_to_olap_sql(&tmp, dialect, is_key(cname))?;
                let null_kw = if tmp.is_nullable() { "NULL" } else { "NOT NULL" };
                stmts.push(format!("ALTER TABLE `{db}`.`{tbl}` MODIFY COLUMN `{cname}` {sql_ty} {null_kw}"));
            }
            ColumnEvolution::WidenLength { name, to, .. } => {
                let cname = validate_olap_ident(name)?;
                if is_key(cname) && *to > 65_533 {
                    return Err(LakehouseError::InvalidInput(format!("cannot widen OLAP key/hash column '{cname}' to {to} (> 65533; STRING forbidden)")));
                }
                let ty = if *to > 65_533 { "STRING".into() } else { format!("VARCHAR({to})") };
                let null_kw = if find_field_ci(existing, cname).is_none_or(|f| f.is_nullable()) { "NULL" } else { "NOT NULL" };
                stmts.push(format!("ALTER TABLE `{db}`.`{tbl}` MODIFY COLUMN `{cname}` {ty} {null_kw}"));
            }
            ColumnEvolution::RenameColumn { from, to } => {
                let (c_from, c_to) = (validate_olap_ident(from)?, validate_olap_ident(to)?);
                stmts.push(format!("ALTER TABLE `{db}`.`{tbl}` RENAME COLUMN `{c_from}` `{c_to}`"));
            }
            ColumnEvolution::RelaxNullable { name } => {
                let cname = validate_olap_ident(name)?;
                let orig = find_field_ci(existing, cname).ok_or_else(|| {
                    LakehouseError::InvalidInput(format!("RelaxNullable column '{cname}' missing from existing schema"))
                })?;
                let sql_ty = field_to_olap_sql(orig, dialect, is_key(cname))?;
                stmts.push(format!("ALTER TABLE `{db}`.`{tbl}` MODIFY COLUMN `{cname}` {sql_ty} NULL"));
            }
            ColumnEvolution::DropColumn { name } => {
                let cname = validate_olap_ident(name)?;
                stmts.push(format!("ALTER TABLE `{db}`.`{tbl}` DROP COLUMN `{cname}`"));
            }
        }
    }
    Ok(stmts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doris_keyless_duplicate_key_omits_merge_on_write_property() {
        let schema = Schema::new(vec![
            Field::new("ts", DataType::Int64, false),
            Field::new("msg", DataType::Utf8View, true),
        ]);
        let keyless = render_olap_create_table_sql(OlapDialect::Doris, "db", "logs", &schema, &[]).unwrap();
        assert!(keyless.contains("DUPLICATE KEY(`ts`)"), "got {keyless}");
        assert!(!keyless.contains("enable_unique_key_merge_on_write"), "keyless Doris must omit MOW: {keyless}");

        let keyed = render_olap_create_table_sql(OlapDialect::Doris, "db", "users", &schema, &["ts".into()]).unwrap();
        assert!(keyed.contains("UNIQUE KEY(`ts`)"), "got {keyed}");
        assert!(keyed.contains("enable_unique_key_merge_on_write"), "keyed Doris must emit MOW: {keyed}");
    }

    #[test]
    fn starrocks_vs_doris_datetime_precision_ddl() {
        use std::sync::Arc;

        for (unit, doris_expected) in [
            (TimeUnit::Second, "DATETIME"),
            (TimeUnit::Millisecond, "DATETIME(3)"),
            (TimeUnit::Microsecond, "DATETIME(6)"),
            (TimeUnit::Nanosecond, "DATETIME(6)"),
        ] {
            let dt_naive = DataType::Timestamp(unit, None);
            let dt_utc = DataType::Timestamp(unit, Some(Arc::from("UTC")));
            assert_eq!(arrow_type_to_olap_sql(&dt_naive, OlapDialect::StarRocks).unwrap(), "DATETIME");
            assert_eq!(arrow_type_to_olap_sql(&dt_utc, OlapDialect::StarRocks).unwrap(), "DATETIME");
            assert_eq!(arrow_type_to_olap_sql(&dt_naive, OlapDialect::Doris).unwrap(), doris_expected);
            assert_eq!(arrow_type_to_olap_sql(&dt_utc, OlapDialect::Doris).unwrap(), doris_expected);
        }

        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("ts_s", DataType::Timestamp(TimeUnit::Second, None), true),
            Field::new("ts_ms", DataType::Timestamp(TimeUnit::Millisecond, None), true),
            Field::new("ts_us", DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))), false),
            Field::new("ts_ns", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
        ]);
        let sr_ddl = render_olap_create_table_sql(
            OlapDialect::StarRocks,
            "analytics",
            "events",
            &schema,
            &["id".into()],
        )
        .unwrap();
        assert!(sr_ddl.contains("`ts_s` DATETIME NULL"), "got {sr_ddl}");
        assert!(sr_ddl.contains("`ts_ms` DATETIME NULL"), "got {sr_ddl}");
        assert!(sr_ddl.contains("`ts_us` DATETIME NOT NULL"), "got {sr_ddl}");
        assert!(sr_ddl.contains("`ts_ns` DATETIME NULL"), "got {sr_ddl}");
        assert!(!sr_ddl.contains("DATETIME("), "StarRocks must never emit DATETIME(n): {sr_ddl}");

        let doris_ddl = render_olap_create_table_sql(
            OlapDialect::Doris,
            "analytics",
            "events",
            &schema,
            &["id".into()],
        )
        .unwrap();
        assert!(doris_ddl.contains("`ts_s` DATETIME NULL"), "got {doris_ddl}");
        assert!(doris_ddl.contains("`ts_ms` DATETIME(3) NULL"), "got {doris_ddl}");
        assert!(doris_ddl.contains("`ts_us` DATETIME(6) NOT NULL"), "got {doris_ddl}");
        assert!(doris_ddl.contains("`ts_ns` DATETIME(6) NULL"), "got {doris_ddl}");
    }

    #[test]
    fn r7_rl_5_widen_length_over_65533_rejects_key_and_allows_non_key() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("payload", DataType::Utf8, true),
        ]);
        let key_err = render_olap_alter_table_sql_with_keys(
            OlapDialect::Doris,
            "db",
            "tbl",
            Some(&schema),
            &["ID".into()],
            &[ColumnEvolution::WidenLength { name: "id".into(), from: 64, to: 70_000 }],
        );
        assert!(matches!(key_err, Err(LakehouseError::InvalidInput(_))), "expected InvalidInput, got {key_err:?}");

        let ok = render_olap_alter_table_sql_with_keys(
            OlapDialect::Doris,
            "db",
            "tbl",
            Some(&schema),
            &["id".into()],
            &[ColumnEvolution::WidenLength { name: "payload".into(), from: 64, to: 70_000 }],
        )
        .unwrap();
        assert_eq!(ok, vec!["ALTER TABLE `db`.`tbl` MODIFY COLUMN `payload` STRING NULL"]);
    }
}
