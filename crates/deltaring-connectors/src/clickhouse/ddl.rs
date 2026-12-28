//! ClickHouse Schema Reflection, Type Mapping, Auto `CREATE TABLE` (with
//! `SETTINGS non_replicated_deduplication_window = 1000`) & Online `ALTER TABLE` (`clickhouse::ddl`).

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::{ColumnEvolution, TableId, TableSpec};

use crate::clickhouse::{ClickHouseCapabilities, ClickHouseEngine, ClickHouseHttpClient};
use crate::error::LakehouseError;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClickHouseColumnInfo {
    pub name: String,
    pub ch_type: String,
    pub is_in_primary_key: bool,
    pub is_in_sorting_key: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClickHouseTableInfo {
    pub table_id: TableId,
    pub engine: String,
    pub create_table_query: String,
    pub columns: Vec<ClickHouseColumnInfo>,
    pub pk_columns: Vec<String>,
    pub sorting_key_columns: Vec<String>,
    pub schema: SchemaRef,
}

pub(crate) fn validate_ch_ident(ident: &str) -> Result<&str, LakehouseError> {
    if ident.is_empty()
        || ident.len() > 255
        || ident.contains(['`', '\\', '\0', '\r', '\n'])
    {
        return Err(LakehouseError::InvalidInput(format!("invalid ClickHouse identifier '{ident}'")));
    }
    Ok(ident)
}

pub(crate) fn quote_ch_ident(ident: &str) -> Result<String, LakehouseError> {
    Ok(format!("`{}`", validate_ch_ident(ident)?))
}

fn clickhouse_tz_literal(tz: &str) -> Result<&str, LakehouseError> {
    let t = tz.trim();
    if t.eq_ignore_ascii_case("UTC")
        || t.eq_ignore_ascii_case("Etc/UTC")
        || matches!(t, "Z" | "+00:00" | "+00")
        || (t.starts_with(['+', '-']) && t.contains(':'))
    {
        return Ok("UTC");
    }
    if t.is_empty()
        || !t.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'_' | b'-' | b'+'))
    {
        return Err(LakehouseError::InvalidInput(format!("invalid ClickHouse timezone '{tz}'")));
    }
    Ok(t)
}

pub fn arrow_type_to_clickhouse_sql(dt: &DataType, nullable: bool) -> Result<String, LakehouseError> {
    let inner = match dt {
        DataType::Boolean => "Bool".to_string(),
        DataType::Int8 => "Int8".to_string(), DataType::Int16 => "Int16".to_string(),
        DataType::Int32 => "Int32".to_string(), DataType::Int64 => "Int64".to_string(),
        DataType::UInt8 => "UInt8".to_string(), DataType::UInt16 => "UInt16".to_string(),
        DataType::UInt32 => "UInt32".to_string(), DataType::UInt64 => "UInt64".to_string(),
        DataType::Float32 => "Float32".to_string(), DataType::Float64 => "Float64".to_string(),
        DataType::Decimal128(p, s) if (1..=38).contains(p) && *s >= 0 && (*s as u8) <= *p => {
            format!("Decimal({p}, {s})")
        }
        DataType::Decimal256(p, s) if (1..=76).contains(p) && *s >= 0 && (*s as u8) <= *p => {
            format!("Decimal({p}, {s})")
        }
        DataType::Date32 => "Date32".to_string(),
        DataType::Date64 => "DateTime64(3)".to_string(),
        DataType::Timestamp(unit, tz_opt) => {
            let tz_lit = tz_opt.as_deref().filter(|t| !t.trim().is_empty()).map(clickhouse_tz_literal).transpose()?;
            match (unit, tz_lit) {
                (TimeUnit::Second, Some(tz)) => format!("DateTime('{tz}')"),
                (TimeUnit::Second, None) => "DateTime".to_string(),
                (TimeUnit::Millisecond, Some(tz)) => format!("DateTime64(3, '{tz}')"),
                (TimeUnit::Millisecond, None) => "DateTime64(3)".to_string(),
                (TimeUnit::Microsecond, Some(tz)) => format!("DateTime64(6, '{tz}')"),
                (TimeUnit::Microsecond, None) => "DateTime64(6)".to_string(),
                (TimeUnit::Nanosecond, Some(tz)) => format!("DateTime64(9, '{tz}')"),
                (TimeUnit::Nanosecond, None) => "DateTime64(9)".to_string(),
            }
        }
        DataType::Time32(_) | DataType::Time64(_)
        | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        | DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "String".to_string(),
        other => return Err(LakehouseError::InvalidInput(format!("unsupported Arrow type for ClickHouse: {other:?}"))),
    };
    Ok(if nullable { format!("Nullable({inner})") } else { inner })
}

fn arrow_type_comment_clause(dt: &DataType) -> &'static str {
    match dt {
        DataType::Date64 => " COMMENT 'deltaring:date64'",
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => " COMMENT 'deltaring:binary'",
        DataType::Time32(TimeUnit::Second) => " COMMENT 'deltaring:time32_s'",
        DataType::Time32(TimeUnit::Millisecond) => " COMMENT 'deltaring:time32_ms'",
        DataType::Time64(TimeUnit::Microsecond) => " COMMENT 'deltaring:time64_us'",
        DataType::Time64(TimeUnit::Nanosecond) => " COMMENT 'deltaring:time64_ns'",
        _ => "",
    }
}

pub fn clickhouse_type_to_arrow_with_comment(raw: &str, comment: &str) -> Result<(DataType, bool), LakehouseError> {
    let (dt, nullable) = clickhouse_type_to_arrow(raw)?;
    let refined = match comment.trim() {
        "deltaring:binary" if matches!(dt, DataType::Utf8View) => DataType::BinaryView,
        "deltaring:date64" if matches!(dt, DataType::Timestamp(TimeUnit::Millisecond, None) | DataType::Date32) => DataType::Date64,
        "deltaring:time32_s" if matches!(dt, DataType::Utf8View) => DataType::Time32(TimeUnit::Second),
        "deltaring:time32_ms" if matches!(dt, DataType::Utf8View) => DataType::Time32(TimeUnit::Millisecond),
        "deltaring:time64_us" if matches!(dt, DataType::Utf8View) => DataType::Time64(TimeUnit::Microsecond),
        "deltaring:time64_ns" if matches!(dt, DataType::Utf8View) => DataType::Time64(TimeUnit::Nanosecond),
        _ => dt,
    };
    Ok((refined, nullable))
}

fn parse_ch_decimal_type(p: u8, sc: i8) -> Result<DataType, LakehouseError> {
    if !(1..=76).contains(&p) || sc < 0 || (sc as u8) > p {
        return Err(LakehouseError::InvalidInput(format!(
            "invalid ClickHouse Decimal({p}, {sc}): requires 1 <= precision <= 76 and 0 <= scale <= precision"
        )));
    }
    Ok(if p <= 38 { DataType::Decimal128(p, sc) } else { DataType::Decimal256(p, sc) })
}

pub fn clickhouse_type_to_arrow(raw: &str) -> Result<(DataType, bool), LakehouseError> {
    let (mut s, mut nullable) = (raw.trim(), false);
    loop {
        if let Some(inner) = s.strip_prefix("LowCardinality(").and_then(|r| r.strip_suffix(')')) { s = inner.trim(); continue; }
        if let Some(inner) = s.strip_prefix("Nullable(").and_then(|r| r.strip_suffix(')')) { nullable = true; s = inner.trim(); continue; }
        break;
    }
    if let Some(inner) = s.strip_prefix("Decimal(").and_then(|r| r.strip_suffix(')')) {
        let (ps, ss) = inner.split_once(',').ok_or_else(|| LakehouseError::InvalidInput(format!("invalid ClickHouse Decimal type '{s}'")))?;
        let p = ps.trim().parse::<u8>().map_err(|_| LakehouseError::InvalidInput(format!("invalid ClickHouse Decimal precision '{s}'")))?;
        let sc = ss.trim().parse::<i8>().map_err(|_| LakehouseError::InvalidInput(format!("invalid ClickHouse Decimal scale '{s}'")))?;
        return Ok((parse_ch_decimal_type(p, sc)?, nullable));
    }
    for (prefix, prec) in [("Decimal32(", 9u8), ("Decimal64(", 18), ("Decimal128(", 38), ("Decimal256(", 76)] {
        if let Some(inner) = s.strip_prefix(prefix).and_then(|r| r.strip_suffix(')')) {
            let sc = inner.trim().parse::<i8>().map_err(|_| LakehouseError::InvalidInput(format!("invalid ClickHouse Decimal scale '{s}'")))?;
            return Ok((parse_ch_decimal_type(prec, sc)?, nullable));
        }
    }
    if let Some(inner) = s.strip_prefix("DateTime64(").and_then(|r| r.strip_suffix(')')) {
        let mut parts = inner.splitn(2, ',');
        let prec: u32 = parts.next().and_then(|p| p.trim().parse().ok()).unwrap_or(6);
        let tz = parts.next().map(|t| t.trim().trim_matches('\'').trim()).filter(|t| !t.is_empty()).map(Arc::from);
        let unit = match prec { 0 => TimeUnit::Second, 1..=3 => TimeUnit::Millisecond, 4..=6 => TimeUnit::Microsecond, _ => TimeUnit::Nanosecond };
        return Ok((DataType::Timestamp(unit, tz), nullable));
    }
    if let Some(inner) = s.strip_prefix("DateTime(").or_else(|| s.strip_prefix("DateTime32(")).and_then(|r| r.strip_suffix(')')) {
        let tz = Some(inner.trim().trim_matches('\'').trim()).filter(|t| !t.is_empty()).map(Arc::from);
        return Ok((DataType::Timestamp(TimeUnit::Second, tz), nullable));
    }
    if s.starts_with("DateTime") { return Ok((DataType::Timestamp(TimeUnit::Second, None), nullable)); }
    if s.starts_with("FixedString(") || s.starts_with("Enum") { return Ok((DataType::Utf8View, nullable)); }
    let dt = match s {
        "Bool" => DataType::Boolean,
        "Int8" => DataType::Int8, "Int16" => DataType::Int16, "Int32" => DataType::Int32, "Int64" => DataType::Int64,
        "UInt8" => DataType::UInt8, "UInt16" => DataType::UInt16, "UInt32" => DataType::UInt32, "UInt64" => DataType::UInt64,
        "Float32" => DataType::Float32, "Float64" => DataType::Float64,
        "Date" | "Date32" => DataType::Date32,
        _ => DataType::Utf8View,
    };
    Ok((dt, nullable))
}

/// Renders ClickHouse `CREATE TABLE IF NOT EXISTS` using T1 ClickHouse `24+` capabilities.
pub fn render_clickhouse_create_table_sql(
    database: &str,
    table: &str,
    schema: &Schema,
    pk_columns: &[String],
    engine: &ClickHouseEngine,
    order_by_override: &[String],
    non_replicated_dedup_window: u64,
) -> Result<String, LakehouseError> {
    render_clickhouse_create_table_sql_with_caps(
        database, table, schema, pk_columns, engine, order_by_override,
        non_replicated_dedup_window, ClickHouseCapabilities::default(),
    )
}

/// Capability-gated ClickHouse `CREATE TABLE IF NOT EXISTS` renderer.
/// Fails closed on `ReplacingMergeTree` when `!caps.supports_replacing_is_deleted` (`< 23.2`),
/// and omits `SETTINGS non_replicated_deduplication_window` when `< 22.10`.
#[allow(clippy::too_many_arguments)]
pub fn render_clickhouse_create_table_sql_with_caps(
    database: &str,
    table: &str,
    schema: &Schema,
    pk_columns: &[String],
    engine: &ClickHouseEngine,
    order_by_override: &[String],
    non_replicated_dedup_window: u64,
    caps: ClickHouseCapabilities,
) -> Result<String, LakehouseError> {
    let (db, tbl) = (validate_ch_ident(database)?, validate_ch_ident(table)?);
    if schema.fields().is_empty() {
        return Err(LakehouseError::InvalidInput("cannot create ClickHouse table with zero columns".into()));
    }
    if !caps.supports_replacing_is_deleted && matches!(engine, ClickHouseEngine::ReplacingMergeTree { .. }) {
        return Err(LakehouseError::InvalidInput(format!(
            "ClickHouse {} does not support ReplacingMergeTree with is_deleted column; upgrade to ClickHouse >= 23.2 or use CollapsingMergeTree",
            caps.version_display()
        )));
    }
    let order_cols: Vec<String> = if !order_by_override.is_empty() {
        order_by_override.to_vec()
    } else if !pk_columns.is_empty() {
        pk_columns.to_vec()
    } else {
        vec![schema.field(0).name().clone()]
    };

    let mut cols_sql = Vec::with_capacity(schema.fields().len() + 2);
    let mut existing_names = Vec::with_capacity(schema.fields().len());
    let internal_cols = engine.internal_column_names();
    for f in schema.fields() {
        let cname = validate_ch_ident(f.name())?;
        existing_names.push(cname.to_string());
        let non_null_req = order_cols.iter().any(|k| k == cname) || internal_cols.contains(&cname);
        let ch_ty = arrow_type_to_clickhouse_sql(f.data_type(), f.is_nullable() && !non_null_req)?;
        let cmt = arrow_type_comment_clause(f.data_type());
        cols_sql.push(format!("`{cname}` {ch_ty}{cmt}"));
    }

    let engine_clause = match engine {
        ClickHouseEngine::MergeTree => "MergeTree()".to_string(),
        ClickHouseEngine::CollapsingMergeTree { sign_column } => {
            let sc = validate_ch_ident(sign_column)?;
            if !existing_names.iter().any(|n| n == sc) {
                cols_sql.push(format!("`{sc}` Int8"));
            }
            format!("CollapsingMergeTree(`{sc}`)")
        }
        ClickHouseEngine::VersionedCollapsingMergeTree { sign_column, version_column } => {
            let (sc, vc) = (validate_ch_ident(sign_column)?, validate_ch_ident(version_column)?);
            if !existing_names.iter().any(|n| n == sc) {
                cols_sql.push(format!("`{sc}` Int8"));
            }
            if !existing_names.iter().any(|n| n == vc) {
                cols_sql.push(format!("`{vc}` UInt64"));
            }
            format!("VersionedCollapsingMergeTree(`{sc}`, `{vc}`)")
        }
        ClickHouseEngine::ReplacingMergeTree { version_column, is_deleted_column } => {
            let (vc, dc) = (validate_ch_ident(version_column)?, validate_ch_ident(is_deleted_column)?);
            if !existing_names.iter().any(|n| n == vc) {
                cols_sql.push(format!("`{vc}` UInt64"));
            }
            if !existing_names.iter().any(|n| n == dc) {
                cols_sql.push(format!("`{dc}` UInt8"));
            }
            format!("ReplacingMergeTree(`{vc}`, `{dc}`)")
        }
    };

    let order_sql = if order_cols.is_empty() {
        "tuple()".to_string()
    } else {
        let joined = order_cols
            .iter()
            .map(|c| quote_ch_ident(c.as_str()))
            .collect::<Result<Vec<_>, _>>()?
            .join(", ");
        format!("({joined})")
    };
    let settings_sql = if caps.supports_non_replicated_dedup_window {
        format!(" SETTINGS non_replicated_deduplication_window = {non_replicated_dedup_window}")
    } else {
        String::new()
    };
    Ok(format!(
        "CREATE TABLE IF NOT EXISTS `{db}`.`{tbl}` ({}) ENGINE = {engine_clause} ORDER BY {order_sql}{settings_sql}",
        cols_sql.join(", ")
    ))
}

pub fn render_clickhouse_alter_table_sql(
    database: &str, table: &str, existing: Option<&Schema>, actions: &[ColumnEvolution],
) -> Result<Vec<String>, LakehouseError> {
    let (db, tbl) = (validate_ch_ident(database)?, validate_ch_ident(table)?);
    let mut stmts = Vec::with_capacity(actions.len());
    for act in actions {
        match act {
            ColumnEvolution::AddColumn { field } => {
                let c = validate_ch_ident(field.name())?;
                let ty = arrow_type_to_clickhouse_sql(field.data_type(), true)?;
                let cmt = arrow_type_comment_clause(field.data_type());
                stmts.push(format!("ALTER TABLE `{db}`.`{tbl}` ADD COLUMN IF NOT EXISTS `{c}` {ty}{cmt}"));
            }
            ColumnEvolution::WidenType { name, to, .. } => {
                let c = validate_ch_ident(name)?;
                let nullable = existing.and_then(|s| s.field_with_name(c).ok()).is_none_or(|f| f.is_nullable());
                let ty = arrow_type_to_clickhouse_sql(to, nullable)?;
                let cmt = arrow_type_comment_clause(to);
                stmts.push(format!("ALTER TABLE `{db}`.`{tbl}` MODIFY COLUMN `{c}` {ty}{cmt}"));
            }
            ColumnEvolution::WidenLength { .. } => {}
            ColumnEvolution::RenameColumn { from, to } => {
                let (cf, ct) = (validate_ch_ident(from)?, validate_ch_ident(to)?);
                stmts.push(format!("ALTER TABLE `{db}`.`{tbl}` RENAME COLUMN `{cf}` TO `{ct}`"));
            }
            ColumnEvolution::RelaxNullable { name } => {
                let c = validate_ch_ident(name)?;
                if let Some(orig) = existing.and_then(|s| s.field_with_name(c).ok()) {
                    let ty = arrow_type_to_clickhouse_sql(orig.data_type(), true)?;
                    let cmt = arrow_type_comment_clause(orig.data_type());
                    stmts.push(format!("ALTER TABLE `{db}`.`{tbl}` MODIFY COLUMN `{c}` {ty}{cmt}"));
                }
            }
            ColumnEvolution::DropColumn { name } => {
                let c = validate_ch_ident(name)?;
                stmts.push(format!("ALTER TABLE `{db}`.`{tbl}` DROP COLUMN IF EXISTS `{c}`"));
            }
        }
    }
    Ok(stmts)
}

fn esc_sql_lit(s: &str) -> String { s.replace('\\', "\\\\").replace('\'', "\\'") }

pub fn inspect_clickhouse_table(
    client: &mut ClickHouseHttpClient, database: &str, table: &str, hidden_internal_cols: &[&str],
) -> Result<Option<ClickHouseTableInfo>, LakehouseError> {
    let trows = client.query_tsv(&format!(
        "SELECT engine, create_table_query FROM system.tables WHERE database = '{}' AND name = '{}' LIMIT 1",
        esc_sql_lit(database), esc_sql_lit(table)
    ))?;
    let Some(trow) = trows.first() else { return Ok(None); };
    let (engine, create_sql) = (trow.first().cloned().unwrap_or_default(), trow.get(1).cloned().unwrap_or_default());
    let crows = client.query_tsv(&format!(
        "SELECT name, type, is_in_primary_key, is_in_sorting_key, comment FROM system.columns WHERE database = '{}' AND table = '{}' ORDER BY position",
        esc_sql_lit(database), esc_sql_lit(table)
    ))?;
    if crows.is_empty() { return Ok(None); }

    let (mut columns, mut fields, mut pks, mut sort_keys) = (Vec::with_capacity(crows.len()), Vec::new(), Vec::new(), Vec::new());
    for r in crows {
        let (name, ch_type) = (r.first().cloned().unwrap_or_default(), r.get(1).cloned().unwrap_or_default());
        let (is_pk, is_sk) = (r.get(2).is_some_and(|v| v.trim() == "1"), r.get(3).is_some_and(|v| v.trim() == "1"));
        let comment = r.get(4).map(String::as_str).unwrap_or("");
        if is_pk { pks.push(name.clone()); }
        if is_sk { sort_keys.push(name.clone()); }
        if !hidden_internal_cols.iter().any(|h| *h == name) {
            let (dt, nullable) = clickhouse_type_to_arrow_with_comment(&ch_type, comment)?;
            fields.push(Field::new(&name, dt, nullable));
        }
        columns.push(ClickHouseColumnInfo { name, ch_type, is_in_primary_key: is_pk, is_in_sorting_key: is_sk });
    }
    if pks.is_empty() { pks = sort_keys.clone(); }
    Ok(Some(ClickHouseTableInfo {
        table_id: TableId::new(database, table), engine, create_table_query: create_sql,
        columns, pk_columns: pks, sorting_key_columns: sort_keys, schema: Arc::new(Schema::new(fields)),
    }))
}

pub fn table_info_to_spec(info: &ClickHouseTableInfo) -> TableSpec {
    TableSpec::new(info.table_id.clone(), Arc::clone(&info.schema), info.pk_columns.clone())
}

/// Inspects a ClickHouse table's `non_replicated_deduplication_window` (returns `Some((engine, window))`
/// for non-replicated `*MergeTree` tables so `deltaring doctor` warns if `window == 0` per #62).
pub fn query_clickhouse_dedup_window(
    client: &mut ClickHouseHttpClient, database: &str, table: &str,
) -> Result<Option<(String, u64)>, LakehouseError> {
    let rows = client.query_tsv(&format!(
        "SELECT engine, create_table_query FROM system.tables WHERE database = '{}' AND name = '{}' LIMIT 1",
        esc_sql_lit(database), esc_sql_lit(table)
    ))?;
    let Some(row) = rows.first() else { return Ok(None); };
    let (engine, ddl) = (row.first().cloned().unwrap_or_default(), row.get(1).cloned().unwrap_or_default());
    if engine.contains("Replicated") || !engine.contains("MergeTree") { return Ok(None); }
    if let Some(pos) = ddl.find("non_replicated_deduplication_window") {
        let digits: String = ddl[pos + "non_replicated_deduplication_window".len()..]
            .chars().skip_while(|c| !c.is_ascii_digit()).take_while(|c| c.is_ascii_digit()).collect();
        if let Ok(w) = digits.parse::<u64>() { return Ok(Some((engine, w))); }
    }
    let srows = client.query_tsv(
        "SELECT value FROM system.merge_tree_settings WHERE name = 'non_replicated_deduplication_window' LIMIT 1",
    )?;
    let global_w = srows.first().and_then(|r| r.first()).and_then(|v| v.trim().parse::<u64>().ok()).unwrap_or(0);
    Ok(Some((engine, global_w)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_schema() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8View, true),
        ])
    }

    #[test]
    fn create_table_ddl_gates_dedup_window_and_rejects_replacing_under_23_2() {
        let schema = sample_schema();
        let pks = vec!["id".to_string()];
        let col_eng = ClickHouseEngine::CollapsingMergeTree { sign_column: "sign".into() };
        let rep_eng = ClickHouseEngine::ReplacingMergeTree {
            version_column: "_version".into(),
            is_deleted_column: "_is_deleted".into(),
        };

        // 22.8 (< 22.10): CollapsingMergeTree omits SETTINGS non_replicated_deduplication_window
        let c22_8 = ClickHouseCapabilities::from_version_str("22.8.21.38");
        let sql_22_8 = render_clickhouse_create_table_sql_with_caps(
            "testdb", "t", &schema, &pks, &col_eng, &[], 1000, c22_8,
        )
        .unwrap();
        assert!(sql_22_8.contains("ENGINE = CollapsingMergeTree(`sign`)"), "got {sql_22_8}");
        assert!(!sql_22_8.contains("non_replicated_deduplication_window"), "22.8 must omit dedup window: {sql_22_8}");

        // 22.8 & 23.1 (< 23.2): ReplacingMergeTree MUST fail closed with InvalidInput
        for ver in ["22.8.21.38", "22.10.0", "22.12.0", "23.1.9"] {
            let caps = ClickHouseCapabilities::from_version_str(ver);
            let err = render_clickhouse_create_table_sql_with_caps(
                "testdb", "t", &schema, &pks, &rep_eng, &[], 1000, caps,
            )
            .unwrap_err();
            assert!(matches!(err, LakehouseError::InvalidInput(_)), "ver={ver} err={err:?}");
            let msg = err.to_string();
            assert!(msg.contains("23.2") && msg.contains("CollapsingMergeTree"), "ver={ver} msg={msg}");
        }

        // 22.10+: emits SETTINGS non_replicated_deduplication_window = 1000
        let c22_10 = ClickHouseCapabilities::from_version_str("22.10.1.1");
        let sql_22_10 = render_clickhouse_create_table_sql_with_caps(
            "testdb", "t", &schema, &pks, &col_eng, &[], 1000, c22_10,
        )
        .unwrap();
        assert!(sql_22_10.contains("SETTINGS non_replicated_deduplication_window = 1000"), "got {sql_22_10}");

        // 23.2+ and default (24+): ReplacingMergeTree succeeds with SETTINGS
        for caps in [ClickHouseCapabilities::from_version_str("23.2.0"), ClickHouseCapabilities::default()] {
            let sql_rep = render_clickhouse_create_table_sql_with_caps(
                "testdb", "t", &schema, &pks, &rep_eng, &[], 1000, caps,
            )
            .unwrap();
            assert!(sql_rep.contains("ENGINE = ReplacingMergeTree(`_version`, `_is_deleted`)"), "got {sql_rep}");
            assert!(sql_rep.contains("SETTINGS non_replicated_deduplication_window = 1000"), "got {sql_rep}");
        }
    }

    #[test]
    fn validate_and_quote_ch_ident_rejects_backslash_backtick_control_and_overlong() {
        assert_eq!(quote_ch_ident("orders_v2").unwrap(), "`orders_v2`");
        let max_ok = "a".repeat(255);
        assert_eq!(quote_ch_ident(&max_ok).unwrap(), format!("`{max_ok}`"));
        let too_long = "a".repeat(256);
        for bad in ["", "db\\", "a\\b", "t`x", "a\0b", "a\nb", "a\rb", too_long.as_str()] {
            assert!(
                matches!(validate_ch_ident(bad), Err(LakehouseError::InvalidInput(_))),
                "expected InvalidInput for '{bad:?}'"
            );
            assert!(matches!(quote_ch_ident(bad), Err(LakehouseError::InvalidInput(_))));
        }
    }
}
