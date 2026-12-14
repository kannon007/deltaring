//! Oracle Database (`PL/SQL`) dialect adapter (`OracleDialect`) with `AS OF SCN` consistent
//! snapshots, keyless `ROWID` range splits, and lossless `XMLTYPE`/`SDO_GEOMETRY`/`INTERVAL` fallback.

use std::collections::HashMap;

use arrow_schema::{DataType, Field, TimeUnit};
use deltaring_connector::{
    extract_logical_type, with_logical_type, ConnectorError, DmlKind, LogicalType, RdbmsDialect,
    SplitDesc, TableSpec,
};

use super::adapter::AdbcDialectExecutor;
use super::{
    build_lex_key_predicate, extract_first_u64, quote_pks_with_case, render_standard_merge,
    validate_oracle_ident, DialectSplitBounds,
};

pub const ORACLE_TYPE_META_KEY: &str = "deltaring:oracle_type";

/// Oracle Database (`PL/SQL`) dialect adapter.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct OracleDialect {
    snapshot_scn: Option<u64>,
}

fn with_oracle_meta(field: Field, raw_type: &str) -> Field {
    let mut meta: HashMap<String, String> = field.metadata().clone().into();
    meta.insert(ORACLE_TYPE_META_KEY.to_string(), raw_type.to_string());
    field.with_metadata(meta)
}

impl OracleDialect {
    pub const fn new() -> Self {
        Self { snapshot_scn: None }
    }

    pub const fn with_snapshot_scn(scn: u64) -> Self {
        Self { snapshot_scn: Some(scn) }
    }

    pub const fn snapshot_scn(&self) -> Option<u64> {
        self.snapshot_scn
    }

    pub const fn query_current_scn_sql() -> &'static str {
        "SELECT CURRENT_SCN FROM V$DATABASE"
    }

    pub const fn query_flashback_scn_sql() -> &'static str {
        "SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER FROM DUAL"
    }

    /// Resolves the current Oracle SCN, trying `V$DATABASE` first and falling back to
    /// `DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER` for read-only non-DBA users.
    pub fn resolve_snapshot_scn(exec: &mut dyn AdbcDialectExecutor) -> Result<u64, ConnectorError> {
        match exec.query_batches(Self::query_current_scn_sql(), None) {
            Ok(batches) => extract_first_u64(&batches, "Oracle CURRENT_SCN"),
            Err(_) => {
                let fb = exec
                    .query_batches(Self::query_flashback_scn_sql(), None)
                    .map_err(|e| Self::map_error(&e.to_string()))?;
                extract_first_u64(&fb, "Oracle DBMS_FLASHBACK SCN")
            }
        }
    }

    /// Maps `ORA-01555` into an explicit actionable non-silent error.
    pub fn map_error(msg: &str) -> ConnectorError {
        if msg.contains("ORA-01555") {
            ConnectorError::Transport(format!(
                "Oracle ORA-01555 snapshot too old: increase UNDO_RETENTION or reduce snapshot window ({msg})"
            ))
        } else {
            ConnectorError::Transport(msg.to_string())
        }
    }

    fn as_of_clause(scn: Option<u64>) -> String {
        match scn {
            Some(s) => format!(" AS OF SCN {s}"),
            None => String::new(),
        }
    }

    fn render_select_projection(&self, spec: &TableSpec) -> Result<String, ConnectorError> {
        let needs_expr = spec.schema.fields().iter().any(|f| {
            f.metadata()
                .get(ORACLE_TYPE_META_KEY)
                .is_some_and(|t| matches!(t.as_str(), "XMLTYPE" | "SDO_GEOMETRY" | "MDSYS.SDO_GEOMETRY"))
        });
        if !needs_expr {
            return Ok("*".to_string());
        }
        let mut exprs = Vec::with_capacity(spec.schema.fields().len());
        for f in spec.schema.fields() {
            let qc = self.quote_ident(f.name())?;
            let expr = match f.metadata().get(ORACLE_TYPE_META_KEY).map(String::as_str) {
                Some("XMLTYPE") => format!("{qc}.getClobVal() AS {qc}"),
                Some("SDO_GEOMETRY" | "MDSYS.SDO_GEOMETRY") => {
                    format!("SDO_UTIL.TO_WKTGEOMETRY({qc}) AS {qc}")
                }
                _ => qc,
            };
            exprs.push(expr);
        }
        Ok(exprs.join(", "))
    }

    pub(crate) fn render_next_split_sql(
        &self,
        spec: &TableSpec,
        has_cursor: bool,
        target_rows: usize,
        fetch_rows: usize,
        override_scn: Option<u64>,
    ) -> Result<String, ConnectorError> {
        let (ns, tbl) = (self.quote_ident(&spec.id.namespace)?, self.quote_ident(&spec.id.name)?);
        let as_of = Self::as_of_clause(override_scn.or(self.snapshot_scn));
        let qpks = quote_pks_with_case(self, spec, true)?;
        let cols = qpks.join(", ");
        let where_clause = if has_cursor {
            let pred = build_lex_key_predicate(&qpks, ">", false, |i| format!(":low{i}"));
            format!("WHERE {pred} ")
        } else {
            String::new()
        };
        Ok(format!(
            "SELECT {cols} FROM {ns}.{tbl}{as_of} {where_clause}ORDER BY {cols} OFFSET {} ROWS FETCH NEXT {} ROWS ONLY",
            target_rows.max(1) - 1,
            fetch_rows.max(1)
        ))
    }

    /// Builds a keyless `ROWID` lookahead split query for heap tables without primary keys.
    pub fn build_rowid_lookahead_split_query(
        &self,
        spec: &TableSpec,
        has_cursor: bool,
        target_rows: usize,
        fetch_rows: usize,
        override_scn: Option<u64>,
    ) -> Result<String, ConnectorError> {
        let (ns, tbl) = (self.quote_ident(&spec.id.namespace)?, self.quote_ident(&spec.id.name)?);
        let as_of = Self::as_of_clause(override_scn.or(self.snapshot_scn));
        let where_clause = if has_cursor { "WHERE ROWID > CHARTOROWID(:low0) " } else { "" };
        Ok(format!(
            "SELECT ROWIDTOCHAR(ROWID) AS \"_rowid\" FROM {ns}.{tbl}{as_of} {where_clause}ORDER BY ROWID OFFSET {} ROWS FETCH NEXT {} ROWS ONLY",
            target_rows.max(1) - 1,
            fetch_rows.max(1)
        ))
    }
}

impl RdbmsDialect for OracleDialect {
    fn dialect_name(&self) -> &'static str {
        "oracle"
    }

    fn quote_ident(&self, ident: &str) -> Result<String, ConnectorError> {
        Ok(format!("\"{}\"", validate_oracle_ident(ident)?))
    }

    fn to_logical_field(
        &self,
        col_name: &str,
        raw_type: &str,
        precision: Option<i32>,
        scale: Option<i32>,
    ) -> Field {
        let t = raw_type.trim().to_ascii_uppercase();
        if t.starts_with("TIMESTAMP") {
            if t.contains("WITH LOCAL TIME ZONE") {
                return with_logical_type(
                    Field::new(col_name, DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true),
                    LogicalType::TimestampLtz,
                );
            }
            if t.contains("WITH TIME ZONE") {
                return Field::new(col_name, DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true);
            }
            return Field::new(col_name, DataType::Timestamp(TimeUnit::Microsecond, None), true);
        }
        if t.starts_with("INTERVAL") {
            return with_oracle_meta(Field::new(col_name, DataType::Utf8View, true), &t);
        }
        let base_t = t.split('(').next().unwrap_or(t.as_str()).trim();
        match base_t {
            "NUMBER" => match (precision, scale) {
                (Some(20), Some(0)) => with_logical_type(
                    Field::new(col_name, DataType::Decimal128(20, 0), true),
                    LogicalType::UInt64,
                ),
                (Some(p), Some(s)) if (1..=38).contains(&p) && (0..=p).contains(&s) => {
                    Field::new(col_name, DataType::Decimal128(p as u8, s as i8), true)
                }
                _ => with_oracle_meta(
                    with_logical_type(
                        Field::new(col_name, DataType::Utf8View, true),
                        LogicalType::DecimalVar,
                    ),
                    "NUMBER",
                ),
            },
            "BINARY_FLOAT" => Field::new(col_name, DataType::Float32, true),
            "BINARY_DOUBLE" | "FLOAT" => Field::new(col_name, DataType::Float64, true),
            "DATE" => Field::new(col_name, DataType::Timestamp(TimeUnit::Second, None), true),
            "VARCHAR2" | "NVARCHAR2" => {
                let base = Field::new(col_name, DataType::Utf8View, true);
                match precision {
                    Some(n) if n > 0 => with_logical_type(base, LogicalType::Varchar(n as u32)),
                    _ => base,
                }
            }
            "CHAR" | "NCHAR" => {
                let base = Field::new(col_name, DataType::Utf8View, true);
                match precision {
                    Some(n) if n > 0 => with_logical_type(base, LogicalType::Char(n as u32)),
                    _ => base,
                }
            }
            "RAW" | "BLOB" | "LONG RAW" => Field::new(col_name, DataType::BinaryView, true),
            "CLOB" | "NCLOB" | "LONG" => Field::new(col_name, DataType::Utf8View, true),
            "XMLTYPE" | "SDO_GEOMETRY" | "MDSYS.SDO_GEOMETRY" | "BFILE" | "ROWID" | "UROWID" => {
                with_oracle_meta(Field::new(col_name, DataType::Utf8View, true), base_t)
            }
            _ => with_oracle_meta(Field::new(col_name, DataType::Utf8View, true), base_t),
        }
    }

    fn render_sql_type(&self, field: &Field) -> Result<String, ConnectorError> {
        if let Some(lt) = extract_logical_type(field) {
            return Ok(match lt {
                LogicalType::Varchar(n) if n <= 4000 => format!("VARCHAR2({n} CHAR)"),
                LogicalType::Varchar(_) => "CLOB".into(),
                LogicalType::Char(n) if n <= 2000 => format!("CHAR({n} CHAR)"),
                LogicalType::Char(_) => "CLOB".into(),
                LogicalType::UInt64 => "NUMBER(20, 0)".into(),
                LogicalType::DecimalVar => "NUMBER".into(),
                LogicalType::Uuid => "VARCHAR2(36 CHAR)".into(),
                LogicalType::TimestampLtz => "TIMESTAMP(6) WITH LOCAL TIME ZONE".into(),
                LogicalType::TimeTz => "VARCHAR2(64 CHAR)".into(),
                _ => "CLOB".into(),
            });
        }
        Ok(match field.data_type() {
            DataType::Boolean => "NUMBER(1)".into(),
            DataType::Int8 | DataType::UInt8 => "NUMBER(3)".into(),
            DataType::Int16 | DataType::UInt16 => "NUMBER(5)".into(),
            DataType::Int32 | DataType::UInt32 => "NUMBER(10)".into(),
            DataType::Int64 => "NUMBER(19)".into(),
            DataType::UInt64 => "NUMBER(20, 0)".into(),
            DataType::Float32 => "BINARY_FLOAT".into(),
            DataType::Float64 => "BINARY_DOUBLE".into(),
            DataType::Decimal128(p, s) => format!("NUMBER({p}, {s})"),
            DataType::Date32 => "DATE".into(),
            DataType::Date64 => "TIMESTAMP(3)".into(),
            DataType::Time32(_) | DataType::Time64(_) => "VARCHAR2(32 CHAR)".into(),
            DataType::Timestamp(_, Some(_)) => "TIMESTAMP(6) WITH TIME ZONE".into(),
            DataType::Timestamp(_, None) => "TIMESTAMP(6)".into(),
            DataType::FixedSizeBinary(n) if *n > 0 && *n <= 2000 => format!("RAW({n})"),
            DataType::Binary | DataType::BinaryView | DataType::LargeBinary => "BLOB".into(),
            _ => "CLOB".into(),
        })
    }

    fn build_next_split_query(
        &self,
        spec: &TableSpec,
        has_cursor: bool,
        target_rows: usize,
    ) -> Result<String, ConnectorError> {
        self.render_next_split_sql(spec, has_cursor, target_rows, 1, None)
    }

    fn build_read_split_query(
        &self,
        spec: &TableSpec,
        split: &SplitDesc,
    ) -> Result<String, ConnectorError> {
        let (ns, tbl) = (self.quote_ident(&spec.id.namespace)?, self.quote_ident(&spec.id.name)?);
        let bounds = DialectSplitBounds::decode_or_full(&split.payload)?;
        let as_of = Self::as_of_clause(bounds.snapshot_scn.or(self.snapshot_scn));
        let proj = self.render_select_projection(spec)?;
        if spec.pk_columns.is_empty() {
            if !bounds.rowid_range {
                return Ok(format!("SELECT {proj} FROM {ns}.{tbl}{as_of}"));
            }
            let mut clauses = Vec::with_capacity(2);
            if bounds.has_lower_excl {
                clauses.push("ROWID > CHARTOROWID(:low0)".to_string());
            }
            if bounds.has_upper_incl {
                clauses.push("ROWID <= CHARTOROWID(:high0)".to_string());
            }
            let where_sql = if clauses.is_empty() {
                String::new()
            } else {
                format!(" WHERE {}", clauses.join(" AND "))
            };
            return Ok(format!("SELECT {proj} FROM {ns}.{tbl}{as_of}{where_sql} ORDER BY ROWID"));
        }
        let qpks = quote_pks_with_case(self, spec, true)?;
        let mut clauses = Vec::with_capacity(2);
        if bounds.has_lower_excl {
            clauses.push(build_lex_key_predicate(&qpks, ">", false, |i| format!(":low{i}")));
        }
        if bounds.has_upper_incl {
            clauses.push(build_lex_key_predicate(&qpks, "<", true, |i| format!(":high{i}")));
        }
        let where_sql = if clauses.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", clauses.join(" AND "))
        };
        Ok(format!("SELECT {proj} FROM {ns}.{tbl}{as_of}{where_sql} ORDER BY {}", qpks.join(", ")))
    }

    fn build_dml_sql(&self, spec: &TableSpec, kind: DmlKind) -> Result<String, ConnectorError> {
        let (ns, tbl) = (self.quote_ident(&spec.id.namespace)?, self.quote_ident(&spec.id.name)?);
        match kind {
            DmlKind::InsertAppend => {
                let cols: Vec<String> = spec
                    .schema
                    .fields()
                    .iter()
                    .map(|f| self.quote_ident(f.name()))
                    .collect::<Result<_, _>>()?;
                let joined = cols.join(", ");
                Ok(format!("INSERT INTO {ns}.{tbl} ({joined}) SELECT {joined} FROM ora$ptt_stage_tmp"))
            }
            DmlKind::DeleteByPk => {
                let qpks = quote_pks_with_case(self, spec, true)?;
                let on = qpks.iter().map(|k| format!("s.{k} = t.{k}")).collect::<Vec<_>>().join(" AND ");
                Ok(format!("DELETE FROM {ns}.{tbl} t WHERE EXISTS (SELECT 1 FROM ora$ptt_stage_tmp s WHERE {on})"))
            }
            DmlKind::UpsertByPk => render_standard_merge(self, spec, "ora$ptt_stage_tmp", false, true),
        }
    }
}
