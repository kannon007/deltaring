//! Microsoft SQL Server (`T-SQL`) dialect adapter (`SqlServerDialect`) with `SNAPSHOT` isolation,
//! `MIN_ACTIVE_ROWVERSION() - 1` incremental batch cursors, and lossless XML/spatial/`NVARCHAR(MAX)` fallback.

use std::collections::HashMap;

use arrow_schema::{DataType, Field, TimeUnit};
use deltaring_connector::{
    extract_logical_type, with_logical_type, ConnectorError, DmlKind, LogicalType, RdbmsDialect,
    SplitDesc, TableSpec,
};

use super::adapter::AdbcDialectExecutor;
use super::{
    build_lex_key_predicate, extract_first_u64, quote_pks_with_case, render_standard_merge,
    validate_mssql_ident, DialectSplitBounds,
};

pub const MSSQL_TYPE_META_KEY: &str = "deltaring:mssql_type";

/// Microsoft SQL Server (`T-SQL`) dialect adapter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlServerDialect {
    snapshot_isolation: bool,
    rowversion_column: Option<String>,
}

impl Default for SqlServerDialect {
    fn default() -> Self {
        Self::new()
    }
}

fn with_mssql_meta(field: Field, raw_type: &str) -> Field {
    let mut meta: HashMap<String, String> = field.metadata().clone().into();
    meta.insert(MSSQL_TYPE_META_KEY.to_string(), raw_type.to_string());
    field.with_metadata(meta)
}

impl SqlServerDialect {
    pub const fn new() -> Self {
        Self { snapshot_isolation: true, rowversion_column: None }
    }

    pub fn with_snapshot_isolation(mut self, enabled: bool) -> Self {
        self.snapshot_isolation = enabled;
        self
    }

    pub fn with_rowversion_column(mut self, col: impl Into<String>) -> Self {
        self.rowversion_column = Some(col.into());
        self
    }

    pub const fn snapshot_isolation(&self) -> bool {
        self.snapshot_isolation
    }

    pub fn rowversion_column(&self) -> Option<&str> {
        self.rowversion_column.as_deref()
    }

    pub const fn begin_snapshot_tx_sql() -> &'static str {
        "SET TRANSACTION ISOLATION LEVEL SNAPSHOT; BEGIN TRANSACTION;"
    }

    /// Safe rowversion upper bound SQL (`MIN_ACTIVE_ROWVERSION() - 1`, never raw `@@DBTS`)
    /// so in-flight uncommitted transactions cannot be skipped across incremental batches.
    pub const fn query_safe_rowversion_upper_sql() -> &'static str {
        "SELECT CONVERT(BIGINT, MIN_ACTIVE_ROWVERSION()) - 1 AS safe_rv;"
    }

    pub fn resolve_safe_rowversion_upper(exec: &mut dyn AdbcDialectExecutor) -> Result<u64, ConnectorError> {
        let batches = exec.query_batches(Self::query_safe_rowversion_upper_sql(), None)?;
        extract_first_u64(&batches, "MSSQL MIN_ACTIVE_ROWVERSION() - 1")
    }

    fn render_select_projection(&self, spec: &TableSpec) -> Result<String, ConnectorError> {
        let needs_expr = spec.schema.fields().iter().any(|f| {
            f.metadata()
                .get(MSSQL_TYPE_META_KEY)
                .is_some_and(|t| matches!(t.as_str(), "XML" | "GEOMETRY" | "GEOGRAPHY" | "HIERARCHYID"))
        });
        if !needs_expr {
            return Ok("*".to_string());
        }
        let mut exprs = Vec::with_capacity(spec.schema.fields().len());
        for f in spec.schema.fields() {
            let qc = self.quote_ident(f.name())?;
            let expr = match f.metadata().get(MSSQL_TYPE_META_KEY).map(String::as_str) {
                Some("XML") => format!("CAST({qc} AS NVARCHAR(MAX)) AS {qc}"),
                Some("GEOMETRY" | "GEOGRAPHY") => format!("{qc}.STAsText() AS {qc}"),
                Some("HIERARCHYID") => format!("{qc}.ToString() AS {qc}"),
                _ => qc,
            };
            exprs.push(expr);
        }
        Ok(exprs.join(", "))
    }

    fn rowversion_predicate(&self, rv_col: &str) -> Result<String, ConnectorError> {
        let qrv = self.quote_ident(rv_col)?;
        Ok(format!(
            "{qrv} > CONVERT(BINARY(8), @rv_low) AND {qrv} <= CONVERT(BINARY(8), @rv_high)"
        ))
    }

    pub(crate) fn render_next_split_sql(
        &self,
        spec: &TableSpec,
        has_cursor: bool,
        target_rows: usize,
        fetch_rows: usize,
        rv_col: Option<&str>,
    ) -> Result<String, ConnectorError> {
        let (ns, tbl) = (self.quote_ident(&spec.id.namespace)?, self.quote_ident(&spec.id.name)?);
        let qpks = quote_pks_with_case(self, spec, false)?;
        let cols = qpks.join(", ");
        let mut clauses = Vec::with_capacity(2);
        if let Some(rv) = rv_col {
            clauses.push(self.rowversion_predicate(rv)?);
        }
        if has_cursor {
            clauses.push(build_lex_key_predicate(&qpks, ">", false, |i| format!("@p{}", i + 1)));
        }
        let where_clause = if clauses.is_empty() {
            String::new()
        } else {
            format!("WHERE {} ", clauses.join(" AND "))
        };
        Ok(format!(
            "SELECT {cols} FROM {ns}.{tbl} {where_clause}ORDER BY {cols} OFFSET {} ROWS FETCH NEXT {} ROWS ONLY",
            target_rows.max(1) - 1,
            fetch_rows.max(1)
        ))
    }
}

impl RdbmsDialect for SqlServerDialect {
    fn dialect_name(&self) -> &'static str {
        "mssql"
    }

    fn quote_ident(&self, ident: &str) -> Result<String, ConnectorError> {
        let clean = validate_mssql_ident(ident)?;
        Ok(format!("[{}]", clean.replace(']', "]]")))
    }

    fn to_logical_field(
        &self,
        col_name: &str,
        raw_type: &str,
        precision: Option<i32>,
        scale: Option<i32>,
    ) -> Field {
        let t = raw_type.trim().to_ascii_lowercase();
        let is_max = t.contains("(max)");
        let base_t = t.split('(').next().unwrap_or(t.as_str()).trim();
        match base_t {
            "bit" => Field::new(col_name, DataType::Boolean, true),
            "tinyint" => Field::new(col_name, DataType::UInt8, true),
            "smallint" => Field::new(col_name, DataType::Int16, true),
            "int" => Field::new(col_name, DataType::Int32, true),
            "bigint" => Field::new(col_name, DataType::Int64, true),
            "real" => Field::new(col_name, DataType::Float32, true),
            "float" => Field::new(col_name, DataType::Float64, true),
            "date" => Field::new(col_name, DataType::Date32, true),
            "time" => Field::new(col_name, DataType::Time64(TimeUnit::Microsecond), true),
            "money" => with_mssql_meta(Field::new(col_name, DataType::Decimal128(19, 4), true), "MONEY"),
            "smallmoney" => with_mssql_meta(Field::new(col_name, DataType::Decimal128(10, 4), true), "SMALLMONEY"),
            "decimal" | "numeric" => match (precision, scale) {
                (Some(20), Some(0)) => with_logical_type(
                    Field::new(col_name, DataType::Decimal128(20, 0), true),
                    LogicalType::UInt64,
                ),
                (Some(p), Some(s)) if (1..=38).contains(&p) && (0..=p).contains(&s) => {
                    Field::new(col_name, DataType::Decimal128(p as u8, s as i8), true)
                }
                _ => with_logical_type(
                    Field::new(col_name, DataType::Utf8View, true),
                    LogicalType::DecimalVar,
                ),
            },
            "uniqueidentifier" => with_logical_type(
                Field::new(col_name, DataType::Utf8View, true),
                LogicalType::Uuid,
            ),
            "datetimeoffset" => with_logical_type(
                Field::new(col_name, DataType::Utf8View, true),
                LogicalType::TimestampLtz,
            ),
            "datetime2" | "datetime" | "smalldatetime" => {
                Field::new(col_name, DataType::Timestamp(TimeUnit::Microsecond, None), true)
            }
            "varchar" | "nvarchar" => {
                let base = Field::new(col_name, DataType::Utf8View, true);
                if is_max || precision == Some(-1) {
                    return with_mssql_meta(base, if base_t == "nvarchar" { "NVARCHAR(MAX)" } else { "VARCHAR(MAX)" });
                }
                match precision {
                    Some(n) if n > 0 => with_logical_type(base, LogicalType::Varchar(n as u32)),
                    _ => base,
                }
            }
            "ntext" | "text" => with_mssql_meta(Field::new(col_name, DataType::Utf8View, true), &base_t.to_ascii_uppercase()),
            "char" | "nchar" => {
                let base = Field::new(col_name, DataType::Utf8View, true);
                match precision {
                    Some(n) if n > 0 => with_logical_type(base, LogicalType::Char(n as u32)),
                    _ => base,
                }
            }
            "rowversion" | "timestamp" => with_mssql_meta(Field::new(col_name, DataType::BinaryView, true), "ROWVERSION"),
            "varbinary" | "binary" | "image" => Field::new(col_name, DataType::BinaryView, true),
            "xml" | "geometry" | "geography" | "hierarchyid" | "sql_variant" => {
                with_mssql_meta(Field::new(col_name, DataType::Utf8View, true), &base_t.to_ascii_uppercase())
            }
            _ => with_mssql_meta(Field::new(col_name, DataType::Utf8View, true), &base_t.to_ascii_uppercase()),
        }
    }

    fn render_sql_type(&self, field: &Field) -> Result<String, ConnectorError> {
        if let Some(lt) = extract_logical_type(field) {
            return Ok(match lt {
                LogicalType::Varchar(n) if n <= 4000 => format!("NVARCHAR({n})"),
                LogicalType::Varchar(_) => "NVARCHAR(MAX)".into(),
                LogicalType::Char(n) if n <= 4000 => format!("NCHAR({n})"),
                LogicalType::Char(_) => "NVARCHAR(MAX)".into(),
                LogicalType::UInt64 => "DECIMAL(20, 0)".into(),
                LogicalType::Uuid => "UNIQUEIDENTIFIER".into(),
                LogicalType::TimeTz | LogicalType::TimestampLtz => "DATETIMEOFFSET(6)".into(),
                _ => "NVARCHAR(MAX)".into(),
            });
        }
        Ok(match field.data_type() {
            DataType::Boolean => "BIT".into(),
            DataType::UInt8 => "TINYINT".into(),
            DataType::Int8 | DataType::Int16 => "SMALLINT".into(),
            DataType::UInt16 | DataType::Int32 => "INT".into(),
            DataType::UInt32 | DataType::Int64 => "BIGINT".into(),
            DataType::UInt64 => "DECIMAL(20, 0)".into(),
            DataType::Float32 => "REAL".into(),
            DataType::Float64 => "FLOAT".into(),
            DataType::Decimal128(p, s) => format!("DECIMAL({p}, {s})"),
            DataType::Date32 => "DATE".into(),
            DataType::Date64 => "DATETIME2(3)".into(),
            DataType::Time32(_) | DataType::Time64(_) => "TIME(6)".into(),
            DataType::Timestamp(_, Some(_)) => "DATETIMEOFFSET(6)".into(),
            DataType::Timestamp(_, None) => "DATETIME2(6)".into(),
            DataType::Binary | DataType::BinaryView | DataType::LargeBinary => "VARBINARY(MAX)".into(),
            DataType::FixedSizeBinary(n) if *n > 0 && *n <= 8000 => format!("BINARY({n})"),
            _ => "NVARCHAR(MAX)".into(),
        })
    }

    fn build_next_split_query(
        &self,
        spec: &TableSpec,
        has_cursor: bool,
        target_rows: usize,
    ) -> Result<String, ConnectorError> {
        self.render_next_split_sql(spec, has_cursor, target_rows, 1, self.rowversion_column.as_deref())
    }

    fn build_read_split_query(
        &self,
        spec: &TableSpec,
        split: &SplitDesc,
    ) -> Result<String, ConnectorError> {
        let (ns, tbl) = (self.quote_ident(&spec.id.namespace)?, self.quote_ident(&spec.id.name)?);
        let bounds = DialectSplitBounds::decode_or_full(&split.payload)?;
        let proj = self.render_select_projection(spec)?;
        let rv_col = bounds.rowversion_column.as_deref().or(self.rowversion_column.as_deref());
        let has_rv = rv_col.is_some() && bounds.rowversion_low.is_some() && bounds.rowversion_high.is_some();
        if spec.pk_columns.is_empty() {
            if let Some(rv) = rv_col.filter(|_| has_rv) {
                return Ok(format!(
                    "SELECT {proj} FROM {ns}.{tbl} WHERE {}",
                    self.rowversion_predicate(rv)?
                ));
            }
            return Ok(format!("SELECT {proj} FROM {ns}.{tbl}"));
        }
        let qpks = quote_pks_with_case(self, spec, false)?;
        let mut clauses = Vec::with_capacity(3);
        if let Some(rv) = rv_col.filter(|_| has_rv) {
            clauses.push(self.rowversion_predicate(rv)?);
        }
        if bounds.has_lower_excl {
            clauses.push(build_lex_key_predicate(&qpks, ">", false, |i| format!("@low{i}")));
        }
        if bounds.has_upper_incl {
            clauses.push(build_lex_key_predicate(&qpks, "<", true, |i| format!("@high{i}")));
        }
        let where_sql = if clauses.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", clauses.join(" AND "))
        };
        Ok(format!("SELECT {proj} FROM {ns}.{tbl}{where_sql} ORDER BY {}", qpks.join(", ")))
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
                Ok(format!("INSERT INTO {ns}.{tbl} ({joined}) SELECT {joined} FROM #stage;"))
            }
            DmlKind::DeleteByPk => {
                let qpks = quote_pks_with_case(self, spec, false)?;
                let on = qpks.iter().map(|k| format!("t.{k} = s.{k}")).collect::<Vec<_>>().join(" AND ");
                Ok(format!("DELETE t FROM {ns}.{tbl} t INNER JOIN #stage s ON ({on});"))
            }
            DmlKind::UpsertByPk => render_standard_merge(self, spec, "#stage", true, false),
        }
    }
}
