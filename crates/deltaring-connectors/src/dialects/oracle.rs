//! Oracle Database (`PL/SQL`) thin dialect adapter (`OracleDialect`).

use arrow_schema::{DataType, Field, TimeUnit};
use deltaring_connector::{
    extract_logical_type, with_logical_type, ConnectorError, DmlKind, LogicalType, RdbmsDialect,
    SplitDesc, TableSpec,
};

use super::{
    build_lex_key_predicate, quote_pks_with_case, render_standard_merge, validate_oracle_ident,
    DialectSplitBounds,
};

/// Oracle Database (`PL/SQL`) thin dialect adapter.
#[derive(Copy, Clone, Debug, Default)]
pub struct OracleDialect;

impl OracleDialect {
    pub(crate) fn render_next_split_sql(
        &self,
        spec: &TableSpec,
        has_cursor: bool,
        target_rows: usize,
        fetch_rows: usize,
    ) -> Result<String, ConnectorError> {
        let (ns, tbl) = (self.quote_ident(&spec.id.namespace)?, self.quote_ident(&spec.id.name)?);
        let qpks = quote_pks_with_case(self, spec, true)?;
        let cols = qpks.join(", ");
        let where_clause = if has_cursor {
            let pred = build_lex_key_predicate(&qpks, ">", false, |i| format!(":low{i}"));
            format!("WHERE {pred} ")
        } else {
            String::new()
        };
        Ok(format!(
            "SELECT {cols} FROM {ns}.{tbl} {where_clause}ORDER BY {cols} OFFSET {} ROWS FETCH NEXT {} ROWS ONLY",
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
        // Preserve exact identifier case inside double quotes (allowing `$` and `#`).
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
                _ => with_logical_type(
                    Field::new(col_name, DataType::Utf8View, true),
                    LogicalType::DecimalVar,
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
            _ => Field::new(col_name, DataType::Utf8View, true),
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
        self.render_next_split_sql(spec, has_cursor, target_rows, 1)
    }

    fn build_read_split_query(
        &self,
        spec: &TableSpec,
        split: &SplitDesc,
    ) -> Result<String, ConnectorError> {
        let (ns, tbl) = (self.quote_ident(&spec.id.namespace)?, self.quote_ident(&spec.id.name)?);
        let bounds = DialectSplitBounds::decode_or_full(&split.payload)?;
        if spec.pk_columns.is_empty() {
            return Ok(format!("SELECT * FROM {ns}.{tbl}"));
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
        Ok(format!("SELECT * FROM {ns}.{tbl}{where_sql} ORDER BY {}", qpks.join(", ")))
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
