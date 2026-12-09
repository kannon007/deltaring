//! Thin `RdbmsDialect` Reference Adapters for Traditional Enterprise Databases
//! (`SqlServerDialect` & `OracleDialect`) mounted onto `deltaring-connector::AdbcSqlBridge`.
//!
//! Enforces:
//! - Full composite primary-key lexicographic pagination & `ON` predicates (zero single-PK truncation).
//! - Structured [`DialectSplitBounds`] distinguishing first (`<= high`), middle (`> low AND <= high`),
//!   tail (`> low`), and full-table splits (never generating `pk > NULL`).
//! - Positional ADBC placeholder-to-column expansion ([`align_params_to_sql_placeholders`]) so composite
//!   lexicographic predicates bind 1-to-1 with `adbc_core::Statement::bind`.
//! - Standards-compliant T-SQL & Oracle PL/SQL `MERGE INTO` expanding explicit column names and
//!   excluding `pk_columns` from `UPDATE SET` (preventing Oracle `ORA-38104`).

pub mod adapter;
pub mod enterprise;
mod mssql;
mod oracle;
pub mod sink;

use deltaring_connector::{ConnectorError, RdbmsDialect, TableSpec};
use serde::{Deserialize, Serialize};

pub use adapter::{
    align_params_to_sql_placeholders, execute_adbc_statement_query, AdbcDialectExecutor,
    AdbcDialectSource,
};
pub use enterprise::EnterpriseRdbmsDialect;
pub use mssql::SqlServerDialect;
pub use oracle::OracleDialect;
pub use sink::AdbcDialectSink;

/// Structured split bound descriptor serialized inside [`deltaring_connector::SplitDesc::payload`] for `RdbmsDialect`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DialectSplitBounds {
    pub has_lower_excl: bool,
    pub has_upper_incl: bool,
}

impl DialectSplitBounds {
    pub fn decode_or_full(payload: &[u8]) -> Result<Self, ConnectorError> {
        if payload.is_empty() {
            return Ok(Self { has_lower_excl: false, has_upper_incl: false });
        }
        serde_json::from_slice(payload)
            .map_err(|e| ConnectorError::Protocol(format!("invalid DialectSplitBounds: {e}")))
    }
}

pub(crate) fn validate_mssql_ident(ident: &str) -> Result<&str, ConnectorError> {
    if ident.is_empty()
        || ident.len() > 128
        || !ident
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$' | b'#'))
        || ident.as_bytes()[0].is_ascii_digit()
    {
        return Err(ConnectorError::InvalidInput(format!("unsafe SQL Server identifier '{ident}'")));
    }
    Ok(ident)
}

pub(crate) fn validate_oracle_ident(ident: &str) -> Result<&str, ConnectorError> {
    if ident.is_empty()
        || ident.len() > 128
        || !ident
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$' | b'#'))
        || ident.as_bytes()[0].is_ascii_digit()
    {
        return Err(ConnectorError::InvalidInput(format!("unsafe Oracle SQL identifier '{ident}'")));
    }
    Ok(ident)
}

/// Builds a lexicographic composite key comparison `(k0 > p0) OR (k0 = p0 AND k1 > p1) ...`
/// (with `inclusive = true` appending `OR (k0 = p0 AND ... AND kn = pn)`).
pub(crate) fn build_lex_key_predicate<F>(
    quoted_pks: &[String],
    op: &str,
    inclusive: bool,
    mut param_fn: F,
) -> String
where
    F: FnMut(usize) -> String,
{
    let params: Vec<String> = (0..quoted_pks.len()).map(&mut param_fn).collect();
    let mut disjuncts = Vec::with_capacity(quoted_pks.len() + usize::from(inclusive));
    for i in 0..quoted_pks.len() {
        let mut conj = Vec::with_capacity(i + 1);
        for j in 0..i {
            conj.push(format!("{} = {}", quoted_pks[j], params[j]));
        }
        conj.push(format!("{} {op} {}", quoted_pks[i], params[i]));
        disjuncts.push(format!("({})", conj.join(" AND ")));
    }
    if inclusive {
        let eq_all: Vec<String> = quoted_pks
            .iter()
            .zip(params.iter())
            .map(|(k, p)| format!("{k} = {p}"))
            .collect();
        disjuncts.push(format!("({})", eq_all.join(" AND ")));
    }
    format!("({})", disjuncts.join(" OR "))
}

pub(crate) fn find_col_index_ci(
    schema: &arrow_schema::Schema,
    col_name: &str,
    case_sensitive: bool,
) -> Option<usize> {
    if let Ok(idx) = schema.index_of(col_name) {
        return Some(idx);
    }
    if !case_sensitive {
        return schema.fields().iter().position(|f| f.name().eq_ignore_ascii_case(col_name));
    }
    None
}

pub(crate) fn quote_pks_with_case<D: RdbmsDialect>(
    dialect: &D,
    spec: &TableSpec,
    case_sensitive: bool,
) -> Result<Vec<String>, ConnectorError> {
    if spec.pk_columns.is_empty() {
        return Err(ConnectorError::InvalidInput(format!(
            "{} operation requires non-empty pk_columns on '{}'",
            dialect.dialect_name(),
            spec.id
        )));
    }
    let mut out = Vec::with_capacity(spec.pk_columns.len());
    for pk in &spec.pk_columns {
        let Some(idx) = find_col_index_ci(&spec.schema, pk, case_sensitive) else {
            return Err(ConnectorError::InvalidInput(format!(
                "pk column '{pk}' missing from table schema '{}'",
                spec.id
            )));
        };
        out.push(dialect.quote_ident(spec.schema.field(idx).name())?);
    }
    Ok(out)
}

pub(crate) fn render_standard_merge<D: RdbmsDialect>(
    dialect: &D,
    spec: &TableSpec,
    stage_table: &str,
    trailing_semicolon: bool,
    case_sensitive: bool,
) -> Result<String, ConnectorError> {
    if spec.schema.fields().is_empty() {
        return Err(ConnectorError::InvalidInput("cannot build MERGE for 0-column table".into()));
    }
    let (ns, tbl) = (
        dialect.quote_ident(&spec.id.namespace)?,
        dialect.quote_ident(&spec.id.name)?,
    );
    let qpks = quote_pks_with_case(dialect, spec, case_sensitive)?;
    let is_pk = |name: &str| {
        spec.pk_columns.iter().any(|k| {
            if case_sensitive { k == name } else { k.eq_ignore_ascii_case(name) }
        })
    };
    let on_clause = qpks.iter().map(|k| format!("t.{k} = s.{k}")).collect::<Vec<_>>().join(" AND ");

    let mut all_qcols = Vec::with_capacity(spec.schema.fields().len());
    let mut non_pk_qcols = Vec::new();
    for f in spec.schema.fields() {
        let qc = dialect.quote_ident(f.name())?;
        if !is_pk(f.name()) {
            non_pk_qcols.push(qc.clone());
        }
        all_qcols.push(qc);
    }

    let matched_clause = if non_pk_qcols.is_empty() {
        String::new()
    } else {
        let sets = non_pk_qcols.iter().map(|c| format!("t.{c} = s.{c}")).collect::<Vec<_>>().join(", ");
        format!(" WHEN MATCHED THEN UPDATE SET {sets}")
    };
    let ins_cols = all_qcols.join(", ");
    let ins_vals = all_qcols.iter().map(|c| format!("s.{c}")).collect::<Vec<_>>().join(", ");
    let semi = if trailing_semicolon { ";" } else { "" };
    Ok(format!(
        "MERGE INTO {ns}.{tbl} t USING {stage_table} s ON ({on_clause}){matched_clause} \
         WHEN NOT MATCHED THEN INSERT ({ins_cols}) VALUES ({ins_vals}){semi}"
    ))
}
