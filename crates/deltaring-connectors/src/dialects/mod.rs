//! Thin `RdbmsDialect` Reference Adapters for Traditional Enterprise Databases
//! (`SqlServerDialect` & `OracleDialect`) mounted onto `deltaring-connector` ADBC ports.
//!
//! Enforces:
//! - Full composite primary-key lexicographic pagination & `ON` predicates (zero single-PK truncation).
//! - Structured [`DialectSplitBounds`] distinguishing first (`<= high`), middle (`> low AND <= high`),
//!   tail (`> low`), full-table, Oracle `AS OF SCN` / `ROWID`, and MSSQL `rowversion` incremental splits.
//! - Positional ADBC placeholder-to-column expansion ([`align_params_to_sql_placeholders`]) so composite
//!   lexicographic predicates bind 1-to-1 with `adbc_core::Statement::bind`.
//! - Standards-compliant T-SQL & Oracle PL/SQL `MERGE INTO` expanding explicit column names and
//!   excluding `pk_columns` from `UPDATE SET` (preventing Oracle `ORA-38104`).

pub mod adapter;
pub mod adbc_exec;
pub mod adbc_lob;
pub mod cdc_sidecar;
pub mod cdc_sidecar_sql;
pub mod enterprise;
mod mssql;
mod oracle;
pub mod sink;

use arrow_array::{
    Array, Decimal128Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    StringViewArray, UInt64Array,
};
use deltaring_connector::{ConnectorError, RdbmsDialect, TableSpec};
use serde::{Deserialize, Serialize};

pub use adapter::{
    align_params_to_sql_placeholders, AdbcDialectExecutor, AdbcDialectSource,
};
pub use adbc_exec::{
    apply_lob_size_guard, build_lob_chunk_sql, build_session_prologue_sql, guard_delta_batch_lobs,
    map_adbc_driver_error, AdbcSessionDialectKind, AdbcSessionExecutor, AdbcStmtCacheStats,
    LobGuardedBatch,
};
pub use cdc_sidecar::{
    build_mssql_cdc_poll_sql, build_mssql_cdc_poll_sql_after, build_mssql_ct_poll_sql,
    map_mssql_cdc_operation, map_oracle_logminer_op, serve_rdbms_cdc_sidecar_loop, MssqlCdcCursor,
    MssqlCtCursor, OracleLogMinerCursor, OracleLogMinerOpKind, RdbmsCdcFeed,
};
pub use enterprise::EnterpriseRdbmsDialect;
pub use mssql::{SqlServerDialect, MSSQL_TYPE_META_KEY};
pub use oracle::{OracleDialect, ORACLE_TYPE_META_KEY};
pub use sink::AdbcDialectSink;

/// Structured split bound descriptor serialized inside [`deltaring_connector::SplitDesc::payload`] for `RdbmsDialect`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DialectSplitBounds {
    pub has_lower_excl: bool,
    pub has_upper_incl: bool,
    #[serde(default)]
    pub snapshot_scn: Option<u64>,
    #[serde(default)]
    pub rowid_range: bool,
    #[serde(default)]
    pub rowversion_column: Option<String>,
    #[serde(default)]
    pub rowversion_low: Option<u64>,
    #[serde(default)]
    pub rowversion_high: Option<u64>,
}

impl DialectSplitBounds {
    pub fn pk_bounds(has_lower_excl: bool, has_upper_incl: bool) -> Self {
        Self { has_lower_excl, has_upper_incl, ..Self::default() }
    }

    pub fn decode_or_full(payload: &[u8]) -> Result<Self, ConnectorError> {
        if payload.is_empty() {
            return Ok(Self::default());
        }
        serde_json::from_slice(payload)
            .map_err(|e| ConnectorError::Protocol(format!("invalid DialectSplitBounds: {e}")))
    }
}

pub(crate) fn extract_first_u64(batches: &[RecordBatch], label: &str) -> Result<u64, ConnectorError> {
    let Some(b) = batches.iter().find(|b| b.num_rows() > 0 && b.num_columns() > 0) else {
        return Err(ConnectorError::Protocol(format!("empty result when querying {label}")));
    };
    let col = b.column(0);
    if col.is_null(0) {
        return Err(ConnectorError::Protocol(format!("NULL returned when querying {label}")));
    }
    if let Some(a) = col.as_any().downcast_ref::<UInt64Array>() {
        return Ok(a.value(0));
    }
    if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        return Ok(a.value(0).max(0) as u64);
    }
    if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
        return Ok(i64::from(a.value(0)).max(0) as u64);
    }
    if let Some(a) = col.as_any().downcast_ref::<Decimal128Array>() {
        let non_neg = a.value(0).max(0);
        let scale = a.scale();
        let scaled = if scale > 0 {
            let divisor = 10i128
                .checked_pow(scale as u32)
                .ok_or_else(|| ConnectorError::Protocol(format!("{label} decimal scale out of range")))?;
            non_neg / divisor
        } else if scale < 0 {
            let factor = 10i128
                .checked_pow(u32::from(scale.unsigned_abs()))
                .ok_or_else(|| ConnectorError::Protocol(format!("{label} decimal scale out of range")))?;
            non_neg
                .checked_mul(factor)
                .ok_or_else(|| ConnectorError::Protocol(format!("{label} out of u64 range")))?
        } else {
            non_neg
        };
        return u64::try_from(scaled)
            .map_err(|_| ConnectorError::Protocol(format!("{label} out of u64 range")));
    }
    if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
        let v = a.value(0);
        if v.is_finite() && v >= 0.0 {
            return Ok(v as u64);
        }
    }
    let s = col
        .as_any()
        .downcast_ref::<StringArray>()
        .map(|a| a.value(0))
        .or_else(|| col.as_any().downcast_ref::<StringViewArray>().map(|a| a.value(0)));
    if let Some(txt) = s {
        let trimmed = txt.trim();
        if let Ok(n) = trimmed.parse::<i64>() {
            return Ok(n.max(0) as u64);
        }
        return trimmed
            .parse::<u64>()
            .map_err(|_| ConnectorError::Protocol(format!("non-integer {label}: '{trimmed}'")));
    }
    Err(ConnectorError::Protocol(format!("unsupported {label} column type {:?}", col.data_type())))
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
    let hint = if dialect.dialect_name() == "mssql" { " WITH (HOLDLOCK)" } else { "" };
    let semi = if trailing_semicolon { ";" } else { "" };
    Ok(format!(
        "MERGE INTO {ns}.{tbl}{hint} t USING {stage_table} s ON ({on_clause}){matched_clause} \
         WHEN NOT MATCHED THEN INSERT ({ins_cols}) VALUES ({ins_vals}){semi}"
    ))
}
