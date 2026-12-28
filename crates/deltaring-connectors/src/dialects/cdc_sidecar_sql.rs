//! Oracle LogMiner & SQL Server CDC/Change Tracking Cursor & Polling SQL Builders
//! (`deltaring-connectors::dialects::cdc_sidecar_sql`).

#![forbid(unsafe_code)]

use deltaring_connector::{ConnectorError, OpaqueCursor, RowKind, TableId, TableSpec};

use super::{validate_mssql_ident, validate_oracle_ident};

/// Bijective Oracle LogMiner CDC cursor (`ora_lm:<scn>:<rs_id>:<ssn>`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OracleLogMinerCursor {
    pub scn: u64,
    pub rs_id: String,
    pub ssn: u32,
}

impl OracleLogMinerCursor {
    pub fn new(scn: u64, rs_id: impl Into<String>, ssn: u32) -> Result<Self, ConnectorError> {
        let rs_id = rs_id.into().trim().to_string();
        validate_safe_cursor_token(&rs_id, "Oracle LogMiner rs_id")?;
        Ok(Self { scn, rs_id, ssn })
    }

    pub fn encode_opaque(&self) -> OpaqueCursor {
        OpaqueCursor::opaque_token(format!("ora_lm:{}:{}:{}", self.scn, self.rs_id, self.ssn).into_bytes())
    }

    pub fn decode_opaque(cur: &OpaqueCursor) -> Result<Self, ConnectorError> {
        let s = std::str::from_utf8(cur.raw_bytes())
            .map_err(|_| ConnectorError::Protocol("OracleLogMinerCursor must be valid UTF-8".into()))?;
        let rest = s
            .strip_prefix("ora_lm:")
            .ok_or_else(|| ConnectorError::Protocol(format!("invalid OracleLogMinerCursor '{s}'")))?;
        let mut parts = rest.splitn(3, ':');
        let (Some(scn_s), Some(rs_id), Some(ssn_s)) = (parts.next(), parts.next(), parts.next()) else {
            return Err(ConnectorError::Protocol(format!("truncated OracleLogMinerCursor '{s}'")));
        };
        let scn = scn_s
            .parse::<u64>()
            .map_err(|_| ConnectorError::Protocol(format!("invalid scn '{scn_s}'")))?;
        let ssn = ssn_s
            .parse::<u32>()
            .map_err(|_| ConnectorError::Protocol(format!("invalid ssn '{ssn_s}'")))?;
        Self::new(scn, rs_id, ssn)
    }

    /// Builds a strict validated `V$LOGMNR_CONTENTS` polling query (`OPERATION_CODE 1/2/3/6/7/36`),
    /// using `TRIM(RS_ID)` so Oracle `CHAR(32)` trailing spaces never corrupt cursor ordering.
    pub fn build_logminer_poll_sql(&self, tables: &[TableId], max_rows: usize) -> Result<String, ConnectorError> {
        if tables.is_empty() {
            return Err(ConnectorError::InvalidInput("LogMiner poll requires >= 1 table".into()));
        }
        let mut filters = Vec::with_capacity(tables.len());
        for t in tables {
            let owner = validate_oracle_ident(&t.namespace)?;
            let name = validate_oracle_ident(&t.name)?;
            filters.push(format!("(SEG_OWNER = '{owner}' AND TABLE_NAME = '{name}')"));
        }
        let rs_esc = self.rs_id.trim().replace('\'', "''");
        Ok(format!(
            "SELECT SCN, TRIM(RS_ID) AS RS_ID, SSN, XIDUSN, XIDSLT, XIDSQN, OPERATION_CODE, SEG_OWNER, TABLE_NAME, SQL_REDO, TIMESTAMP \
             FROM V$LOGMNR_CONTENTS \
             WHERE ((SCN > {}) OR (SCN = {} AND (TRIM(RS_ID) > '{}' OR (TRIM(RS_ID) = '{}' AND SSN > {})))) \
             AND (OPERATION_CODE IN (6, 7, 36) OR (OPERATION_CODE IN (1, 2, 3) AND ({}))) \
             ORDER BY SCN, TRIM(RS_ID), SSN FETCH NEXT {} ROWS ONLY",
            self.scn, self.scn, rs_esc, rs_esc, self.ssn, filters.join(" OR "), max_rows.max(1)
        ))
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum OracleLogMinerOpKind { Begin, Data(RowKind), Commit, Abort }

/// Maps Oracle `V$LOGMNR_CONTENTS.OPERATION_CODE` (`1/2/3/6/7/36`) to engine CDC op semantics.
pub fn map_oracle_logminer_op(op_code: u32) -> Option<OracleLogMinerOpKind> {
    match op_code {
        1 => Some(OracleLogMinerOpKind::Data(RowKind::Insert)),
        2 => Some(OracleLogMinerOpKind::Data(RowKind::Delete)),
        3 => Some(OracleLogMinerOpKind::Data(RowKind::UpdateAfter)),
        6 => Some(OracleLogMinerOpKind::Begin),
        7 => Some(OracleLogMinerOpKind::Commit),
        36 => Some(OracleLogMinerOpKind::Abort),
        _ => None,
    }
}

/// Bijective SQL Server CDC cursor (`mssql_cdc:<lsn_hex>:<seqval_hex>`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MssqlCdcCursor {
    pub lsn_hex: String,
    pub seqval_hex: String,
}

impl MssqlCdcCursor {
    pub fn new(lsn_hex: impl Into<String>, seqval_hex: impl Into<String>) -> Result<Self, ConnectorError> {
        Ok(Self {
            lsn_hex: validate_binary10_lsn_hex(&lsn_hex.into(), "MSSQL CDC lsn_hex")?,
            seqval_hex: validate_binary10_lsn_hex(&seqval_hex.into(), "MSSQL CDC seqval_hex")?,
        })
    }

    pub fn encode_opaque(&self) -> OpaqueCursor {
        OpaqueCursor::opaque_token(format!("mssql_cdc:{}:{}", self.lsn_hex, self.seqval_hex).into_bytes())
    }

    pub fn decode_opaque(cur: &OpaqueCursor) -> Result<Self, ConnectorError> {
        let s = std::str::from_utf8(cur.raw_bytes())
            .map_err(|_| ConnectorError::Protocol("MssqlCdcCursor must be valid UTF-8".into()))?;
        let rest = s
            .strip_prefix("mssql_cdc:")
            .ok_or_else(|| ConnectorError::Protocol(format!("invalid MssqlCdcCursor '{s}'")))?;
        let (lsn, seq) = rest
            .split_once(':')
            .ok_or_else(|| ConnectorError::Protocol(format!("truncated MssqlCdcCursor '{s}'")))?;
        Self::new(lsn, seq)
    }

    /// Builds a validated SQL Server CDC poll strictly after `(self.lsn_hex, self.seqval_hex)` up to `to_lsn_hex`.
    pub fn build_poll_sql(&self, capture_instance: &str, to_lsn_hex: &str) -> Result<String, ConnectorError> {
        build_mssql_cdc_poll_sql_after(capture_instance, self, to_lsn_hex)
    }
}

/// Maps SQL Server `cdc.fn_cdc_get_all_changes_*` `__$operation` (`1..=4`) to [`RowKind`].
pub fn map_mssql_cdc_operation(operation: i32) -> Option<RowKind> {
    match operation {
        1 => Some(RowKind::Delete),
        2 => Some(RowKind::Insert),
        3 => Some(RowKind::UpdateBefore),
        4 => Some(RowKind::UpdateAfter),
        _ => None,
    }
}

/// Builds a SQL Server retention check query comparing `from_lsn_hex` against
/// `sys.fn_cdc_get_min_lsn` so callers enforcing strict gap detection can detect purged LSNs
/// before polling with [`build_mssql_cdc_poll_sql`] or [`build_mssql_cdc_poll_sql_after`].
pub fn build_mssql_cdc_min_lsn_check_sql(
    capture_instance: &str,
    from_lsn_hex: &str,
) -> Result<String, ConnectorError> {
    let ci = validate_mssql_ident(capture_instance)?;
    let from = validate_binary10_lsn_hex(from_lsn_hex, "from_lsn_hex")?;
    Ok(format!(
        "SELECT sys.fn_cdc_get_min_lsn(N'{ci}') AS min_lsn, \
         CASE WHEN sys.fn_cdc_get_min_lsn(N'{ci}') IS NULL OR 0x{from} < sys.fn_cdc_get_min_lsn(N'{ci}') \
         THEN 1 ELSE 0 END AS lsn_purged;"
    ))
}

/// Builds a validated SQL Server `cdc.fn_cdc_get_all_changes_<capture_instance>` polling query.
///
/// Note: clamps `from_lsn < min_lsn` to `sys.fn_cdc_get_min_lsn` to prevent SQL Server Error 313.
/// Callers enforcing strict gap detection MUST invoke [`build_mssql_cdc_min_lsn_check_sql`] before
/// polling.
pub fn build_mssql_cdc_poll_sql(
    capture_instance: &str,
    from_lsn_hex: &str,
    to_lsn_hex: &str,
) -> Result<String, ConnectorError> {
    let ci = validate_mssql_ident(capture_instance)?;
    let from = validate_binary10_lsn_hex(from_lsn_hex, "from_lsn_hex")?;
    let to = validate_binary10_lsn_hex(to_lsn_hex, "to_lsn_hex")?;
    Ok(format!(
        "DECLARE @dr_min_lsn BINARY(10) = sys.fn_cdc_get_min_lsn(N'{ci}'); \
         DECLARE @dr_from_lsn BINARY(10) = CASE WHEN 0x{from} < @dr_min_lsn THEN @dr_min_lsn ELSE 0x{from} END; \
         DECLARE @dr_to_lsn BINARY(10) = 0x{to}; \
         IF @dr_min_lsn IS NOT NULL AND @dr_from_lsn <= @dr_to_lsn \
         SELECT * FROM cdc.[fn_cdc_get_all_changes_{ci}](@dr_from_lsn, @dr_to_lsn, N'all update old') \
         ORDER BY __$start_lsn, __$seqval;"
    ))
}

/// Builds a validated SQL Server CDC polling query with composite `(__$start_lsn, __$seqval)`
/// tie-breaking strictly after `after`.
///
/// Note: clamps `from_lsn < min_lsn` to `sys.fn_cdc_get_min_lsn` to prevent SQL Server Error 313.
/// Callers enforcing strict gap detection MUST invoke [`build_mssql_cdc_min_lsn_check_sql`] before
/// polling.
pub fn build_mssql_cdc_poll_sql_after(
    capture_instance: &str,
    after: &MssqlCdcCursor,
    to_lsn_hex: &str,
) -> Result<String, ConnectorError> {
    let ci = validate_mssql_ident(capture_instance)?;
    let lsn = validate_binary10_lsn_hex(&after.lsn_hex, "after.lsn_hex")?;
    let seqval = validate_binary10_lsn_hex(&after.seqval_hex, "after.seqval_hex")?;
    let to = validate_binary10_lsn_hex(to_lsn_hex, "to_lsn_hex")?;
    Ok(format!(
        "DECLARE @dr_min_lsn BINARY(10) = sys.fn_cdc_get_min_lsn(N'{ci}'); \
         DECLARE @dr_from_lsn BINARY(10) = CASE WHEN 0x{lsn} < @dr_min_lsn THEN @dr_min_lsn ELSE 0x{lsn} END; \
         DECLARE @dr_to_lsn BINARY(10) = 0x{to}; \
         IF @dr_min_lsn IS NOT NULL AND @dr_from_lsn <= @dr_to_lsn \
         SELECT * FROM cdc.[fn_cdc_get_all_changes_{ci}](@dr_from_lsn, @dr_to_lsn, N'all update old') \
         WHERE (__$start_lsn > 0x{lsn} OR (__$start_lsn = 0x{lsn} AND __$seqval > 0x{seqval})) \
         ORDER BY __$start_lsn, __$seqval;"
    ))
}

/// Bijective SQL Server Change Tracking cursor (`mssql_ct:<sys_change_version>`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct MssqlCtCursor {
    pub sys_change_version: u64,
}

impl MssqlCtCursor {
    pub fn encode_opaque(self) -> OpaqueCursor {
        OpaqueCursor::opaque_token(format!("mssql_ct:{}", self.sys_change_version).into_bytes())
    }

    pub fn decode_opaque(cur: &OpaqueCursor) -> Result<Self, ConnectorError> {
        let s = std::str::from_utf8(cur.raw_bytes())
            .map_err(|_| ConnectorError::Protocol("MssqlCtCursor must be valid UTF-8".into()))?;
        let rest = s
            .strip_prefix("mssql_ct:")
            .ok_or_else(|| ConnectorError::Protocol(format!("invalid MssqlCtCursor '{s}'")))?;
        Ok(Self {
            sys_change_version: rest
                .parse::<u64>()
                .map_err(|_| ConnectorError::Protocol(format!("invalid MssqlCtCursor '{rest}'")))?,
        })
    }
}

/// Builds a validated SQL Server Change Tracking `CHANGETABLE(CHANGES ...)` polling query,
/// coalescing PK columns from `ct` so `DELETE ('D')` rows preserve their primary keys.
pub fn build_mssql_ct_poll_sql(spec: &TableSpec, last_sync_version: u64) -> Result<String, ConnectorError> {
    let (ns, tbl) = (validate_mssql_ident(&spec.id.namespace)?, validate_mssql_ident(&spec.id.name)?);
    if spec.pk_columns.is_empty() {
        return Err(ConnectorError::InvalidInput("MSSQL Change Tracking requires primary key columns".into()));
    }
    let join_conds: Vec<String> = spec
        .pk_columns
        .iter()
        .map(|pk| validate_mssql_ident(pk).map(|q| format!("ct.[{q}] = t.[{q}]")))
        .collect::<Result<_, _>>()?;
    let mut select_cols = Vec::with_capacity(spec.schema.fields().len().max(spec.pk_columns.len()));
    for f in spec.schema.fields() {
        let q = validate_mssql_ident(f.name())?;
        if spec.pk_columns.iter().any(|pk| pk.eq_ignore_ascii_case(f.name())) {
            select_cols.push(format!("COALESCE(t.[{q}], ct.[{q}]) AS [{q}]"));
        } else {
            select_cols.push(format!("t.[{q}]"));
        }
    }
    for pk in &spec.pk_columns {
        if !spec.schema.fields().iter().any(|f| f.name().eq_ignore_ascii_case(pk)) {
            let q = validate_mssql_ident(pk)?;
            select_cols.push(format!("ct.[{q}] AS [{q}]"));
        }
    }
    Ok(format!(
        "SELECT ct.SYS_CHANGE_VERSION, ct.SYS_CHANGE_OPERATION, {} FROM CHANGETABLE(CHANGES [{ns}].[{tbl}], {last_sync_version}) AS ct LEFT OUTER JOIN [{ns}].[{tbl}] AS t ON ({}) ORDER BY ct.SYS_CHANGE_VERSION;",
        select_cols.join(", "),
        join_conds.join(" AND ")
    ))
}

fn validate_safe_cursor_token(tok: &str, label: &str) -> Result<(), ConnectorError> {
    if tok.is_empty()
        || tok.len() > 64
        || !tok.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(ConnectorError::InvalidInput(format!("invalid {label} token '{tok}'")));
    }
    Ok(())
}

/// Validates an even-length `1..=20` hex SQL Server `BINARY(10)` token (optional `0x`/`0X`
/// prefix) and left-pads it to exactly 20 lowercase hex characters so SQL Server never silently
/// right-pads shorter `0x...` literals.
fn validate_binary10_lsn_hex(raw: &str, label: &str) -> Result<String, ConnectorError> {
    let trimmed = raw.trim();
    let clean = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    if clean.is_empty()
        || clean.len() > 20
        || !clean.len().is_multiple_of(2)
        || !clean.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(ConnectorError::InvalidInput(format!("invalid {label} BINARY(10) hex '{raw}'")));
    }
    let low = clean.to_ascii_lowercase();
    if low.len() == 20 { Ok(low) } else { Ok(format!("{low:0>20}")) }
}
