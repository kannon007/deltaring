//! Reusable OS Child-Process RDBMS CDC Sidecar Loop & Oracle LogMiner / SQL Server CDC/CT
//! Cursor Framing (`deltaring-connectors::dialects::cdc_sidecar`).

use std::collections::BTreeMap;
use std::io::{Read, Write};

use arrow_buffer::ScalarBuffer;
use deltaring_connector::{
    CdcEvent, ChangelogBatch, ConnectorError, CursorFence, NamespaceFilter, OpaqueCursor,
    PreparedToken, RowKind, SidecarCdcWire, SidecarControlReq, SidecarControlResp, SidecarFrame,
    SidecarFrameReader, SidecarFrameWriter, SidecarTableSpecWire, SidecarWriteKind,
    SinkSchemaAdmin, SinkWriteOp, SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator,
    SplitReader, TableId, TableSpec, TransactionalTableSink,
};

use super::adapter::{AdbcDialectExecutor, AdbcDialectSource};
use super::enterprise::EnterpriseRdbmsDialect;
use super::sink::AdbcDialectSink;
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
        let rs_id = rs_id.into();
        validate_safe_cursor_token(&rs_id, "Oracle LogMiner rs_id")?;
        Ok(Self { scn, rs_id, ssn })
    }

    pub fn encode_opaque(&self) -> OpaqueCursor {
        OpaqueCursor::opaque_token(format!("ora_lm:{}:{}:{}", self.scn, self.rs_id, self.ssn).into_bytes())
    }

    pub fn decode_opaque(cur: &OpaqueCursor) -> Result<Self, ConnectorError> {
        let s = std::str::from_utf8(cur.raw_bytes()).map_err(|_| ConnectorError::Protocol("OracleLogMinerCursor must be valid UTF-8".into()))?;
        let rest = s.strip_prefix("ora_lm:").ok_or_else(|| ConnectorError::Protocol(format!("invalid OracleLogMinerCursor '{s}'")))?;
        let mut parts = rest.splitn(3, ':');
        let (Some(scn_s), Some(rs_id), Some(ssn_s)) = (parts.next(), parts.next(), parts.next()) else {
            return Err(ConnectorError::Protocol(format!("truncated OracleLogMinerCursor '{s}'")));
        };
        let scn = scn_s.parse::<u64>().map_err(|_| ConnectorError::Protocol(format!("invalid scn '{scn_s}'")))?;
        let ssn = ssn_s.parse::<u32>().map_err(|_| ConnectorError::Protocol(format!("invalid ssn '{ssn_s}'")))?;
        Self::new(scn, rs_id, ssn)
    }

    /// Builds a strict validated `V$LOGMNR_CONTENTS` polling query (`OPERATION_CODE 1/2/3/6/7/36`).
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
        let rs_esc = self.rs_id.replace('\'', "''");
        Ok(format!(
            "SELECT SCN, RS_ID, SSN, XIDUSN, XIDSLT, XIDSQN, OPERATION_CODE, SEG_OWNER, TABLE_NAME, SQL_REDO, TIMESTAMP \
             FROM V$LOGMNR_CONTENTS \
             WHERE ((SCN > {}) OR (SCN = {} AND (RS_ID > '{}' OR (RS_ID = '{}' AND SSN > {})))) \
             AND (OPERATION_CODE IN (6, 7, 36) OR (OPERATION_CODE IN (1, 2, 3) AND ({}))) \
             ORDER BY SCN, RS_ID, SSN FETCH NEXT {} ROWS ONLY",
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
            lsn_hex: validate_hex_token(&lsn_hex.into(), "MSSQL CDC lsn_hex")?,
            seqval_hex: validate_hex_token(&seqval_hex.into(), "MSSQL CDC seqval_hex")?,
        })
    }

    pub fn encode_opaque(&self) -> OpaqueCursor {
        OpaqueCursor::opaque_token(format!("mssql_cdc:{}:{}", self.lsn_hex, self.seqval_hex).into_bytes())
    }

    pub fn decode_opaque(cur: &OpaqueCursor) -> Result<Self, ConnectorError> {
        let s = std::str::from_utf8(cur.raw_bytes()).map_err(|_| ConnectorError::Protocol("MssqlCdcCursor must be valid UTF-8".into()))?;
        let rest = s.strip_prefix("mssql_cdc:").ok_or_else(|| ConnectorError::Protocol(format!("invalid MssqlCdcCursor '{s}'")))?;
        let (lsn, seq) = rest.split_once(':').ok_or_else(|| ConnectorError::Protocol(format!("truncated MssqlCdcCursor '{s}'")))?;
        Self::new(lsn, seq)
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

/// Builds a validated SQL Server `cdc.fn_cdc_get_all_changes_<capture_instance>` polling query.
pub fn build_mssql_cdc_poll_sql(capture_instance: &str, from_lsn_hex: &str, to_lsn_hex: &str) -> Result<String, ConnectorError> {
    let ci = validate_mssql_ident(capture_instance)?;
    let from = validate_hex_token(from_lsn_hex, "from_lsn_hex")?;
    let to = validate_hex_token(to_lsn_hex, "to_lsn_hex")?;
    Ok(format!(
        "SELECT * FROM cdc.[fn_cdc_get_all_changes_{ci}](0x{from}, 0x{to}, N'all update old') \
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
        let s = std::str::from_utf8(cur.raw_bytes()).map_err(|_| ConnectorError::Protocol("MssqlCtCursor must be valid UTF-8".into()))?;
        let rest = s.strip_prefix("mssql_ct:").ok_or_else(|| ConnectorError::Protocol(format!("invalid MssqlCtCursor '{s}'")))?;
        Ok(Self { sys_change_version: rest.parse::<u64>().map_err(|_| ConnectorError::Protocol(format!("invalid MssqlCtCursor '{rest}'")))? })
    }
}

/// Builds a validated SQL Server Change Tracking `CHANGETABLE(CHANGES ...)` polling query,
/// coalescing PK columns from `ct` so `DELETE ('D')` rows preserve their primary keys.
pub fn build_mssql_ct_poll_sql(spec: &TableSpec, last_sync_version: u64) -> Result<String, ConnectorError> {
    let (ns, tbl) = (validate_mssql_ident(&spec.id.namespace)?, validate_mssql_ident(&spec.id.name)?);
    if spec.pk_columns.is_empty() {
        return Err(ConnectorError::InvalidInput("MSSQL Change Tracking requires primary key columns".into()));
    }
    let join_conds: Vec<String> = spec.pk_columns.iter()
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
        select_cols.join(", "), join_conds.join(" AND ")
    ))
}

fn validate_safe_cursor_token(tok: &str, label: &str) -> Result<(), ConnectorError> {
    if tok.is_empty() || tok.len() > 64 || !tok.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')) {
        return Err(ConnectorError::InvalidInput(format!("invalid {label} token '{tok}'")));
    }
    Ok(())
}

fn validate_hex_token(raw: &str, label: &str) -> Result<String, ConnectorError> {
    let clean = raw.trim().strip_prefix("0x").or_else(|| raw.trim().strip_prefix("0X")).unwrap_or(raw.trim());
    if clean.is_empty() || clean.len() > 40 || !clean.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(ConnectorError::InvalidInput(format!("invalid {label} hex '{raw}'")));
    }
    Ok(clean.to_ascii_lowercase())
}

/// Trait implemented by an Oracle LogMiner or SQL Server CDC/CT stream driver inside an OS sidecar.
pub trait RdbmsCdcFeed: Send {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError>;
    fn seek_after(&mut self, cursor: &OpaqueCursor) -> Result<(), ConnectorError>;
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError>;
    fn ack_cursor(&mut self, cursor: &OpaqueCursor) -> Result<(), ConnectorError>;
}

/// Runs a complete bidirectional RDBMS (`AdbcDialectSource` + optional `AdbcDialectSink` +
/// `RdbmsCdcFeed`) Arrow IPC sidecar worker over `reader`/`writer` until EOF.
pub fn serve_rdbms_cdc_sidecar_loop<D, E1, E2, C, R, W>(
    source: &mut AdbcDialectSource<D, E1>,
    mut sink: Option<&mut AdbcDialectSink<D, E2>>,
    cdc: &mut C,
    reader: R,
    writer: W,
) -> Result<(), ConnectorError>
where
    D: EnterpriseRdbmsDialect,
    E1: AdbcDialectExecutor,
    E2: AdbcDialectExecutor,
    C: RdbmsCdcFeed,
    R: Read,
    W: Write,
{
    let mut r = SidecarFrameReader::new(reader);
    let mut w = SidecarFrameWriter::new(writer);
    let mut cached_specs: BTreeMap<TableId, TableSpec> = BTreeMap::new();

    while let Some(frame) = r.read_frame().map_err(|e| ConnectorError::Transport(e.to_string()))? {
        let SidecarFrame::Control(req_bytes) = frame else {
            return Err(ConnectorError::Protocol("RDBMS sidecar worker expected Control frame".into()));
        };
        let req: SidecarControlReq = serde_json::from_slice(&req_bytes).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let mut trailing_batches = Vec::new();
        let resp_res: Result<SidecarControlResp, ConnectorError> = (|| match req {
            SidecarControlReq::ListTables { catalog, namespaces } => {
                Ok(SidecarControlResp::Tables(source.list_tables(&NamespaceFilter { catalog, namespaces })?))
            }
            SidecarControlReq::TableSpec { table } => {
                let spec = source.table_spec(&table)?;
                cached_specs.insert(table, spec.clone());
                Ok(SidecarControlResp::Spec(Some(SidecarTableSpecWire::from_spec(&spec)?)))
            }
            SidecarControlReq::NextSplit { table, cursor, target_rows } => {
                let spec = get_or_load_spec(source, &mut cached_specs, &table)?;
                let cur = cursor.map(SplitCursor);
                match source.next_split(&spec, cur.as_ref(), target_rows)? {
                    Some((sp, nc)) => Ok(SidecarControlResp::Split(Some((sp.split_id, sp.payload, nc.0)))),
                    None => Ok(SidecarControlResp::Split(None)),
                }
            }
            SidecarControlReq::ReadSplit { table, split_id, payload } => {
                let spec = get_or_load_spec(source, &mut cached_specs, &table)?;
                for qb_res in source.read_split(&spec, &SplitDesc { split_id, payload })? {
                    trailing_batches.push(qb_res?);
                }
                Ok(SidecarControlResp::SplitBatches { batch_count: trailing_batches.len() })
            }
            SidecarControlReq::FenceCursor => match cdc.fence_cursor()? {
                CursorFence::ExportedSnapshot { snapshot_id, cursor } => {
                    Ok(SidecarControlResp::Fence { cursor, exported_snapshot_id: Some(snapshot_id) })
                }
                CursorFence::DrainedWatermark { cursor } => {
                    Ok(SidecarControlResp::Fence { cursor, exported_snapshot_id: None })
                }
            },
            SidecarControlReq::NextCdcEvent { after_cursor } => {
                if let Some(ref cur) = after_cursor { cdc.seek_after(cur)?; }
                let Some(ev) = cdc.next_event()? else { return Ok(SidecarControlResp::Cdc(SidecarCdcWire::None)); };
                Ok(SidecarControlResp::Cdc(encode_cdc_event(ev, &mut trailing_batches)?))
            }
            SidecarControlReq::AckCursor { cursor } => { cdc.ack_cursor(&cursor)?; Ok(SidecarControlResp::Unit) }
            SidecarControlReq::InspectTable { table } => {
                let s = req_sink(sink.as_deref_mut())?;
                Ok(SidecarControlResp::Spec(s.inspect_table(&table)?.map(|sp| SidecarTableSpecWire::from_spec(&sp)).transpose()?))
            }
            SidecarControlReq::ApplyPlan { table, plan } => {
                req_sink(sink.as_deref_mut())?.apply_plan(&table, &plan.to_plan())?;
                Ok(SidecarControlResp::Unit)
            }
            SidecarControlReq::BeginEpoch { txn_label, epoch_id, mode, .. } => {
                req_sink(sink.as_deref_mut())?.begin_epoch(&txn_label, epoch_id, mode)?;
                Ok(SidecarControlResp::Unit)
            }
            SidecarControlReq::WriteOp { kind, row_kinds, changed_cols_mask, partition, .. } => {
                let Some(SidecarFrame::Batch(qb)) = r.read_frame().map_err(|e| ConnectorError::Transport(e.to_string()))? else {
                    return Err(ConnectorError::Protocol("WriteOp missing trailing Batch frame".into()));
                };
                let s = req_sink(sink.as_deref_mut())?;
                let n = dispatch_sink_write(s, kind, qb, row_kinds, changed_cols_mask, partition)?;
                Ok(SidecarControlResp::RowsWritten(n))
            }
            SidecarControlReq::PrepareEpoch { txn_label, epoch_id, .. } => {
                Ok(SidecarControlResp::Prepared(req_sink(sink.as_deref_mut())?.prepare_epoch(&txn_label, epoch_id)?.0))
            }
            SidecarControlReq::CommitEpoch { token, .. } => {
                let rec = req_sink(sink.as_deref_mut())?.commit_epoch(&PreparedToken(token))?;
                Ok(SidecarControlResp::Committed {
                    epoch_or_version: rec.epoch_or_version,
                    physical_rows_written: rec.physical_rows_written,
                    skipped_duplicate: rec.skipped_duplicate,
                })
            }
            SidecarControlReq::AbortByLabel { txn_label, token, .. } => {
                req_sink(sink.as_deref_mut())?.abort_by_label(&txn_label, token.map(PreparedToken).as_ref())?;
                Ok(SidecarControlResp::Unit)
            }
        })();

        let resp = match resp_res {
            Ok(ok) => ok,
            Err(e) => { trailing_batches.clear(); SidecarControlResp::Error { message: e.to_string() } }
        };
        w.write_control(&serde_json::to_vec(&resp).map_err(|e| ConnectorError::Protocol(e.to_string()))?)
            .map_err(|e| ConnectorError::Transport(e.to_string()))?;
        for qb in &trailing_batches {
            w.write_batch(qb).map_err(|e| ConnectorError::Transport(e.to_string()))?;
        }
        w.flush().map_err(|e| ConnectorError::Transport(e.to_string()))?;
    }
    Ok(())
}

fn req_sink<D: EnterpriseRdbmsDialect, E: AdbcDialectExecutor>(
    sink: Option<&mut AdbcDialectSink<D, E>>,
) -> Result<&mut AdbcDialectSink<D, E>, ConnectorError> {
    sink.ok_or_else(|| ConnectorError::InvalidInput("sidecar sink not configured".into()))
}

fn dispatch_sink_write<D: EnterpriseRdbmsDialect, E: AdbcDialectExecutor>(
    s: &mut AdbcDialectSink<D, E>,
    kind: SidecarWriteKind,
    qb: deltaring_core::DeltaBatch,
    row_kinds: Option<Vec<u8>>,
    changed_cols_mask: Option<Vec<bool>>,
    partition: Option<String>,
) -> Result<u64, ConnectorError> {
    match kind {
        SidecarWriteKind::Append => s.write_op(SinkWriteOp::Append(&qb.payload)),
        SidecarWriteKind::Upsert => s.write_op(SinkWriteOp::Upsert {
            batch: &qb.payload,
            changed_cols_mask: changed_cols_mask.as_deref(),
        }),
        SidecarWriteKind::DeleteByKey => s.write_op(SinkWriteOp::DeleteByKey(&qb.payload)),
        SidecarWriteKind::DeleteExactRows => s.write_op(SinkWriteOp::DeleteExactRows(&qb.payload)),
        SidecarWriteKind::OverwritePartition => s.write_op(SinkWriteOp::OverwritePartition {
            partition: partition.as_deref().unwrap_or(""),
            batch: &qb.payload,
        }),
        SidecarWriteKind::OrderedChangelog => {
            let mut cb = ChangelogBatch::from_deltaring(qb);
            if let Some(rk) = row_kinds { cb = cb.with_row_kinds(ScalarBuffer::from(rk)); }
            if let Some(m) = changed_cols_mask { cb = cb.with_changed_cols(m); }
            s.write_op(SinkWriteOp::OrderedChangelog(&cb))
        }
    }
}

fn get_or_load_spec<D: EnterpriseRdbmsDialect, E: AdbcDialectExecutor>(
    source: &mut AdbcDialectSource<D, E>,
    cache: &mut BTreeMap<TableId, TableSpec>,
    table: &TableId,
) -> Result<TableSpec, ConnectorError> {
    if let Some(sp) = cache.get(table) { return Ok(sp.clone()); }
    let sp = source.table_spec(table)?;
    cache.insert(table.clone(), sp.clone());
    Ok(sp)
}

fn encode_cdc_event(
    ev: CdcEvent,
    trailing_batches: &mut Vec<deltaring_core::DeltaBatch>,
) -> Result<SidecarCdcWire, ConnectorError> {
    Ok(match ev {
        CdcEvent::Begin { xid, cursor, commit_ts_ms } => SidecarCdcWire::Begin { xid, cursor, ts_ms: commit_ts_ms },
        CdcEvent::Data { xid, table, cursor, batch } => {
            trailing_batches.push(batch.batch);
            SidecarCdcWire::Data {
                xid, table, cursor,
                row_kinds: batch.row_kinds.map(|s| s.to_vec()),
                changed_cols_mask: batch.changed_cols_mask,
            }
        }
        CdcEvent::Commit { xid, cursor, commit_ts_ms } => SidecarCdcWire::Commit { xid, cursor, ts_ms: commit_ts_ms },
        CdcEvent::Abort { xid } => SidecarCdcWire::Abort { xid, cursor: None },
        CdcEvent::Truncate { xid, tables, cursor } => SidecarCdcWire::Truncate { xid, tables, cursor },
        CdcEvent::SchemaChanged { xid, table, new_spec, cursor } => SidecarCdcWire::SchemaChanged {
            xid, table, spec: SidecarTableSpecWire::from_spec(&new_spec)?, cursor,
        },
        CdcEvent::SubBegin { .. } | CdcEvent::SubAbort { .. } => {
            return Err(ConnectorError::InvalidInput("subtransaction events unsupported on RDBMS sidecar wire".into()));
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    #[test]
    fn mssql_ct_poll_sql_coalesces_pks_from_ct_for_deletes() {
        let spec = TableSpec::new(
            TableId::new("dbo", "orders"),
            Arc::new(Schema::new(vec![
                Field::new("tenant_id", DataType::Int64, false),
                Field::new("order_id", DataType::Int64, false),
                Field::new("amount", DataType::Int64, true),
            ])),
            vec!["tenant_id".into(), "order_id".into()],
        );
        let sql = build_mssql_ct_poll_sql(&spec, 42).unwrap();
        assert!(sql.contains("COALESCE(t.[tenant_id], ct.[tenant_id]) AS [tenant_id]"), "got {sql}");
        assert!(sql.contains("COALESCE(t.[order_id], ct.[order_id]) AS [order_id]"), "got {sql}");
        assert!(sql.contains("t.[amount]"), "got {sql}");
        assert!(!sql.contains("t.*"), "must never use t.* which nulls deleted PKs: {sql}");
    }
}
