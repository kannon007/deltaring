//! Reusable OS Child-Process RDBMS CDC Sidecar Loop & Oracle LogMiner / SQL Server CDC/CT
//! Cursor Framing (`deltaring-connectors::dialects::cdc_sidecar`).

use std::collections::BTreeMap;
use std::io::{Read, Write};

use arrow_buffer::ScalarBuffer;
use deltaring_connector::{
    CdcEvent, ChangelogBatch, ConnectorError, CursorFence, NamespaceFilter, OpaqueCursor,
    PreparedToken, SidecarCdcWire, SidecarControlReq, SidecarControlResp, SidecarFrame,
    SidecarFrameReader, SidecarFrameWriter, SidecarTableSpecWire, SidecarWriteKind,
    SinkSchemaAdmin, SinkWriteOp, SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator,
    SplitReader, TableId, TableSpec, TransactionalTableSink,
};

use super::adapter::{AdbcDialectExecutor, AdbcDialectSource};
pub use super::cdc_sidecar_sql::{
    build_mssql_cdc_poll_sql, build_mssql_cdc_poll_sql_after, build_mssql_ct_poll_sql,
    map_mssql_cdc_operation, map_oracle_logminer_op, MssqlCdcCursor, MssqlCtCursor,
    OracleLogMinerCursor, OracleLogMinerOpKind,
};
use super::enterprise::EnterpriseRdbmsDialect;
use super::sink::AdbcDialectSink;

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
