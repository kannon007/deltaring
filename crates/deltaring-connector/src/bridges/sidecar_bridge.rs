//! Out-of-Process Arrow IPC Sidecar Host Bridge (`IpcSidecarBridge`).
//! Binds any external sidecar worker (`stdin`/`stdout` subprocess or duplex byte stream) to all
//! six unified engine traits with dead-child cleanup and transaction-safe respawn.

use std::collections::{BTreeSet, VecDeque};

use arrow_buffer::ScalarBuffer;
use deltaring_core::DeltaBatch;

const MAX_SPLIT_BATCHES: usize = 1024;
const MAX_SPLIT_CUMULATIVE_BYTES: usize = 256 * 1024 * 1024;

use crate::bridges::ipc_sidecar::{SidecarError, SidecarFrame};
use crate::bridges::sidecar_rpc::{
    SidecarCdcWire, SidecarControlReq, SidecarControlResp, SidecarEvolutionWire,
};
use crate::bridges::sidecar_transport::{
    build_command_spawner, encode_write_op_request, SidecarLimits, SidecarSpawner,
    SidecarTransport, DEFAULT_SIDECAR_MAX_RESPAWNS,
};

fn is_crash_error(e: &SidecarError) -> bool {
    matches!(e, SidecarError::Io(_) | SidecarError::UnexpectedEof | SidecarError::Timeout(_))
}
use crate::model::{
    ChangelogBatch, ConnectorError, OpaqueCursor, SinkCapabilities, SourceCapabilities, SplitCursor,
    SplitDesc, TableId, TableSpec, WriteMode,
};
use crate::schema_planner::TableSchemaPlan;
use crate::sink_api::{PreparedToken, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, TransactionalTableSink};
use crate::source_api::{
    CdcEvent, CursorFence, MultiplexedCdcStream, NamespaceFilter, SourceMetadata, SplitEnumerator,
    SplitReader,
};

pub struct IpcSidecarBridge {
    spawner: SidecarSpawner, active: Option<Box<dyn SidecarTransport>>, sink_kind: &'static str,
    sink_table: TableId, source_caps: SourceCapabilities, sink_caps: SinkCapabilities,
    in_epoch_write: bool, has_spawned: bool, respawn_count: u64, max_respawns: u64,
    committed_cdc_cursor: Option<OpaqueCursor>, cdc_stream_positioned: bool,
    open_cdc_xids: BTreeSet<u64>, pending_synthetic_aborts: VecDeque<u64>,
}

impl IpcSidecarBridge {
    pub fn new(
        spawner: SidecarSpawner, sink_kind: &'static str, sink_table: TableId,
        source_caps: SourceCapabilities, sink_caps: SinkCapabilities,
    ) -> Self {
        Self {
            spawner, active: None, sink_kind, sink_table, source_caps, sink_caps,
            in_epoch_write: false, has_spawned: false, respawn_count: 0,
            max_respawns: DEFAULT_SIDECAR_MAX_RESPAWNS, committed_cdc_cursor: None,
            cdc_stream_positioned: false, open_cdc_xids: BTreeSet::new(),
            pending_synthetic_aborts: VecDeque::new(),
        }
    }
    pub fn with_max_respawns(mut self, max_respawns: u64) -> Self { self.max_respawns = max_respawns; self }
    pub fn with_initial_cdc_cursor(mut self, cur: Option<OpaqueCursor>) -> Self { self.committed_cdc_cursor = cur; self.cdc_stream_positioned = false; self }
    pub fn from_command(
        program: impl Into<String>, args: Vec<String>, envs: Vec<(String, String)>,
        sink_kind: &'static str, sink_table: TableId, source_caps: SourceCapabilities, sink_caps: SinkCapabilities,
    ) -> Self {
        let limits = SidecarLimits { extra_envs: envs, ..SidecarLimits::default() };
        Self::from_command_bounded(program, args, limits, sink_kind, sink_table, source_caps, sink_caps)
    }
    pub fn from_command_bounded(
        program: impl Into<String>, args: Vec<String>, limits: SidecarLimits,
        sink_kind: &'static str, sink_table: TableId, source_caps: SourceCapabilities, sink_caps: SinkCapabilities,
    ) -> Self {
        let max_respawns = limits.max_respawns;
        let spawner = build_command_spawner(program.into(), args, limits);
        Self::new(spawner, sink_kind, sink_table, source_caps, sink_caps).with_max_respawns(max_respawns)
    }

    pub fn respawn_count(&self) -> u64 { self.respawn_count }

    fn teardown_active(&mut self) {
        self.cdc_stream_positioned = false;
        if let Some(mut t) = self.active.take() {
            t.terminate();
            self.pending_synthetic_aborts.extend(std::mem::take(&mut self.open_cdc_xids));
        }
    }

    fn ensure_transport(&mut self) -> Result<&mut dyn SidecarTransport, ConnectorError> {
        if self.active.is_none() {
            if self.has_spawned {
                if self.respawn_count >= self.max_respawns {
                    return Err(ConnectorError::Transport(format!(
                        "sidecar max_respawns ({}) exceeded",
                        self.max_respawns
                    )));
                }
                self.respawn_count = self.respawn_count.saturating_add(1);
            }
            self.active = Some((self.spawner)()?);
            self.has_spawned = true;
        }
        Ok(self.active.as_deref_mut().expect("sidecar transport initialized"))
    }

    fn exchange_once(
        &mut self,
        req: &SidecarControlReq,
        req_batch: Option<&DeltaBatch>,
    ) -> Result<(SidecarControlResp, Vec<DeltaBatch>), Result<ConnectorError, SidecarError>> {
        let payload = serde_json::to_vec(req)
            .map_err(|e| Ok(ConnectorError::Protocol(format!("encode SidecarControlReq: {e}"))))?;
        let t = self.ensure_transport().map_err(Ok)?;
        t.write_frame(&SidecarFrame::Control(payload)).map_err(Err)?;
        if let Some(qb) = req_batch {
            t.write_frame(&SidecarFrame::Batch(qb.clone())).map_err(Err)?;
        }
        t.flush().map_err(Err)?;

        let Some(first) = t.read_frame().map_err(Err)? else { return Err(Err(SidecarError::UnexpectedEof)); };
        let SidecarFrame::Control(resp_bytes) = first else { return Err(Ok(ConnectorError::Protocol("expected SidecarFrame::Control response".into()))); };
        let resp: SidecarControlResp = serde_json::from_slice(&resp_bytes)
            .map_err(|e| Ok(ConnectorError::Protocol(format!("decode SidecarControlResp: {e}"))))?;
        let expected_batches = match &resp {
            SidecarControlResp::SplitBatches { batch_count } => {
                if *batch_count > MAX_SPLIT_BATCHES {
                    return Err(Ok(ConnectorError::Protocol(format!("sidecar SplitBatches batch_count {batch_count} exceeds limit {MAX_SPLIT_BATCHES}"))));
                }
                *batch_count
            }
            SidecarControlResp::Cdc(SidecarCdcWire::Data { .. }) => 1,
            _ => 0,
        };
        let mut batches = Vec::with_capacity(expected_batches.min(64));
        let mut cumulative_bytes = 0usize;
        for _ in 0..expected_batches {
            let Some(bf) = t.read_frame().map_err(Err)? else { return Err(Err(SidecarError::UnexpectedEof)); };
            let SidecarFrame::Batch(qb) = bf else {
                return Err(Ok(ConnectorError::Protocol("expected trailing SidecarFrame::Batch".into())));
            };
            cumulative_bytes = cumulative_bytes.saturating_add(qb.payload.get_array_memory_size());
            if cumulative_bytes > MAX_SPLIT_CUMULATIVE_BYTES {
                return Err(Ok(ConnectorError::Protocol(format!(
                    "sidecar SplitBatches cumulative bytes {cumulative_bytes} exceeds limit {MAX_SPLIT_CUMULATIVE_BYTES}"
                ))));
            }
            batches.push(qb);
        }
        Ok((resp, batches))
    }

    fn rpc_raw(
        &mut self, req: SidecarControlReq, req_batch: Option<&DeltaBatch>, allow_respawn_retry: bool,
    ) -> Result<(SidecarControlResp, Vec<DeltaBatch>), (ConnectorError, bool)> {
        match self.exchange_once(&req, req_batch) {
            Ok((SidecarControlResp::Error { message }, _)) => {
                self.in_epoch_write = false;
                Err((ConnectorError::Transport(message), false))
            }
            Ok(ok) => Ok(ok),
            Err(Ok(app_err)) => {
                self.teardown_active();
                self.in_epoch_write = false;
                Err((app_err, false))
            }
            Err(Err(io_err)) => {
                let is_crash = is_crash_error(&io_err);
                self.teardown_active();
                if is_crash && allow_respawn_retry && !self.in_epoch_write && self.respawn_count < self.max_respawns {
                    match self.exchange_once(&req, req_batch) {
                        Ok((SidecarControlResp::Error { message }, _)) => Err((ConnectorError::Transport(message), false)),
                        Ok(ok) => Ok(ok),
                        Err(Ok(e)) => { self.teardown_active(); Err((e, false)) }
                        Err(Err(e2)) => {
                            let c2 = is_crash_error(&e2);
                            self.teardown_active();
                            Err((ConnectorError::Transport(format!("sidecar retry failed after crash: {e2}")), c2))
                        }
                    }
                } else {
                    let tripped = is_crash && allow_respawn_retry && !self.in_epoch_write && self.respawn_count >= self.max_respawns;
                    self.in_epoch_write = false;
                    let err = if tripped {
                        ConnectorError::Transport(format!("sidecar max_respawns ({}) exceeded: {io_err}", self.max_respawns))
                    } else {
                        ConnectorError::Transport(format!("sidecar error: {io_err}"))
                    };
                    Err((err, is_crash))
                }
            }
        }
    }

    fn rpc(
        &mut self, req: SidecarControlReq, req_batch: Option<&DeltaBatch>, allow_respawn_retry: bool,
    ) -> Result<(SidecarControlResp, Vec<DeltaBatch>), ConnectorError> {
        self.rpc_raw(req, req_batch, allow_respawn_retry).map_err(|(e, _)| e)
    }
}

impl SourceMetadata for IpcSidecarBridge {
    fn capabilities(&self) -> SourceCapabilities { self.source_caps }
    fn list_tables(&mut self, f: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        let req = SidecarControlReq::ListTables { catalog: f.catalog.clone(), namespaces: f.namespaces.clone() };
        match self.rpc(req, None, true)?.0 {
            SidecarControlResp::Tables(t) => Ok(t),
            other => Err(ConnectorError::Protocol(format!("unexpected ListTables resp: {other:?}"))),
        }
    }
    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        match self.rpc(SidecarControlReq::TableSpec { table: table.clone() }, None, true)?.0 {
            SidecarControlResp::Spec(Some(w)) => Ok(w.to_spec()),
            SidecarControlResp::Spec(None) => Err(ConnectorError::InvalidInput(format!("table not found: {table}"))),
            other => Err(ConnectorError::Protocol(format!("unexpected TableSpec resp: {other:?}"))),
        }
    }
}

impl SplitEnumerator for IpcSidecarBridge {
    fn next_split(&mut self, spec: &TableSpec, cur: Option<&SplitCursor>, rows: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let req = SidecarControlReq::NextSplit { table: spec.id.clone(), cursor: cur.map(|c| c.0.clone()), target_rows: rows };
        match self.rpc(req, None, true)?.0 {
            SidecarControlResp::Split(None) => Ok(None),
            SidecarControlResp::Split(Some((split_id, payload, next_cur))) => Ok(Some((SplitDesc { split_id, payload }, SplitCursor(next_cur)))),
            other => Err(ConnectorError::Protocol(format!("unexpected NextSplit resp: {other:?}"))),
        }
    }
}

impl SplitReader for IpcSidecarBridge {
    fn read_split(&mut self, spec: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let req = SidecarControlReq::ReadSplit { table: spec.id.clone(), split_id: split.split_id, payload: split.payload.clone() };
        let (resp, batches) = self.rpc(req, None, true)?;
        if !matches!(resp, SidecarControlResp::SplitBatches { .. }) {
            return Err(ConnectorError::Protocol(format!("unexpected ReadSplit resp: {resp:?}")));
        }
        Ok(Box::new(batches.into_iter().map(Ok)))
    }
}

impl MultiplexedCdcStream for IpcSidecarBridge {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        match self.rpc(SidecarControlReq::FenceCursor, None, true)?.0 {
            SidecarControlResp::Fence { cursor, exported_snapshot_id: Some(snapshot_id) } => {
                if self.committed_cdc_cursor.is_none() {
                    self.committed_cdc_cursor = Some(cursor.clone());
                    self.cdc_stream_positioned = false;
                }
                Ok(CursorFence::ExportedSnapshot { snapshot_id, cursor })
            }
            SidecarControlResp::Fence { cursor, exported_snapshot_id: None } => {
                if self.committed_cdc_cursor.is_none() {
                    self.committed_cdc_cursor = Some(cursor.clone());
                    self.cdc_stream_positioned = false;
                }
                Ok(CursorFence::DrainedWatermark { cursor })
            }
            other => Err(ConnectorError::Protocol(format!("unexpected FenceCursor resp: {other:?}"))),
        }
    }

    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some(aborted_xid) = self.pending_synthetic_aborts.pop_front() {
            return Ok(Some(CdcEvent::Abort { xid: aborted_xid }));
        }
        let (mut last_err, mut out) = (None, None);
        for attempt in 0..2 {
            let seek_cur = if self.cdc_stream_positioned { None } else { self.committed_cdc_cursor.clone() };
            match self.rpc_raw(SidecarControlReq::NextCdcEvent { after_cursor: seek_cur }, None, false) {
                Ok(pair) => { out = Some(pair); break; }
                Err((e, is_crash)) => {
                    if !is_crash {
                        return Err(e);
                    }
                    if let Some(aborted_xid) = self.pending_synthetic_aborts.pop_front() {
                        return Ok(Some(CdcEvent::Abort { xid: aborted_xid }));
                    }
                    if attempt == 0 && self.active.is_none() && self.respawn_count < self.max_respawns {
                        last_err = Some(e);
                        continue;
                    }
                    return Err(e);
                }
            }
        }
        let (resp, mut batches) = match out { Some(p) => p, None => return Err(last_err.unwrap()) };
        self.cdc_stream_positioned = true;
        let SidecarControlResp::Cdc(ev) = resp else {
            return Err(ConnectorError::Protocol("unexpected NextCdcEvent resp".into()));
        };
        Ok(match ev {
            SidecarCdcWire::None => None,
            SidecarCdcWire::Begin { xid, cursor, ts_ms } => {
                self.open_cdc_xids.insert(xid);
                Some(CdcEvent::Begin { xid, cursor, commit_ts_ms: ts_ms })
            }
            SidecarCdcWire::Data { xid, table, cursor, row_kinds, changed_cols_mask } => {
                let qb = batches.pop().ok_or_else(|| ConnectorError::Protocol("missing CDC batch".into()))?;
                let mut cb = ChangelogBatch::from_deltaring(qb);
                if let Some(rk) = row_kinds { cb = cb.with_row_kinds(ScalarBuffer::from(rk)); }
                if let Some(m) = changed_cols_mask { cb = cb.with_changed_cols(m); }
                if let Some(tx) = xid { self.open_cdc_xids.insert(tx); } else if self.open_cdc_xids.is_empty() { self.committed_cdc_cursor = Some(cursor.clone()); }
                Some(CdcEvent::Data { xid, table, cursor, batch: cb })
            }
            SidecarCdcWire::Commit { xid, cursor, ts_ms } => {
                self.open_cdc_xids.remove(&xid);
                if self.open_cdc_xids.is_empty() { self.committed_cdc_cursor = Some(cursor.clone()); }
                Some(CdcEvent::Commit { xid, cursor, commit_ts_ms: ts_ms })
            }
            SidecarCdcWire::Abort { xid, cursor } => {
                self.open_cdc_xids.remove(&xid);
                if self.open_cdc_xids.is_empty() { if let Some(c) = cursor { self.committed_cdc_cursor = Some(c); } }
                Some(CdcEvent::Abort { xid })
            }
            SidecarCdcWire::Truncate { xid, tables, cursor } => {
                if let Some(tx) = xid { self.open_cdc_xids.insert(tx); } else if self.open_cdc_xids.is_empty() { self.committed_cdc_cursor = Some(cursor.clone()); }
                Some(CdcEvent::Truncate { xid, tables, cursor })
            }
            SidecarCdcWire::SchemaChanged { xid, table, spec, cursor } => {
                if let Some(tx) = xid { self.open_cdc_xids.insert(tx); } else if self.open_cdc_xids.is_empty() { self.committed_cdc_cursor = Some(cursor.clone()); }
                Some(CdcEvent::SchemaChanged { xid, table, new_spec: spec.to_spec(), cursor })
            }
        })
    }

    fn ack_cursor(&mut self, min_committed: &OpaqueCursor) -> Result<(), ConnectorError> {
        let advance = self.open_cdc_xids.is_empty()
            && self.pending_synthetic_aborts.is_empty()
            && self.committed_cdc_cursor.as_ref().is_none_or(|prev| {
                min_committed.compare_monotonic(prev) == Some(std::cmp::Ordering::Greater)
            });
        if advance { self.committed_cdc_cursor = Some(min_committed.clone()); }
        let _ = self.rpc(SidecarControlReq::AckCursor { cursor: min_committed.clone() }, None, true)?;
        Ok(())
    }
}

impl SinkSchemaAdmin for IpcSidecarBridge {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps }
    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        match self.rpc(SidecarControlReq::InspectTable { table: table.clone() }, None, true)?.0 {
            SidecarControlResp::Spec(opt) => Ok(opt.map(|w| w.to_spec())),
            other => Err(ConnectorError::Protocol(format!("unexpected InspectTable resp: {other:?}"))),
        }
    }
    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        let _ = self.rpc(SidecarControlReq::ApplyPlan { table: table.clone(), plan: SidecarEvolutionWire::from_plan(plan)? }, None, false)?;
        Ok(())
    }
}

impl TransactionalTableSink for IpcSidecarBridge {
    fn table_id(&self) -> &TableId { &self.sink_table }
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps }
    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        self.in_epoch_write = false;
        let req = SidecarControlReq::BeginEpoch { table: self.sink_table.clone(), txn_label: txn_label.into(), epoch_id, mode };
        let _ = self.rpc(req, None, true)?;
        self.in_epoch_write = true;
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let (req, qb) = encode_write_op_request(&self.sink_table, op)?;
        match self.rpc(req, Some(&qb), false)?.0 {
            SidecarControlResp::RowsWritten(n) => Ok(n),
            other => Err(ConnectorError::Protocol(format!("unexpected WriteOp resp: {other:?}"))),
        }
    }
    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let req = SidecarControlReq::PrepareEpoch { table: self.sink_table.clone(), txn_label: txn_label.into(), epoch_id };
        let resp = self.rpc(req, None, false)?.0;
        self.in_epoch_write = false;
        match resp {
            SidecarControlResp::Prepared(tok) => Ok(PreparedToken(tok)),
            other => Err(ConnectorError::Protocol(format!("unexpected PrepareEpoch resp: {other:?}"))),
        }
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let req = SidecarControlReq::CommitEpoch { table: self.sink_table.clone(), token: token.0.clone() };
        match self.rpc(req, None, true)?.0 {
            SidecarControlResp::Committed { epoch_or_version, physical_rows_written, skipped_duplicate } => Ok(SinkReceipt {
                sink_kind: self.sink_kind, epoch_or_version, physical_rows_written, skipped_duplicate,
            }),
            other => Err(ConnectorError::Protocol(format!("unexpected CommitEpoch resp: {other:?}"))),
        }
    }
    fn abort_by_label(&mut self, txn_label: &str, token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.in_epoch_write = false;
        let req = SidecarControlReq::AbortByLabel { table: self.sink_table.clone(), txn_label: txn_label.into(), token: token.map(|t| t.0.clone()) };
        let _ = self.rpc(req, None, true)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::OpaqueCursor;
    use std::sync::{Arc, Mutex};

    type FrameReply = Result<Option<SidecarFrame>, SidecarError>;
    struct ScriptedTransport(Arc<Mutex<VecDeque<FrameReply>>>);

    impl SidecarTransport for ScriptedTransport {
        fn write_frame(&mut self, _frame: &SidecarFrame) -> Result<(), SidecarError> { Ok(()) }
        fn flush(&mut self) -> Result<(), SidecarError> { Ok(()) }
        fn read_frame(&mut self) -> Result<Option<SidecarFrame>, SidecarError> {
            self.0.lock().unwrap().pop_front().unwrap_or(Err(SidecarError::UnexpectedEof))
        }
        fn terminate(&mut self) {}
    }

    fn ctrl(resp: SidecarControlResp) -> Result<Option<SidecarFrame>, SidecarError> {
        Ok(Some(SidecarFrame::Control(serde_json::to_vec(&resp).unwrap())))
    }

    #[test]
    fn r6_pe_5_ack_holds_cursor_and_drains_synthetic_aborts_at_respawn_limit() {
        use crate::model::CommitGuarantee;
        let script = Arc::new(Mutex::new(VecDeque::from(vec![
            ctrl(SidecarControlResp::Cdc(SidecarCdcWire::Begin {
                xid: 11,
                cursor: OpaqueCursor::from_u64(10),
                ts_ms: 1,
            })),
            ctrl(SidecarControlResp::Cdc(SidecarCdcWire::Begin {
                xid: 12,
                cursor: OpaqueCursor::from_u64(11),
                ts_ms: 2,
            })),
            Err(SidecarError::UnexpectedEof),
            ctrl(SidecarControlResp::Unit),
            ctrl(SidecarControlResp::Unit),
        ])));
        let s_clone = Arc::clone(&script);
        let spawner: SidecarSpawner = Box::new(move || Ok(Box::new(ScriptedTransport(Arc::clone(&s_clone)))));
        let sink_caps = SinkCapabilities {
            commit_guarantee: CommitGuarantee::TwoPhase,
            accepts_ordered_op_stream: false,
            supports_upsert: true,
            supports_delete_by_key: true,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        };
        let mut bridge = IpcSidecarBridge::new(
            spawner,
            "sidecar",
            TableId::new("public", "t"),
            SourceCapabilities::default(),
            sink_caps,
        )
        .with_max_respawns(0)
        .with_initial_cdc_cursor(Some(OpaqueCursor::from_u64(5)));

        assert!(matches!(bridge.next_event().unwrap(), Some(CdcEvent::Begin { xid: 11, .. })));
        assert!(matches!(bridge.next_event().unwrap(), Some(CdcEvent::Begin { xid: 12, .. })));
        // Crash at respawn_count == max_respawns (0 == 0): must emit BOTH synthetic aborts.
        assert!(matches!(bridge.next_event().unwrap(), Some(CdcEvent::Abort { xid: 11 })));
        // While pending_synthetic_aborts is non-empty, ack_cursor MUST NOT advance committed_cdc_cursor.
        let _ = bridge.ack_cursor(&OpaqueCursor::from_u64(99));
        assert_eq!(bridge.committed_cdc_cursor, Some(OpaqueCursor::from_u64(5)));
        assert!(matches!(bridge.next_event().unwrap(), Some(CdcEvent::Abort { xid: 12 })));
        assert!(bridge.next_event().is_err());
        assert_eq!(bridge.respawn_count(), 0);

        // With live transport (max_respawns=1), ack_cursor RPC succeeds yet holds cursor until drained.
        let s2 = Arc::new(Mutex::new(VecDeque::from(vec![
            ctrl(SidecarControlResp::Unit),
            ctrl(SidecarControlResp::Unit),
        ])));
        let s2_c = Arc::clone(&s2);
        let mut b2 = IpcSidecarBridge::new(
            Box::new(move || Ok(Box::new(ScriptedTransport(Arc::clone(&s2_c))))),
            "sidecar",
            TableId::new("public", "t"),
            SourceCapabilities::default(),
            sink_caps,
        )
        .with_max_respawns(1)
        .with_initial_cdc_cursor(Some(OpaqueCursor::from_u64(5)));
        b2.pending_synthetic_aborts.push_back(77);
        b2.ack_cursor(&OpaqueCursor::from_u64(99)).unwrap();
        assert_eq!(b2.committed_cdc_cursor, Some(OpaqueCursor::from_u64(5)));
        assert!(matches!(b2.next_event().unwrap(), Some(CdcEvent::Abort { xid: 77 })));
        b2.ack_cursor(&OpaqueCursor::from_u64(99)).unwrap();
        assert_eq!(b2.committed_cdc_cursor, Some(OpaqueCursor::from_u64(99)));
    }
}
