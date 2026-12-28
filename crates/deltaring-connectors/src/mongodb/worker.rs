//! MongoDB Sidecar Protocol Loop (`serve_mongo_sidecar_loop`).
//!
//! Speaks [`deltaring_connector::SidecarControlReq`] / [`deltaring_connector::SidecarControlResp`]
//! + zero-copy Arrow IPC [`deltaring_connector::SidecarFrame::Batch`] over any `Read`/`Write` pair.

use std::collections::BTreeMap;
use std::io::{Read, Write};

use arrow_schema::SchemaRef;
use deltaring_connector::{
    apply_evolutions_to_schema, ConnectorError, OpaqueCursor, RowKind, SidecarCdcWire,
    SidecarControlReq, SidecarControlResp, SidecarFrame, SidecarFrameReader, SidecarFrameWriter,
    SidecarTableSpecWire, SidecarWriteKind, TableId, TableSchemaPlan, TableSpec, WriteMode,
};
use serde::{Deserialize, Serialize};
use serde_json::Map;

use super::backend::{estimate_mongo_bulk_op_bytes, MongoChangeOp, MongoCollectionBackend};
use super::bulk_write::{batch_to_mongo_bulk_ops_filtered, MongoBulkOp};
use super::doc_normalizer::{
    canonical_id_to_json_value, decode_mongo_docs_to_batch, infer_mongo_arrow_schema,
};
use super::worker_cdc::decode_mongo_update_change;

/// Default hard memory cap (`64 MiB`) across `active_epoch` + all `prepared_epochs` in the sidecar.
pub const MAX_STAGED_EPOCH_BYTES: usize = 64 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
struct MongoSplitBound {
    lower_excl: Option<String>,
    upper_incl: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct MongoSplitCursor {
    last_id: Option<String>,
    exhausted: bool,
}

/// Lightweight (~80-byte) handle stored inside `PreparedToken` & `sync_manifest.json`, keeping
/// large staged `MongoBulkOp` vectors inside the sidecar session (`C-03`).
#[derive(Serialize, Deserialize)]
struct MongoPreparedHandle {
    db: String,
    #[serde(default)]
    collection: String,
    label: String,
    epoch_id: u64,
    rows: u64,
    skipped_dup: bool,
}

struct MongoPreparedEpoch {
    overwrite: bool,
    truncated: bool,
    staged_ops: Vec<MongoBulkOp>,
    staged_bytes: usize,
}

fn scoped_ledger_label(collection: &str, label: &str) -> String {
    format!("{collection}::{label}")
}

fn get_or_infer_schema<B: MongoCollectionBackend>(
    backend: &mut B,
    cached_schemas: &mut BTreeMap<TableId, SchemaRef>,
    table: &TableId,
) -> Result<SchemaRef, ConnectorError> {
    if let Some(s) = cached_schemas.get(table) {
        return Ok(s.clone());
    }
    let sample = backend.sample_docs(table, 64)?;
    let s = infer_mongo_arrow_schema(&sample, backend.schema_mode());
    cached_schemas.insert(table.clone(), s.clone());
    Ok(s)
}

struct ActiveMongoEpoch {
    table: TableId,
    label: String,
    epoch_id: u64,
    dup: bool,
    overwrite: bool,
    ops: Vec<MongoBulkOp>,
    staged_bytes: usize,
    rows: u64,
}

/// Runs the MongoDB Arrow IPC Sidecar protocol loop until EOF on `reader`.
pub fn serve_mongo_sidecar_loop<B: MongoCollectionBackend, R: Read, W: Write>(
    backend: &mut B,
    reader: R,
    writer: W,
) -> Result<(), ConnectorError> {
    serve_mongo_sidecar_loop_with_max_staged_bytes(backend, reader, writer, MAX_STAGED_EPOCH_BYTES)
}

/// Runs the MongoDB Arrow IPC Sidecar loop enforcing a hard `max_staged_bytes` staging budget.
pub fn serve_mongo_sidecar_loop_with_max_staged_bytes<B: MongoCollectionBackend, R: Read, W: Write>(
    backend: &mut B,
    reader: R,
    writer: W,
    max_staged_bytes: usize,
) -> Result<(), ConnectorError> {
    let mut r = SidecarFrameReader::new(reader);
    let mut w = SidecarFrameWriter::new(writer);
    let mut cached_schemas: BTreeMap<TableId, SchemaRef> = BTreeMap::new();
    let mut sink_table_pks: BTreeMap<TableId, Vec<String>> = BTreeMap::new();
    let mut prepared_epochs: BTreeMap<(String, String, String), MongoPreparedEpoch> = BTreeMap::new();
    let mut active_epoch: Option<ActiveMongoEpoch> = None;
    let mut total_staged_bytes = 0usize;
    let mut split_seq = 0u64;
    let default_id_pk = vec!["_id".to_string()];

    while let Some(frame) = r.read_frame().map_err(|e| ConnectorError::Transport(e.to_string()))? {
        let SidecarFrame::Control(req_bytes) = frame else {
            return Err(ConnectorError::Protocol("sidecar worker expected Control frame".into()));
        };
        let req: SidecarControlReq =
            serde_json::from_slice(&req_bytes).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let mut trailing_batches = Vec::new();
        let resp_res: Result<SidecarControlResp, ConnectorError> = (|| {
            match req {
                SidecarControlReq::ListTables { catalog: _, namespaces } => {
                    let all = backend.list_collections()?;
                    let filtered = all
                        .into_iter()
                        .filter(|t| namespaces.as_ref().is_none_or(|ns| ns.contains(&t.namespace)))
                        .collect();
                    Ok(SidecarControlResp::Tables(filtered))
                }
                SidecarControlReq::TableSpec { table } => {
                    let docs = backend.sample_docs(&table, 64)?;
                    let schema = infer_mongo_arrow_schema(&docs, backend.schema_mode());
                    cached_schemas.insert(table.clone(), schema.clone());
                    let spec = TableSpec::new(table, schema, vec!["_id".into()]);
                    Ok(SidecarControlResp::Spec(Some(SidecarTableSpecWire::from_spec(&spec)?)))
                }
                SidecarControlReq::NextSplit { table, cursor, target_rows } => {
                    let prev = match cursor {
                        Some(b) => serde_json::from_slice::<MongoSplitCursor>(&b)
                            .map_err(|e| ConnectorError::Protocol(format!("invalid MongoSplitCursor: {e}")))?,
                        None => MongoSplitCursor { last_id: None, exhausted: false },
                    };
                    if prev.exhausted {
                        return Ok(SidecarControlResp::Split(None));
                    }
                    let (Some(hi), has_more) = backend.next_id_bound(&table, prev.last_id.as_deref(), target_rows)? else {
                        return Ok(SidecarControlResp::Split(None));
                    };
                    split_seq += 1;
                    let bound = MongoSplitBound {
                        lower_excl: prev.last_id,
                        upper_incl: has_more.then(|| hi.clone()),
                    };
                    let next_c = MongoSplitCursor {
                        last_id: has_more.then_some(hi),
                        exhausted: !has_more,
                    };
                    let payload = serde_json::to_vec(&bound).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
                    let cur_bytes = serde_json::to_vec(&next_c).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
                    Ok(SidecarControlResp::Split(Some((split_seq, payload, cur_bytes))))
                }
                SidecarControlReq::ReadSplit { table, split_id, payload } => {
                    let bound: MongoSplitBound = serde_json::from_slice(&payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
                    let docs = backend.scan_id_range(&table, bound.lower_excl.as_deref(), bound.upper_incl.as_deref())?;
                    if docs.is_empty() { return Ok(SidecarControlResp::SplitBatches { batch_count: 0 }); }
                    let schema = get_or_infer_schema(backend, &mut cached_schemas, &table)?;
                    trailing_batches.push(decode_mongo_docs_to_batch(&schema, &docs, None, split_id.max(1))?);
                    Ok(SidecarControlResp::SplitBatches { batch_count: 1 })
                }
                SidecarControlReq::FenceCursor => {
                    Ok(SidecarControlResp::Fence { cursor: backend.latest_resume_cursor()?, exported_snapshot_id: None })
                }
                SidecarControlReq::NextCdcEvent { after_cursor } => {
                    if let Some(ref cur) = after_cursor { backend.seek_after_resume_cursor(cur)?; }
                    let Some(ch) = backend.next_change()? else { return Ok(SidecarControlResp::Cdc(SidecarCdcWire::None)); };
                    let cur = ch.resume_cursor.unwrap_or_else(|| OpaqueCursor::from_u64(ch.resume_token));
                    let seq_ep = ch.resume_token.max(1);
                    let schema = get_or_infer_schema(backend, &mut cached_schemas, &ch.collection)?;
                    match ch.op {
                        MongoChangeOp::DropCollection => Ok(SidecarControlResp::Cdc(SidecarCdcWire::Truncate {
                            xid: None, tables: vec![ch.collection], cursor: cur,
                        })),
                        MongoChangeOp::Insert { full_doc_json } => {
                            trailing_batches.push(decode_mongo_docs_to_batch(&schema, &[full_doc_json], Some(vec![1]), seq_ep)?);
                            Ok(SidecarControlResp::Cdc(SidecarCdcWire::Data {
                                xid: None, table: ch.collection, cursor: cur,
                                row_kinds: Some(vec![RowKind::Insert as u8]), changed_cols_mask: None,
                            }))
                        }
                        MongoChangeOp::Replace { full_doc_json } => {
                            trailing_batches.push(decode_mongo_docs_to_batch(&schema, &[full_doc_json], Some(vec![1]), seq_ep)?);
                            Ok(SidecarControlResp::Cdc(SidecarCdcWire::Data {
                                xid: None, table: ch.collection, cursor: cur,
                                row_kinds: Some(vec![RowKind::UpdateAfter as u8]), changed_cols_mask: None,
                            }))
                        }
                        MongoChangeOp::Update { id, full_doc_json, updated_fields_json, removed_fields } => {
                            let (qb, mask) = decode_mongo_update_change(
                                &schema,
                                &id,
                                full_doc_json,
                                &updated_fields_json,
                                &removed_fields,
                                seq_ep,
                                backend.full_document_update_lookup(),
                            )?;
                            trailing_batches.push(qb);
                            Ok(SidecarControlResp::Cdc(SidecarCdcWire::Data {
                                xid: None, table: ch.collection, cursor: cur,
                                row_kinds: Some(vec![RowKind::UpdateAfter as u8]), changed_cols_mask: mask,
                            }))
                        }
                        MongoChangeOp::Delete { id } => {
                            let id_val = canonical_id_to_json_value(&id)?;
                            let mut stub_map = Map::with_capacity(1);
                            stub_map.insert("_id".into(), id_val);
                            let stub = serde_json::to_string(&stub_map)
                                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
                            trailing_batches.push(decode_mongo_docs_to_batch(&schema, &[stub], Some(vec![-1]), seq_ep)?);
                            Ok(SidecarControlResp::Cdc(SidecarCdcWire::Data {
                                xid: None, table: ch.collection, cursor: cur,
                                row_kinds: Some(vec![RowKind::Delete as u8]), changed_cols_mask: None,
                            }))
                        }
                    }
                }
                SidecarControlReq::AckCursor { cursor } => {
                    backend.ack_resume_cursor(&cursor)?;
                    Ok(SidecarControlResp::Unit)
                }
                SidecarControlReq::InspectTable { table } => {
                    if let Some(schema) = cached_schemas.get(&table).cloned() {
                        let pks = sink_table_pks.get(&table).cloned().unwrap_or_else(|| default_id_pk.clone());
                        let spec = TableSpec::new(table, schema, pks);
                        return Ok(SidecarControlResp::Spec(Some(SidecarTableSpecWire::from_spec(&spec)?)));
                    }
                    if backend.list_collections()?.contains(&table) {
                        let docs = backend.sample_docs(&table, 32)?;
                        let schema = infer_mongo_arrow_schema(&docs, backend.schema_mode());
                        let pks = sink_table_pks.get(&table).cloned().unwrap_or_else(|| default_id_pk.clone());
                        let spec = TableSpec::new(table, schema, pks);
                        return Ok(SidecarControlResp::Spec(Some(SidecarTableSpecWire::from_spec(&spec)?)));
                    }
                    Ok(SidecarControlResp::Spec(None))
                }
                SidecarControlReq::ApplyPlan { table, plan } => {
                    match plan.to_plan() {
                        TableSchemaPlan::CreateTable { schema, pk_columns } => {
                            sink_table_pks.insert(table.clone(), pk_columns);
                            cached_schemas.insert(table, schema);
                        }
                        TableSchemaPlan::Evolve(acts) => {
                            let next = apply_evolutions_to_schema(cached_schemas.get(&table).map(AsRef::as_ref), &acts);
                            cached_schemas.insert(table, next);
                        }
                        TableSchemaPlan::NoOp => {}
                    }
                    Ok(SidecarControlResp::Unit)
                }
                SidecarControlReq::BeginEpoch { table, txn_label, epoch_id, mode } => {
                    if matches!(mode, WriteMode::OverwritePartition(_)) {
                        return Err(ConnectorError::PreflightRejected("MongoDB sink does not support WriteMode::OverwritePartition".into()));
                    }
                    let scoped = scoped_ledger_label(&table.name, &txn_label);
                    let dup = backend.is_epoch_committed(&table.namespace, &scoped)?;
                    if let Some(a) = active_epoch.take() { total_staged_bytes = total_staged_bytes.saturating_sub(a.staged_bytes); }
                    if let Some(p) = prepared_epochs.remove(&(table.namespace.clone(), table.name.clone(), txn_label.clone())) {
                        total_staged_bytes = total_staged_bytes.saturating_sub(p.staged_bytes);
                    }
                    active_epoch = Some(ActiveMongoEpoch { table, label: txn_label, epoch_id, dup, overwrite: mode == WriteMode::OverwriteTable, ops: Vec::new(), staged_bytes: 0, rows: 0 });
                    Ok(SidecarControlResp::Unit)
                }
                SidecarControlReq::WriteOp { table, kind, changed_cols_mask, .. } => {
                    let Some(SidecarFrame::Batch(qb)) = r.read_frame().map_err(|e| ConnectorError::Transport(e.to_string()))? else {
                        if let Some(a) = active_epoch.take() { total_staged_bytes = total_staged_bytes.saturating_sub(a.staged_bytes); }
                        return Err(ConnectorError::Protocol("WriteOp missing trailing Batch frame".into()));
                    };
                    let Some(mut st) = active_epoch.take() else { return Err(ConnectorError::InvalidInput("WriteOp outside active MongoDB epoch".into())); };
                    if st.table != table {
                        total_staged_bytes = total_staged_bytes.saturating_sub(st.staged_bytes);
                        return Err(ConnectorError::InvalidInput("WriteOp table mismatch with active MongoDB epoch".into()));
                    }
                    if st.dup { active_epoch = Some(st); return Ok(SidecarControlResp::RowsWritten(0)); }
                    let is_del = match kind {
                        SidecarWriteKind::Append | SidecarWriteKind::Upsert => false,
                        SidecarWriteKind::DeleteByKey => true,
                        other => {
                            total_staged_bytes = total_staged_bytes.saturating_sub(st.staged_bytes);
                            return Err(ConnectorError::InvalidInput(format!("unsupported MongoDB SidecarWriteKind: {other:?}")));
                        }
                    };
                    let pks = sink_table_pks.get(&table).map(Vec::as_slice).unwrap_or(&default_id_pk);
                    let ops = batch_to_mongo_bulk_ops_filtered(&qb.payload, pks, is_del, changed_cols_mask.as_deref(), qb.dlq_mask.as_ref())
                        .inspect_err(|_| { total_staged_bytes = total_staged_bytes.saturating_sub(st.staged_bytes); })?;
                    let add_b: usize = ops.iter().map(estimate_mongo_bulk_op_bytes).fold(0usize, usize::saturating_add);
                    if total_staged_bytes.checked_add(add_b).is_none_or(|n| n > max_staged_bytes) {
                        active_epoch = Some(st);
                        return Err(ConnectorError::Protocol(format!("MongoDB staged epoch memory ({total_staged_bytes} + {add_b} B) exceeded MAX_STAGED_EPOCH_BYTES ({max_staged_bytes} B)")));
                    }
                    let n = (0..qb.payload.num_rows()).filter(|&i| qb.is_row_valid(i)).count() as u64;
                    st.ops.extend(ops);
                    st.staged_bytes = st.staged_bytes.saturating_add(add_b);
                    total_staged_bytes = total_staged_bytes.saturating_add(add_b);
                    st.rows += n;
                    active_epoch = Some(st);
                    Ok(SidecarControlResp::RowsWritten(n))
                }
                SidecarControlReq::PrepareEpoch { table, txn_label, epoch_id } => {
                    let Some(st) = active_epoch.take() else { return Err(ConnectorError::InvalidInput("PrepareEpoch without active MongoDB epoch".into())); };
                    if st.table != table || st.label != txn_label || st.epoch_id != epoch_id {
                        total_staged_bytes = total_staged_bytes.saturating_sub(st.staged_bytes);
                        return Err(ConnectorError::InvalidInput("PrepareEpoch label/epoch mismatch".into()));
                    }
                    let handle = MongoPreparedHandle { db: table.namespace.clone(), collection: table.name.clone(), label: st.label.clone(), epoch_id: st.epoch_id, rows: st.rows, skipped_dup: st.dup };
                    if st.dup { total_staged_bytes = total_staged_bytes.saturating_sub(st.staged_bytes); }
                    else if let Some(prev) = prepared_epochs.insert((table.namespace, table.name, st.label), MongoPreparedEpoch { overwrite: st.overwrite, truncated: false, staged_ops: st.ops, staged_bytes: st.staged_bytes }) {
                        total_staged_bytes = total_staged_bytes.saturating_sub(prev.staged_bytes);
                    }
                    Ok(SidecarControlResp::Prepared(serde_json::to_vec(&handle).map_err(|e| ConnectorError::Protocol(e.to_string()))?))
                }
                SidecarControlReq::CommitEpoch { table, token } => {
                    let h: MongoPreparedHandle = serde_json::from_slice(&token).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
                    let coll = if h.collection.is_empty() { table.name.clone() } else { h.collection.clone() };
                    let key = (h.db.clone(), coll.clone(), h.label.clone());
                    let scoped = scoped_ledger_label(&coll, &h.label);
                    if h.skipped_dup || backend.is_epoch_committed(&h.db, &scoped)? {
                        if let Some(p) = prepared_epochs.remove(&key) { total_staged_bytes = total_staged_bytes.saturating_sub(p.staged_bytes); }
                        return Ok(SidecarControlResp::Committed { epoch_or_version: h.epoch_id, physical_rows_written: 0, skipped_duplicate: true });
                    }
                    let Some(p) = prepared_epochs.get_mut(&key) else {
                        return Err(ConnectorError::Transport(format!("MongoDB prepared epoch '{}' missing after sidecar restart; replay epoch", h.label)));
                    };
                    if p.overwrite && !p.truncated {
                        if backend.supports_atomic_overwrite() {
                            let _ = backend.commit_epoch_atomic_overwrite(&table, &h.db, &scoped, &p.staged_ops, true)?;
                        } else {
                            eprintln!("WARN: MongoDB OverwriteTable for {}.{}: non-atomic truncate before bulkWrite", table.namespace, table.name);
                            backend.truncate_collection(&table)?;
                            p.truncated = true;
                            let _ = backend.commit_epoch_atomic_overwrite(&table, &h.db, &scoped, &p.staged_ops, false)?;
                        }
                    } else {
                        let _ = backend.commit_epoch_atomic_overwrite(&table, &h.db, &scoped, &p.staged_ops, false)?;
                    }
                    if let Some(done) = prepared_epochs.remove(&key) { total_staged_bytes = total_staged_bytes.saturating_sub(done.staged_bytes); }
                    Ok(SidecarControlResp::Committed { epoch_or_version: h.epoch_id, physical_rows_written: h.rows, skipped_duplicate: false })
                }
                SidecarControlReq::AbortByLabel { table, txn_label, .. } => {
                    if active_epoch.as_ref().is_some_and(|a| a.table == table && a.label == txn_label) {
                        if let Some(a) = active_epoch.take() { total_staged_bytes = total_staged_bytes.saturating_sub(a.staged_bytes); }
                    }
                    if let Some(p) = prepared_epochs.remove(&(table.namespace, table.name, txn_label)) { total_staged_bytes = total_staged_bytes.saturating_sub(p.staged_bytes); }
                    Ok(SidecarControlResp::Unit)
                }
            }
        })();

        let resp = match resp_res {
            Ok(ok) => ok,
            Err(e) => {
                trailing_batches.clear();
                SidecarControlResp::Error { message: e.to_string() }
            }
        };
        let bytes = serde_json::to_vec(&resp).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        w.write_control(&bytes).map_err(|e| ConnectorError::Transport(e.to_string()))?;
        for qb in &trailing_batches {
            w.write_batch(qb).map_err(|e| ConnectorError::Transport(e.to_string()))?;
        }
        w.flush().map_err(|e| ConnectorError::Transport(e.to_string()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mongodb::backend::InMemoryMongoBackend;
    use crate::mongodb::doc_normalizer::MongoSchemaMode;
    use arrow_array::{Int64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_core::{DeltaBatch, FrameEnvelope};
    use std::io::Cursor;
    use std::sync::Arc;

    struct FlakyCommitBackend {
        inner: InMemoryMongoBackend,
        fail_bulk_once: bool,
    }
    impl MongoCollectionBackend for FlakyCommitBackend {
        fn schema_mode(&self) -> MongoSchemaMode { self.inner.schema_mode() }
        fn full_document_update_lookup(&self) -> bool { self.inner.full_document_update_lookup() }
        fn list_collections(&mut self) -> Result<Vec<TableId>, ConnectorError> { self.inner.list_collections() }
        fn sample_docs(&mut self, c: &TableId, l: usize) -> Result<Vec<String>, ConnectorError> { self.inner.sample_docs(c, l) }
        fn next_id_bound(&mut self, c: &TableId, a: Option<&str>, t: usize) -> Result<(Option<String>, bool), ConnectorError> { self.inner.next_id_bound(c, a, t) }
        fn scan_id_range(&mut self, c: &TableId, l: Option<&str>, u: Option<&str>) -> Result<Vec<String>, ConnectorError> { self.inner.scan_id_range(c, l, u) }
        fn latest_resume_token(&mut self) -> Result<u64, ConnectorError> { self.inner.latest_resume_token() }
        fn seek_after_resume_token(&mut self, t: u64) -> Result<(), ConnectorError> { self.inner.seek_after_resume_token(t) }
        fn next_change(&mut self) -> Result<Option<super::super::backend::MongoChangeRecord>, ConnectorError> { self.inner.next_change() }
        fn ack_resume_token(&mut self, t: u64) -> Result<(), ConnectorError> { self.inner.ack_resume_token(t) }
        fn truncate_collection(&mut self, c: &TableId) -> Result<(), ConnectorError> { self.inner.truncate_collection(c) }
        fn execute_bulk_write(&mut self, c: &TableId, ops: &[MongoBulkOp]) -> Result<u64, ConnectorError> {
            if self.fail_bulk_once {
                self.fail_bulk_once = false;
                return Err(ConnectorError::Transport("transient bulkWrite failure".into()));
            }
            self.inner.execute_bulk_write(c, ops)
        }
        fn is_epoch_committed(&mut self, db: &str, lbl: &str) -> Result<bool, ConnectorError> { self.inner.is_epoch_committed(db, lbl) }
        fn record_epoch_committed(&mut self, db: &str, lbl: &str) -> Result<(), ConnectorError> { self.inner.record_epoch_committed(db, lbl) }
    }

    #[test]
    fn prepared_epochs_and_ledger_are_collection_scoped_and_retry_safe() {
        let mut be = FlakyCommitBackend {
            inner: InMemoryMongoBackend::new(MongoSchemaMode::default(), true),
            fail_bulk_once: true,
        };
        let (c1, c2) = (TableId::new("shop", "orders"), TableId::new("shop", "items"));
        let schema = Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8View, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let mk_qb = |id: &str, v: i64| {
            let rb = RecordBatch::try_new(Arc::clone(&schema), vec![
                Arc::new(StringViewArray::from(vec![id])),
                Arc::new(Int64Array::from(vec![v])),
            ]).unwrap();
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 1), rb, None, None).unwrap()
        };

        // Round 1: Begin/Write/Prepare BOTH c1 and c2 with the SAME txn_label "ep_1", then Commit c1 (fails once, retries OK), then Commit c2 (MUST NOT be skipped as dup!).
        let tok1 = serde_json::to_vec(&MongoPreparedHandle {
            db: "shop".into(), collection: "orders".into(), label: "ep_1".into(), epoch_id: 1, rows: 1, skipped_dup: false,
        }).unwrap();
        let tok2 = serde_json::to_vec(&MongoPreparedHandle {
            db: "shop".into(), collection: "items".into(), label: "ep_1".into(), epoch_id: 1, rows: 1, skipped_dup: false,
        }).unwrap();

        let mut req_buf = Vec::new();
        let mut fw = SidecarFrameWriter::new(&mut req_buf);
        let push_ctrl = |fw: &mut SidecarFrameWriter<&mut Vec<u8>>, r: SidecarControlReq| {
            fw.write_control(&serde_json::to_vec(&r).unwrap()).unwrap();
        };
        push_ctrl(&mut fw, SidecarControlReq::BeginEpoch { table: c1.clone(), txn_label: "ep_1".into(), epoch_id: 1, mode: WriteMode::Upsert });
        push_ctrl(&mut fw, SidecarControlReq::WriteOp { table: c1.clone(), kind: SidecarWriteKind::Upsert, row_kinds: None, changed_cols_mask: None, partition: None });
        fw.write_batch(&mk_qb("o1", 10)).unwrap();
        push_ctrl(&mut fw, SidecarControlReq::PrepareEpoch { table: c1.clone(), txn_label: "ep_1".into(), epoch_id: 1 });
        push_ctrl(&mut fw, SidecarControlReq::BeginEpoch { table: c2.clone(), txn_label: "ep_1".into(), epoch_id: 1, mode: WriteMode::Upsert });
        push_ctrl(&mut fw, SidecarControlReq::WriteOp { table: c2.clone(), kind: SidecarWriteKind::Upsert, row_kinds: None, changed_cols_mask: None, partition: None });
        fw.write_batch(&mk_qb("i1", 20)).unwrap();
        push_ctrl(&mut fw, SidecarControlReq::PrepareEpoch { table: c2.clone(), txn_label: "ep_1".into(), epoch_id: 1 });
        // Commit c1 fails first time -> prepared_epochs must be retained!
        push_ctrl(&mut fw, SidecarControlReq::CommitEpoch { table: c1.clone(), token: tok1.clone() });
        // Retry commit c1 -> succeeds!
        push_ctrl(&mut fw, SidecarControlReq::CommitEpoch { table: c1.clone(), token: tok1 });
        // Commit c2 with SAME label "ep_1" -> MUST NOT collide with c1!
        push_ctrl(&mut fw, SidecarControlReq::CommitEpoch { table: c2.clone(), token: tok2 });

        let mut resp_buf = Vec::new();
        serve_mongo_sidecar_loop(&mut be, Cursor::new(req_buf), &mut resp_buf).unwrap();

        let mut fr = SidecarFrameReader::new(Cursor::new(resp_buf));
        let mut resps = Vec::new();
        while let Some(SidecarFrame::Control(b)) = fr.read_frame().unwrap() {
            resps.push(serde_json::from_slice::<SidecarControlResp>(&b).unwrap());
        }
        assert!(matches!(resps[6], SidecarControlResp::Error { .. }), "1st c1 commit must fail");
        assert!(matches!(resps[7], SidecarControlResp::Committed { physical_rows_written: 1, skipped_duplicate: false, .. }), "retry c1 commit must succeed");
        assert!(matches!(resps[8], SidecarControlResp::Committed { physical_rows_written: 1, skipped_duplicate: false, .. }), "c2 must not collide with c1");
        assert_eq!(be.inner.collection_docs(&c1).unwrap().len(), 1);
        assert_eq!(be.inner.collection_docs(&c2).unwrap().len(), 1);
    }

    #[test]
    fn partial_update_lookup_false_preserves_polymorphic_spill_on_known_typed_column() {
        use crate::mongodb::bulk_write::OVERFLOW_PARTIAL_SENTINEL;
        use arrow_array::Array;
        use deltaring_connector::OVERFLOW_JSON_COLUMN;

        // ControlledFlatten + full_document_update_lookup = false:
        // Initial document infers schema [_id: Utf8View, score: Int64, _overflow_json: Utf8View(Json)].
        let mut be = InMemoryMongoBackend::new(MongoSchemaMode::default(), false);
        let coll = TableId::new("app", "scores");
        be.insert_json_doc(&coll, r#"{"_id":"d1","score":100}"#).unwrap();
        let fence_tok = be.latest_resume_token().unwrap();
        // 1) Polymorphic partial update on known Int64 column `score` -> "N/A"
        be.update_doc(&coll, "d1", r#"{"score":"N/A"}"#, Vec::new()).unwrap();
        // 2) Normal typed partial update on known Int64 column `score` -> 42
        be.update_doc(&coll, "d1", r#"{"score":42}"#, Vec::new()).unwrap();

        let mut req_buf = Vec::new();
        let mut fw = SidecarFrameWriter::new(&mut req_buf);
        let push_ctrl = |fw: &mut SidecarFrameWriter<&mut Vec<u8>>, r: SidecarControlReq| {
            fw.write_control(&serde_json::to_vec(&r).unwrap()).unwrap();
        };
        push_ctrl(&mut fw, SidecarControlReq::TableSpec { table: coll.clone() });
        push_ctrl(&mut fw, SidecarControlReq::NextCdcEvent { after_cursor: Some(OpaqueCursor::from_u64(fence_tok)) });
        push_ctrl(&mut fw, SidecarControlReq::NextCdcEvent { after_cursor: None });

        let mut resp_buf = Vec::new();
        serve_mongo_sidecar_loop(&mut be, Cursor::new(req_buf), &mut resp_buf).unwrap();

        let mut fr = SidecarFrameReader::new(Cursor::new(resp_buf));
        let SidecarFrame::Control(spec_b) = fr.read_frame().unwrap().unwrap() else { panic!("spec ctrl"); };
        assert!(matches!(serde_json::from_slice::<SidecarControlResp>(&spec_b).unwrap(), SidecarControlResp::Spec(Some(_))));

        // Event 1: polymorphic update {"score": "N/A"}
        let SidecarFrame::Control(c1_b) = fr.read_frame().unwrap().unwrap() else { panic!("cdc1 ctrl"); };
        let SidecarControlResp::Cdc(SidecarCdcWire::Data { changed_cols_mask: Some(mask1), .. }) =
            serde_json::from_slice::<SidecarControlResp>(&c1_b).unwrap()
        else { panic!("expected Cdc Data with mask"); };
        let SidecarFrame::Batch(qb1) = fr.read_frame().unwrap().unwrap() else { panic!("cdc1 batch"); };

        let ov_idx = qb1.payload.schema().index_of(OVERFLOW_JSON_COLUMN).unwrap();
        assert_eq!(qb1.payload.schema().field_with_name("score").unwrap().data_type(), &DataType::Int64);
        assert!(mask1[ov_idx], "_overflow_json mask bit MUST be true on polymorphic spill");
        assert!(qb1.payload.column_by_name("score").unwrap().is_null(0));
        let ov_col = qb1.payload.column(ov_idx).as_any().downcast_ref::<StringViewArray>().unwrap();
        assert!(!ov_col.is_null(0));
        let ov_json: serde_json::Value = serde_json::from_str(ov_col.value(0)).unwrap();
        assert_eq!(ov_json[OVERFLOW_PARTIAL_SENTINEL], serde_json::json!(true));
        assert_eq!(ov_json["score"], serde_json::json!("N/A"));

        let ops1 = batch_to_mongo_bulk_ops_filtered(
            &qb1.payload, &["_id".into()], false, Some(&mask1), qb1.dlq_mask.as_ref(),
        ).unwrap();
        assert_eq!(ops1.len(), 1);
        match &ops1[0] {
            MongoBulkOp::UpdateSet { id, set_fields, unset_fields } => {
                assert_eq!(id, "d1");
                assert_eq!(set_fields.get("score"), Some(&serde_json::json!("N/A")), "must NOT overwrite score with null");
                assert!(unset_fields.is_empty());
            }
            other => panic!("expected UpdateSet (NOT ReplaceOne), got {other:?}"),
        }

        // Event 2: normal typed update {"score": 42} -> _overflow_json stays NULL and mask[ov_idx] == false!
        let SidecarFrame::Control(c2_b) = fr.read_frame().unwrap().unwrap() else { panic!("cdc2 ctrl"); };
        let SidecarControlResp::Cdc(SidecarCdcWire::Data { changed_cols_mask: Some(mask2), .. }) =
            serde_json::from_slice::<SidecarControlResp>(&c2_b).unwrap()
        else { panic!("expected Cdc Data 2"); };
        let SidecarFrame::Batch(qb2) = fr.read_frame().unwrap().unwrap() else { panic!("cdc2 batch"); };
        assert!(!mask2[ov_idx], "normal typed update must keep _overflow_json mask=false");
        assert!(qb2.payload.column(ov_idx).is_null(0));
        let ops2 = batch_to_mongo_bulk_ops_filtered(
            &qb2.payload, &["_id".into()], false, Some(&mask2), qb2.dlq_mask.as_ref(),
        ).unwrap();
        assert!(matches!(
            &ops2[0],
            MongoBulkOp::UpdateSet { id, set_fields, unset_fields }
                if id == "d1" && set_fields.get("score") == Some(&serde_json::json!(42)) && unset_fields.is_empty()
        ));
    }
}
