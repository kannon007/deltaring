//! MongoDB Sidecar Protocol Loop (`serve_mongo_sidecar_loop`).
//!
//! Speaks [`deltaring_connector::SidecarControlReq`] / [`deltaring_connector::SidecarControlResp`]
//! + zero-copy Arrow IPC [`deltaring_connector::SidecarFrame::Batch`] over any `Read`/`Write` pair.

use std::collections::{BTreeMap, HashSet};
use std::io::{Read, Write};

use arrow_schema::SchemaRef;
use deltaring_connector::{
    apply_evolutions_to_schema, ConnectorError, OpaqueCursor, RowKind, SidecarCdcWire,
    SidecarControlReq, SidecarControlResp, SidecarFrame, SidecarFrameReader, SidecarFrameWriter,
    SidecarTableSpecWire, SidecarWriteKind, TableId, TableSchemaPlan, TableSpec, WriteMode,
    OVERFLOW_JSON_COLUMN,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::backend::{MongoChangeOp, MongoCollectionBackend};
use super::bulk_write::{
    batch_to_mongo_bulk_ops_multi, MongoBulkOp, OVERFLOW_PARTIAL_SENTINEL, OVERFLOW_UNSET_SENTINEL,
};
use super::doc_normalizer::{
    canonical_id_to_json_value, decode_mongo_docs_to_batch, infer_mongo_arrow_schema,
};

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
    label: String,
    epoch_id: u64,
    rows: u64,
    skipped_dup: bool,
}

struct MongoPreparedEpoch {
    overwrite: bool,
    staged_ops: Vec<MongoBulkOp>,
}

struct ActiveMongoEpoch {
    table: TableId,
    label: String,
    epoch_id: u64,
    dup: bool,
    overwrite: bool,
    ops: Vec<MongoBulkOp>,
    rows: u64,
}

/// Runs the MongoDB Arrow IPC Sidecar protocol loop until EOF on `reader`.
pub fn serve_mongo_sidecar_loop<B: MongoCollectionBackend, R: Read, W: Write>(
    backend: &mut B,
    reader: R,
    writer: W,
) -> Result<(), ConnectorError> {
    let mut r = SidecarFrameReader::new(reader);
    let mut w = SidecarFrameWriter::new(writer);
    let mut cached_schemas: BTreeMap<TableId, SchemaRef> = BTreeMap::new();
    let mut sink_table_pks: BTreeMap<TableId, Vec<String>> = BTreeMap::new();
    let mut prepared_epochs: BTreeMap<(String, String), MongoPreparedEpoch> = BTreeMap::new();
    let mut active_epoch: Option<ActiveMongoEpoch> = None;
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
                    let bound: MongoSplitBound =
                        serde_json::from_slice(&payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
                    let docs = backend.scan_id_range(&table, bound.lower_excl.as_deref(), bound.upper_incl.as_deref())?;
                    if docs.is_empty() {
                        return Ok(SidecarControlResp::SplitBatches { batch_count: 0 });
                    }
                    let schema = match cached_schemas.get(&table).cloned() {
                        Some(s) => s,
                        None => infer_mongo_arrow_schema(&docs, backend.schema_mode()),
                    };
                    trailing_batches.push(decode_mongo_docs_to_batch(&schema, &docs, None, split_id.max(1))?);
                    Ok(SidecarControlResp::SplitBatches { batch_count: 1 })
                }
                SidecarControlReq::FenceCursor => {
                    let cur = OpaqueCursor::from_u64(backend.latest_resume_token()?);
                    Ok(SidecarControlResp::Fence { cursor: cur, exported_snapshot_id: None })
                }
                SidecarControlReq::NextCdcEvent { after_cursor } => {
                    if let Some(tok) = after_cursor.as_ref().and_then(OpaqueCursor::to_u64) {
                        backend.seek_after_resume_token(tok)?;
                    }
                    let Some(ch) = backend.next_change()? else {
                        return Ok(SidecarControlResp::Cdc(SidecarCdcWire::None));
                    };
                    let cur = OpaqueCursor::from_u64(ch.resume_token);
                    let schema = match cached_schemas.get(&ch.collection).cloned() {
                        Some(s) => s,
                        None => {
                            let s = infer_mongo_arrow_schema(&backend.sample_docs(&ch.collection, 32)?, backend.schema_mode());
                            cached_schemas.insert(ch.collection.clone(), s.clone());
                            s
                        }
                    };
                    match ch.op {
                        MongoChangeOp::DropCollection => Ok(SidecarControlResp::Cdc(SidecarCdcWire::Truncate {
                            xid: None, tables: vec![ch.collection], cursor: cur,
                        })),
                        MongoChangeOp::Insert { full_doc_json } => {
                            trailing_batches.push(decode_mongo_docs_to_batch(&schema, &[full_doc_json], Some(vec![1]), ch.resume_token)?);
                            Ok(SidecarControlResp::Cdc(SidecarCdcWire::Data {
                                xid: None, table: ch.collection, cursor: cur,
                                row_kinds: Some(vec![RowKind::Insert as u8]), changed_cols_mask: None,
                            }))
                        }
                        MongoChangeOp::Replace { full_doc_json } => {
                            trailing_batches.push(decode_mongo_docs_to_batch(&schema, &[full_doc_json], Some(vec![1]), ch.resume_token)?);
                            Ok(SidecarControlResp::Cdc(SidecarCdcWire::Data {
                                xid: None, table: ch.collection, cursor: cur,
                                row_kinds: Some(vec![RowKind::UpdateAfter as u8]), changed_cols_mask: None,
                            }))
                        }
                        MongoChangeOp::Update { id, full_doc_json, updated_fields_json, removed_fields } => {
                            let (doc_s, mask) = if let Some(full) = full_doc_json {
                                (full, None)
                            } else {
                                let mut upd_map: Map<String, Value> =
                                    serde_json::from_str(&updated_fields_json).unwrap_or_default();
                                upd_map.insert("_id".into(), canonical_id_to_json_value(&id)?);
                                let known: HashSet<&str> = schema
                                    .fields()
                                    .iter()
                                    .map(|f| f.name().as_str())
                                    .filter(|&n| n != "_id" && n != OVERFLOW_JSON_COLUMN)
                                    .collect();
                                let all_unsets: Vec<Value> = removed_fields
                                    .iter()
                                    .filter(|rf| rf.as_str() != "_id")
                                    .map(|rf| Value::String(rf.clone()))
                                    .collect();
                                let has_ov_col = schema.column_with_name(OVERFLOW_JSON_COLUMN).is_some();
                                let has_dyn_upd = upd_map.keys().any(|k| k != "_id" && !known.contains(k.as_str()));
                                let any_overflow = has_ov_col && (has_dyn_upd || !all_unsets.is_empty());
                                if any_overflow {
                                    let mut ov_meta = Map::new();
                                    ov_meta.insert(OVERFLOW_PARTIAL_SENTINEL.into(), Value::Bool(true));
                                    if !all_unsets.is_empty() {
                                        ov_meta.insert(OVERFLOW_UNSET_SENTINEL.into(), Value::Array(all_unsets));
                                    }
                                    upd_map.insert(OVERFLOW_JSON_COLUMN.into(), Value::Object(ov_meta));
                                }
                                let m: Vec<bool> = schema
                                    .fields()
                                    .iter()
                                    .map(|f| {
                                        f.name() == "_id"
                                            || (f.name() == OVERFLOW_JSON_COLUMN && any_overflow)
                                            || upd_map.contains_key(f.name())
                                            || removed_fields.iter().any(|rf| rf == f.name())
                                    })
                                    .collect();
                                (
                                    serde_json::to_string(&upd_map)
                                        .map_err(|e| ConnectorError::Protocol(e.to_string()))?,
                                    Some(m),
                                )
                            };
                            trailing_batches.push(decode_mongo_docs_to_batch(&schema, &[doc_s], Some(vec![1]), ch.resume_token)?);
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
                            trailing_batches.push(decode_mongo_docs_to_batch(&schema, &[stub], Some(vec![-1]), ch.resume_token)?);
                            Ok(SidecarControlResp::Cdc(SidecarCdcWire::Data {
                                xid: None, table: ch.collection, cursor: cur,
                                row_kinds: Some(vec![RowKind::Delete as u8]), changed_cols_mask: None,
                            }))
                        }
                    }
                }
                SidecarControlReq::AckCursor { cursor } => {
                    if let Some(tok) = cursor.to_u64() {
                        backend.ack_resume_token(tok)?;
                    }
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
                    let dup = backend.is_epoch_committed(&table.namespace, &txn_label)?;
                    prepared_epochs.remove(&(table.namespace.clone(), txn_label.clone()));
                    active_epoch = Some(ActiveMongoEpoch {
                        table,
                        label: txn_label,
                        epoch_id,
                        dup,
                        overwrite: mode == WriteMode::OverwriteTable,
                        ops: Vec::new(),
                        rows: 0,
                    });
                    Ok(SidecarControlResp::Unit)
                }
                SidecarControlReq::WriteOp { table, kind, changed_cols_mask, .. } => {
                    let Some(SidecarFrame::Batch(qb)) = r.read_frame().map_err(|e| ConnectorError::Transport(e.to_string()))? else {
                        active_epoch = None;
                        return Err(ConnectorError::Protocol("WriteOp missing trailing Batch frame".into()));
                    };
                    let Some(mut st) = active_epoch.take() else {
                        return Err(ConnectorError::InvalidInput("WriteOp outside active MongoDB epoch".into()));
                    };
                    if st.table != table {
                        return Err(ConnectorError::InvalidInput("WriteOp table mismatch with active MongoDB epoch".into()));
                    }
                    if st.dup { active_epoch = Some(st); return Ok(SidecarControlResp::RowsWritten(0)); }
                    let is_del = match kind {
                        SidecarWriteKind::Append | SidecarWriteKind::Upsert => false,
                        SidecarWriteKind::DeleteByKey => true,
                        other => return Err(ConnectorError::InvalidInput(format!("unsupported MongoDB SidecarWriteKind: {other:?}"))),
                    };
                    let pks = sink_table_pks.get(&table).map(Vec::as_slice).unwrap_or(&default_id_pk);
                    let ops = batch_to_mongo_bulk_ops_multi(&qb.payload, pks, is_del, changed_cols_mask.as_deref())?;
                    let n = qb.payload.num_rows() as u64;
                    st.ops.extend(ops);
                    st.rows += n;
                    active_epoch = Some(st);
                    Ok(SidecarControlResp::RowsWritten(n))
                }
                SidecarControlReq::PrepareEpoch { table, txn_label, epoch_id } => {
                    let Some(st) = active_epoch.take() else {
                        return Err(ConnectorError::InvalidInput("PrepareEpoch without active MongoDB epoch".into()));
                    };
                    if st.table != table || st.label != txn_label || st.epoch_id != epoch_id {
                        return Err(ConnectorError::InvalidInput("PrepareEpoch label/epoch mismatch".into()));
                    }
                    let handle = MongoPreparedHandle {
                        db: table.namespace.clone(),
                        label: st.label.clone(),
                        epoch_id: st.epoch_id,
                        rows: st.rows,
                        skipped_dup: st.dup,
                    };
                    if !st.dup {
                        prepared_epochs.insert(
                            (table.namespace, st.label),
                            MongoPreparedEpoch { overwrite: st.overwrite, staged_ops: st.ops },
                        );
                    }
                    Ok(SidecarControlResp::Prepared(
                        serde_json::to_vec(&handle).map_err(|e| ConnectorError::Protocol(e.to_string()))?,
                    ))
                }
                SidecarControlReq::CommitEpoch { table, token } => {
                    let h: MongoPreparedHandle =
                        serde_json::from_slice(&token).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
                    if h.skipped_dup || backend.is_epoch_committed(&h.db, &h.label)? {
                        prepared_epochs.remove(&(h.db, h.label));
                        return Ok(SidecarControlResp::Committed {
                            epoch_or_version: h.epoch_id,
                            physical_rows_written: 0,
                            skipped_duplicate: true,
                        });
                    }
                    let Some(p) = prepared_epochs.remove(&(h.db.clone(), h.label.clone())) else {
                        return Err(ConnectorError::Transport(format!(
                            "MongoDB prepared epoch '{}' missing after sidecar restart; replay epoch",
                            h.label
                        )));
                    };
                    if p.overwrite {
                        backend.truncate_collection(&table)?;
                    }
                    let _ = backend.execute_bulk_write(&table, &p.staged_ops)?;
                    backend.record_epoch_committed(&h.db, &h.label)?;
                    Ok(SidecarControlResp::Committed {
                        epoch_or_version: h.epoch_id,
                        physical_rows_written: h.rows,
                        skipped_duplicate: false,
                    })
                }
                SidecarControlReq::AbortByLabel { table, txn_label, .. } => {
                    active_epoch = None;
                    prepared_epochs.remove(&(table.namespace, txn_label));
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
