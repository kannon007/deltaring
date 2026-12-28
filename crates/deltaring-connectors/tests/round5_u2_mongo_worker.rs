//! Regression tests for `R5-RL-3`: atomic MongoDB `OverwriteTable` (incl. empty `ops`),
//! rollback on bulk error, standalone `p.truncated` retry guard, `AbortByLabel` scoping,
//! and strict `updated_fields_json` validation.

#![forbid(unsafe_code)]

use std::io::Cursor;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    ConnectorError, OpaqueCursor, SidecarCdcWire, SidecarControlReq, SidecarControlResp,
    SidecarFrame, SidecarFrameReader, SidecarFrameWriter, SidecarWriteKind, TableId, WriteMode,
};
use deltaring_connectors::mongodb::backend::{
    InMemoryMongoBackend, MongoChangeOp, MongoChangeRecord, MongoCollectionBackend,
};
use deltaring_connectors::mongodb::bulk_write::MongoBulkOp;
use deltaring_connectors::mongodb::doc_normalizer::MongoSchemaMode;
use deltaring_connectors::mongodb::worker::serve_mongo_sidecar_loop;
use deltaring_core::{DeltaBatch, FrameEnvelope};

struct FaultyMongoBackend {
    inner: InMemoryMongoBackend,
    atomic_overwrite: bool,
    fail_bulk_once: bool,
    truncate_calls: usize,
    atomic_overwrite_calls: usize,
}

impl MongoCollectionBackend for FaultyMongoBackend {
    fn schema_mode(&self) -> MongoSchemaMode { self.inner.schema_mode() }
    fn full_document_update_lookup(&self) -> bool { self.inner.full_document_update_lookup() }
    fn list_collections(&mut self) -> Result<Vec<TableId>, ConnectorError> { self.inner.list_collections() }
    fn sample_docs(&mut self, c: &TableId, l: usize) -> Result<Vec<String>, ConnectorError> { self.inner.sample_docs(c, l) }
    fn next_id_bound(&mut self, c: &TableId, a: Option<&str>, t: usize) -> Result<(Option<String>, bool), ConnectorError> { self.inner.next_id_bound(c, a, t) }
    fn scan_id_range(&mut self, c: &TableId, l: Option<&str>, u: Option<&str>) -> Result<Vec<String>, ConnectorError> { self.inner.scan_id_range(c, l, u) }
    fn latest_resume_token(&mut self) -> Result<u64, ConnectorError> { self.inner.latest_resume_token() }
    fn seek_after_resume_token(&mut self, t: u64) -> Result<(), ConnectorError> { self.inner.seek_after_resume_token(t) }
    fn next_change(&mut self) -> Result<Option<MongoChangeRecord>, ConnectorError> { self.inner.next_change() }
    fn ack_resume_token(&mut self, t: u64) -> Result<(), ConnectorError> { self.inner.ack_resume_token(t) }
    fn truncate_collection(&mut self, c: &TableId) -> Result<(), ConnectorError> {
        self.truncate_calls += 1;
        self.inner.truncate_collection(c)
    }
    fn execute_bulk_write(&mut self, c: &TableId, ops: &[MongoBulkOp]) -> Result<u64, ConnectorError> {
        if self.fail_bulk_once {
            self.fail_bulk_once = false;
            return Err(ConnectorError::Transport("injected bulk failure".into()));
        }
        self.inner.execute_bulk_write(c, ops)
    }
    fn is_epoch_committed(&mut self, db: &str, lbl: &str) -> Result<bool, ConnectorError> { self.inner.is_epoch_committed(db, lbl) }
    fn record_epoch_committed(&mut self, db: &str, lbl: &str) -> Result<(), ConnectorError> { self.inner.record_epoch_committed(db, lbl) }
    fn supports_atomic_overwrite(&self) -> bool { self.atomic_overwrite }
    fn commit_epoch_atomic_overwrite(
        &mut self,
        c: &TableId,
        db: &str,
        scoped: &str,
        ops: &[MongoBulkOp],
        overwrite: bool,
    ) -> Result<u64, ConnectorError> {
        if !self.atomic_overwrite {
            return self.commit_epoch_atomic(c, db, scoped, ops);
        }
        self.atomic_overwrite_calls += 1;
        let prev = overwrite.then(|| self.inner.collection_docs(c).cloned());
        if overwrite {
            self.truncate_collection(c)?;
        }
        match self.execute_bulk_write(c, ops).and_then(|n| {
            self.inner.record_epoch_committed(db, scoped)?;
            Ok(n)
        }) {
            Ok(n) => Ok(n),
            Err(e) => {
                if let Some(Some(old)) = prev {
                    self.inner.truncate_collection(c)?;
                    let restore_ops: Vec<MongoBulkOp> = old
                        .into_iter()
                        .map(|(id, doc)| MongoBulkOp::ReplaceOne { id, doc })
                        .collect();
                    let _ = self.inner.execute_bulk_write(c, &restore_ops);
                }
                Err(e)
            }
        }
    }
}

fn mk_batch(id: &str, v: i64) -> DeltaBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8View, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(vec![id])),
            Arc::new(Int64Array::from(vec![v])),
        ],
    )
    .unwrap();
    DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 1), rb, None, None).unwrap()
}

fn push(fw: &mut SidecarFrameWriter<&mut Vec<u8>>, req: SidecarControlReq) {
    fw.write_control(&serde_json::to_vec(&req).unwrap()).unwrap();
}

fn read_all_resps(buf: Vec<u8>) -> Vec<SidecarControlResp> {
    let mut fr = SidecarFrameReader::new(Cursor::new(buf));
    let mut out = Vec::new();
    while let Some(SidecarFrame::Control(b)) = fr.read_frame().unwrap() {
        out.push(serde_json::from_slice(&b).unwrap());
    }
    out
}

#[test]
fn atomic_overwrite_rolls_back_on_error_and_handles_empty_ops() {
    let coll = TableId::new("shop", "orders");
    let mut inner = InMemoryMongoBackend::new(MongoSchemaMode::default(), true);
    inner.insert_json_doc(&coll, r#"{"_id":"old1","v":1}"#).unwrap();
    let mut be = FaultyMongoBackend {
        inner,
        atomic_overwrite: true,
        fail_bulk_once: true,
        truncate_calls: 0,
        atomic_overwrite_calls: 0,
    };

    let mut req = Vec::new();
    let mut fw = SidecarFrameWriter::new(&mut req);
    push(&mut fw, SidecarControlReq::BeginEpoch { table: coll.clone(), txn_label: "ow1".into(), epoch_id: 1, mode: WriteMode::OverwriteTable });
    push(&mut fw, SidecarControlReq::WriteOp { table: coll.clone(), kind: SidecarWriteKind::Upsert, row_kinds: None, changed_cols_mask: None, partition: None });
    fw.write_batch(&mk_batch("new1", 2)).unwrap();
    push(&mut fw, SidecarControlReq::PrepareEpoch { table: coll.clone(), txn_label: "ow1".into(), epoch_id: 1 });
    let mut resp = Vec::new();
    serve_mongo_sidecar_loop(&mut be, Cursor::new(req), &mut resp).unwrap();
    let resps = read_all_resps(resp);
    let SidecarControlResp::Prepared(tok1) = resps[2].clone() else { panic!("expected prepared tok1") };

    // Attempt 1 fails inside bulk_write -> old1 MUST remain (rolled back).
    let mut req2 = Vec::new();
    let mut fw2 = SidecarFrameWriter::new(&mut req2);
    push(&mut fw2, SidecarControlReq::BeginEpoch { table: coll.clone(), txn_label: "ow1".into(), epoch_id: 1, mode: WriteMode::OverwriteTable });
    push(&mut fw2, SidecarControlReq::WriteOp { table: coll.clone(), kind: SidecarWriteKind::Upsert, row_kinds: None, changed_cols_mask: None, partition: None });
    fw2.write_batch(&mk_batch("new1", 2)).unwrap();
    push(&mut fw2, SidecarControlReq::PrepareEpoch { table: coll.clone(), txn_label: "ow1".into(), epoch_id: 1 });
    push(&mut fw2, SidecarControlReq::CommitEpoch { table: coll.clone(), token: tok1.clone() });
    let mut resp2 = Vec::new();
    serve_mongo_sidecar_loop(&mut be, Cursor::new(req2), &mut resp2).unwrap();
    let r2 = read_all_resps(resp2);
    assert!(matches!(r2[3], SidecarControlResp::Error { .. }));
    assert!(be.inner.collection_docs(&coll).unwrap().contains_key("old1"));

    // Attempt 2 with empty ops succeeds -> old1 MUST be deleted.
    let mut req3 = Vec::new();
    let mut fw3 = SidecarFrameWriter::new(&mut req3);
    push(&mut fw3, SidecarControlReq::BeginEpoch { table: coll.clone(), txn_label: "ow_empty".into(), epoch_id: 2, mode: WriteMode::OverwriteTable });
    push(&mut fw3, SidecarControlReq::PrepareEpoch { table: coll.clone(), txn_label: "ow_empty".into(), epoch_id: 2 });
    let mut resp3 = Vec::new();
    serve_mongo_sidecar_loop(&mut be, Cursor::new(req3), &mut resp3).unwrap();
    let SidecarControlResp::Prepared(tok_empty) = read_all_resps(resp3)[1].clone() else { panic!("expected tok_empty") };

    let mut req4 = Vec::new();
    let mut fw4 = SidecarFrameWriter::new(&mut req4);
    push(&mut fw4, SidecarControlReq::BeginEpoch { table: coll.clone(), txn_label: "ow_empty".into(), epoch_id: 2, mode: WriteMode::OverwriteTable });
    push(&mut fw4, SidecarControlReq::PrepareEpoch { table: coll.clone(), txn_label: "ow_empty".into(), epoch_id: 2 });
    push(&mut fw4, SidecarControlReq::CommitEpoch { table: coll.clone(), token: tok_empty });
    let mut resp4 = Vec::new();
    serve_mongo_sidecar_loop(&mut be, Cursor::new(req4), &mut resp4).unwrap();
    let r4 = read_all_resps(resp4);
    assert!(matches!(r4[2], SidecarControlResp::Committed { physical_rows_written: 0, skipped_duplicate: false, .. }));
    assert!(be.inner.collection_docs(&coll).is_none_or(|m| m.is_empty()));
    assert_eq!(be.atomic_overwrite_calls, 2);
}

#[test]
fn standalone_overwrite_retry_skips_retruncate_and_abort_by_label_is_scoped() {
    let t_a = TableId::new("shop", "a");
    let t_b = TableId::new("shop", "b");
    let mut inner = InMemoryMongoBackend::new(MongoSchemaMode::default(), true);
    inner.insert_json_doc(&t_a, r#"{"_id":"old","v":1}"#).unwrap();
    let mut be = FaultyMongoBackend {
        inner,
        atomic_overwrite: false,
        fail_bulk_once: true,
        truncate_calls: 0,
        atomic_overwrite_calls: 0,
    };

    // Standalone overwrite: Commit 1 truncates once then fails bulk -> Commit 2 MUST NOT re-truncate.
    let mut req = Vec::new();
    let mut fw = SidecarFrameWriter::new(&mut req);
    push(&mut fw, SidecarControlReq::BeginEpoch { table: t_a.clone(), txn_label: "ep1".into(), epoch_id: 1, mode: WriteMode::OverwriteTable });
    push(&mut fw, SidecarControlReq::WriteOp { table: t_a.clone(), kind: SidecarWriteKind::Upsert, row_kinds: None, changed_cols_mask: None, partition: None });
    fw.write_batch(&mk_batch("new", 9)).unwrap();
    push(&mut fw, SidecarControlReq::PrepareEpoch { table: t_a.clone(), txn_label: "ep1".into(), epoch_id: 1 });
    let mut resp = Vec::new();
    serve_mongo_sidecar_loop(&mut be, Cursor::new(req), &mut resp).unwrap();
    let SidecarControlResp::Prepared(tok) = read_all_resps(resp)[2].clone() else { panic!("expected tok") };

    let mut req2 = Vec::new();
    let mut fw2 = SidecarFrameWriter::new(&mut req2);
    push(&mut fw2, SidecarControlReq::BeginEpoch { table: t_a.clone(), txn_label: "ep1".into(), epoch_id: 1, mode: WriteMode::OverwriteTable });
    push(&mut fw2, SidecarControlReq::WriteOp { table: t_a.clone(), kind: SidecarWriteKind::Upsert, row_kinds: None, changed_cols_mask: None, partition: None });
    fw2.write_batch(&mk_batch("new", 9)).unwrap();
    push(&mut fw2, SidecarControlReq::PrepareEpoch { table: t_a.clone(), txn_label: "ep1".into(), epoch_id: 1 });
    // Mismatched AbortByLabel (wrong table and wrong label) MUST NOT clear prepared or active epochs.
    push(&mut fw2, SidecarControlReq::BeginEpoch { table: t_a.clone(), txn_label: "active1".into(), epoch_id: 2, mode: WriteMode::Upsert });
    push(&mut fw2, SidecarControlReq::AbortByLabel { table: t_b.clone(), txn_label: "active1".into(), token: None });
    push(&mut fw2, SidecarControlReq::AbortByLabel { table: t_a.clone(), txn_label: "other".into(), token: None });
    push(&mut fw2, SidecarControlReq::WriteOp { table: t_a.clone(), kind: SidecarWriteKind::Upsert, row_kinds: None, changed_cols_mask: None, partition: None });
    fw2.write_batch(&mk_batch("still_active", 3)).unwrap();
    // Prepare active1, then re-stage ep1 for retry test.
    push(&mut fw2, SidecarControlReq::PrepareEpoch { table: t_a.clone(), txn_label: "active1".into(), epoch_id: 2 });
    push(&mut fw2, SidecarControlReq::BeginEpoch { table: t_a.clone(), txn_label: "ep1".into(), epoch_id: 1, mode: WriteMode::OverwriteTable });
    push(&mut fw2, SidecarControlReq::WriteOp { table: t_a.clone(), kind: SidecarWriteKind::Upsert, row_kinds: None, changed_cols_mask: None, partition: None });
    fw2.write_batch(&mk_batch("new", 9)).unwrap();
    push(&mut fw2, SidecarControlReq::PrepareEpoch { table: t_a.clone(), txn_label: "ep1".into(), epoch_id: 1 });
    push(&mut fw2, SidecarControlReq::CommitEpoch { table: t_a.clone(), token: tok.clone() });
    push(&mut fw2, SidecarControlReq::CommitEpoch { table: t_a.clone(), token: tok });
    let mut resp2 = Vec::new();
    serve_mongo_sidecar_loop(&mut be, Cursor::new(req2), &mut resp2).unwrap();
    let r2 = read_all_resps(resp2);
    assert!(matches!(r2[6], SidecarControlResp::RowsWritten(1)), "mismatched AbortByLabel must preserve active_epoch");
    assert!(matches!(r2[11], SidecarControlResp::Error { .. }), "1st standalone commit fails bulk");
    assert!(matches!(r2[12], SidecarControlResp::Committed { physical_rows_written: 1, .. }), "retry succeeds");
    assert_eq!(be.truncate_calls, 1, "p.truncated guard must skip re-truncate on retry");
    assert!(be.inner.collection_docs(&t_a).unwrap().contains_key("new"));
    assert!(!be.inner.collection_docs(&t_a).unwrap().contains_key("old"));
}

struct BadUpdateCdcBackend {
    mode: MongoSchemaMode,
    pending: Option<MongoChangeRecord>,
}

impl MongoCollectionBackend for BadUpdateCdcBackend {
    fn schema_mode(&self) -> MongoSchemaMode { self.mode }
    fn full_document_update_lookup(&self) -> bool { false }
    fn list_collections(&mut self) -> Result<Vec<TableId>, ConnectorError> { Ok(vec![]) }
    fn sample_docs(&mut self, _: &TableId, _: usize) -> Result<Vec<String>, ConnectorError> {
        Ok(vec![r#"{"_id":"d1","x":1}"#.into()])
    }
    fn next_id_bound(&mut self, _: &TableId, _: Option<&str>, _: usize) -> Result<(Option<String>, bool), ConnectorError> { Ok((None, false)) }
    fn scan_id_range(&mut self, _: &TableId, _: Option<&str>, _: Option<&str>) -> Result<Vec<String>, ConnectorError> { Ok(vec![]) }
    fn latest_resume_token(&mut self) -> Result<u64, ConnectorError> { Ok(1) }
    fn seek_after_resume_token(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn next_change(&mut self) -> Result<Option<MongoChangeRecord>, ConnectorError> { Ok(self.pending.take()) }
    fn ack_resume_token(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn truncate_collection(&mut self, _: &TableId) -> Result<(), ConnectorError> { Ok(()) }
    fn execute_bulk_write(&mut self, _: &TableId, _: &[MongoBulkOp]) -> Result<u64, ConnectorError> { Ok(0) }
    fn is_epoch_committed(&mut self, _: &str, _: &str) -> Result<bool, ConnectorError> { Ok(false) }
    fn record_epoch_committed(&mut self, _: &str, _: &str) -> Result<(), ConnectorError> { Ok(()) }
}

#[test]
fn invalid_or_non_object_updated_fields_json_fails_closed_for_both_modes() {
    let coll = TableId::new("app", "events");
    for mode in [MongoSchemaMode::RawDocument, MongoSchemaMode::default()] {
        for bad_json in ["{not-json", "[1,2,3]", "\"scalar\""] {
            let mut be = BadUpdateCdcBackend {
                mode,
                pending: Some(MongoChangeRecord {
                    resume_token: 2,
                    resume_cursor: Some(OpaqueCursor::from_u64(2)),
                    collection: coll.clone(),
                    op: MongoChangeOp::Update {
                        id: "d1".into(),
                        full_doc_json: None,
                        updated_fields_json: bad_json.into(),
                        removed_fields: vec![],
                    },
                }),
            };
            let mut req = Vec::new();
            let mut fw = SidecarFrameWriter::new(&mut req);
            push(&mut fw, SidecarControlReq::TableSpec { table: coll.clone() });
            push(&mut fw, SidecarControlReq::NextCdcEvent { after_cursor: None });
            let mut resp = Vec::new();
            serve_mongo_sidecar_loop(&mut be, Cursor::new(req), &mut resp).unwrap();
            let resps = read_all_resps(resp);
            assert!(
                matches!(&resps[1], SidecarControlResp::Error { message } if message.contains("updated_fields_json")),
                "mode={mode:?} bad={bad_json} got {:?}",
                resps[1]
            );
            assert!(!matches!(resps[1], SidecarControlResp::Cdc(SidecarCdcWire::Data { .. })));
        }
    }
}
