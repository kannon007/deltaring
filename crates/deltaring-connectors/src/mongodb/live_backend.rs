//! Production Live MongoDB 5/6/7/8 Backend (`LiveMongoBackend`) atop pure Safe-Rust `OP_MSG`.
//!
//! Implements [`MongoCollectionBackend`] with real BSON Change Stream `OpaqueCursor` resume tokens
//! (including `postBatchResumeToken` idle fencing), bijective Extended JSON v2 `_id` lazy splits,
//! `Drop`-guarded server cursor cleanup (`killCursors`), and bounded idempotent `bulkWrite`.

use std::collections::VecDeque;

use deltaring_connector::{ConnectorError, OpaqueCursor, TableId};
use serde_json::{json, Value};

use super::backend::{MongoChangeRecord, MongoCollectionBackend};
use super::bson_codec::{
    decode_bson_doc_extjson, encode_bson_ordered_doc, encode_extjson_doc,
    extract_raw_bson_doc_array, extract_raw_bson_doc_field, BsonArg,
};
use super::bulk_write::{encode_mongo_bulk_op, EncodedMongoWrite, MongoBulkOp};
use super::doc_normalizer::{canonical_id_to_json_value, extract_canonical_id, MongoSchemaMode};
use super::live_backend_ops::{
    check_write_errors, cursor_batch_values, extract_cursor_id, parse_change_event, push_user_coll,
};
use super::wire_client::{MongoCommandReply, MongoWireClient, MongoWireConfig};

pub const MONGO_LEDGER_COLLECTION: &str = "_deltaring_sink_commits";
const DEFAULT_BULK_MAX_OPS: usize = 1_000;
const DEFAULT_BULK_MAX_BYTES: usize = 12 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct LiveMongoConfig {
    pub wire: MongoWireConfig,
    pub database: String,
    pub schema_mode: MongoSchemaMode,
    pub full_document_update_lookup: bool,
    pub change_stream_max_await_ms: u32,
    pub bulk_max_ops: usize,
    pub bulk_max_bytes: usize,
}

impl LiveMongoConfig {
    pub fn new(wire: MongoWireConfig, database: impl Into<String>) -> Self {
        Self {
            wire,
            database: database.into(),
            schema_mode: MongoSchemaMode::default(),
            full_document_update_lookup: true,
            change_stream_max_await_ms: 500,
            bulk_max_ops: DEFAULT_BULK_MAX_OPS,
            bulk_max_bytes: DEFAULT_BULK_MAX_BYTES,
        }
    }
}

/// Live MongoDB backend speaking `OP_MSG` + `SCRAM-SHA-256` directly to MongoDB 5/6/7/8.
pub struct LiveMongoBackend {
    client: MongoWireClient,
    cfg: LiveMongoConfig,
    cs_cursor_id: Option<i64>,
    cs_pending: VecDeque<MongoChangeRecord>,
    cs_last_resume_token: Option<Vec<u8>>,
    cs_seek_after: Option<Vec<u8>>,
    cs_event_seq: u64,
}

impl LiveMongoBackend {
    pub fn connect(cfg: LiveMongoConfig) -> Result<Self, ConnectorError> {
        if cfg.database.trim().is_empty() {
            return Err(ConnectorError::InvalidInput("LiveMongoConfig.database must be non-empty".into()));
        }
        let client = MongoWireClient::connect(&cfg.wire)?;
        Ok(Self {
            client, cfg, cs_cursor_id: None, cs_pending: VecDeque::new(),
            cs_last_resume_token: None, cs_seek_after: None, cs_event_seq: 0,
        })
    }

    pub fn client(&self) -> &MongoWireClient { &self.client }
    pub fn is_replica_set(&self) -> bool { self.client.is_replica_set() }

    fn kill_cursor_best_effort(&mut self, db: &str, collection: &str, cursor_id: i64) {
        if cursor_id == 0 { return; }
        let coll_v = Value::String(collection.to_string());
        let cursors_v = json!([{ "$numberLong": cursor_id.to_string() }]);
        let _ = self.client.run_command(
            db, &[("killCursors", BsonArg::Json(&coll_v)), ("cursors", BsonArg::Json(&cursors_v))],
        );
    }

    fn close_change_stream(&mut self) {
        if let Some(cid) = self.cs_cursor_id.take() {
            let db = self.cfg.database.clone();
            self.kill_cursor_best_effort(&db, "$cmd.aggregate", cid);
        }
    }

    fn ensure_replset_for_cdc(&self) -> Result<(), ConnectorError> {
        if !self.client.is_replica_set() {
            return Err(ConnectorError::PreflightRejected(
                "MongoDB Change Streams require a replica set (standalone mongod detected)".into(),
            ));
        }
        Ok(())
    }

    fn open_change_stream(&mut self, resume_after: Option<&[u8]>) -> Result<(), ConnectorError> {
        self.ensure_replset_for_cdc()?;
        self.close_change_stream();
        let full_doc = Value::String(
            if self.cfg.full_document_update_lookup { "updateLookup" } else { "default" }.to_string(),
        );
        let mut cs_opts: Vec<(&str, BsonArg<'_>)> = vec![("fullDocument", BsonArg::Json(&full_doc))];
        if let Some(tok) = resume_after.filter(|b| !b.is_empty()) {
            cs_opts.push(("resumeAfter", BsonArg::RawDoc(tok)));
        }
        let cs_inner = encode_bson_ordered_doc(&cs_opts)?;
        let stage0 = encode_bson_ordered_doc(&[("$changeStream", BsonArg::RawDoc(&cs_inner))])?;
        let pipeline = vec![stage0];
        let (one, empty_cur, db) = (json!(1), json!({}), self.cfg.database.clone());
        let reply = self.client.run_command(
            &db,
            &[
                ("aggregate", BsonArg::Json(&one)),
                ("pipeline", BsonArg::RawArray(&pipeline)),
                ("cursor", BsonArg::Json(&empty_cur)),
            ],
        )?;
        self.ingest_change_stream_reply(&reply, "firstBatch")
    }

    fn ingest_change_stream_reply(&mut self, reply: &MongoCommandReply, batch_field: &str) -> Result<(), ConnectorError> {
        let cid = extract_cursor_id(&reply.doc);
        self.cs_cursor_id = (cid != 0).then_some(cid);
        if let Some(pbrt) = extract_raw_bson_doc_field(&reply.raw_bson, &["cursor", "postBatchResumeToken"])? {
            self.cs_last_resume_token = Some(pbrt);
        }
        for ev_raw in extract_raw_bson_doc_array(&reply.raw_bson, &["cursor", batch_field])? {
            let Some(ev_tok) = extract_raw_bson_doc_field(&ev_raw, &["_id"])? else { continue };
            self.cs_last_resume_token = Some(ev_tok.clone());
            let ev = decode_bson_doc_extjson(&ev_raw)?;
            let op_type = ev.get("operationType").and_then(Value::as_str).unwrap_or("");
            if op_type == "invalidate" { self.close_change_stream(); continue; }
            let Some((table, op)) = parse_change_event(&self.cfg.database, op_type, &ev)? else { continue };
            self.cs_event_seq = self.cs_event_seq.saturating_add(1);
            self.cs_pending.push_back(MongoChangeRecord {
                resume_token: self.cs_event_seq,
                resume_cursor: Some(OpaqueCursor::opaque_token(ev_tok)),
                collection: table,
                op,
            });
        }
        Ok(())
    }

    fn flush_write_seq(&mut self, coll: &TableId, cmd: &str, seq_key: &str, docs: &mut Vec<Vec<u8>>) -> Result<(), ConnectorError> {
        if docs.is_empty() { return Ok(()); }
        let (cname, ordered) = (Value::String(coll.name.clone()), Value::Bool(true));
        let reply = self.client.run_command_with_seq(
            &coll.namespace,
            &[(cmd, BsonArg::Json(&cname)), ("ordered", BsonArg::Json(&ordered))],
            Some((seq_key, docs.as_slice())),
        )?;
        docs.clear();
        check_write_errors(&reply.doc, cmd)
    }

    fn run_find_single_batch(&mut self, coll: &TableId, entries: &[(&str, BsonArg<'_>)]) -> Result<Vec<Value>, ConnectorError> {
        let reply = self.client.run_command(&coll.namespace, entries)?;
        Ok(cursor_batch_values(&reply.doc, "firstBatch"))
    }
}

impl Drop for LiveMongoBackend {
    fn drop(&mut self) { self.close_change_stream(); }
}

impl MongoCollectionBackend for LiveMongoBackend {
    fn schema_mode(&self) -> MongoSchemaMode { self.cfg.schema_mode }

    fn list_collections(&mut self) -> Result<Vec<TableId>, ConnectorError> {
        let (one, name_only, db) = (json!(1), Value::Bool(true), self.cfg.database.clone());
        let reply = self.client.run_command(
            &db, &[("listCollections", BsonArg::Json(&one)), ("nameOnly", BsonArg::Json(&name_only))],
        )?;
        let mut out = Vec::new();
        let mut cursor_id = extract_cursor_id(&reply.doc);
        for v in cursor_batch_values(&reply.doc, "firstBatch") { push_user_coll(&db, &v, &mut out); }
        while cursor_id != 0 {
            let cid_val = json!({ "$numberLong": cursor_id.to_string() });
            let col_val = Value::String("$cmd.listCollections".to_string());
            let more = match self.client.run_command(
                &db, &[("getMore", BsonArg::Json(&cid_val)), ("collection", BsonArg::Json(&col_val))],
            ) {
                Ok(r) => r,
                Err(e) => { self.kill_cursor_best_effort(&db, "$cmd.listCollections", cursor_id); return Err(e); }
            };
            cursor_id = extract_cursor_id(&more.doc);
            for v in cursor_batch_values(&more.doc, "nextBatch") { push_user_coll(&db, &v, &mut out); }
        }
        out.sort_by(|a, b| a.namespace.cmp(&b.namespace).then_with(|| a.name.cmp(&b.name)));
        Ok(out)
    }

    fn sample_docs(&mut self, coll: &TableId, limit: usize) -> Result<Vec<String>, ConnectorError> {
        let (cname, lim, single) = (Value::String(coll.name.clone()), json!(limit.max(1) as i32), Value::Bool(true));
        let docs = self.run_find_single_batch(
            coll, &[("find", BsonArg::Json(&cname)), ("limit", BsonArg::Json(&lim)), ("singleBatch", BsonArg::Json(&single))],
        )?;
        docs.iter().map(|d| serde_json::to_string(d).map_err(|e| ConnectorError::Protocol(e.to_string()))).collect()
    }

    fn next_id_bound(&mut self, coll: &TableId, after_id: Option<&str>, target_rows: usize) -> Result<(Option<String>, bool), ConnectorError> {
        let (cname, proj, sort, hint, single) = (
            Value::String(coll.name.clone()), json!({ "_id": 1 }), json!({ "_id": 1 }), json!({ "_id": 1 }), Value::Bool(true),
        );
        let (skip, lim2, lim1) = (json!((target_rows.max(1) - 1) as i64), json!(2), json!(1));
        let (filter, min_bound) = match after_id {
            Some(lo) => { let v = canonical_id_to_json_value(lo)?; (json!({ "_id": { "$ne": v.clone() } }), Some(json!({ "_id": v }))) }
            None => (json!({}), None),
        };
        let mut entries = vec![
            ("find", BsonArg::Json(&cname)), ("filter", BsonArg::Json(&filter)), ("projection", BsonArg::Json(&proj)),
            ("sort", BsonArg::Json(&sort)), ("skip", BsonArg::Json(&skip)), ("limit", BsonArg::Json(&lim2)), ("singleBatch", BsonArg::Json(&single)),
        ];
        if let Some(ref mb) = min_bound { entries.extend([("hint", BsonArg::Json(&hint)), ("min", BsonArg::Json(mb))]); }
        let batch = self.run_find_single_batch(coll, &entries)?;
        if let Some(first) = batch.first() {
            let id = first.get("_id").and_then(extract_canonical_id)
                .ok_or_else(|| ConnectorError::Protocol("MongoDB split doc missing valid _id".into()))?;
            return Ok((Some(id), batch.len() >= 2));
        }
        let mut probe_entries = vec![
            ("find", BsonArg::Json(&cname)), ("filter", BsonArg::Json(&filter)), ("projection", BsonArg::Json(&proj)),
            ("sort", BsonArg::Json(&sort)), ("limit", BsonArg::Json(&lim1)), ("singleBatch", BsonArg::Json(&single)),
        ];
        if let Some(ref mb) = min_bound { probe_entries.extend([("hint", BsonArg::Json(&hint)), ("min", BsonArg::Json(mb))]); }
        match self.run_find_single_batch(coll, &probe_entries)?.first() {
            Some(doc) => Ok((Some(doc.get("_id").and_then(extract_canonical_id)
                .ok_or_else(|| ConnectorError::Protocol("MongoDB tail doc missing valid _id".into()))?), false)),
            None => Ok((None, false)),
        }
    }

    fn scan_id_range(&mut self, coll: &TableId, lower_excl: Option<&str>, upper_incl: Option<&str>) -> Result<Vec<String>, ConnectorError> {
        let (cname, sort, hint) = (Value::String(coll.name.clone()), json!({ "_id": 1 }), json!({ "_id": 1 }));
        let (filter, min_b) = match lower_excl {
            Some(lo) => { let v = canonical_id_to_json_value(lo)?; (json!({ "_id": { "$ne": v.clone() } }), Some(json!({ "_id": v }))) }
            None => (json!({}), None),
        };
        let upper_val = upper_incl.map(canonical_id_to_json_value).transpose()?;
        let max_b = upper_val.as_ref().map(|v| json!({ "_id": v }));
        let mut entries = vec![("find", BsonArg::Json(&cname)), ("filter", BsonArg::Json(&filter)), ("sort", BsonArg::Json(&sort))];
        if min_b.is_some() || max_b.is_some() { entries.push(("hint", BsonArg::Json(&hint))); }
        if let Some(ref mb) = min_b { entries.push(("min", BsonArg::Json(mb))); }
        if let Some(ref xb) = max_b { entries.push(("max", BsonArg::Json(xb))); }
        let reply = self.client.run_command(&coll.namespace, &entries)?;
        let mut out = Vec::new();
        for d in cursor_batch_values(&reply.doc, "firstBatch") {
            out.push(serde_json::to_string(&d).map_err(|e| ConnectorError::Protocol(e.to_string()))?);
        }
        let mut cursor_id = extract_cursor_id(&reply.doc);
        while cursor_id != 0 {
            let cid_val = json!({ "$numberLong": cursor_id.to_string() });
            let more = match self.client.run_command(&coll.namespace, &[("getMore", BsonArg::Json(&cid_val)), ("collection", BsonArg::Json(&cname))]) {
                Ok(r) => r,
                Err(e) => { self.kill_cursor_best_effort(&coll.namespace, &coll.name, cursor_id); return Err(e); }
            };
            cursor_id = extract_cursor_id(&more.doc);
            for d in cursor_batch_values(&more.doc, "nextBatch") {
                out.push(serde_json::to_string(&d).map_err(|e| ConnectorError::Protocol(e.to_string()))?);
            }
        }
        if let Some(hi_v) = upper_val {
            let (eq_f, lim1, single) = (json!({ "_id": hi_v }), json!(1), Value::Bool(true));
            for d in self.run_find_single_batch(
                coll, &[("find", BsonArg::Json(&cname)), ("filter", BsonArg::Json(&eq_f)), ("limit", BsonArg::Json(&lim1)), ("singleBatch", BsonArg::Json(&single))],
            )? {
                out.push(serde_json::to_string(&d).map_err(|e| ConnectorError::Protocol(e.to_string()))?);
            }
        }
        Ok(out)
    }

    fn latest_resume_token(&mut self) -> Result<u64, ConnectorError> { Ok(self.cs_event_seq) }
    fn seek_after_resume_token(&mut self, _token: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn ack_resume_token(&mut self, _token: u64) -> Result<(), ConnectorError> { Ok(()) }

    fn latest_resume_cursor(&mut self) -> Result<OpaqueCursor, ConnectorError> {
        self.ensure_replset_for_cdc()?;
        if self.cs_last_resume_token.is_none() { self.open_change_stream(None)?; }
        let tok = self.cs_last_resume_token.clone()
            .ok_or_else(|| ConnectorError::Protocol("MongoDB Change Stream missing postBatchResumeToken".into()))?;
        Ok(OpaqueCursor::opaque_token(tok))
    }

    fn seek_after_resume_cursor(&mut self, cursor: &OpaqueCursor) -> Result<(), ConnectorError> {
        if cursor.raw_bytes().is_empty() { return Ok(()); }
        self.cs_pending.clear();
        self.cs_seek_after = Some(cursor.raw_bytes().to_vec());
        self.open_change_stream(Some(cursor.raw_bytes()))
    }

    fn next_change(&mut self) -> Result<Option<MongoChangeRecord>, ConnectorError> {
        if let Some(ev) = self.cs_pending.pop_front() { return Ok(Some(ev)); }
        if self.cs_cursor_id.is_none() {
            let resume = self.cs_seek_after.clone().or_else(|| self.cs_last_resume_token.clone());
            self.open_change_stream(resume.as_deref())?;
            if let Some(ev) = self.cs_pending.pop_front() { return Ok(Some(ev)); }
        }
        let Some(cid) = self.cs_cursor_id else { return Ok(None); };
        let (cid_val, col_val, await_val, db) = (
            json!({ "$numberLong": cid.to_string() }),
            Value::String("$cmd.aggregate".to_string()),
            json!(self.cfg.change_stream_max_await_ms as i32),
            self.cfg.database.clone(),
        );
        let reply = self.client.run_command(
            &db,
            &[("getMore", BsonArg::Json(&cid_val)), ("collection", BsonArg::Json(&col_val)), ("maxTimeMS", BsonArg::Json(&await_val))],
        )?;
        self.ingest_change_stream_reply(&reply, "nextBatch")?;
        Ok(self.cs_pending.pop_front())
    }

    fn ack_resume_cursor(&mut self, cursor: &OpaqueCursor) -> Result<(), ConnectorError> {
        if !cursor.raw_bytes().is_empty() { self.cs_last_resume_token = Some(cursor.raw_bytes().to_vec()); }
        Ok(())
    }

    fn truncate_collection(&mut self, coll: &TableId) -> Result<(), ConnectorError> {
        let mut raw = vec![encode_extjson_doc(json!({ "q": {}, "limit": 0 }).as_object().expect("obj"))?];
        self.flush_write_seq(coll, "delete", "deletes", &mut raw)
    }

    fn execute_bulk_write(&mut self, coll: &TableId, ops: &[MongoBulkOp]) -> Result<u64, ConnectorError> {
        let max_ops = self.cfg.bulk_max_ops.clamp(1, 1_000);
        let max_bytes = self.cfg.bulk_max_bytes.min(self.client.max_bson_object_size().saturating_sub(4096));
        let (mut upd, mut del, mut upd_b, mut del_b, mut done) = (Vec::new(), Vec::new(), 0usize, 0usize, 0u64);
        for op in ops {
            match encode_mongo_bulk_op(op)? {
                EncodedMongoWrite::NoOp => {}
                EncodedMongoWrite::Update(raw) => {
                    self.flush_write_seq(coll, "delete", "deletes", &mut del)?;
                    del_b = 0;
                    if !upd.is_empty() && (upd.len() >= max_ops || upd_b + raw.len() > max_bytes) {
                        self.flush_write_seq(coll, "update", "updates", &mut upd)?;
                        upd_b = 0;
                    }
                    upd_b += raw.len();
                    upd.push(raw);
                    done += 1;
                }
                EncodedMongoWrite::Delete(raw) => {
                    self.flush_write_seq(coll, "update", "updates", &mut upd)?;
                    upd_b = 0;
                    if !del.is_empty() && (del.len() >= max_ops || del_b + raw.len() > max_bytes) {
                        self.flush_write_seq(coll, "delete", "deletes", &mut del)?;
                        del_b = 0;
                    }
                    del_b += raw.len();
                    del.push(raw);
                    done += 1;
                }
            }
        }
        self.flush_write_seq(coll, "update", "updates", &mut upd)?;
        self.flush_write_seq(coll, "delete", "deletes", &mut del)?;
        Ok(done)
    }

    fn is_epoch_committed(&mut self, db: &str, label: &str) -> Result<bool, ConnectorError> {
        let coll = TableId::new(db, MONGO_LEDGER_COLLECTION);
        let (cname, filter, lim1, single) = (Value::String(MONGO_LEDGER_COLLECTION.into()), json!({ "_id": label }), json!(1), Value::Bool(true));
        let docs = self.run_find_single_batch(
            &coll, &[("find", BsonArg::Json(&cname)), ("filter", BsonArg::Json(&filter)), ("limit", BsonArg::Json(&lim1)), ("singleBatch", BsonArg::Json(&single))],
        )?;
        Ok(!docs.is_empty())
    }

    fn record_epoch_committed(&mut self, db: &str, label: &str) -> Result<(), ConnectorError> {
        let coll = TableId::new(db, MONGO_LEDGER_COLLECTION);
        let (q, u) = (json!({ "_id": label }), json!({ "_id": label, "committed": true }));
        let mut raw = vec![encode_bson_ordered_doc(&[("q", BsonArg::Json(&q)), ("u", BsonArg::Json(&u)), ("upsert", BsonArg::Json(&Value::Bool(true)))])?];
        self.flush_write_seq(&coll, "update", "updates", &mut raw)
    }
}
