//! Official `mongodb = "=3.6.0"` + `bson 3.1` Implementation of [`MongoCollectionBackend`].
//!
//! Runs a local single-threaded (`current_thread`) Tokio runtime isolated strictly inside
//! `deltaring-mongo-sidecar`. Supports mixed-`_id` lazy index-bound splits (`min`/`max` + `hint`),
//! Change Streams (`watch` with `resumeAfter` & `FullDocumentType::UpdateLookup`), ordered
//! idempotent bulk writes (compatible with MongoDB 5/6/7/8), and `_deltaring_sink_commits` ledger.

#![forbid(unsafe_code)]

use std::time::Duration;

use bson::{doc, Document};
use deltaring_connector::{ConnectorError, OpaqueCursor, TableId};
use deltaring_connectors::mongodb::backend::{MongoChangeRecord, MongoCollectionBackend};
use deltaring_connectors::mongodb::bulk_write::MongoBulkOp;
use deltaring_connectors::mongodb::doc_normalizer::MongoSchemaMode;
use mongodb::change_stream::event::{ChangeStreamEvent, OperationType};
use mongodb::change_stream::ChangeStream;
use mongodb::options::{FindOptions, FullDocumentType};
use mongodb::Client;
use tokio::runtime::Runtime;

use crate::config::{build_client_options, SidecarMongoConfig, TempPemGuard};
use crate::driver_ops::{
    commit_epoch_atomic_ops, execute_ordered_bulk_write, find_next_id_bound, run_find_docs,
    scan_collection_id_range,
};
use crate::extjson::{
    convert_change_event, decode_resume_token, doc_to_canonical_extjson_string,
    encode_resume_token, MONGO_LEDGER_COLLECTION,
};

const DEFAULT_MAX_BSON_OBJECT_SIZE: usize = 16 * 1024 * 1024;

fn advance_token_after_convert<T>(slot: &mut Option<Vec<u8>>, tok: &[u8], f: impl FnOnce() -> Result<T, ConnectorError>) -> Result<T, ConnectorError> {
    let out = f()?;
    *slot = Some(tok.to_vec());
    Ok(out)
}

fn close_slot_on_err<S, T, G>(slot: &mut Option<S>, enter: impl FnOnce() -> G, res: Result<T, ConnectorError>) -> Result<T, ConnectorError> {
    if res.is_err() && slot.is_some() { let _guard = enter(); *slot = None; }
    res
}

/// Production MongoDB backend built directly atop the official `mongodb = "=3.6.0"` driver.
/// Field order matters: `cs_stream` and `client` drop BEFORE `rt` shuts down its reactor.
pub struct OfficialMongoBackend {
    cs_stream: Option<ChangeStream<ChangeStreamEvent<Document>>>,
    client: Client,
    rt: Runtime,
    cfg: SidecarMongoConfig,
    _pem_guard: TempPemGuard,
    replica_set_name: Option<String>,
    is_writable_primary: bool,
    max_bson_object_size: usize,
    cs_last_resume_token: Option<Vec<u8>>,
    cs_seek_after: Option<Vec<u8>>,
    cs_start_after_invalidate: bool,
    cs_event_seq: u64,
}

impl OfficialMongoBackend {
    /// Connects to MongoDB, verifies live auth/TLS via `hello`, and detects replica-set state.
    pub fn connect(cfg: SidecarMongoConfig) -> Result<Self, ConnectorError> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| ConnectorError::Transport(format!("failed to create sidecar Tokio runtime: {e}")))?;

        let (opts, pem_guard) = rt.block_on(build_client_options(&cfg))?;
        let client = {
            let _enter = rt.enter();
            Client::with_options(opts)
        }
        .map_err(|e| ConnectorError::Transport(cfg.scrub_text(&format!("MongoDB client init failed: {e}"))))?;

        let hello_timeout = cfg.io_timeout.max(cfg.connect_timeout);
        let hello = rt.block_on(async {
            tokio::time::timeout(hello_timeout, client.database("admin").run_command(doc! { "hello": 1i32 })).await
        })
        .map_err(|_| ConnectorError::Transport("MongoDB hello handshake timed out".into()))?
        .map_err(|e| ConnectorError::Transport(cfg.scrub_text(&format!("MongoDB connect/auth failed: {e}"))))?;

        let replica_set_name = hello.get_str("setName").ok().map(str::to_string);
        let is_writable_primary = hello.get_bool("isWritablePrimary").or_else(|_| hello.get_bool("ismaster")).unwrap_or(false);
        let max_bson_object_size = hello.get_i32("maxBsonObjectSize").ok().and_then(|v| usize::try_from(v).ok())
            .filter(|&v| v >= 65_536).unwrap_or(DEFAULT_MAX_BSON_OBJECT_SIZE);

        Ok(Self {
            rt,
            client,
            cfg,
            _pem_guard: pem_guard,
            replica_set_name,
            is_writable_primary,
            max_bson_object_size,
            cs_stream: None,
            cs_last_resume_token: None,
            cs_seek_after: None,
            cs_start_after_invalidate: false,
            cs_event_seq: 0,
        })
    }

    pub fn replica_set_name(&self) -> Option<&str> { self.replica_set_name.as_deref() }
    pub fn is_replica_set(&self) -> bool { self.replica_set_name.is_some() }
    pub fn is_writable_primary(&self) -> bool { self.is_writable_primary }

    fn scrub_err(&self, context: &str, err: impl std::fmt::Display) -> ConnectorError {
        ConnectorError::Transport(self.cfg.scrub_text(&format!("{context}: {err}")))
    }

    fn change_stream_timeout(&self) -> Duration {
        let max_await = Duration::from_millis(u64::from(self.cfg.change_stream_max_await_ms));
        self.cfg.io_timeout.max(max_await.saturating_add(Duration::from_secs(1)))
    }

    fn ensure_replset_for_cdc(&self) -> Result<(), ConnectorError> {
        if !self.is_replica_set() {
            return Err(ConnectorError::PreflightRejected(
                "MongoDB Change Streams require a replica set (standalone mongod detected)".into(),
            ));
        }
        Ok(())
    }

    fn close_change_stream(&mut self) {
        if self.cs_stream.is_some() {
            let _guard = self.rt.enter();
            self.cs_stream = None;
        }
    }

    fn close_on_err<T>(&mut self, res: Result<T, ConnectorError>) -> Result<T, ConnectorError> {
        close_slot_on_err(&mut self.cs_stream, || self.rt.enter(), res)
    }

    fn open_change_stream(
        &mut self,
        resume_after: Option<&[u8]>,
        use_start_after: bool,
    ) -> Result<(), ConnectorError> {
        self.ensure_replset_for_cdc()?;
        self.close_change_stream();
        let db = self.client.database(&self.cfg.database);
        let resume_tok = match resume_after.filter(|b| !b.is_empty()) {
            Some(bytes) => Some(decode_resume_token(bytes)?),
            None => None,
        };
        let update_lookup = self.cfg.full_document_update_lookup;
        let max_await = Duration::from_millis(u64::from(self.cfg.change_stream_max_await_ms));
        let op_timeout = self.change_stream_timeout();

        let stream = self
            .rt
            .block_on(async {
                tokio::time::timeout(op_timeout, async {
                    let mut watch = db.watch().max_await_time(max_await);
                    if update_lookup {
                        watch = watch.full_document(FullDocumentType::UpdateLookup);
                    }
                    if let Some(tok) = resume_tok {
                        watch = if use_start_after {
                            watch.start_after(tok)
                        } else {
                            watch.resume_after(tok)
                        };
                    }
                    watch.await
                })
                .await
            })
            .map_err(|_| ConnectorError::Transport("MongoDB Change Stream watch timed out".into()))?
            .map_err(|e| self.scrub_err("MongoDB Change Stream watch failed", e))?;

        if let Some(tok) = stream.resume_token() {
            self.cs_last_resume_token = Some(encode_resume_token(&tok)?);
        }
        self.cs_seek_after = None;
        self.cs_start_after_invalidate = false;
        self.cs_stream = Some(stream);
        Ok(())
    }

    fn probe_live_resume_token(&self) -> Result<Vec<u8>, ConnectorError> {
        self.ensure_replset_for_cdc()?;
        let db = self.client.database(&self.cfg.database);
        let op_timeout = self.change_stream_timeout();
        let tok_opt = self
            .rt
            .block_on(async {
                tokio::time::timeout(op_timeout, async {
                    let stream = db.watch().await?;
                    let tok = stream.resume_token();
                    drop(stream);
                    Ok::<_, mongodb::error::Error>(tok)
                })
                .await
            })
            .map_err(|_| ConnectorError::Transport("MongoDB Change Stream watch timed out".into()))?
            .map_err(|e| self.scrub_err("MongoDB Change Stream watch failed", e))?;
        let tok = tok_opt.ok_or_else(|| {
            ConnectorError::Protocol("MongoDB Change Stream missing postBatchResumeToken".into())
        })?;
        encode_resume_token(&tok)
    }
}

impl Drop for OfficialMongoBackend {
    fn drop(&mut self) {
        self.close_change_stream();
    }
}

impl MongoCollectionBackend for OfficialMongoBackend {
    fn schema_mode(&self) -> MongoSchemaMode { self.cfg.schema_mode }
    fn full_document_update_lookup(&self) -> bool { self.cfg.full_document_update_lookup }

    fn list_collections(&mut self) -> Result<Vec<TableId>, ConnectorError> {
        let db_name = self.cfg.database.clone();
        let db = self.client.database(&db_name);
        let io_timeout = self.cfg.io_timeout;
        let names = self
            .rt
            .block_on(async { tokio::time::timeout(io_timeout, db.list_collection_names()).await })
            .map_err(|_| ConnectorError::Transport("MongoDB list_collection_names timed out".into()))?
            .map_err(|e| self.scrub_err("MongoDB list_collection_names failed", e))?;
        let mut out: Vec<TableId> = names
            .into_iter()
            .filter(|n| !n.starts_with("system.") && n != MONGO_LEDGER_COLLECTION)
            .map(|n| TableId::new(&db_name, n))
            .collect();
        out.sort_by(|a, b| a.namespace.cmp(&b.namespace).then_with(|| a.name.cmp(&b.name)));
        Ok(out)
    }

    fn sample_docs(&mut self, coll: &TableId, limit: usize) -> Result<Vec<String>, ConnectorError> {
        let opts = FindOptions::builder().limit(limit.max(1) as i64).build();
        let docs = run_find_docs(&self.rt, &self.client, &self.cfg, coll, doc! {}, opts)?;
        docs.into_iter().map(doc_to_canonical_extjson_string).collect()
    }

    fn next_id_bound(
        &mut self,
        coll: &TableId,
        after_id: Option<&str>,
        target_rows: usize,
    ) -> Result<(Option<String>, bool), ConnectorError> {
        find_next_id_bound(&self.rt, &self.client, &self.cfg, coll, after_id, target_rows)
    }

    fn scan_id_range(
        &mut self,
        coll: &TableId,
        lower_excl: Option<&str>,
        upper_incl: Option<&str>,
    ) -> Result<Vec<String>, ConnectorError> {
        scan_collection_id_range(&self.rt, &self.client, &self.cfg, coll, lower_excl, upper_incl)
    }

    fn latest_resume_token(&mut self) -> Result<u64, ConnectorError> { Ok(self.cs_event_seq) }
    fn seek_after_resume_token(&mut self, _token: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn ack_resume_token(&mut self, _token: u64) -> Result<(), ConnectorError> { Ok(()) }

    fn latest_resume_cursor(&mut self) -> Result<OpaqueCursor, ConnectorError> {
        let tok = self.probe_live_resume_token()?;
        if self.cs_last_resume_token.is_none() {
            self.cs_last_resume_token = Some(tok.clone());
        }
        Ok(OpaqueCursor::opaque_token(tok))
    }

    fn seek_after_resume_cursor(&mut self, cursor: &OpaqueCursor) -> Result<(), ConnectorError> {
        if cursor.raw_bytes().is_empty() {
            return Ok(());
        }
        self.cs_seek_after = Some(cursor.raw_bytes().to_vec());
        self.cs_start_after_invalidate = false;
        self.open_change_stream(Some(cursor.raw_bytes()), false)
    }

    fn next_change(&mut self) -> Result<Option<MongoChangeRecord>, ConnectorError> {
        if self.cs_stream.is_none() {
            let use_start_after = self.cs_start_after_invalidate;
            let resume = self.cs_seek_after.clone().or_else(|| self.cs_last_resume_token.clone());
            self.open_change_stream(resume.as_deref(), use_start_after)?;
        }
        let cs_timeout = self.change_stream_timeout();
        loop {
            let timed_res = {
                let Some(stream) = self.cs_stream.as_mut() else { return Ok(None); };
                let res = self.rt.block_on(async {
                    tokio::time::timeout(cs_timeout, stream.next_if_any()).await
                });
                (res, stream.resume_token())
            };
            let next_res = match timed_res.0 {
                Ok(r) => r,
                Err(_) => {
                    self.close_change_stream();
                    return Err(ConnectorError::Transport("MongoDB Change Stream getMore timed out".into()));
                }
            };
            let Some(ev) = next_res.map_err(|e| {
                self.close_change_stream();
                self.scrub_err("MongoDB Change Stream getMore failed", e)
            })? else {
                if let Some(tok) = timed_res.1 {
                    let enc = encode_resume_token(&tok);
                    self.cs_last_resume_token = Some(self.close_on_err(enc)?);
                }
                return Ok(None);
            };
            let enc = encode_resume_token(&ev.id);
            let ev_tok = self.close_on_err(enc)?;
            if ev.operation_type == OperationType::Invalidate {
                self.cs_last_resume_token = Some(ev_tok);
                self.cs_start_after_invalidate = true;
                self.cs_seek_after = None;
                self.close_change_stream();
                return Ok(None);
            }
            let db_name = &self.cfg.database;
            let res = advance_token_after_convert(&mut self.cs_last_resume_token, &ev_tok, || convert_change_event(db_name, ev));
            let Some((table, op)) = self.close_on_err(res)? else {
                continue;
            };
            self.cs_event_seq = self.cs_event_seq.saturating_add(1);
            return Ok(Some(MongoChangeRecord {
                resume_token: self.cs_event_seq,
                resume_cursor: Some(OpaqueCursor::opaque_token(ev_tok)),
                collection: table,
                op,
            }));
        }
    }

    fn ack_resume_cursor(&mut self, cursor: &OpaqueCursor) -> Result<(), ConnectorError> {
        if self.cs_last_resume_token.is_none() && !cursor.raw_bytes().is_empty() {
            self.cs_last_resume_token = Some(cursor.raw_bytes().to_vec());
        }
        Ok(())
    }

    fn truncate_collection(&mut self, coll: &TableId) -> Result<(), ConnectorError> {
        let collection = self.client.database(&coll.namespace).collection::<Document>(&coll.name);
        let io_timeout = self.cfg.io_timeout;
        self.rt
            .block_on(async { tokio::time::timeout(io_timeout, collection.delete_many(doc! {})).await })
            .map_err(|_| ConnectorError::Transport("MongoDB truncate delete_many timed out".into()))?
            .map_err(|e| self.scrub_err("MongoDB truncate delete_many failed", e))?;
        Ok(())
    }

    fn execute_bulk_write(&mut self, coll: &TableId, ops: &[MongoBulkOp]) -> Result<u64, ConnectorError> {
        execute_ordered_bulk_write(&self.rt, &self.client, &self.cfg, self.max_bson_object_size, coll, ops)
    }

    fn is_epoch_committed(&mut self, db: &str, label: &str) -> Result<bool, ConnectorError> {
        let collection = self.client.database(db).collection::<Document>(MONGO_LEDGER_COLLECTION);
        let io_timeout = self.cfg.io_timeout;
        let found = self
            .rt
            .block_on(async {
                tokio::time::timeout(io_timeout, collection.find_one(doc! { "_id": label })).await
            })
            .map_err(|_| ConnectorError::Transport("MongoDB ledger lookup timed out".into()))?
            .map_err(|e| self.scrub_err("MongoDB ledger lookup failed", e))?;
        Ok(found.is_some())
    }

    fn record_epoch_committed(&mut self, db: &str, label: &str) -> Result<(), ConnectorError> {
        let collection = self.client.database(db).collection::<Document>(MONGO_LEDGER_COLLECTION);
        let io_timeout = self.cfg.io_timeout;
        self.rt
            .block_on(async {
                tokio::time::timeout(
                    io_timeout,
                    collection
                        .replace_one(doc! { "_id": label }, doc! { "_id": label, "committed": true })
                        .upsert(true),
                )
                .await
            })
            .map_err(|_| ConnectorError::Transport("MongoDB ledger commit timed out".into()))?
            .map_err(|e| self.scrub_err("MongoDB ledger commit failed", e))?;
        Ok(())
    }

    fn commit_epoch_atomic(&mut self, coll: &TableId, db: &str, scoped_label: &str, ops: &[MongoBulkOp]) -> Result<u64, ConnectorError> {
        self.commit_epoch_atomic_overwrite(coll, db, scoped_label, ops, false)
    }
    fn supports_atomic_overwrite(&self) -> bool { self.is_replica_set() }
    fn commit_epoch_atomic_overwrite(&mut self, coll: &TableId, db: &str, scoped_label: &str, ops: &[MongoBulkOp], overwrite: bool) -> Result<u64, ConnectorError> {
        commit_epoch_atomic_ops(&self.rt, &self.client, &self.cfg, self.is_replica_set(), self.max_bson_object_size, coll, db, scoped_label, ops, overwrite)
    }
}

#[cfg(test)]
mod tests {
    use mongodb::options::{ClientOptions, ServerAddress};

    use super::*;
    use crate::config::SidecarTlsEnv;

    fn offline_backend() -> OfficialMongoBackend {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let opts = ClientOptions::builder()
            .hosts(vec![ServerAddress::Tcp { host: "127.0.0.1".into(), port: Some(27017) }])
            .direct_connection(Some(true))
            .build();
        let client = {
            let _enter = rt.enter();
            Client::with_options(opts).unwrap()
        };
        let cfg = SidecarMongoConfig {
            host: "127.0.0.1".into(),
            port: 27017,
            database: "testdb".into(),
            username: None,
            password: None,
            auth_source: "admin".into(),
            connect_timeout: Duration::from_secs(1),
            io_timeout: Duration::from_secs(1),
            change_stream_max_await_ms: 100,
            schema_mode: MongoSchemaMode::default(),
            full_document_update_lookup: true,
            tls: SidecarTlsEnv::default(),
        };
        OfficialMongoBackend {
            cs_stream: None,
            client,
            rt,
            cfg,
            _pem_guard: TempPemGuard::default(),
            replica_set_name: Some("rs0".into()),
            is_writable_primary: true,
            max_bson_object_size: DEFAULT_MAX_BSON_OBJECT_SIZE,
            cs_last_resume_token: None,
            cs_seek_after: None,
            cs_start_after_invalidate: false,
            cs_event_seq: 0,
        }
    }

    #[test]
    fn r3_p1_8b_ack_resume_cursor_seeds_when_none_and_never_regresses_live_token() {
        let mut backend = offline_backend();
        let empty = OpaqueCursor::opaque_token(Vec::new());
        let c1 = OpaqueCursor::opaque_token(b"resume_tok_1".to_vec());
        let c2 = OpaqueCursor::opaque_token(b"resume_tok_2".to_vec());

        backend.ack_resume_cursor(&empty).unwrap();
        assert_eq!(backend.cs_last_resume_token, None, "empty cursor must not seed token");

        backend.ack_resume_cursor(&c1).unwrap();
        assert_eq!(backend.cs_last_resume_token.as_deref(), Some(b"resume_tok_1".as_slice()));

        // Advance live Change Stream frontier to c2, then receive lagging ack(c1):
        backend.cs_last_resume_token = Some(c2.raw_bytes().to_vec());
        backend.ack_resume_cursor(&c1).unwrap();
        assert_eq!(
            backend.cs_last_resume_token.as_deref(),
            Some(b"resume_tok_2".as_slice()),
            "ack_resume_cursor MUST NOT regress live cs_last_resume_token"
        );
    }

    #[test]
    fn r12_p1_1_latest_resume_cursor_always_probes_live_server_without_returning_stale_cache() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let opts = ClientOptions::builder()
            .hosts(vec![ServerAddress::Tcp { host: "127.0.0.1".into(), port: Some(1) }])
            .direct_connection(Some(true))
            .server_selection_timeout(Some(Duration::from_millis(120)))
            .connect_timeout(Some(Duration::from_millis(100)))
            .build();
        let client = {
            let _enter = rt.enter();
            Client::with_options(opts).unwrap()
        };
        let cfg = SidecarMongoConfig {
            host: "127.0.0.1".into(),
            port: 1,
            database: "testdb".into(),
            username: None,
            password: None,
            auth_source: "admin".into(),
            connect_timeout: Duration::from_millis(100),
            io_timeout: Duration::from_millis(150),
            change_stream_max_await_ms: 50,
            schema_mode: MongoSchemaMode::default(),
            full_document_update_lookup: true,
            tls: SidecarTlsEnv::default(),
        };
        let mut backend = OfficialMongoBackend {
            cs_stream: None,
            client,
            rt,
            cfg,
            _pem_guard: TempPemGuard::default(),
            replica_set_name: Some("rs0".into()),
            is_writable_primary: true,
            max_bson_object_size: DEFAULT_MAX_BSON_OBJECT_SIZE,
            cs_last_resume_token: Some(b"stale_T1".to_vec()),
            cs_seek_after: None,
            cs_start_after_invalidate: false,
            cs_event_seq: 0,
        };

        // Even with cs_last_resume_token populated, latest_resume_cursor MUST probe MongoDB
        // (failing with Transport against unreachable port 1 instead of returning stale_T1!),
        // and MUST NOT wipe/regress cs_last_resume_token.
        let err = backend
            .latest_resume_cursor()
            .expect_err("latest_resume_cursor MUST probe live server rather than return stale cached token");
        assert!(matches!(err, ConnectorError::Transport(_)), "expected Transport error, got {err:?}");
        assert_eq!(
            backend.cs_last_resume_token.as_deref(),
            Some(b"stale_T1".as_slice()),
            "probing latest_resume_cursor MUST NOT regress or clear cs_last_resume_token"
        );

        // Standalone server must still be rejected with PreflightRejected.
        backend.replica_set_name = None;
        let err_standalone = backend.latest_resume_cursor().unwrap_err();
        assert!(matches!(err_standalone, ConnectorError::PreflightRejected(_)), "got {err_standalone:?}");
    }

    #[test]
    fn r_p1_7_atomic_txn_eligibility_and_commit_epoch_atomic_path() {
        use crate::driver_ops::{fits_single_mongo_txn, MAX_TXN_BYTES, MAX_TXN_OPS};

        // Replica set within op & byte budget uses single multi-doc transaction
        assert!(fits_single_mongo_txn(true, DEFAULT_MAX_BSON_OBJECT_SIZE, 10, 4096));
        assert!(fits_single_mongo_txn(true, DEFAULT_MAX_BSON_OBJECT_SIZE, MAX_TXN_OPS, MAX_TXN_BYTES));
        // Standalone or oversized epochs fall back cleanly to chunked idempotent writes
        assert!(!fits_single_mongo_txn(false, DEFAULT_MAX_BSON_OBJECT_SIZE, 1, 64));
        assert!(!fits_single_mongo_txn(true, DEFAULT_MAX_BSON_OBJECT_SIZE, MAX_TXN_OPS + 1, 1024));
        assert!(!fits_single_mongo_txn(true, DEFAULT_MAX_BSON_OBJECT_SIZE, 1, MAX_TXN_BYTES + 1));

        // Exercising commit_epoch_atomic on unreachable port 1 fails cleanly with Transport (zero panic)
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let opts = ClientOptions::builder()
            .hosts(vec![ServerAddress::Tcp { host: "127.0.0.1".into(), port: Some(1) }])
            .direct_connection(Some(true))
            .server_selection_timeout(Some(Duration::from_millis(80)))
            .connect_timeout(Some(Duration::from_millis(80)))
            .build();
        let client = {
            let _enter = rt.enter();
            Client::with_options(opts).unwrap()
        };
        let cfg = SidecarMongoConfig {
            host: "127.0.0.1".into(),
            port: 1,
            database: "testdb".into(),
            username: None,
            password: None,
            auth_source: "admin".into(),
            connect_timeout: Duration::from_millis(80),
            io_timeout: Duration::from_millis(120),
            change_stream_max_await_ms: 50,
            schema_mode: MongoSchemaMode::default(),
            full_document_update_lookup: true,
            tls: SidecarTlsEnv::default(),
        };
        let mut backend = OfficialMongoBackend {
            cs_stream: None,
            client,
            rt,
            cfg,
            _pem_guard: TempPemGuard::default(),
            replica_set_name: Some("rs0".into()),
            is_writable_primary: true,
            max_bson_object_size: DEFAULT_MAX_BSON_OBJECT_SIZE,
            cs_last_resume_token: None,
            cs_seek_after: None,
            cs_start_after_invalidate: false,
            cs_event_seq: 0,
        };
        let err = backend
            .commit_epoch_atomic(
                &TableId::new("testdb", "orders"),
                "testdb",
                "orders::ep_1",
                &[MongoBulkOp::DeleteOne { id: "d1".into() }],
            )
            .unwrap_err();
        assert!(matches!(err, ConnectorError::Transport(_)), "got {err:?}");
    }

    #[test]
    fn r6_pe_7_preserves_resume_token_when_convert_change_event_errors() {
        let mut token = Some(b"tok_safe".to_vec());
        let err = advance_token_after_convert::<Option<()>>(
            &mut token,
            b"tok_bad",
            || Err(ConnectorError::Protocol("decode failed".into())),
        )
        .unwrap_err();
        assert!(matches!(err, ConnectorError::Protocol(_)));
        assert_eq!(token.as_deref(), Some(b"tok_safe".as_slice()));

        assert!(advance_token_after_convert(&mut token, b"tok_ok_none", || Ok(None::<()>)).unwrap().is_none());
        assert_eq!(token.as_deref(), Some(b"tok_ok_none".as_slice()));

        assert_eq!(advance_token_after_convert(&mut token, b"tok_ok_some", || Ok(Some(7u8))).unwrap(), Some(7u8));
        assert_eq!(token.as_deref(), Some(b"tok_ok_some".as_slice()));
    }

    #[test]
    fn r7_pe_1_close_on_err_clears_stream_slot_and_preserves_resume_token() {
        let mut entered = 0usize;
        let mut slot = Some(42u8);
        assert_eq!(close_slot_on_err(&mut slot, || { entered += 1; }, Ok(9u8)).unwrap(), 9u8);
        assert_eq!(slot, Some(42u8));
        assert_eq!(entered, 0);

        let err = close_slot_on_err(&mut slot, || { entered += 1; }, Err::<u8, _>(ConnectorError::Protocol("bad tok".into()))).unwrap_err();
        assert!(matches!(err, ConnectorError::Protocol(_)));
        assert_eq!(slot, None, "stream slot must be cleared on convert/encode error");
        assert_eq!(entered, 1, "runtime guard must be entered before dropping stream");

        // None slot skips enter closure.
        let _ = close_slot_on_err(&mut slot, || { entered += 1; }, Err::<u8, _>(ConnectorError::Protocol("again".into())));
        assert_eq!(entered, 1);

        let mut backend = offline_backend();
        backend.cs_last_resume_token = Some(b"tok_keep".to_vec());
        let berr = backend.close_on_err(Err::<(), _>(ConnectorError::Protocol("encode err".into()))).unwrap_err();
        assert!(matches!(berr, ConnectorError::Protocol(_)));
        assert_eq!(backend.cs_last_resume_token.as_deref(), Some(b"tok_keep".as_slice()));
    }
}
