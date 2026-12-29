//! MongoDB Collection & Change Stream Backend Trait + Deterministic B-Tree Store (`mongodb::backend`).

#[cfg(any(test, feature = "test-utils"))]
use std::collections::{BTreeMap, HashSet};

use deltaring_connector::{ConnectorError, OpaqueCursor, TableId};
use serde::{Deserialize, Serialize};
#[cfg(any(test, feature = "test-utils"))]
use serde_json::Map;
use serde_json::Value;

use super::bulk_write::MongoBulkOp;
#[cfg(any(test, feature = "test-utils"))]
use super::doc_normalizer::{canonical_id_to_json_value, extract_canonical_id};
use super::doc_normalizer::MongoSchemaMode;

fn estimate_json_value_bytes(val: &Value) -> usize {
    match val {
        Value::Null | Value::Bool(_) | Value::Number(_) => 16,
        Value::String(s) => s.len().saturating_add(24),
        Value::Array(arr) => arr.iter().map(estimate_json_value_bytes).fold(24usize, usize::saturating_add),
        Value::Object(map) => map.iter().fold(32usize, |acc, (k, v)| {
            acc.saturating_add(k.len()).saturating_add(24).saturating_add(estimate_json_value_bytes(v))
        }),
    }
}

/// Estimates heap bytes retained by a staged [`MongoBulkOp`] for sidecar memory-cap enforcement.
pub(crate) fn estimate_mongo_bulk_op_bytes(op: &MongoBulkOp) -> usize {
    match op {
        MongoBulkOp::ReplaceOne { id, doc } => doc.iter().fold(id.len().saturating_add(64), |acc, (k, v)| {
            acc.saturating_add(k.len()).saturating_add(24).saturating_add(estimate_json_value_bytes(v))
        }),
        MongoBulkOp::UpdateSet { id, set_fields, unset_fields } => {
            let set_b = set_fields.iter().fold(id.len().saturating_add(64), |acc, (k, v)| {
                acc.saturating_add(k.len()).saturating_add(24).saturating_add(estimate_json_value_bytes(v))
            });
            unset_fields.iter().fold(set_b, |acc, u| acc.saturating_add(u.len()).saturating_add(24))
        }
        MongoBulkOp::DeleteOne { id } => id.len().saturating_add(48),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MongoChangeRecord {
    pub resume_token: u64,
    #[serde(default)]
    pub resume_cursor: Option<OpaqueCursor>,
    pub collection: TableId,
    pub op: MongoChangeOp,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MongoChangeOp {
    Insert { full_doc_json: String },
    Replace { full_doc_json: String },
    Update {
        id: String,
        full_doc_json: Option<String>,
        updated_fields_json: String,
        #[serde(default)]
        removed_fields: Vec<String>,
    },
    Delete { id: String },
    DropCollection,
}

pub trait MongoCollectionBackend: Send {
    fn schema_mode(&self) -> MongoSchemaMode;
    fn full_document_update_lookup(&self) -> bool { true }
    fn list_collections(&mut self) -> Result<Vec<TableId>, ConnectorError>;
    fn sample_docs(&mut self, coll: &TableId, limit: usize) -> Result<Vec<String>, ConnectorError>;
    fn next_id_bound(&mut self, coll: &TableId, after_id: Option<&str>, target_rows: usize) -> Result<(Option<String>, bool), ConnectorError>;
    fn scan_id_range(&mut self, coll: &TableId, lower_excl: Option<&str>, upper_incl: Option<&str>) -> Result<Vec<String>, ConnectorError>;
    fn latest_resume_token(&mut self) -> Result<u64, ConnectorError>;
    fn seek_after_resume_token(&mut self, token: u64) -> Result<(), ConnectorError>;
    fn next_change(&mut self) -> Result<Option<MongoChangeRecord>, ConnectorError>;
    fn ack_resume_token(&mut self, token: u64) -> Result<(), ConnectorError>;
    fn latest_resume_cursor(&mut self) -> Result<OpaqueCursor, ConnectorError> {
        Ok(OpaqueCursor::from_u64(self.latest_resume_token()?))
    }
    fn seek_after_resume_cursor(&mut self, cursor: &OpaqueCursor) -> Result<(), ConnectorError> {
        if let Some(tok) = cursor.to_u64() {
            self.seek_after_resume_token(tok)?;
        }
        Ok(())
    }
    fn ack_resume_cursor(&mut self, cursor: &OpaqueCursor) -> Result<(), ConnectorError> {
        if let Some(tok) = cursor.to_u64() {
            self.ack_resume_token(tok)?;
        }
        Ok(())
    }
    fn truncate_collection(&mut self, coll: &TableId) -> Result<(), ConnectorError>;
    fn execute_bulk_write(&mut self, coll: &TableId, ops: &[MongoBulkOp]) -> Result<u64, ConnectorError>;
    fn is_epoch_committed(&mut self, db: &str, label: &str) -> Result<bool, ConnectorError>;
    fn record_epoch_committed(&mut self, db: &str, label: &str) -> Result<(), ConnectorError>;
    /// Atomically applies `ops` and records `(db, scoped_label)` in `_deltaring_sink_commits`.
    /// Production replica-set backends override this to wrap both in a single multi-doc transaction.
    fn commit_epoch_atomic(
        &mut self,
        coll: &TableId,
        db: &str,
        scoped_label: &str,
        ops: &[MongoBulkOp],
    ) -> Result<u64, ConnectorError> {
        let n = self.execute_bulk_write(coll, ops)?;
        self.record_epoch_committed(db, scoped_label)?;
        Ok(n)
    }
    /// Returns `true` when `commit_epoch_atomic_overwrite(..., true)` handles truncate inside
    /// an atomic transaction (or owns rollback/fallback internally).
    fn supports_atomic_overwrite(&self) -> bool {
        false
    }
    /// Atomically truncates (when `overwrite` is `true`), applies `ops`, and records
    /// `(db, scoped_label)` in `_deltaring_sink_commits`.
    fn commit_epoch_atomic_overwrite(
        &mut self,
        coll: &TableId,
        db: &str,
        scoped_label: &str,
        ops: &[MongoBulkOp],
        overwrite: bool,
    ) -> Result<u64, ConnectorError> {
        if overwrite {
            self.truncate_collection(coll)?;
        }
        self.commit_epoch_atomic(coll, db, scoped_label, ops)
    }
}

/// Deterministic B-Tree-backed MongoDB collection + Change Stream store for sidecar subprocess
/// verification and embedded testing (`_id` range splits, `updateLookup` vs partial `$set`/`$unset`, `bulkWrite`).
#[cfg(any(test, feature = "test-utils"))]
pub struct InMemoryMongoBackend {
    mode: MongoSchemaMode,
    update_lookup: bool,
    collections: BTreeMap<TableId, BTreeMap<String, Map<String, Value>>>,
    change_log: Vec<MongoChangeRecord>,
    read_pos: usize,
    next_token: u64,
    acked_token: u64,
    committed_labels: HashSet<(String, String)>,
}

#[cfg(any(test, feature = "test-utils"))]
impl InMemoryMongoBackend {
    pub fn new(mode: MongoSchemaMode, update_lookup: bool) -> Self {
        Self {
            mode,
            update_lookup,
            collections: BTreeMap::new(),
            change_log: Vec::new(),
            read_pos: 0,
            next_token: 0,
            acked_token: 0,
            committed_labels: HashSet::new(),
        }
    }

    pub fn seek_resume_token(&mut self, after_token: u64) {
        self.read_pos = self.change_log.iter().position(|e| e.resume_token > after_token).unwrap_or(self.change_log.len());
    }

    pub fn register_empty_collection(&mut self, coll: &TableId) {
        self.collections.entry(coll.clone()).or_default();
    }

    pub fn insert_json_doc(&mut self, coll: &TableId, raw_json: &str) -> Result<(), ConnectorError> {
        let Value::Object(map) = serde_json::from_str::<Value>(raw_json)
            .map_err(|e| ConnectorError::Protocol(format!("invalid Mongo JSON: {e}")))?
        else {
            return Err(ConnectorError::InvalidInput("Mongo document must be JSON object".into()));
        };
        let id = map
            .get("_id")
            .and_then(extract_canonical_id)
            .ok_or_else(|| ConnectorError::InvalidInput("Mongo document missing valid `_id`".into()))?;
        let canonical = serde_json::to_string(&map).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        self.collections.entry(coll.clone()).or_default().insert(id, map);
        self.next_token += 1;
        self.change_log.push(MongoChangeRecord {
            resume_token: self.next_token,
            resume_cursor: None,
            collection: coll.clone(),
            op: MongoChangeOp::Insert { full_doc_json: canonical },
        });
        Ok(())
    }

    pub fn update_set_doc(&mut self, coll: &TableId, id: &str, patch_json: &str) -> Result<(), ConnectorError> {
        self.update_doc(coll, id, patch_json, Vec::new())
    }

    pub fn update_doc(
        &mut self,
        coll: &TableId,
        id: &str,
        patch_json: &str,
        removed_fields: Vec<String>,
    ) -> Result<(), ConnectorError> {
        let Value::Object(patch) = serde_json::from_str::<Value>(patch_json)
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?
        else {
            return Err(ConnectorError::InvalidInput("patch must be JSON object".into()));
        };
        let typed_id = canonical_id_to_json_value(id)?;
        let docs = self.collections.entry(coll.clone()).or_default();
        let entry = docs.entry(id.to_string()).or_insert_with(|| {
            let mut m = Map::new();
            m.insert("_id".into(), typed_id.clone());
            m
        });
        for (k, v) in &patch {
            if k != "_id" {
                entry.insert(k.clone(), v.clone());
            }
        }
        for rf in &removed_fields {
            if rf != "_id" {
                entry.remove(rf);
            }
        }
        let full = self.update_lookup.then(|| serde_json::to_string(entry).unwrap_or_default());
        let mut upd_with_id = patch;
        upd_with_id.insert("_id".into(), typed_id);
        self.next_token += 1;
        self.change_log.push(MongoChangeRecord {
            resume_token: self.next_token,
            resume_cursor: None,
            collection: coll.clone(),
            op: MongoChangeOp::Update {
                id: id.to_string(),
                full_doc_json: full,
                updated_fields_json: serde_json::to_string(&upd_with_id).unwrap_or_default(),
                removed_fields,
            },
        });
        Ok(())
    }

    pub fn delete_doc(&mut self, coll: &TableId, id: &str) {
        if let Some(m) = self.collections.get_mut(coll) {
            m.remove(id);
        }
        self.next_token += 1;
        self.change_log.push(MongoChangeRecord {
            resume_token: self.next_token,
            resume_cursor: None,
            collection: coll.clone(),
            op: MongoChangeOp::Delete { id: id.to_string() },
        });
    }

    pub fn collection_docs(&self, coll: &TableId) -> Option<&BTreeMap<String, Map<String, Value>>> {
        self.collections.get(coll)
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl MongoCollectionBackend for InMemoryMongoBackend {
    fn schema_mode(&self) -> MongoSchemaMode { self.mode }
    fn full_document_update_lookup(&self) -> bool { self.update_lookup }
    fn list_collections(&mut self) -> Result<Vec<TableId>, ConnectorError> {
        Ok(self.collections.keys().cloned().collect())
    }
    fn sample_docs(&mut self, coll: &TableId, limit: usize) -> Result<Vec<String>, ConnectorError> {
        let Some(m) = self.collections.get(coll) else { return Ok(Vec::new()); };
        Ok(m.values().take(limit).map(|d| serde_json::to_string(d).unwrap_or_default()).collect())
    }
    fn next_id_bound(&mut self, coll: &TableId, after_id: Option<&str>, target_rows: usize) -> Result<(Option<String>, bool), ConnectorError> {
        let Some(m) = self.collections.get(coll) else { return Ok((None, false)); };
        let mut iter: Box<dyn Iterator<Item = &String>> = match after_id {
            Some(low) => Box::new(m.range::<str, _>((std::ops::Bound::Excluded(low), std::ops::Bound::Unbounded)).map(|(k, _)| k)),
            None => Box::new(m.keys()),
        };
        let mut last = None;
        for k in (&mut iter).take(target_rows.max(1)) {
            last = Some(k.clone());
        }
        let has_more = iter.next().is_some();
        Ok((last, has_more))
    }
    fn scan_id_range(&mut self, coll: &TableId, lower_excl: Option<&str>, upper_incl: Option<&str>) -> Result<Vec<String>, ConnectorError> {
        let Some(m) = self.collections.get(coll) else { return Ok(Vec::new()); };
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let lo = lower_excl.map_or(Unbounded, Excluded);
        let hi = upper_incl.map_or(Unbounded, Included);
        Ok(m.range::<str, _>((lo, hi)).map(|(_, d)| serde_json::to_string(d).unwrap_or_default()).collect())
    }
    fn latest_resume_token(&mut self) -> Result<u64, ConnectorError> { Ok(self.next_token) }
    fn seek_after_resume_token(&mut self, token: u64) -> Result<(), ConnectorError> {
        self.seek_resume_token(token);
        Ok(())
    }
    fn next_change(&mut self) -> Result<Option<MongoChangeRecord>, ConnectorError> {
        if self.read_pos >= self.change_log.len() { return Ok(None); }
        let rec = self.change_log[self.read_pos].clone();
        self.read_pos += 1;
        Ok(Some(rec))
    }
    fn ack_resume_token(&mut self, token: u64) -> Result<(), ConnectorError> {
        self.acked_token = self.acked_token.max(token);
        Ok(())
    }
    fn truncate_collection(&mut self, coll: &TableId) -> Result<(), ConnectorError> {
        if let Some(m) = self.collections.get_mut(coll) { m.clear(); }
        Ok(())
    }
    fn execute_bulk_write(&mut self, coll: &TableId, ops: &[MongoBulkOp]) -> Result<u64, ConnectorError> {
        let target = self.collections.entry(coll.clone()).or_default();
        for op in ops {
            match op {
                MongoBulkOp::ReplaceOne { id, doc } => {
                    target.insert(id.clone(), doc.clone());
                }
                MongoBulkOp::UpdateSet { id, set_fields, unset_fields } => {
                    let typed_id = canonical_id_to_json_value(id)?;
                    let e = target.entry(id.clone()).or_insert_with(|| {
                        let mut m = Map::new();
                        m.insert("_id".into(), typed_id);
                        m
                    });
                    for (k, v) in set_fields {
                        if k != "_id" {
                            e.insert(k.clone(), v.clone());
                        }
                    }
                    for uk in unset_fields {
                        if uk != "_id" {
                            e.remove(uk);
                        }
                    }
                }
                MongoBulkOp::DeleteOne { id } => {
                    target.remove(id);
                }
            }
        }
        Ok(ops.len() as u64)
    }
    fn is_epoch_committed(&mut self, db: &str, label: &str) -> Result<bool, ConnectorError> {
        Ok(self.committed_labels.contains(&(db.to_string(), label.to_string())))
    }
    fn record_epoch_committed(&mut self, db: &str, label: &str) -> Result<(), ConnectorError> {
        self.committed_labels.insert((db.to_string(), label.to_string()));
        Ok(())
    }
    fn supports_atomic_overwrite(&self) -> bool { true }
    fn commit_epoch_atomic_overwrite(
        &mut self,
        coll: &TableId,
        db: &str,
        scoped_label: &str,
        ops: &[MongoBulkOp],
        overwrite: bool,
    ) -> Result<u64, ConnectorError> {
        let prev = overwrite.then(|| self.collections.get(coll).cloned());
        if overwrite {
            self.truncate_collection(coll)?;
        }
        match self.execute_bulk_write(coll, ops).and_then(|n| {
            self.record_epoch_committed(db, scoped_label)?;
            Ok(n)
        }) {
            Ok(n) => Ok(n),
            Err(e) => {
                if let Some(old) = prev {
                    match old {
                        Some(m) => { self.collections.insert(coll.clone(), m); }
                        None => { self.collections.remove(coll); }
                    }
                }
                Err(e)
            }
        }
    }
}
