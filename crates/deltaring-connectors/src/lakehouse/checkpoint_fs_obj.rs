//! Object-Store [`CheckpointFs`] Mirror Adapter (`deltaring-connectors::lakehouse::checkpoint_fs_obj`).
//!
//! Bridges any [`SyncObjectBackend`] (`S3SyncBackend` HTTPS SigV4 or `LocalFsBackend`) onto
//! `deltaring_state::CheckpointFs` so cloud/container jobs automatically mirror ring & sync
//! checkpoints to object storage and recover transparently after complete local-disk loss (`T5.6`).

#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::io::{self, ErrorKind};
use std::sync::Arc;

use deltaring_state::{normalize_checkpoint_rel_path, CheckpointFs};

use crate::error::LakehouseError;
use crate::lakehouse::storage::SyncObjectBackend;

fn map_lh_err(op: &str, key: &str, err: LakehouseError) -> io::Error {
    match err {
        LakehouseError::Io(e) => e,
        other => io::Error::other(format!("object-store checkpoint {op} '{key}': {other}")),
    }
}

/// [`CheckpointFs`] backed by an arbitrary [`SyncObjectBackend`] under a relative key prefix.
#[derive(Clone, Debug)]
pub struct ObjectStoreCheckpointFs {
    backend: Arc<dyn SyncObjectBackend>,
    prefix: String,
}

impl ObjectStoreCheckpointFs {
    pub fn new(backend: Arc<dyn SyncObjectBackend>, prefix: impl AsRef<str>) -> io::Result<Self> {
        let norm_prefix = normalize_checkpoint_rel_path(prefix.as_ref())?;
        Ok(Self { backend, prefix: norm_prefix })
    }

    pub fn backend(&self) -> &Arc<dyn SyncObjectBackend> {
        &self.backend
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    fn key_for(&self, rel_path: &str) -> io::Result<String> {
        let norm = normalize_checkpoint_rel_path(rel_path)?;
        if norm.is_empty() {
            return Err(io::Error::new(ErrorKind::InvalidInput, "empty checkpoint object key"));
        }
        Ok(if self.prefix.is_empty() {
            norm
        } else {
            format!("{}/{norm}", self.prefix)
        })
    }

    fn dir_prefix_for(&self, rel_dir: &str) -> io::Result<String> {
        let norm = normalize_checkpoint_rel_path(rel_dir)?;
        let joined = match (self.prefix.is_empty(), norm.is_empty()) {
            (true, true) => String::new(),
            (true, false) => norm,
            (false, true) => self.prefix.clone(),
            (false, false) => format!("{}/{norm}", self.prefix),
        };
        Ok(if joined.is_empty() {
            String::new()
        } else {
            format!("{joined}/")
        })
    }
}

impl CheckpointFs for ObjectStoreCheckpointFs {
    fn exists(&self, rel_path: &str) -> io::Result<bool> {
        let key = self.key_for(rel_path)?;
        self.backend
            .head(&key)
            .map(|opt| opt.is_some())
            .map_err(|e| map_lh_err("head", &key, e))
    }

    fn read(&self, rel_path: &str) -> io::Result<Vec<u8>> {
        let key = self.key_for(rel_path)?;
        match self
            .backend
            .get_if_exists(&key)
            .map_err(|e| map_lh_err("get", &key, e))?
        {
            Some(bytes) => Ok(bytes),
            None => Err(io::Error::new(
                ErrorKind::NotFound,
                format!("checkpoint object not found: '{key}'"),
            )),
        }
    }

    fn write_atomic(&self, rel_path: &str, bytes: &[u8]) -> io::Result<()> {
        let key = self.key_for(rel_path)?;
        self.backend
            .put(&key, bytes)
            .map_err(|e| map_lh_err("put", &key, e))
    }

    fn rename(&self, from_rel: &str, to_rel: &str) -> io::Result<()> {
        let src_key = self.key_for(from_rel)?;
        let dst_key = self.key_for(to_rel)?;
        if src_key == dst_key {
            return Ok(());
        }
        let bytes = self.read(from_rel)?;
        self.backend
            .put(&dst_key, &bytes)
            .map_err(|e| map_lh_err("rename-put", &dst_key, e))?;
        match self.backend.delete(&src_key) {
            Ok(()) => {}
            Err(LakehouseError::Io(ref e)) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => eprintln!(
                "WARN: object-store checkpoint rename put '{dst_key}' succeeded but delete '{src_key}' failed: {e}"
            ),
        }
        Ok(())
    }

    fn remove(&self, rel_path: &str) -> io::Result<()> {
        let key = self.key_for(rel_path)?;
        self.backend
            .delete(&key)
            .map_err(|e| map_lh_err("delete", &key, e))
    }

    fn list_dir(&self, rel_dir: &str) -> io::Result<Vec<String>> {
        let prefix = self.dir_prefix_for(rel_dir)?;
        let objs = self
            .backend
            .list_prefix(&prefix)
            .map_err(|e| map_lh_err("list_prefix", &prefix, e))?;
        let mut names = BTreeSet::new();
        for obj in objs {
            if let Some(rest) = obj.key.strip_prefix(&prefix) {
                if !rest.is_empty() && !rest.contains('/') {
                    names.insert(rest.to_string());
                }
            }
        }
        Ok(names.into_iter().collect())
    }
}
