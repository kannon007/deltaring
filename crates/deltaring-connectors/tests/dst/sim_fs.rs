//! Deterministic Virtual Checkpoints (`SimDiskNode`, `SimMirroredDiskPair`) & In-Memory
//! Object Storage (`SimObjectBackend`) for S3 DST (`T5.8`).

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, ErrorKind};
use std::sync::{Arc, Mutex, RwLock};

use deltaring_connectors::lakehouse::{ObjectMetaInfo, SyncObjectBackend};
use deltaring_connectors::LakehouseError;
use deltaring_state::{
    normalize_checkpoint_rel_path, CheckpointFs, MirrorErrorPolicy, MirroredCheckpointFs,
};

/// Persistent-across-restarts in-memory [`SyncObjectBackend`] for Iceberg v2 DST sinks.
#[derive(Debug)]
pub struct SimObjectBackend {
    uri: String,
    objects: RwLock<BTreeMap<String, Vec<u8>>>,
}

impl SimObjectBackend {
    pub fn new(name: &str) -> Self {
        Self {
            uri: format!("mem://dst/{name}"),
            objects: RwLock::new(BTreeMap::new()),
        }
    }
}

impl SyncObjectBackend for SimObjectBackend {
    fn root_uri(&self) -> &str {
        &self.uri
    }

    fn get(&self, rel_path: &str) -> Result<Vec<u8>, LakehouseError> {
        self.objects
            .read()
            .unwrap()
            .get(rel_path)
            .cloned()
            .ok_or_else(|| LakehouseError::InvalidInput(format!("sim object not found: {rel_path}")))
    }

    fn get_if_exists(&self, rel_path: &str) -> Result<Option<Vec<u8>>, LakehouseError> {
        Ok(self.objects.read().unwrap().get(rel_path).cloned())
    }

    fn head(&self, rel_path: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> {
        Ok(self.objects.read().unwrap().get(rel_path).map(|v| ObjectMetaInfo {
            key: rel_path.to_string(),
            size: v.len() as u64,
            last_modified_ms: Some(0),
        }))
    }

    fn put(&self, rel_path: &str, bytes: &[u8]) -> Result<(), LakehouseError> {
        self.objects.write().unwrap().insert(rel_path.to_string(), bytes.to_vec());
        Ok(())
    }

    fn put_if_absent(
        &self,
        rel_path: &str,
        bytes: &[u8],
        expected_version: u64,
        next_version: u64,
    ) -> Result<(), LakehouseError> {
        let mut g = self.objects.write().unwrap();
        if g.contains_key(rel_path) {
            return Err(LakehouseError::OptimisticLockConflict {
                expected_version,
                next_version,
            });
        }
        g.insert(rel_path.to_string(), bytes.to_vec());
        Ok(())
    }

    fn delete(&self, rel_path: &str) -> Result<(), LakehouseError> {
        self.objects.write().unwrap().remove(rel_path);
        Ok(())
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> {
        let g = self.objects.read().unwrap();
        Ok(g.iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| ObjectMetaInfo {
                key: k.clone(),
                size: v.len() as u64,
                last_modified_ms: Some(0),
            })
            .collect())
    }
}

#[derive(Debug, Default)]
struct SimDiskState {
    files: BTreeMap<String, Vec<u8>>,
    fail_writes: bool,
    drop_next_rename: bool,
}

/// Fault-injecting virtual [`CheckpointFs`] surviving driver kill/restart cycles.
#[derive(Debug, Default)]
pub struct SimDiskNode {
    state: Mutex<SimDiskState>,
}

impl SimDiskNode {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_fail_writes(&self, fail: bool) {
        self.state.lock().unwrap().fail_writes = fail;
    }

    pub fn arm_drop_next_rename(&self) {
        self.state.lock().unwrap().drop_next_rename = true;
    }

    pub fn all_paths(&self) -> Vec<String> {
        self.state.lock().unwrap().files.keys().cloned().collect()
    }

    pub fn corrupt_bitflip(&self, rel_path: &str) -> bool {
        let Ok(norm) = normalize_checkpoint_rel_path(rel_path) else { return false };
        let mut g = self.state.lock().unwrap();
        if let Some(buf) = g.files.get_mut(&norm) {
            if !buf.is_empty() {
                let idx = buf.len() / 2;
                buf[idx] ^= 0xFF;
                return true;
            }
        }
        false
    }

    pub fn truncate_half(&self, rel_path: &str) -> bool {
        let Ok(norm) = normalize_checkpoint_rel_path(rel_path) else { return false };
        let mut g = self.state.lock().unwrap();
        if let Some(buf) = g.files.get_mut(&norm) {
            if buf.len() >= 4 {
                buf.truncate(buf.len() / 2);
                return true;
            }
        }
        false
    }

    pub fn wipe_all(&self) {
        self.state.lock().unwrap().files.clear();
    }
}

impl CheckpointFs for SimDiskNode {
    fn exists(&self, rel_path: &str) -> io::Result<bool> {
        let norm = normalize_checkpoint_rel_path(rel_path)?;
        Ok(self.state.lock().unwrap().files.contains_key(&norm))
    }

    fn read(&self, rel_path: &str) -> io::Result<Vec<u8>> {
        let norm = normalize_checkpoint_rel_path(rel_path)?;
        self.state
            .lock()
            .unwrap()
            .files
            .get(&norm)
            .cloned()
            .ok_or_else(|| io::Error::new(ErrorKind::NotFound, format!("sim file not found: {norm}")))
    }

    fn write_atomic(&self, rel_path: &str, bytes: &[u8]) -> io::Result<()> {
        let norm = normalize_checkpoint_rel_path(rel_path)?;
        let mut g = self.state.lock().unwrap();
        if g.fail_writes {
            return Err(io::Error::other(format!("sim injected write error on {norm}")));
        }
        g.files.insert(norm, bytes.to_vec());
        Ok(())
    }

    fn rename(&self, from_rel: &str, to_rel: &str) -> io::Result<()> {
        let from_norm = normalize_checkpoint_rel_path(from_rel)?;
        let to_norm = normalize_checkpoint_rel_path(to_rel)?;
        let mut g = self.state.lock().unwrap();
        if g.fail_writes {
            return Err(io::Error::other(format!("sim injected rename error {from_norm} -> {to_norm}")));
        }
        if g.drop_next_rename {
            g.drop_next_rename = false;
            return Err(io::Error::other(format!(
                "sim injected rename crash on {from_norm} -> {to_norm}"
            )));
        }
        let data = g
            .files
            .remove(&from_norm)
            .ok_or_else(|| io::Error::new(ErrorKind::NotFound, format!("sim rename src missing: {from_norm}")))?;
        g.files.insert(to_norm, data);
        Ok(())
    }

    fn remove(&self, rel_path: &str) -> io::Result<()> {
        let norm = normalize_checkpoint_rel_path(rel_path)?;
        let mut g = self.state.lock().unwrap();
        if g.fail_writes {
            return Err(io::Error::other(format!("sim injected remove error on {norm}")));
        }
        g.files.remove(&norm);
        Ok(())
    }

    fn list_dir(&self, rel_dir: &str) -> io::Result<Vec<String>> {
        let norm = normalize_checkpoint_rel_path(rel_dir)?;
        let prefix = if norm.is_empty() { String::new() } else { format!("{norm}/") };
        let g = self.state.lock().unwrap();
        let mut names = BTreeSet::new();
        for k in g.files.keys() {
            if let Some(rest) = k.strip_prefix(&prefix) {
                if !rest.is_empty() && !rest.contains('/') {
                    names.insert(rest.to_string());
                }
            }
        }
        Ok(names.into_iter().collect())
    }
}

/// Primary + Mirror virtual disk pair backing `MirroredCheckpointFs` across restarts.
#[derive(Clone, Debug)]
pub struct SimMirroredDiskPair {
    pub primary: Arc<SimDiskNode>,
    pub mirror: Arc<SimDiskNode>,
}

impl SimMirroredDiskPair {
    pub fn new() -> Self {
        Self {
            primary: Arc::new(SimDiskNode::new()),
            mirror: Arc::new(SimDiskNode::new()),
        }
    }

    pub fn as_mirrored_fs(&self, policy: MirrorErrorPolicy) -> Arc<dyn CheckpointFs> {
        Arc::new(MirroredCheckpointFs::new(
            Arc::clone(&self.primary) as Arc<dyn CheckpointFs>,
            Arc::clone(&self.mirror) as Arc<dyn CheckpointFs>,
            policy,
        ))
    }
}
