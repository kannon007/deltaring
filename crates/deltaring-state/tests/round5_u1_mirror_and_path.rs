//! Round-5 U1 regressions for `deltaring-state` (`R5-K-1`, `R5-K-4`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero mocks masking real storage behavior — deterministic
//! fault injection only for `PermissionDenied` I/O failures.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::{self, ErrorKind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use deltaring_state::checkpoint_fs::{
    normalize_checkpoint_file_rel_path, normalize_checkpoint_rel_path,
};
use deltaring_state::{
    CheckpointFs, LocalCheckpointFs, MirrorErrorPolicy, MirroredCheckpointFs, ScopedTempDir,
};

#[derive(Debug, Default)]
struct FaultFs {
    files: Mutex<BTreeMap<String, Vec<u8>>>,
    deny_reads: AtomicBool,
    fail_writes: AtomicBool,
    remove_calls: Mutex<Vec<String>>,
}

impl FaultFs {
    fn seed(&self, rel: &str, bytes: &[u8]) {
        self.files.lock().unwrap().insert(rel.to_string(), bytes.to_vec());
    }

    fn get(&self, rel: &str) -> Option<Vec<u8>> {
        self.files.lock().unwrap().get(rel).cloned()
    }

    fn removed(&self) -> Vec<String> {
        self.remove_calls.lock().unwrap().clone()
    }
}

impl CheckpointFs for FaultFs {
    fn exists(&self, rel_path: &str) -> io::Result<bool> {
        Ok(self.files.lock().unwrap().contains_key(rel_path))
    }

    fn read(&self, rel_path: &str) -> io::Result<Vec<u8>> {
        if self.deny_reads.load(Ordering::Acquire) {
            return Err(io::Error::new(
                ErrorKind::PermissionDenied,
                format!("injected PermissionDenied reading {rel_path}"),
            ));
        }
        self.files
            .lock()
            .unwrap()
            .get(rel_path)
            .cloned()
            .ok_or_else(|| io::Error::new(ErrorKind::NotFound, rel_path))
    }

    fn write_atomic(&self, rel_path: &str, bytes: &[u8]) -> io::Result<()> {
        if self.fail_writes.load(Ordering::Acquire) {
            return Err(io::Error::other(format!("injected write failure on {rel_path}")));
        }
        self.files.lock().unwrap().insert(rel_path.to_string(), bytes.to_vec());
        Ok(())
    }

    fn rename(&self, from_rel: &str, to_rel: &str) -> io::Result<()> {
        if self.fail_writes.load(Ordering::Acquire) {
            return Err(io::Error::other(format!("injected rename failure {from_rel}->{to_rel}")));
        }
        let mut g = self.files.lock().unwrap();
        let v = g
            .remove(from_rel)
            .ok_or_else(|| io::Error::new(ErrorKind::NotFound, from_rel))?;
        g.insert(to_rel.to_string(), v);
        Ok(())
    }

    fn remove(&self, rel_path: &str) -> io::Result<()> {
        self.remove_calls.lock().unwrap().push(rel_path.to_string());
        self.files.lock().unwrap().remove(rel_path);
        Ok(())
    }

    fn list_dir(&self, _rel_dir: &str) -> io::Result<Vec<String>> {
        Ok(self.files.lock().unwrap().keys().cloned().collect())
    }
}

#[test]
fn r5_k1_fail_closed_preserves_primary_manifest_when_read_errors() {
    let primary = Arc::new(FaultFs::default());
    let mirror = Arc::new(FaultFs::default());
    primary.seed("manifest.json", b"{\"epoch\":1}");
    primary.seed("manifest_staged_e2.json", b"{\"epoch\":2}");
    mirror.seed("manifest.json", b"{\"epoch\":1}");
    mirror.seed("manifest_staged_e2.json", b"{\"epoch\":2}");

    let fs = MirroredCheckpointFs::new(
        Arc::clone(&primary) as Arc<dyn CheckpointFs>,
        Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
        MirrorErrorPolicy::FailClosed,
    );

    primary.deny_reads.store(true, Ordering::Release);
    mirror.fail_writes.store(true, Ordering::Release);

    // write_atomic must fail on PermissionDenied BEFORE mutating primary or calling remove.
    let err_w = fs.write_atomic("manifest.json", b"{\"epoch\":2}").unwrap_err();
    assert_eq!(err_w.kind(), ErrorKind::PermissionDenied);
    assert_eq!(primary.get("manifest.json").as_deref(), Some(b"{\"epoch\":1}".as_slice()));
    assert!(primary.removed().is_empty(), "primary manifest.json must never be deleted");
    assert_eq!(mirror.get("manifest.json").as_deref(), Some(b"{\"epoch\":1}".as_slice()));

    // rename must fail on PermissionDenied BEFORE mutating primary or calling remove.
    let err_r = fs.rename("manifest_staged_e2.json", "manifest.json").unwrap_err();
    assert_eq!(err_r.kind(), ErrorKind::PermissionDenied);
    assert_eq!(primary.get("manifest.json").as_deref(), Some(b"{\"epoch\":1}".as_slice()));
    assert_eq!(
        primary.get("manifest_staged_e2.json").as_deref(),
        Some(b"{\"epoch\":2}".as_slice())
    );
    assert!(primary.removed().is_empty(), "primary manifest.json must never be deleted");
}

#[test]
fn r5_k1_warn_write_atomic_preserves_mirror_when_primary_read_errors() {
    let primary = Arc::new(FaultFs::default());
    let mirror = Arc::new(FaultFs::default());
    primary.seed("groups/g0.parquet", b"OLD_DATA");
    mirror.seed("groups/g0.parquet", b"OLD_DATA");

    let fs = MirroredCheckpointFs::new(
        Arc::clone(&primary) as Arc<dyn CheckpointFs>,
        Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
        MirrorErrorPolicy::Warn,
    );

    primary.fail_writes.store(true, Ordering::Release);
    primary.deny_reads.store(true, Ordering::Release);

    assert!(fs.write_atomic("groups/g0.parquet", b"NEW_DATA").is_err());
    assert!(
        mirror.removed().is_empty(),
        "mirror replica must NOT be deleted when primary.read returns PermissionDenied"
    );
    assert!(mirror.exists("groups/g0.parquet").unwrap());
    assert!(fs.mirror_stats().mirror_lagging, "mirror must be flagged lagging");

    // Contrast: when primary.read genuinely returns NotFound, the newly written orphan is removed.
    primary.deny_reads.store(false, Ordering::Release);
    assert!(fs.write_atomic("groups/new_orphan.parquet", b"ORPHAN").is_err());
    assert_eq!(mirror.removed(), vec!["groups/new_orphan.parquet".to_string()]);
    assert!(!mirror.exists("groups/new_orphan.parquet").unwrap());
}

#[test]
fn r5_k4_normalize_checkpoint_paths_reject_drive_prefix_nul_traversal_and_empty_file() {
    assert_eq!(normalize_checkpoint_rel_path("").unwrap(), "");
    assert_eq!(normalize_checkpoint_rel_path("/").unwrap(), "");
    assert_eq!(normalize_checkpoint_rel_path(".").unwrap(), "");
    assert_eq!(
        normalize_checkpoint_rel_path("/groups\\g0.parquet").unwrap(),
        "groups/g0.parquet"
    );
    assert_eq!(
        normalize_checkpoint_file_rel_path("/groups\\g0.parquet").unwrap(),
        "groups/g0.parquet"
    );

    for empty in ["", "/", ".", "./"] {
        assert_eq!(
            normalize_checkpoint_file_rel_path(empty).unwrap_err().kind(),
            ErrorKind::InvalidInput,
            "expected empty file path rejection for '{empty}'"
        );
    }

    let mut forbidden = vec![
        "..",
        "../escape.json",
        "groups/../../escape.json",
        "groups\\..\\escape.json",
        "C:\\escape.json",
        "C:/escape.json",
        "c:escape.json",
        "C:",
        "/C:/escape.json",
        "groups/D:/escape.json",
        "groups/a\0b.parquet",
        "\0",
    ];
    if cfg!(windows) {
        forbidden.push(r"\\?\C:\escape.json");
        forbidden.push(r"\\server\share\escape.json");
    }

    let dir = ScopedTempDir::new("r5_k4_local_path_ssot");
    let local = LocalCheckpointFs::new(dir.path());
    for bad in forbidden {
        assert_eq!(
            normalize_checkpoint_rel_path(bad).unwrap_err().kind(),
            ErrorKind::InvalidInput,
            "normalize_checkpoint_rel_path must reject '{bad}'"
        );
        assert_eq!(
            normalize_checkpoint_file_rel_path(bad).unwrap_err().kind(),
            ErrorKind::InvalidInput,
            "normalize_checkpoint_file_rel_path must reject '{bad}'"
        );
        assert!(local.read(bad).is_err(), "LocalCheckpointFs::read must reject '{bad}'");
    }
}
