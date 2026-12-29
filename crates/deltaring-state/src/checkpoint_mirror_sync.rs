//! Verified primary-to-mirror catchup and reconciliation helpers for [`MirroredCheckpointFs`].
//!
//! Never overwrites a healthy mirror replica with unverified or corrupt primary bytes:
//! whenever a verifier is provided and primary fails verification, validates the mirror replica
//! and attempts atomic primary repair; if repair fails or mirror is also invalid/missing, refuses
//! to overwrite mirror and returns `Err` with `mirror_lagging = true`.

#![forbid(unsafe_code)]

use std::io::{self, ErrorKind};
use std::sync::atomic::Ordering;

use crate::checkpoint_fs::CheckpointFileVerifier;
use crate::checkpoint_mirror::{is_any_manifest, MirroredCheckpointFs};

pub(crate) enum PrimaryOrMirror {
    PrimaryValid(Vec<u8>),
    RepairedFromMirror(Vec<u8>),
}

impl PrimaryOrMirror {
    pub(crate) fn into_bytes(self) -> Vec<u8> {
        match self {
            Self::PrimaryValid(b) | Self::RepairedFromMirror(b) => b,
        }
    }
}

impl MirroredCheckpointFs {
    /// Reads & verifies `rel_path` on primary, falling back to verified mirror bytes to repair
    /// primary in place. When `strict_sync` is `true`, mirror/repair failures flag `mirror_lagging`.
    pub(crate) fn verify_primary_or_mirror(
        &self,
        rel_path: &str,
        verify: &dyn Fn(&[u8]) -> Result<(), String>,
        strict_sync: bool,
    ) -> io::Result<PrimaryOrMirror> {
        let primary_err = match self.primary.read(rel_path) {
            Ok(bytes) => match verify(&bytes) {
                Ok(()) => return Ok(PrimaryOrMirror::PrimaryValid(bytes)),
                Err(msg) => msg,
            },
            Err(e) => e.to_string(),
        };
        let fail = |kind: ErrorKind, msg: String| {
            if strict_sync {
                self.mirror_lagging.store(true, Ordering::Release);
                self.mirror_gc_pending.store(true, Ordering::Release);
            }
            io::Error::new(kind, msg)
        };
        let mirror_bytes = self.mirror.read(rel_path).map_err(|m_err| {
            let msg = if strict_sync {
                format!("refusing mirror sync for '{rel_path}': primary invalid ({primary_err}), mirror unreadable ({m_err})")
            } else {
                format!("checkpoint '{rel_path}' unreadable/corrupt on primary ({primary_err}) and mirror ({m_err})")
            };
            fail(ErrorKind::InvalidData, msg)
        })?;
        if let Err(m_msg) = verify(&mirror_bytes) {
            let msg = if strict_sync {
                format!("refusing mirror sync for '{rel_path}': primary invalid ({primary_err}), mirror invalid ({m_msg})")
            } else {
                format!("checkpoint '{rel_path}' corrupt on BOTH primary ({primary_err}) and mirror ({m_msg})")
            };
            return Err(fail(ErrorKind::InvalidData, msg));
        }
        self.mirror_gc_pending.store(true, Ordering::Release);
        match self.primary.write_atomic(rel_path, &mirror_bytes) {
            Ok(()) => {
                self.repairs_total.fetch_add(1, Ordering::Relaxed);
            }
            Err(w_err) if strict_sync => {
                return Err(fail(
                    w_err.kind(),
                    format!("refusing mirror sync for '{rel_path}': primary invalid ({primary_err}) and primary repair failed ({w_err})"),
                ));
            }
            Err(_) => {}
        }
        Ok(PrimaryOrMirror::RepairedFromMirror(mirror_bytes))
    }

    pub(crate) fn sync_pinned_to_mirror(
        &self,
        pinned: &[String],
        verify_existing: bool,
        verify: Option<&CheckpointFileVerifier<'_>>,
    ) -> io::Result<usize> {
        let mut data_paths = Vec::with_capacity(pinned.len());
        let mut manifest_paths = Vec::new();
        for rel in pinned {
            if is_any_manifest(rel) {
                manifest_paths.push(rel.as_str());
            } else {
                data_paths.push(rel.as_str());
            }
        }
        let mut synced = 0usize;
        for rel in data_paths.into_iter().chain(manifest_paths) {
            let bytes = match verify {
                Some(check) => match self.verify_primary_or_mirror(rel, &|b| check(rel, b), true)? {
                    PrimaryOrMirror::PrimaryValid(b) => b,
                    PrimaryOrMirror::RepairedFromMirror(_) => continue,
                },
                None => {
                    if !self.primary.exists(rel)? {
                        continue;
                    }
                    self.primary.read(rel)?
                }
            };
            if verify_existing && self.mirror.read(rel).ok().as_deref() == Some(bytes.as_slice()) {
                continue;
            }
            if let Err(e) = self.mirror.write_atomic(rel, &bytes) {
                self.write_errors_total.fetch_add(1, Ordering::Relaxed);
                self.mirror_lagging.store(true, Ordering::Release);
                self.mirror_gc_pending.store(true, Ordering::Release);
                return Err(e);
            }
            synced += 1;
        }
        self.mirror_lagging.store(false, Ordering::Release);
        Ok(synced)
    }
}
