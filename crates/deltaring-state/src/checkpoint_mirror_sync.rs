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
use crate::checkpoint_mirror::{is_commit_manifest, is_staged_manifest, MirroredCheckpointFs};

impl MirroredCheckpointFs {
    /// Reads & verifies `rel` on primary; returns `Ok(Some(bytes))` when primary is valid and
    /// ready to sync to mirror, `Ok(None)` when primary was missing/corrupt but mirror held valid
    /// bytes and primary was repaired in place (mirror untouched), or `Err` (keeping
    /// `mirror_lagging = true`) when primary failed verification and could not be repaired.
    fn read_verified_primary_or_repair(
        &self,
        rel: &str,
        verify: &CheckpointFileVerifier<'_>,
    ) -> io::Result<Option<Vec<u8>>> {
        let primary_err = match self.primary.read(rel) {
            Ok(bytes) => match verify(rel, &bytes) {
                Ok(()) => return Ok(Some(bytes)),
                Err(msg) => msg,
            },
            Err(e) => e.to_string(),
        };

        let m_bytes = self.mirror.read(rel).map_err(|m_err| {
            self.mirror_lagging.store(true, Ordering::Release);
            self.mirror_gc_pending.store(true, Ordering::Release);
            io::Error::new(
                ErrorKind::InvalidData,
                format!(
                    "refusing mirror sync for '{rel}': primary invalid ({primary_err}), mirror unreadable ({m_err})"
                ),
            )
        })?;

        if let Err(m_msg) = verify(rel, &m_bytes) {
            self.mirror_lagging.store(true, Ordering::Release);
            self.mirror_gc_pending.store(true, Ordering::Release);
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!(
                    "refusing mirror sync for '{rel}': primary invalid ({primary_err}), mirror invalid ({m_msg})"
                ),
            ));
        }

        // Mirror holds verified valid bytes: never overwrite mirror; repair primary instead.
        self.mirror_gc_pending.store(true, Ordering::Release);
        if let Err(w_err) = self.primary.write_atomic(rel, &m_bytes) {
            self.mirror_lagging.store(true, Ordering::Release);
            return Err(io::Error::new(
                w_err.kind(),
                format!(
                    "refusing mirror sync for '{rel}': primary invalid ({primary_err}) and primary repair failed ({w_err})"
                ),
            ));
        }
        self.repairs_total.fetch_add(1, Ordering::Relaxed);
        Ok(None)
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
            if is_commit_manifest(rel) || is_staged_manifest(rel) {
                manifest_paths.push(rel.as_str());
            } else {
                data_paths.push(rel.as_str());
            }
        }
        let mut synced = 0usize;
        for rel in data_paths.into_iter().chain(manifest_paths) {
            let bytes = match verify {
                Some(check) => match self.read_verified_primary_or_repair(rel, check)? {
                    Some(b) => b,
                    None => continue,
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
