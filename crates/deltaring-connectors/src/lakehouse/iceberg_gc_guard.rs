//! Race-free Iceberg orphan GC guards (`deltaring-connectors::lakehouse::iceberg_gc_guard`).
//!
//! Enforces three invariants so a concurrent commit `v{cur_v + 1}` can never have its
//! `version-hint.text` regressed or its newly written live Parquet/manifest files deleted:
//! 1. Snapshot-before-metadata scan: list `data/` FIRST, then list `metadata/` and abort if any
//!    `v > cur_v` exists.
//! 2. Monotonic hint advance: re-read `version-hint.text` immediately before writing and write
//!    ONLY when `cur_v > live_hint` (aborting if `live_hint > cur_v` during GC).
//! 3. Pre-delete dual metadata check: re-list `metadata/` and re-check `version-hint.text`
//!    immediately BEFORE returning orphan candidates for deletion.

#![forbid(unsafe_code)]

use std::collections::HashSet;

use crate::error::LakehouseError;
use crate::lakehouse::iceberg_backend::parse_metadata_version_from_key;
use crate::lakehouse::storage::{ObjectMetaInfo, SyncObjectBackend};

/// Reads and parses `metadata/version-hint.text` if present and positive.
pub(crate) fn read_version_hint(
    backend: &dyn SyncObjectBackend,
) -> Result<Option<u64>, LakehouseError> {
    Ok(backend
        .get_if_exists("metadata/version-hint.text")?
        .and_then(|raw| std::str::from_utf8(&raw).ok().and_then(|s| s.trim().parse::<u64>().ok()))
        .filter(|&v| v > 0))
}

/// Fails closed with [`LakehouseError::OptimisticLockConflict`] if `hint > cur_v`.
pub(crate) fn assert_hint_not_ahead(
    hint: Option<u64>,
    cur_v: u64,
) -> Result<(), LakehouseError> {
    if let Some(hv) = hint {
        if hv > cur_v {
            return Err(LakehouseError::OptimisticLockConflict {
                expected_version: cur_v,
                next_version: hv,
            });
        }
    }
    Ok(())
}

/// Fails closed with [`LakehouseError::OptimisticLockConflict`] if `meta_objects` contains any
/// `metadata/v{n}.metadata.json` with `n > cur_v`.
pub(crate) fn assert_no_newer_metadata_version(
    meta_objects: &[ObjectMetaInfo],
    cur_v: u64,
) -> Result<(), LakehouseError> {
    if let Some(newer_v) = meta_objects
        .iter()
        .filter(|o| o.key.starts_with("metadata/"))
        .filter_map(|o| parse_metadata_version_from_key(&o.key))
        .find(|&v| v > cur_v)
    {
        return Err(LakehouseError::OptimisticLockConflict {
            expected_version: cur_v,
            next_version: newer_v,
        });
    }
    Ok(())
}

/// Re-reads `metadata/version-hint.text` immediately before writing and updates it ONLY when
/// `target_v > live_hint` (or absent), guaranteeing `version-hint.text` never regresses backwards.
///
/// When `abort_if_ahead` is `true`, observing `live_hint > target_v` aborts with
/// [`LakehouseError::OptimisticLockConflict`].
pub(crate) fn advance_version_hint_monotonic(
    backend: &dyn SyncObjectBackend,
    target_v: u64,
    abort_if_ahead: bool,
) -> Result<(), LakehouseError> {
    let live_hint = read_version_hint(backend)?;
    if let Some(hv) = live_hint {
        if hv > target_v {
            if abort_if_ahead {
                return Err(LakehouseError::OptimisticLockConflict {
                    expected_version: target_v,
                    next_version: hv,
                });
            }
            return Ok(());
        }
        if hv == target_v {
            return Ok(());
        }
    }
    backend.put("metadata/version-hint.text", format!("{target_v}\n").as_bytes())?;
    Ok(())
}

/// Executes the data-before-metadata scan, monotonic `version-hint.text` advance, candidate
/// filtering (preserving explicit `orphan_min_age_ms == 0` semantics), and pre-delete dual
/// metadata verification.
pub(crate) fn collect_verified_orphan_candidates(
    backend: &dyn SyncObjectBackend,
    cur_v: u64,
    live_paths: &HashSet<String>,
    orphan_min_age_ms: u64,
    now_ms: i64,
    dry_run: bool,
) -> Result<Vec<String>, LakehouseError> {
    // 1. List `data/` FIRST so any data file created by a concurrent writer after this point
    //    cannot appear in our candidate set; any file already created before a concurrent commit
    //    is caught by the metadata checks below.
    let data_objects = backend.list_prefix("data/")?;

    // 2. List `metadata/` SECOND and abort fail-closed if any concurrent `v > cur_v` exists.
    let meta_objects = backend.list_prefix("metadata/")?;
    assert_no_newer_metadata_version(&meta_objects, cur_v)?;

    // 3. Advance `version-hint.text` monotonically BEFORE any deletion so a lagging hint can
    //    never point at a deleted version and a concurrent newer hint is never regressed.
    if !dry_run {
        advance_version_hint_monotonic(backend, cur_v, true)?;
    }

    // 4. Filter unreferenced orphan candidates while preserving `orphan_min_age_ms == 0`.
    let mut candidates = Vec::new();
    for (prefix, objects) in [("data/", data_objects), ("metadata/", meta_objects)] {
        for obj in objects {
            if !obj.key.starts_with(prefix) || live_paths.contains(&obj.key) {
                continue;
            }
            let age_ok = if orphan_min_age_ms == 0 {
                true
            } else {
                obj.last_modified_ms
                    .is_some_and(|mt| now_ms.saturating_sub(mt) >= orphan_min_age_ms as i64)
            };
            if !age_ok {
                continue;
            }
            if obj.key.ends_with(".tmp") && orphan_min_age_ms > 0 {
                continue;
            }
            candidates.push(obj.key);
        }
    }

    // 5. Dual metadata check immediately BEFORE returning candidates for deletion so any
    //    concurrent commit `v > cur_v` that landed after step 2 aborts GC with zero deletions.
    let meta_recheck = backend.list_prefix("metadata/")?;
    assert_no_newer_metadata_version(&meta_recheck, cur_v)?;
    assert_hint_not_ahead(read_version_hint(backend)?, cur_v)?;

    Ok(candidates)
}
