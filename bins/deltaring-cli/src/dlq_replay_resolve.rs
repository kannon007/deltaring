//! Fail-Closed Source Table Resolution for Offline DLQ Replay (`deltaring dlq replay`).
//!
//! Ensures target-renamed sinks (e.g., same-DB `public.users -> masked.users` or
//! `public.users_masked`) NEVER short-circuit onto the sink table or fall back to an unmapped
//! table name that would bypass `transform.privacy` rules or the C2 `new_column_policy` guard.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use deltaring_connector::runner::table_needs_transform;
use deltaring_connector::{
    parse_canonical_table_key, ConnectorError, JobConnectorHost, JobSpec, ManagedBatchSource,
    NamespaceFilter, NewColumnPolicy, PersistedSyncCheckpoint, TableId, TableSpec,
};

pub(crate) fn parse_table_ref(raw: &str) -> TableId {
    parse_canonical_table_key(raw).unwrap_or_else(|| {
        let parts: Vec<&str> = raw.split('.').collect();
        match parts.as_slice() {
            [cat, ns, name] => TableId::with_catalog(*cat, *ns, *name),
            [ns, name] => TableId::new(*ns, *name),
            _ => TableId::new("default", raw),
        }
    })
}

pub(crate) fn sink_renames_targets(spec: &JobSpec) -> bool {
    let probe = TableId::new("__dr_probe_ns__", "__dr_probe_tbl__");
    spec.sink.target_table_for(&probe) != probe
}

pub(crate) fn privacy_requires_source_mapping(spec: &JobSpec) -> bool {
    let Some(priv_cfg) = spec.transform.as_ref().and_then(|t| t.privacy.as_ref()) else {
        return false;
    };
    priv_cfg.rules.keys().any(|k| k != "*")
        || !priv_cfg.declared_columns.is_empty()
        || priv_cfg.new_column_policy != NewColumnPolicy::Allow
}

fn push_config_key_candidates(
    key: &str,
    spec: &JobSpec,
    parsed_tid: &TableId,
    out: &mut BTreeSet<TableId>,
) {
    if key == "*" || key.trim().is_empty() {
        return;
    }
    if let Some(tid) = parse_canonical_table_key(key) {
        out.insert(tid);
        return;
    }
    if key.contains('.') {
        out.insert(parse_table_ref(key));
        return;
    }
    if let Some(ref nss) = spec.tables.namespaces {
        for ns in nss {
            out.insert(TableId::new(ns, key));
        }
    }
    out.insert(TableId::new(&parsed_tid.namespace, key));
    out.insert(TableId::new("default", key));
}

pub(crate) fn collect_offline_source_candidates(
    spec: &JobSpec,
    ckpt: &PersistedSyncCheckpoint,
    parsed_tid: &TableId,
) -> Vec<TableId> {
    let mut set = BTreeSet::new();
    for k in ckpt.baseline_declared_columns.keys() {
        push_config_key_candidates(k, spec, parsed_tid, &mut set);
    }
    if let Some(priv_cfg) = spec.transform.as_ref().and_then(|t| t.privacy.as_ref()) {
        for k in priv_cfg.rules.keys() {
            push_config_key_candidates(k, spec, parsed_tid, &mut set);
        }
        for k in priv_cfg.declared_columns.keys() {
            push_config_key_candidates(k, spec, parsed_tid, &mut set);
        }
    }
    set.into_iter().collect()
}

fn has_qualified_table_config<T>(map: &BTreeMap<String, T>, tid: &TableId) -> bool {
    let canon = tid.canonical_key();
    let qn = tid.qualified_name();
    let ns_name = format!("{}.{}", tid.namespace, tid.name);
    map.contains_key(&canon) || map.contains_key(&qn) || map.contains_key(&ns_name)
}

fn has_explicit_privacy_entry(
    spec: &JobSpec,
    ckpt: &PersistedSyncCheckpoint,
    tid: &TableId,
) -> bool {
    if ckpt.baseline_declared_columns.contains_key(&tid.canonical_key()) {
        return true;
    }
    let Some(priv_cfg) = spec.transform.as_ref().and_then(|t| t.privacy.as_ref()) else {
        return false;
    };
    has_qualified_table_config(&priv_cfg.rules, tid)
        || has_qualified_table_config(&priv_cfg.declared_columns, tid)
}

enum ResolveMatch {
    Unique(TableId),
    None,
    Ambiguous(Vec<TableId>),
}

fn ambiguous_source_err(tbl_name: &str, cands: &[TableId]) -> ConnectorError {
    let names: Vec<String> = cands.iter().map(TableId::qualified_name).collect();
    ConnectorError::PreflightRejected(format!(
        "DLQ replay refused: sink table '{tbl_name}' ambiguously maps to multiple source tables [{}]; narrow tables.include/namespaces or configure explicit per-table privacy/baseline metadata",
        names.join(", ")
    ))
}

fn select_unique(
    spec: &JobSpec,
    ckpt: &PersistedSyncCheckpoint,
    mut matches: Vec<TableId>,
) -> ResolveMatch {
    matches.sort();
    matches.dedup();
    match matches.len() {
        0 => ResolveMatch::None,
        1 => ResolveMatch::Unique(matches.pop().expect("len 1")),
        _ => {
            let mut narrowed: Vec<TableId> = matches
                .iter()
                .filter(|id| has_explicit_privacy_entry(spec, ckpt, id))
                .cloned()
                .collect();
            if narrowed.len() == 1 {
                ResolveMatch::Unique(narrowed.pop().expect("len 1"))
            } else {
                ResolveMatch::Ambiguous(matches)
            }
        }
    }
}

fn resolve_with_identity_policy(
    spec: &JobSpec,
    ckpt: &PersistedSyncCheckpoint,
    tbl_name: &str,
    candidates: &[TableId],
    require_proven_sink_identity: bool,
) -> ResolveMatch {
    let parsed = parse_table_ref(tbl_name);
    let renames = sink_renames_targets(spec) || spec.sink.target_table_for(&parsed) != parsed;
    let is_same_as_parsed = |id: &TableId| -> bool {
        *id == parsed
            || (parsed.catalog.is_none()
                && id.namespace == parsed.namespace
                && id.name == parsed.name)
    };
    let parsed_tgt = spec.sink.target_table_for(&parsed);
    let parsed_is_sink_target = sink_renames_targets(spec) && is_same_as_parsed(&parsed_tgt);
    let target_matches = |id: &TableId| -> bool {
        let tgt = spec.sink.target_table_for(id);
        tgt == parsed
            || tgt.qualified_name() == tbl_name
            || format!("{}.{}", tgt.namespace, tgt.name) == tbl_name
    };
    let pick = |ids: &[&TableId], allow_identity_for: &dyn Fn(&TableId) -> bool| -> ResolveMatch {
        if renames {
            let by_tgt: Vec<TableId> = ids
                .iter()
                .filter(|id| {
                    target_matches(id) && (allow_identity_for(id) || !is_same_as_parsed(id))
                })
                .map(|id| (*id).clone())
                .collect();
            if !by_tgt.is_empty() {
                return select_unique(spec, ckpt, by_tgt);
            }
            if !ids.iter().any(|id| allow_identity_for(id)) {
                return ResolveMatch::None;
            }
        }
        let exact: Vec<TableId> = ids
            .iter()
            .filter(|id| {
                (is_same_as_parsed(id) || id.qualified_name() == tbl_name)
                    && (!renames || allow_identity_for(id))
            })
            .map(|id| (*id).clone())
            .collect();
        if !exact.is_empty() {
            return select_unique(spec, ckpt, exact);
        }
        let by_tgt: Vec<TableId> = ids
            .iter()
            .filter(|id| {
                target_matches(id)
                    && (!renames || allow_identity_for(id) || !is_same_as_parsed(id))
            })
            .map(|id| (*id).clone())
            .collect();
        if !by_tgt.is_empty() {
            return select_unique(spec, ckpt, by_tgt);
        }
        if !renames {
            let by_name: Vec<TableId> = ids
                .iter()
                .filter(|id| id.name == parsed.name)
                .map(|id| (*id).clone())
                .collect();
            if !by_name.is_empty() {
                return select_unique(spec, ckpt, by_name);
            }
        }
        ResolveMatch::None
    };

    let matched: Vec<&TableId> = candidates.iter().filter(|id| spec.tables.matches(id)).collect();
    let allow_matched_id = |id: &TableId| -> bool {
        !(require_proven_sink_identity
            && parsed_is_sink_target
            && !has_explicit_privacy_entry(spec, ckpt, id))
    };
    match pick(&matched, &allow_matched_id) {
        ResolveMatch::Unique(id) => return ResolveMatch::Unique(id),
        ResolveMatch::Ambiguous(cands) => return ResolveMatch::Ambiguous(cands),
        ResolveMatch::None => {}
    }
    let all: Vec<&TableId> = candidates
        .iter()
        .filter(|id| !(renames && is_same_as_parsed(id) && !spec.tables.matches(id)))
        .collect();
    let allow_all_id = |_: &TableId| !renames;
    pick(&all, &allow_all_id)
}

/// Resolves the authoritative source [`TableId`] (and optional [`TableSpec`]) for DLQ table
/// `tbl_name`, refusing to short-circuit on same-DB sink tables or fail open under privacy guards.
pub(crate) fn resolve_replay_source(
    spec: &JobSpec,
    ckpt: &PersistedSyncCheckpoint,
    tbl_name: &str,
    mut src_opt: Option<&mut Box<dyn ManagedBatchSource>>,
) -> Result<(TableId, Option<TableSpec>), ConnectorError> {
    let parsed_tid = parse_table_ref(tbl_name);
    let renames = sink_renames_targets(spec) || spec.sink.target_table_for(&parsed_tid) != parsed_tid;
    let unmatched = !spec.tables.matches(&parsed_tid);

    if !renames && !unmatched {
        if let Some(spec_hit) = src_opt.as_deref_mut().and_then(|s| s.table_spec(&parsed_tid).ok()) {
            return Ok((spec_hit.id.clone(), Some(spec_hit)));
        }
    }

    let require_proven_sink_id = privacy_requires_source_mapping(spec);

    if let Some(s) = src_opt.as_deref_mut() {
        let ns = NamespaceFilter { catalog: None, namespaces: spec.tables.namespaces.clone() };
        if let Ok(all_ids) = s.list_tables(&ns) {
            match resolve_with_identity_policy(spec, ckpt, tbl_name, &all_ids, require_proven_sink_id) {
                ResolveMatch::Unique(src_id) => {
                    let tspec = s.table_spec(&src_id).ok();
                    return Ok((src_id, tspec));
                }
                ResolveMatch::Ambiguous(cands) => {
                    return Err(ambiguous_source_err(tbl_name, &cands));
                }
                ResolveMatch::None => {}
            }
        }
    }

    let offline = collect_offline_source_candidates(spec, ckpt, &parsed_tid);
    match resolve_with_identity_policy(spec, ckpt, tbl_name, &offline, require_proven_sink_id) {
        ResolveMatch::Unique(src_id) => {
            let tspec = src_opt.and_then(|s| s.table_spec(&src_id).ok());
            return Ok((src_id, tspec));
        }
        ResolveMatch::Ambiguous(cands) => {
            return Err(ambiguous_source_err(tbl_name, &cands));
        }
        ResolveMatch::None => {}
    }

    if privacy_requires_source_mapping(spec) && (renames || unmatched) {
        return Err(ConnectorError::PreflightRejected(format!(
            "DLQ replay refused: cannot map renamed/unmatched sink table '{tbl_name}' back to a source table while transform.privacy rules/guard are active"
        )));
    }
    Ok((parsed_tid, None))
}

struct ProbeTempDir(PathBuf);
impl ProbeTempDir {
    fn new() -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "dr_dlq_probe_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::create_dir_all(&p);
        Self(p)
    }
}
impl Drop for ProbeTempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub(crate) fn reject_in_transform_dlq_replay_err(tbl_name: &str) -> ConnectorError {
    ConnectorError::PreflightRejected(format!(
        "DLQ replay refused for '{tbl_name}': rows tagged dlq_stage='in_transform' were captured \
         mid-pipeline (filtered/synthesized/stateful/in-place-mutated) and cannot be safely replayed \
         without double-transformation or data corruption; repair the raw source payload and replay \
         via --input with explicit dlq_stage='pre_transform' or 'post_transform'"
    ))
}

pub(crate) fn validate_dlq_replay_job(spec: &JobSpec) -> Result<(), ConnectorError> {
    if spec.transform.as_ref().is_some_and(|t| t.join_route.is_some()) {
        return Err(ConnectorError::PreflightRejected(
            "dlq replay is not supported for transform.join_route streaming join jobs".into(),
        ));
    }
    Ok(())
}

/// Builds the stateless transform [`JobSpec`] for `PreTransform` DLQ replay of `src_tid`:
/// keeps full `callout -> sql/wasm/topology_pb -> privacy` on the owning table, and keeps
/// global `privacy` only (clearing owning-table SQL/Wasm/callout) on sibling tables.
pub(crate) fn full_stateless_replay_spec(spec: &JobSpec, src_tid: &TableId) -> Option<JobSpec> {
    let tr = spec.transform.as_ref()?;
    let target_match = tr.table.as_deref().is_none_or(|name| {
        src_tid.qualified_name() == name || format!("{}.{}", src_tid.namespace, src_tid.name) == name || src_tid.name == name
    });
    if !table_needs_transform(spec, target_match.then_some(src_tid), src_tid) { return None; }
    if target_match { return Some(spec.clone()); }
    let mut sibling_spec = spec.clone();
    if let Some(ref mut s_tr) = sibling_spec.transform {
        (s_tr.table, s_tr.sql, s_tr.topology_pb, s_tr.wasm, s_tr.callout, s_tr.watermark, s_tr.join_route) =
            (None, None, None, None, None, None, None);
    }
    Some(sibling_spec)
}

pub(crate) fn ensure_dlq_replay_table_not_stateful(
    spec: &JobSpec, host: &mut dyn JobConnectorHost, src_tid: &TableId, probe_tbl: &TableSpec, table_ord: u32,
) -> Result<(), ConnectorError> {
    let ring_manifest = spec.state.checkpoint_dir.join("ring").join(format!("t{table_ord}")).join("manifest.json");
    if ring_manifest.exists() {
        return Err(ConnectorError::PreflightRejected(format!(
            "DLQ replay on '{}' rejected: persistent ring checkpoint '{}' exists; advancing table_epochs would brick startup reconciliation",
            src_tid.qualified_name(), ring_manifest.display()
        )));
    }
    let tmp = ProbeTempDir::new();
    let mut probe_spec = spec.clone();
    (probe_spec.state.checkpoint_dir, probe_spec.state.checkpoint_mirror) = (tmp.0.clone(), None);
    let stage_opt = host.build_table_transform(&probe_spec, probe_tbl, table_ord).map_err(|e| {
        ConnectorError::PreflightRejected(format!(
            "DLQ replay on '{}' rejected: could not verify transform statelessness ({e})", src_tid.qualified_name()
        ))
    })?;
    if stage_opt.as_deref().is_some_and(|t| t.is_stateful() || t.has_persistent_checkpoint()) {
        return Err(ConnectorError::PreflightRejected(format!(
            "DLQ replay on '{}' is rejected for stateful/checkpoint-backed transforms to prevent ring epoch mismatch",
            src_tid.qualified_name()
        )));
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn resolve_replay_source_table_id(
    spec: &JobSpec,
    tbl_name: &str,
    candidates: &[TableId],
) -> Option<TableId> {
    match resolve_with_identity_policy(
        spec,
        &PersistedSyncCheckpoint::default(),
        tbl_name,
        candidates,
        false,
    ) {
        ResolveMatch::Unique(id) => Some(id),
        ResolveMatch::None | ResolveMatch::Ambiguous(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{
        parse_job_yaml_expanded, SourceCapabilities, SourceMetadata, SplitCursor, SplitDesc,
        SplitEnumerator, SplitReader,
    };

    use super::*;

    struct SameDbMockSource {
        tables: Vec<TableId>,
    }

    impl SourceMetadata for SameDbMockSource {
        fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
        fn list_tables(&mut self, f: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
            Ok(self
                .tables
                .iter()
                .filter(|t| f.namespaces.as_ref().is_none_or(|nss| nss.contains(&t.namespace)))
                .cloned()
                .collect())
        }
        fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
            if self.tables.contains(table) {
                let s = Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("email", DataType::Utf8View, true),
                ]));
                Ok(TableSpec::new(table.clone(), s, vec!["id".into()]))
            } else {
                Err(ConnectorError::InvalidInput(format!("not found: {table}")))
            }
        }
    }

    impl SplitEnumerator for SameDbMockSource {
        fn next_split(&mut self, _: &TableSpec, _: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
            Ok(None)
        }
    }

    impl SplitReader for SameDbMockSource {
        fn read_split(&mut self, _: &TableSpec, _: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<deltaring_core::DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
            Ok(Box::new(std::iter::empty()))
        }
    }

    fn ephem_priv_key() -> String {
        ["ephem", "dlq", "r2", "0123456789abcdef"].join("_")
    }

    #[test]
    fn r2_p0_2a_same_db_renamed_sink_never_short_circuits_onto_sink_table() {
        let key = ephem_priv_key();
        let yaml_ns = format!(
            "version: 1\nname: same_db_ns_rename\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             tables:\n  namespaces: [\"public\"]\n  include: [\"*\"]\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n  target_namespace: masked\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    new_column_policy: pause_table\n    declared_columns:\n      public.users: [\"id\", \"email\"]\n    rules:\n      public.users:\n        - column: email\n          strategy: redact\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec_ns = parse_job_yaml_expanded(&yaml_ns).unwrap();
        let ckpt = PersistedSyncCheckpoint::default();
        let mut src: Box<dyn ManagedBatchSource> = Box::new(SameDbMockSource {
            tables: vec![
                TableId::new("masked", "users"),
                TableId::new("public", "users"),
                TableId::new("public", "users_masked"),
            ],
        });
        let (tid, tspec) = resolve_replay_source(&spec_ns, &ckpt, "masked.users", Some(&mut src)).unwrap();
        assert_eq!(tid, TableId::new("public", "users"), "must map masked.users back to public.users even when masked.users exists in same DB");
        assert_eq!(tspec.unwrap().id, TableId::new("public", "users"));

        // Also verify table_name rename in same namespace (public.users -> public.users_masked) with wildcard filter!
        let yaml_tbl = format!(
            "version: 1\nname: same_db_tbl_rename\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n  table_name: users_masked\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    rules:\n      public.users:\n        - column: email\n          strategy: redact\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec_tbl = parse_job_yaml_expanded(&yaml_tbl).unwrap();
        let (tid2, _) = resolve_replay_source(&spec_tbl, &ckpt, "public.users_masked", Some(&mut src)).unwrap();
        assert_eq!(tid2, TableId::new("public", "users"));
    }

    #[test]
    fn r2_p0_2b_offline_source_resolves_from_declared_columns_and_privacy_rules() {
        let key = ephem_priv_key();
        let yaml = format!(
            "version: 1\nname: offline_declared\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n  target_namespace: masked\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    new_column_policy: mask_default\n    declared_columns:\n      public.users: [\"id\", \"email\"]\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let ckpt = PersistedSyncCheckpoint::default(); // baseline_declared_columns is EMPTY!
        let (tid, tspec) = resolve_replay_source(&spec, &ckpt, "masked.users", None).unwrap();
        assert_eq!(tid, TableId::new("public", "users"));
        assert!(tspec.is_none());
    }

    #[test]
    fn r2_p0_2c_unmappable_renamed_sink_under_privacy_fails_closed() {
        let key = ephem_priv_key();
        let yaml = format!(
            "version: 1\nname: offline_unmapped\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n  target_namespace: masked\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    rules:\n      public.users:\n        - column: email\n          strategy: redact\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let ckpt = PersistedSyncCheckpoint::default();
        let err = resolve_replay_source(&spec, &ckpt, "masked.mystery_table", None).unwrap_err();
        assert!(matches!(err, ConnectorError::PreflightRejected(_)), "unmappable renamed sink must fail closed, got {err}");
    }

    #[test]
    fn r3_p0_3a_same_db_table_name_rename_never_picks_unrelated_sibling_or_fails_open() {
        let key = ephem_priv_key();
        let mut src: Box<dyn ManagedBatchSource> = Box::new(SameDbMockSource {
            tables: vec![
                TableId::new("public", "audit_log"),
                TableId::new("public", "users"),
                TableId::new("public", "users_masked"),
            ],
        });
        let ckpt = PersistedSyncCheckpoint::default();

        // Case (i): explicit privacy rule on public.users uniquely narrows [audit_log, users] -> public.users
        // (previously `.find(...)` picked `public.audit_log` alphabetically, bypassing privacy rules!).
        let yaml_narrowed = format!(
            "version: 1\nname: r3_p0_3_narrow\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n  table_name: users_masked\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    rules:\n      public.users:\n        - column: email\n          strategy: redact\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec_narrowed = parse_job_yaml_expanded(&yaml_narrowed).unwrap();
        let (tid, _) = resolve_replay_source(&spec_narrowed, &ckpt, "public.users_masked", Some(&mut src)).unwrap();
        assert_eq!(tid, TableId::new("public", "users"));

        // Case (ii): wildcard-only privacy policy with no per-table metadata MUST fail closed on ambiguity!
        let yaml_ambig = format!(
            "version: 1\nname: r3_p0_3_ambig\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n  table_name: users_masked\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    new_column_policy: pause_table\n    rules:\n      \"*\":\n        - column: email\n          strategy: redact\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec_ambig = parse_job_yaml_expanded(&yaml_ambig).unwrap();
        let err = resolve_replay_source(&spec_ambig, &ckpt, "public.users_masked", Some(&mut src)).unwrap_err();
        assert!(matches!(err, ConnectorError::PreflightRejected(_)), "ambiguous table_name rename must fail closed, got {err}");

        // Case (iii): both audit_log and users have authoritative metadata -> still ambiguous -> fail closed!
        let mut ckpt_both = PersistedSyncCheckpoint::default();
        ckpt_both.baseline_declared_columns.insert(
            TableId::new("public", "audit_log").canonical_key(),
            vec!["id".into(), "email".into()],
        );
        let err_both = resolve_replay_source(&spec_narrowed, &ckpt_both, "public.users_masked", Some(&mut src)).unwrap_err();
        assert!(matches!(err_both, ConnectorError::PreflightRejected(_)), "multiple narrowed candidates must fail closed, got {err_both}");
    }

    #[test]
    fn r3_p0_3b_target_namespace_and_kafka_ambiguous_sources_fail_closed() {
        let key = ephem_priv_key();
        let ckpt = PersistedSyncCheckpoint::default();

        // Ambiguous target_namespace: both app.users and public.users map to masked.users.
        let mut src_ns: Box<dyn ManagedBatchSource> = Box::new(SameDbMockSource {
            tables: vec![
                TableId::new("app", "users"),
                TableId::new("public", "users"),
            ],
        });
        let yaml_ns = format!(
            "version: 1\nname: r3_p0_3_ns\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n  target_namespace: masked\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    new_column_policy: pause_table\n    rules:\n      users:\n        - column: email\n          strategy: redact\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec_ns = parse_job_yaml_expanded(&yaml_ns).unwrap();
        let err_ns = resolve_replay_source(&spec_ns, &ckpt, "masked.users", Some(&mut src_ns)).unwrap_err();
        assert!(matches!(err_ns, ConnectorError::PreflightRejected(_)), "ambiguous target_namespace must fail closed, got {err_ns}");

        // Ambiguous Kafka sink: all source tables map to kafka.events.
        let mut src_k: Box<dyn ManagedBatchSource> = Box::new(SameDbMockSource {
            tables: vec![
                TableId::new("public", "audit_log"),
                TableId::new("public", "users"),
            ],
        });
        let yaml_k = format!(
            "version: 1\nname: r3_p0_3_kafka\nread_mode: full_snapshot\nwrite_mode: append\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: kafka\n  brokers: [\"127.0.0.1:9092\"]\n  topic: events\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    new_column_policy: mask_default\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec_k = parse_job_yaml_expanded(&yaml_k).unwrap();
        let err_k = resolve_replay_source(&spec_k, &ckpt, "kafka.events", Some(&mut src_k)).unwrap_err();
        assert!(matches!(err_k, ConnectorError::PreflightRejected(_)), "ambiguous kafka topic must fail closed, got {err_k}");
    }

    #[test]
    fn r4_p0_1_target_matching_real_source_preserves_explicit_privacy_and_fails_closed_on_conflict() {
        let key = ephem_priv_key();
        let ckpt = PersistedSyncCheckpoint::default();

        // Both app.users and public.users map to sink target_namespace=public -> public.users.
        let mut src_ns: Box<dyn ManagedBatchSource> = Box::new(SameDbMockSource {
            tables: vec![
                TableId::new("app", "users"),
                TableId::new("public", "users"),
            ],
        });

        // (i) Explicit privacy rule ONLY on public.users -> MUST select public.users (NOT app.users!).
        let yaml_pub_only = format!(
            "version: 1\nname: r4_p0_1_pub_only\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n  target_namespace: public\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    new_column_policy: pause_table\n    rules:\n      public.users:\n        - column: email\n          strategy: redact\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec_pub_only = parse_job_yaml_expanded(&yaml_pub_only).unwrap();
        let (tid1, _) = resolve_replay_source(&spec_pub_only, &ckpt, "public.users", Some(&mut src_ns)).unwrap();
        assert_eq!(
            tid1,
            TableId::new("public", "users"),
            "explicit privacy rule on public.users must resolve to public.users, not drop it in favor of app.users"
        );

        // (ii) Explicit privacy rules on BOTH app.users AND public.users -> MUST fail closed (Ambiguous)!
        let yaml_both = format!(
            "version: 1\nname: r4_p0_1_both\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n  target_namespace: public\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    new_column_policy: pause_table\n    rules:\n      app.users:\n        - column: email\n          strategy: mask\n      public.users:\n        - column: email\n          strategy: redact\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec_both = parse_job_yaml_expanded(&yaml_both).unwrap();
        let err_both = resolve_replay_source(&spec_both, &ckpt, "public.users", Some(&mut src_ns)).unwrap_err();
        assert!(
            matches!(err_both, ConnectorError::PreflightRejected(_)),
            "distinct explicit privacy rules on both app.users and public.users must fail closed, got {err_both}"
        );

        // (iii) C2 baseline_declared_columns ONLY on public.users (no per-table rule) -> resolves to public.users.
        let yaml_c2 = format!(
            "version: 1\nname: r4_p0_1_c2_baseline\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n  target_namespace: public\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    new_column_policy: pause_table\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec_c2 = parse_job_yaml_expanded(&yaml_c2).unwrap();
        let mut ckpt_pub = PersistedSyncCheckpoint::default();
        ckpt_pub.baseline_declared_columns.insert(
            TableId::new("public", "users").canonical_key(),
            vec!["id".into(), "email".into()],
        );
        let (tid_c2, _) = resolve_replay_source(&spec_c2, &ckpt_pub, "public.users", Some(&mut src_ns)).unwrap();
        assert_eq!(tid_c2, TableId::new("public", "users"));

        // (iv) Same for sink.table_name: users with public.audit_log + public.users!
        let mut src_tbl: Box<dyn ManagedBatchSource> = Box::new(SameDbMockSource {
            tables: vec![
                TableId::new("public", "audit_log"),
                TableId::new("public", "users"),
            ],
        });
        let yaml_tbl_pub = format!(
            "version: 1\nname: r4_p0_1_tbl_pub\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n  table_name: users\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    rules:\n      public.users:\n        - column: email\n          strategy: redact\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec_tbl_pub = parse_job_yaml_expanded(&yaml_tbl_pub).unwrap();
        let (tid_tbl, _) = resolve_replay_source(&spec_tbl_pub, &ckpt, "public.users", Some(&mut src_tbl)).unwrap();
        assert_eq!(tid_tbl, TableId::new("public", "users"));

        let mut ckpt_audit = PersistedSyncCheckpoint::default();
        ckpt_audit.baseline_declared_columns.insert(
            TableId::new("public", "audit_log").canonical_key(),
            vec!["id".into(), "email".into()],
        );
        let err_tbl_both = resolve_replay_source(&spec_tbl_pub, &ckpt_audit, "public.users", Some(&mut src_tbl)).unwrap_err();
        assert!(matches!(err_tbl_both, ConnectorError::PreflightRejected(_)));
    }

    #[test]
    fn r5_p0_1_catalog_qualified_pg_sink_never_fails_open_and_honors_catalog_baselines() {
        let key = ephem_priv_key();
        let ckpt = PersistedSyncCheckpoint::default();

        // Real PG sources return catalog-qualified TableIds (`mydb.masked.users`), while
        // DLQ Parquet stores catalog-less sink names (`masked.users`). When source `public.users`
        // is retired/absent from list_tables(), replay MUST NOT fail open onto `mydb.masked.users`!
        let mut src_only_sink: Box<dyn ManagedBatchSource> = Box::new(SameDbMockSource {
            tables: vec![
                TableId::with_catalog("mydb", "masked", "users"),
                TableId::with_catalog("mydb", "public", "users_masked"),
            ],
        });

        // (i) Wildcard include + target_namespace=masked + privacy rule on public.users ->
        // must NOT pick mydb.masked.users; resolves via offline rule to public.users.
        let yaml_ns_rule = format!(
            "version: 1\nname: r5_pg_ns_rule\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             tables:\n  include: [\"*\"]\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n  target_namespace: masked\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    new_column_policy: pause_table\n    rules:\n      public.users:\n        - column: email\n          strategy: redact\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec_ns_rule = parse_job_yaml_expanded(&yaml_ns_rule).unwrap();
        let (tid1, _) = resolve_replay_source(&spec_ns_rule, &ckpt, "masked.users", Some(&mut src_only_sink)).unwrap();
        assert_eq!(tid1, TableId::new("public", "users"), "must not fail open onto mydb.masked.users");

        // (ii) Explicit include=["public.users"] + no per-table privacy rule (only pause_table) ->
        // MUST fail closed instead of returning mydb.masked.users!
        let yaml_ns_fail = format!(
            "version: 1\nname: r5_pg_ns_fail\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             tables:\n  include: [\"public.users\"]\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n  target_namespace: masked\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    new_column_policy: pause_table\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec_ns_fail = parse_job_yaml_expanded(&yaml_ns_fail).unwrap();
        let err_ns = resolve_replay_source(&spec_ns_fail, &ckpt, "masked.users", Some(&mut src_only_sink)).unwrap_err();
        assert!(matches!(err_ns, ConnectorError::PreflightRejected(_)), "expected fail-closed, got {err_ns}");

        // (iii) sink.table_name: users_masked + pause_table + no offline mapping -> MUST fail closed!
        let yaml_tbl_fail = format!(
            "version: 1\nname: r5_pg_tbl_fail\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             tables:\n  include: [\"*\"]\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n  table_name: users_masked\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    new_column_policy: pause_table\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec_tbl_fail = parse_job_yaml_expanded(&yaml_tbl_fail).unwrap();
        let err_tbl = resolve_replay_source(&spec_tbl_fail, &ckpt, "public.users_masked", Some(&mut src_only_sink)).unwrap_err();
        assert!(matches!(err_tbl, ConnectorError::PreflightRejected(_)), "expected fail-closed on table_name sink, got {err_tbl}");

        // (iv) Catalog-qualified PG baseline persisted with `catalog: Some("mydb")` under
        // target_namespace=public with both mydb.app.users and mydb.public.users ->
        // per-candidate privacy entry check resolves uniquely to mydb.public.users!
        let mut src_cat_both: Box<dyn ManagedBatchSource> = Box::new(SameDbMockSource {
            tables: vec![
                TableId::with_catalog("mydb", "app", "users"),
                TableId::with_catalog("mydb", "public", "users"),
            ],
        });
        let yaml_cat_c2 = format!(
            "version: 1\nname: r5_pg_cat_c2\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n  target_namespace: public\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    new_column_policy: pause_table\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec_cat_c2 = parse_job_yaml_expanded(&yaml_cat_c2).unwrap();
        let mut ckpt_cat = PersistedSyncCheckpoint::default();
        ckpt_cat.baseline_declared_columns.insert(
            TableId::with_catalog("mydb", "public", "users").canonical_key(),
            vec!["id".into(), "email".into()],
        );
        let (tid_cat, _) = resolve_replay_source(&spec_cat_c2, &ckpt_cat, "public.users", Some(&mut src_cat_both)).unwrap();
        assert_eq!(tid_cat, TableId::with_catalog("mydb", "public", "users"));

        // If mydb.app.users ALSO has a baseline, ambiguity MUST fail closed.
        ckpt_cat.baseline_declared_columns.insert(
            TableId::with_catalog("mydb", "app", "users").canonical_key(),
            vec!["id".into(), "email".into()],
        );
        let err_cat_ambig = resolve_replay_source(&spec_cat_c2, &ckpt_cat, "public.users", Some(&mut src_cat_both)).unwrap_err();
        assert!(matches!(err_cat_ambig, ConnectorError::PreflightRejected(_)));
    }

    #[test]
    fn r6_p0_1_bare_privacy_keys_never_prove_renamed_sink_namespace_identity() {
        let key = ephem_priv_key();

        // Repro (a): target_namespace=masked, tables.include=["*"], bare rules={users: ...},
        // persisted baseline on mydb.public.users, and mydb.public.users retired/absent from live DB
        // while same-DB sink mydb.masked.users exists -> MUST resolve via offline baseline to
        // mydb.public.users instead of failing open onto mydb.masked.users!
        let mut src_only_sink: Box<dyn ManagedBatchSource> = Box::new(SameDbMockSource {
            tables: vec![TableId::with_catalog("mydb", "masked", "users")],
        });
        let yaml_a = format!(
            "version: 1\nname: r6_p0_1a\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             tables:\n  include: [\"*\"]\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n  target_namespace: masked\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    new_column_policy: pause_table\n    rules:\n      users:\n        - column: email\n          strategy: redact\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec_a = parse_job_yaml_expanded(&yaml_a).unwrap();
        let mut ckpt_a = PersistedSyncCheckpoint::default();
        ckpt_a.baseline_declared_columns.insert(
            TableId::with_catalog("mydb", "public", "users").canonical_key(),
            vec!["id".into(), "email".into()],
        );
        let (tid_a, tspec_a) =
            resolve_replay_source(&spec_a, &ckpt_a, "masked.users", Some(&mut src_only_sink)).unwrap();
        assert_eq!(
            tid_a,
            TableId::with_catalog("mydb", "public", "users"),
            "repro (a): bare privacy rule must NOT fail open onto mydb.masked.users"
        );
        assert!(tspec_a.is_none(), "retired mydb.public.users has no live table_spec");

        // Repro (b): bare declared_columns={users: ...} + qualified rules={public.users: ...},
        // source retired while mydb.masked.users exists -> MUST resolve to public.users so
        // qualified rules['public.users'] still redact email!
        let yaml_b = format!(
            "version: 1\nname: r6_p0_1b\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             tables:\n  include: [\"*\"]\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n  target_namespace: masked\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    new_column_policy: pause_table\n    declared_columns:\n      users: [\"id\", \"email\"]\n    rules:\n      public.users:\n        - column: email\n          strategy: redact\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec_b = parse_job_yaml_expanded(&yaml_b).unwrap();
        let (tid_b, _) = resolve_replay_source(
            &spec_b,
            &PersistedSyncCheckpoint::default(),
            "masked.users",
            Some(&mut src_only_sink),
        )
        .unwrap();
        assert_eq!(
            tid_b,
            TableId::new("public", "users"),
            "repro (b): bare declared_columns must NOT fail open onto mydb.masked.users"
        );

        // Repro (c): live DB has BOTH mydb.public.users (with persisted baseline) and mydb.masked.users,
        // plus bare rules={users: ...} -> MUST uniquely resolve to mydb.public.users instead of
        // falsely failing with Ambiguous!
        let mut src_both: Box<dyn ManagedBatchSource> = Box::new(SameDbMockSource {
            tables: vec![
                TableId::with_catalog("mydb", "public", "users"),
                TableId::with_catalog("mydb", "masked", "users"),
            ],
        });
        let (tid_c, tspec_c) =
            resolve_replay_source(&spec_a, &ckpt_a, "masked.users", Some(&mut src_both)).unwrap();
        assert_eq!(
            tid_c,
            TableId::with_catalog("mydb", "public", "users"),
            "repro (c): bare rule must NOT cause false Ambiguous conflict with mydb.masked.users"
        );
        assert_eq!(tspec_c.unwrap().id, TableId::with_catalog("mydb", "public", "users"));
    }
}
