//! Deterministic Crash-Restart Simulation Harness & Golden Reference Oracle (`T5.10`).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow_array::{Float64Array, Int64Array, StringViewArray};
use deltaring_connector::{
    FsSyncCheckpointStore, ManagedTableSink, MultiTableVoqDriver, SeededOrderTableExecutor,
    SourceCapabilities, SourceMetadata, SplitEnumerator, SplitReader, TableExecutorKind, TableId,
    TableSpec, VoqConfig, WriteMode,
};
use deltaring_connectors::lakehouse::{
    SyncIcebergTransactionalSink, SyncIcebergV2Committer, SyncIcebergV2Source, SyncObjectBackend,
};
use deltaring_ring::{CausalVwapCartridge, CheckpointCoordinator, DeterministicRingRuntime};
use deltaring_state::{MemStateStore, MirrorErrorPolicy, ScopedTempDir, StateStore};

use crate::dst::sim_fs::{SimMirroredDiskPair, SimObjectBackend};
use crate::dst::sim_rng::SimRng;
use crate::dst::sim_sink::{SimFaultBudget, SimFaultSink, SinkFaultProfile};
use crate::dst::sim_workload::{
    dst_trade_schema, dst_vwap_schema, generate_workload, SimCdcRecord, SimCdcSource,
};

pub type RowBits = (String, u64, u64, Option<u64>);
pub type TableSnapshot = BTreeMap<i64, RowBits>;
pub type ClusterSnapshot = BTreeMap<String, TableSnapshot>;

#[derive(Clone, Debug)]
pub struct DstConfig {
    pub profile_name: &'static str,
    pub n_tables: usize,
    pub rounds: usize,
    pub rows_per_batch: usize,
    pub stateful_vwap: bool,
    pub as_two_phase: bool,
    pub quarantine_table_idx: Option<usize>,
}

#[derive(Clone, Debug, Default)]
pub struct DstRunMetrics {
    pub restarts: usize,
    pub disk_faults_injected: usize,
    pub mirror_outages: usize,
    pub sink_faults_injected: usize,
    pub cdc_disconnects: usize,
    pub checkpoint_repairs: u64,
}

fn read_iceberg_table(
    backend: Arc<dyn SyncObjectBackend>,
    tid: &TableId,
    expect_vwap: bool,
) -> TableSnapshot {
    let mut src = match SyncIcebergV2Source::open(backend, tid.clone()) {
        Ok(s) => s,
        Err(_) => return BTreeMap::new(),
    };
    let spec = match src.table_spec(tid) {
        Ok(s) => s,
        Err(_) => return BTreeMap::new(),
    };
    let mut rows = BTreeMap::new();
    let mut cur = None;
    while let Some((sp, next_c)) = src.next_split(&spec, cur.as_ref(), 4096).unwrap() {
        for b in src.read_split(&spec, &sp).unwrap() {
            let b = b.unwrap();
            let ids = b.payload.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            let syms = b.payload.column_by_name("symbol").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
            let pxs = b.payload.column_by_name("price").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
            let vols = b.payload.column_by_name("volume").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
            let vwaps = expect_vwap.then(|| {
                b.payload.column_by_name("vwap_factor").unwrap().as_any().downcast_ref::<Float64Array>().unwrap()
            });
            for i in 0..b.num_rows() {
                let vwap_bits = vwaps.map(|v| v.value(i).to_bits());
                rows.insert(
                    ids.value(i),
                    (syms.value(i).to_string(), pxs.value(i).to_bits(), vols.value(i).to_bits(), vwap_bits),
                );
            }
        }
        cur = Some(next_c);
    }
    rows
}

#[allow(clippy::too_many_arguments)]
fn build_driver(
    tmp_dir: &std::path::Path,
    table_ids: &[TableId],
    backends: &[Arc<SimObjectBackend>],
    two_phase_servers: Option<&[Arc<Mutex<SyncIcebergTransactionalSink>>]>,
    sync_disks: &SimMirroredDiskPair,
    ring_disks: &[SimMirroredDiskPair],
    cfg: &DstConfig,
    executor: TableExecutorKind,
    sink_faults: Option<(Arc<Mutex<SimRng>>, Arc<SimFaultBudget>)>,
) -> Result<MultiTableVoqDriver<FsSyncCheckpointStore>, String> {
    let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let ckpt_store = FsSyncCheckpointStore::new(tmp_dir)
        .map_err(|e| format!("open ckpt_store: {e}"))?
        .with_checkpoint_fs(sync_disks.as_mirrored_fs(MirrorErrorPolicy::Warn));
    let caps = SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: false,
        emits_full_before_image: true,
        emits_unchanged_large_cols: true,
    };
    let mut driver = MultiTableVoqDriver::new(1, caps, VoqConfig::default(), store, ckpt_store)
        .map_err(|e| format!("open driver: {e}"))?
        .with_table_executor(executor)
        .with_bubble_transient_disconnects(true);

    let in_schema = dst_trade_schema();
    let vwap_schema = dst_vwap_schema();
    for (ti, tid) in table_ids.iter().enumerate() {
        let sink: Box<dyn ManagedTableSink> = match &sink_faults {
            Some((rng, budget)) => {
                let perm = cfg.quarantine_table_idx == Some(ti);
                let prof = SinkFaultProfile {
                    as_two_phase: cfg.as_two_phase,
                    prepare_fail_pct: if perm { 0 } else { 8 },
                    commit_pre_fail_pct: if perm { 0 } else { 8 },
                    commit_post_drop_ack_pct: if perm { 0 } else { 8 },
                    permanent_fail: perm,
                };
                if let Some(servers) = two_phase_servers {
                    Box::new(SimFaultSink::new_shared(
                        tid.clone(),
                        Arc::clone(&servers[ti]),
                        prof,
                        Arc::clone(rng),
                        Arc::clone(budget),
                    ))
                } else {
                    let be: Arc<dyn SyncObjectBackend> = Arc::clone(&backends[ti]) as Arc<dyn SyncObjectBackend>;
                    let com = SyncIcebergV2Committer::open_or_create(be, tid.name.clone(), vec![])
                        .map_err(|e| format!("open iceberg {}: {e}", tid.name))?;
                    let raw_sink = SyncIcebergTransactionalSink::new(tid.clone(), vec!["id".into()], com);
                    Box::new(SimFaultSink::new(raw_sink, prof, Arc::clone(rng), Arc::clone(budget)))
                }
            }
            None => {
                let be: Arc<dyn SyncObjectBackend> = Arc::clone(&backends[ti]) as Arc<dyn SyncObjectBackend>;
                let com = SyncIcebergV2Committer::open_or_create(be, tid.name.clone(), vec![])
                    .map_err(|e| format!("open iceberg {}: {e}", tid.name))?;
                Box::new(SyncIcebergTransactionalSink::new(tid.clone(), vec!["id".into()], com))
            }
        };
        let spec = TableSpec::new(tid.clone(), Arc::clone(&in_schema), vec!["id".into()]);
        if cfg.stateful_vwap {
            let rt = DeterministicRingRuntime::new(
                None,
                vec![Box::new(CausalVwapCartridge::new())],
                Some("vwap_factor".into()),
            );
            let ring_dir = tmp_dir.join("ring").join(format!("t{}", ti + 1));
            let coord = CheckpointCoordinator::new(&ring_dir, 1)
                .with_checkpoint_fs(ring_disks[ti].as_mirrored_fs(MirrorErrorPolicy::Warn));
            let probe = Arc::clone(&vwap_schema);
            let stage = deltaring_connector::RingTransformStage::new(1, (ti + 1) as u32, true, rt, Some(coord))
                .with_schema_probe(Box::new(move |_| Ok(Arc::clone(&probe))));
            driver
                .register_table_sink_with_transform(spec, sink, WriteMode::Upsert, Some(Box::new(stage)))
                .map_err(|e| format!("register stateful {}: {e}", tid.name))?;
        } else {
            driver
                .register_table_sink(spec, sink, WriteMode::Upsert)
                .map_err(|e| format!("register {}: {e}", tid.name))?;
        }
    }
    Ok(driver)
}

fn safe_resume_lsn(driver: &MultiTableVoqDriver<FsSyncCheckpointStore>, table_ids: &[TableId]) -> u64 {
    let ckpt = driver.checkpoint();
    let quarantined = driver.quarantined_table_ids();
    let mut min_lsn: Option<u64> = None;
    for tid in table_ids {
        if quarantined.contains(tid) {
            continue;
        }
        let cur = ckpt
            .state
            .table_progress
            .get(&tid.canonical_key())
            .and_then(|p| p.committed_cursor.as_ref())
            .and_then(|c| c.to_u64())
            .unwrap_or(0);
        min_lsn = Some(min_lsn.map_or(cur, |m| m.min(cur)));
    }
    min_lsn.unwrap_or(0)
}

fn all_tables_caught_up(
    driver: &MultiTableVoqDriver<FsSyncCheckpointStore>,
    table_ids: &[TableId],
    last_table_lsn: &[u64],
) -> bool {
    let ckpt = driver.checkpoint();
    if !ckpt.state.pending_sink_tokens.is_empty() || !ckpt.state.inflight_epoch_fences.is_empty() {
        return false;
    }
    let quarantined = driver.quarantined_table_ids();
    for (ti, tid) in table_ids.iter().enumerate() {
        if quarantined.contains(tid) {
            continue;
        }
        let cur = ckpt
            .state
            .table_progress
            .get(&tid.canonical_key())
            .and_then(|p| p.committed_cursor.as_ref())
            .and_then(|c| c.to_u64())
            .unwrap_or(0);
        if cur < last_table_lsn[ti] {
            return false;
        }
    }
    true
}

/// Runs the fault-free serial (`Inline`) golden reference oracle on `records`.
pub fn run_golden_oracle(
    table_ids: &[TableId],
    records: Arc<Vec<SimCdcRecord>>,
    cfg: &DstConfig,
) -> ClusterSnapshot {
    let tmp = ScopedTempDir::new("dst_oracle");
    let backends: Vec<_> = table_ids.iter().map(|t| Arc::new(SimObjectBackend::new(&t.name))).collect();
    let sync_disks = SimMirroredDiskPair::new();
    let ring_disks: Vec<_> = (0..table_ids.len()).map(|_| SimMirroredDiskPair::new()).collect();
    let mut driver = build_driver(
        tmp.path(), table_ids, &backends, None, &sync_disks, &ring_disks, cfg,
        TableExecutorKind::default(), None,
    )
    .expect("oracle driver");

    let mut cdc = SimCdcSource::new(Arc::clone(&records), 0, 0, 0, 0, SimRng::new(0));
    while !cdc.is_exhausted() {
        let _ = driver.step_cdc_round(&mut cdc, table_ids.len().max(2)).expect("oracle step");
    }
    driver.checkpoint().iron_ledger.verify_conservation().expect("oracle iron ledger");

    let mut snap = BTreeMap::new();
    for (ti, tid) in table_ids.iter().enumerate() {
        if cfg.quarantine_table_idx == Some(ti) {
            continue;
        }
        let be: Arc<dyn SyncObjectBackend> = Arc::clone(&backends[ti]) as Arc<dyn SyncObjectBackend>;
        snap.insert(tid.qualified_name(), read_iceberg_table(be, tid, cfg.stateful_vwap));
    }
    snap
}

/// Runs one full deterministic fault-injection simulation for `seed` and asserts all invariants
/// against `oracle`, printing an exact single-seed reproducer on any mismatch.
pub fn run_dst_seed_and_verify(seed: u64, cfg: &DstConfig) -> DstRunMetrics {
    let mut root_rng = SimRng::new(seed);
    let table_ids: Vec<TableId> = (0..cfg.n_tables)
        .map(|i| TableId::new("public", format!("dst_t{i:02}")))
        .collect();
    let records = Arc::new(generate_workload(
        &mut root_rng.fork(1),
        &table_ids,
        cfg.rounds,
        cfg.rows_per_batch,
        !cfg.stateful_vwap,
    ));

    let mut last_table_lsn = vec![0u64; table_ids.len()];
    for rec in records.iter() {
        if let Some(ti) = table_ids.iter().position(|t| t == &rec.table) {
            last_table_lsn[ti] = last_table_lsn[ti].max(rec.lsn);
        }
    }

    let oracle = run_golden_oracle(&table_ids, Arc::clone(&records), cfg);

    let tmp = ScopedTempDir::new(&format!("dst_run_{seed:016x}"));
    let backends: Vec<_> = table_ids.iter().map(|t| Arc::new(SimObjectBackend::new(&t.name))).collect();
    let two_phase_servers: Option<Vec<Arc<Mutex<SyncIcebergTransactionalSink>>>> =
        cfg.as_two_phase.then(|| {
            table_ids
                .iter()
                .enumerate()
                .map(|(ti, tid)| {
                    let be: Arc<dyn SyncObjectBackend> =
                        Arc::clone(&backends[ti]) as Arc<dyn SyncObjectBackend>;
                    let com = SyncIcebergV2Committer::open_or_create(be, tid.name.clone(), vec![])
                        .expect("open 2pc server iceberg");
                    Arc::new(Mutex::new(SyncIcebergTransactionalSink::new(
                        tid.clone(),
                        vec!["id".into()],
                        com,
                    )))
                })
                .collect()
        });
    let sync_disks = SimMirroredDiskPair::new();
    let ring_disks: Vec<_> = (0..table_ids.len()).map(|_| SimMirroredDiskPair::new()).collect();
    let sink_rng = Arc::new(Mutex::new(root_rng.fork(2)));
    let sink_budget = Arc::new(SimFaultBudget::new(14));
    let mut sim_rng = root_rng.fork(3);
    let mut metrics = DstRunMetrics::default();
    let mut mirror_outage_active = false;
    let max_total_rounds = (cfg.rounds * 12).max(40);

    let mut driver = build_driver(
        tmp.path(), &table_ids, &backends, two_phase_servers.as_deref(), &sync_disks, &ring_disks, cfg,
        TableExecutorKind::SeededOrder(SeededOrderTableExecutor::new(sim_rng.next_u64(), 8)),
        Some((Arc::clone(&sink_rng), Arc::clone(&sink_budget))),
    )
    .unwrap_or_else(|e| panic!("DST_FAILED seed=0x{seed:016x} profile={} init: {e}", cfg.profile_name));

    let mut cdc = SimCdcSource::new(Arc::clone(&records), 0, 0, 12, 6, sim_rng.fork(10));

    for step in 0..max_total_rounds {
        // Toggle mirror outage probabilistically (always recover before finishing).
        if !mirror_outage_active && step + 6 < max_total_rounds && sim_rng.chance_pct(15) {
            sync_disks.mirror.set_fail_writes(true);
            for rd in &ring_disks { rd.mirror.set_fail_writes(true); }
            mirror_outage_active = true;
            metrics.mirror_outages += 1;
        } else if mirror_outage_active && sim_rng.chance_pct(55) {
            sync_disks.mirror.set_fail_writes(false);
            for rd in &ring_disks { rd.mirror.set_fail_writes(false); }
            mirror_outage_active = false;
        }

        let batch_limit = 1 + sim_rng.gen_range(table_ids.len().max(1));
        let step_res = driver.step_cdc_round(&mut cdc, batch_limit);
        let step_ok = step_res.is_ok();
        let need_restart = match step_res {
            Ok(_) => {
                driver.checkpoint().iron_ledger.verify_conservation().unwrap_or_else(|e| {
                    panic!(
                        "DST_FAILED seed=0x{seed:016x} step={step} profile={} ledger: {e} \
                         (reproduce: DELTARING_DST_SEED=0x{seed:016x})",
                        cfg.profile_name
                    )
                });
                !all_tables_caught_up(&driver, &table_ids, &last_table_lsn) && sim_rng.chance_pct(25)
            }
            Err(_) => true,
        };

        let all_drained = step_ok
            && cdc.is_exhausted()
            && all_tables_caught_up(&driver, &table_ids, &last_table_lsn);
        if all_drained {
            break;
        }

        if need_restart {
            metrics.cdc_disconnects += cdc.injected_disconnects;
            let mirror_stats = driver.checkpoint_mirror_stats();
            metrics.checkpoint_repairs += mirror_stats.checkpoint_repairs_total;
            let mirror_lagging = mirror_stats.mirror_lagging;
            // Kill in-memory driver completely!
            drop(driver);

            // Inject single-replica disk corruption ONLY when mirror is healthy & caught up.
            if !mirror_outage_active && !mirror_lagging && sim_rng.chance_pct(40) {
                let kind = sim_rng.gen_range(5);
                match kind {
                    0 => {
                        if sync_disks.primary.corrupt_bitflip("sync_manifest.json") {
                            metrics.disk_faults_injected += 1;
                        }
                    }
                    1 => {
                        if sync_disks.primary.truncate_half("sync_manifest.json") {
                            metrics.disk_faults_injected += 1;
                        }
                    }
                    2 => {
                        sync_disks.primary.wipe_all();
                        for rd in &ring_disks { rd.primary.wipe_all(); }
                        metrics.disk_faults_injected += 1;
                    }
                    3 => {
                        sync_disks.primary.arm_drop_next_rename();
                        metrics.disk_faults_injected += 1;
                    }
                    _ => {
                        if cfg.stateful_vwap {
                            for rd in &ring_disks {
                                let paths = rd.primary.all_paths();
                                if let Some(target) = paths.iter().find(|p| p.ends_with(".parquet") || *p == "manifest.json") {
                                    if rd.primary.corrupt_bitflip(target) {
                                        metrics.disk_faults_injected += 1;
                                    }
                                }
                            }
                        }
                    }
                }
            }

            // Ensure mirror is healthy for final recovery if nearing budget end.
            if mirror_outage_active && step + 8 >= max_total_rounds {
                sync_disks.mirror.set_fail_writes(false);
                for rd in &ring_disks { rd.mirror.set_fail_writes(false); }
                mirror_outage_active = false;
            }

            metrics.restarts += 1;
            let mut restarted = None;
            let mut last_err = String::new();
            for _ in 0..8 {
                match build_driver(
                    tmp.path(), &table_ids, &backends, two_phase_servers.as_deref(), &sync_disks, &ring_disks, cfg,
                    TableExecutorKind::SeededOrder(SeededOrderTableExecutor::new(sim_rng.next_u64(), 8)),
                    Some((Arc::clone(&sink_rng), Arc::clone(&sink_budget))),
                ) {
                    Ok(d) => {
                        restarted = Some(d);
                        break;
                    }
                    Err(e) if e.contains("sim transient") || e.contains("sim commit succeeded") || e.contains("sim injected rename crash") => {
                        last_err = e;
                    }
                    Err(e) => {
                        last_err = e;
                        break;
                    }
                }
            }
            driver = restarted.unwrap_or_else(|| {
                panic!(
                    "DST_FAILED seed=0x{seed:016x} step={step} profile={} restart: {last_err} \
                     (reproduce: DELTARING_DST_SEED=0x{seed:016x})",
                    cfg.profile_name
                )
            });
            let resume_lsn = safe_resume_lsn(&driver, &table_ids);
            let rewind = sim_rng.gen_range(3);
            cdc = SimCdcSource::new(Arc::clone(&records), resume_lsn, rewind, 10, 3, sim_rng.fork(step as u64 + 100));
        }
    }

    // Final convergence drain with mirror restored and faults cleared.
    sync_disks.mirror.set_fail_writes(false);
    for rd in &ring_disks { rd.mirror.set_fail_writes(false); }
    sink_budget.remaining_transient.store(0, std::sync::atomic::Ordering::Release);
    let mut safety_drain = 0;
    while (!cdc.is_exhausted() || !all_tables_caught_up(&driver, &table_ids, &last_table_lsn))
        && safety_drain < 64
    {
        safety_drain += 1;
        if cdc.is_exhausted() && !all_tables_caught_up(&driver, &table_ids, &last_table_lsn) {
            let resume_lsn = safe_resume_lsn(&driver, &table_ids);
            cdc = SimCdcSource::new(Arc::clone(&records), resume_lsn, 0, 0, 0, SimRng::new(0));
        }
        if driver.step_cdc_round(&mut cdc, table_ids.len().max(2)).is_err() {
            drop(driver);
            driver = build_driver(
                tmp.path(), &table_ids, &backends, two_phase_servers.as_deref(), &sync_disks, &ring_disks, cfg,
                TableExecutorKind::default(),
                Some((Arc::clone(&sink_rng), Arc::clone(&sink_budget))),
            )
            .expect("final drain restart");
            let resume_lsn = safe_resume_lsn(&driver, &table_ids);
            cdc = SimCdcSource::new(Arc::clone(&records), resume_lsn, 0, 0, 0, SimRng::new(0));
        }
    }

    metrics.checkpoint_repairs += driver.checkpoint_mirror_stats().checkpoint_repairs_total;
    metrics.sink_faults_injected = sink_budget.prepare_fails.load(std::sync::atomic::Ordering::Relaxed)
        + sink_budget.commit_pre_fails.load(std::sync::atomic::Ordering::Relaxed)
        + sink_budget.commit_post_drops.load(std::sync::atomic::Ordering::Relaxed);

    // Assert all 5 invariants!
    assert!(
        driver.checkpoint().state.pending_sink_tokens.is_empty()
            && driver.checkpoint().state.inflight_epoch_fences.is_empty(),
        "DST_FAILED seed=0x{seed:016x} profile={} leftover pending/fence state (reproduce: DELTARING_DST_SEED=0x{seed:016x})",
        cfg.profile_name
    );
    driver.checkpoint().iron_ledger.verify_conservation().unwrap_or_else(|e| {
        panic!("DST_FAILED seed=0x{seed:016x} profile={} final iron ledger: {e}", cfg.profile_name)
    });
    if let Some(q_idx) = cfg.quarantine_table_idx {
        let q_tid = &table_ids[q_idx];
        assert!(
            driver.quarantined_table_ids().contains(q_tid),
            "DST_FAILED seed=0x{seed:016x} profile={} expected {} quarantined",
            cfg.profile_name, q_tid.qualified_name()
        );
    }
    let mut actual = BTreeMap::new();
    for (ti, tid) in table_ids.iter().enumerate() {
        if cfg.quarantine_table_idx == Some(ti) {
            continue;
        }
        let be: Arc<dyn SyncObjectBackend> = Arc::clone(&backends[ti]) as Arc<dyn SyncObjectBackend>;
        actual.insert(tid.qualified_name(), read_iceberg_table(be, tid, cfg.stateful_vwap));
    }
    if actual != oracle {
        let mut diffs = Vec::new();
        for (tbl, o_rows) in &oracle {
            let a_rows = actual.get(tbl);
            for (k, ov) in o_rows {
                let av = a_rows.and_then(|m| m.get(k));
                if av != Some(ov) {
                    diffs.push(format!("{tbl}[id={k}]: actual={av:?} vs oracle={ov:?}"));
                }
            }
            if let Some(a_map) = a_rows {
                for (k, av) in a_map {
                    if !o_rows.contains_key(k) {
                        diffs.push(format!("{tbl}[id={k}]: EXTRA actual={av:?} (not in oracle)"));
                    }
                }
            }
        }
        panic!(
            "DST_FAILED seed=0x{seed:016x} profile={} diverged ({} row diffs, first 10: {:#?}) \
             (reproduce: DELTARING_DST_SEED=0x{seed:016x})",
            cfg.profile_name,
            diffs.len(),
            &diffs[..diffs.len().min(10)]
        );
    }
    metrics
}
