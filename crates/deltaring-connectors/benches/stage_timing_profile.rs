//! Runtime Performance Profiling Benchmark (`deltaring-connectors --bench stage_timing_profile`).
//!
//! Reports median of 3 runs across both Pure-CPU (`MemObjectBackend` + `MemorySyncCheckpointStore`,
//! zero disk `fsync`/antivirus noise) and Real-Disk (`LocalFsBackend` + `FsSyncCheckpointStore`):
//! - A1: 64-table multiplexed CDC -> Iceberg v2 + C1 fingerprints (1T vs 8T, vs S0 8968ms baseline)
//! - A2: 200-table multiplexed CDC -> Iceberg v2 + C1 fingerprints (1T vs 8T, T5.2 >= 4x target)
//! - B:  Single large table 8x16k Upsert/Delete Z-set -> Iceberg v2 + C1 fingerprints
//! - C:  Single large table + Stateful VWAP Ring + Iceberg v2 + C1 fingerprints
//! - D:  Single wide 8-partition table (4x131k rows, 10 cols) 1-worker vs 8-worker (T5.3 >= 3x target)

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, RwLock};
use std::time::Instant;

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::{
    CdcEvent, ChangelogBatch, ConnectorError, CursorFence, FsSyncCheckpointStore,
    IcebergPartitionFieldSpec, MemorySyncCheckpointStore, MultiTableVoqDriver,
    MultiplexedCdcStream, OpaqueCursor, PipelineStageTimings, RingTransformStage,
    SourceCapabilities, SyncCheckpointStore, TableFingerprintSession, TableId, TableSpec,
    VoqConfig, WriteMode,
};
use deltaring_connectors::lakehouse::{
    LocalFsBackend, ObjectMetaInfo, SyncIcebergTransactionalSink, SyncIcebergV2Committer,
    SyncObjectBackend,
};
use deltaring_connectors::LakehouseError;
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_ring::{CausalVwapCartridge, CheckpointCoordinator, DeterministicRingRuntime};
use deltaring_state::{MemStateStore, ScopedTempDir, StateStore};

/// Minimal lock-free-friendly in-memory object backend to measure pure multi-core CPU scaling
/// without local NTFS `FlushFileBuffers` / OS real-time AV contention.
#[derive(Debug)]
struct MemObjectBackend {
    uri: String,
    objects: RwLock<BTreeMap<String, Vec<u8>>>,
}

impl MemObjectBackend {
    fn new(name: &str) -> Self {
        Self { uri: format!("mem://bench/{name}"), objects: RwLock::new(BTreeMap::new()) }
    }
}

impl SyncObjectBackend for MemObjectBackend {
    fn root_uri(&self) -> &str { &self.uri }
    fn get(&self, rel_path: &str) -> Result<Vec<u8>, LakehouseError> {
        self.objects.read().unwrap().get(rel_path).cloned()
            .ok_or_else(|| LakehouseError::InvalidInput(format!("not found: {rel_path}")))
    }
    fn get_if_exists(&self, rel_path: &str) -> Result<Option<Vec<u8>>, LakehouseError> {
        Ok(self.objects.read().unwrap().get(rel_path).cloned())
    }
    fn head(&self, rel_path: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> {
        Ok(self.objects.read().unwrap().get(rel_path).map(|v| ObjectMetaInfo {
            key: rel_path.to_string(), size: v.len() as u64, last_modified_ms: Some(0),
        }))
    }
    fn put(&self, rel_path: &str, bytes: &[u8]) -> Result<(), LakehouseError> {
        self.objects.write().unwrap().insert(rel_path.to_string(), bytes.to_vec());
        Ok(())
    }
    fn put_if_absent(&self, rel_path: &str, bytes: &[u8], expected_v: u64, next_v: u64) -> Result<(), LakehouseError> {
        let mut g = self.objects.write().unwrap();
        if g.contains_key(rel_path) {
            return Err(LakehouseError::OptimisticLockConflict { expected_version: expected_v, next_version: next_v });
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
        Ok(g.iter().filter(|(k, _)| k.starts_with(prefix)).map(|(k, v)| ObjectMetaInfo {
            key: k.clone(), size: v.len() as u64, last_modified_ms: Some(0),
        }).collect())
    }
}

struct MockCdcStream {
    events: VecDeque<CdcEvent>,
    last_lsn: u64,
}

impl MockCdcStream {
    fn new(events: Vec<CdcEvent>) -> Self { Self { events: events.into(), last_lsn: 1 } }
}

impl MultiplexedCdcStream for MockCdcStream {
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> { Ok(self.events.pop_front()) }
    fn ack_cursor(&mut self, cursor: &OpaqueCursor) -> Result<(), ConnectorError> {
        if let Some(v) = cursor.to_u64() { self.last_lsn = self.last_lsn.max(v); }
        Ok(())
    }
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(self.last_lsn) })
    }
}

fn trade_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]))
}

fn wide_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("part_key", DataType::Int64, false),
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("region", DataType::Utf8View, false),
        Field::new("note", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
        Field::new("bid", DataType::Float64, false),
        Field::new("ask", DataType::Float64, false),
        Field::new("seq_no", DataType::Int64, false),
    ]))
}

fn build_trade_batch(table_ord: u32, epoch: u64, start_id: i64, rows: usize, with_retractions: bool) -> ChangelogBatch {
    let ids: Vec<i64> = (0..rows as i64)
        .map(|i| if with_retractions && i % 4 == 3 { start_id + i - 1 } else { start_id + i })
        .collect();
    let syms: Vec<String> = (0..rows).map(|i| format!("SYM_{:05}", i % 4096)).collect();
    let prices: Vec<f64> = (0..rows).map(|i| 100.0 + (i % 500) as f64 * 0.25).collect();
    let vols: Vec<f64> = (0..rows).map(|i| 1.0 + (i % 100) as f64).collect();
    let rb = RecordBatch::try_new(
        trade_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringViewArray::from_iter_values(syms.iter().map(String::as_str))),
            Arc::new(Float64Array::from(prices)),
            Arc::new(Float64Array::from(vols)),
        ],
    ).expect("batch");
    let z = with_retractions.then(|| ScalarBuffer::from((0..rows).map(|i| if i % 4 == 3 { -1 } else { 1 }).collect::<Vec<i32>>()));
    let env = FrameEnvelope::new_data(1, table_ord, 0, epoch, (epoch * 1_000) as i64, 1, rows as u32);
    ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, rb, None, z).expect("delta"))
}

fn build_wide_batch(epoch: u64, start_id: i64, rows: usize) -> ChangelogBatch {
    let ids: Vec<i64> = (0..rows as i64).map(|i| start_id + i).collect();
    let parts: Vec<i64> = (0..rows as i64).map(|i| i % 8).collect();
    let syms: Vec<String> = (0..rows).map(|i| format!("TICKER_{:05}", i % 8192)).collect();
    let regs: Vec<String> = (0..rows).map(|i| format!("REGION_{:02}", i % 16)).collect();
    let notes: Vec<String> = (0..rows).map(|i| format!("order_payload_ref_{:08}_{:04}", start_id + i as i64, i % 997)).collect();
    let prices: Vec<f64> = (0..rows).map(|i| 100.0 + (i % 1000) as f64 * 0.125).collect();
    let vols: Vec<f64> = (0..rows).map(|i| 1.0 + (i % 250) as f64 * 0.5).collect();
    let bids: Vec<f64> = (0..rows).map(|i| 99.9 + (i % 1000) as f64 * 0.125).collect();
    let asks: Vec<f64> = (0..rows).map(|i| 100.1 + (i % 1000) as f64 * 0.125).collect();
    let seqs: Vec<i64> = (0..rows as i64).map(|i| (epoch as i64) * 1_000_000 + i).collect();
    let rb = RecordBatch::try_new(
        wide_schema(),
        vec![
            Arc::new(Int64Array::from(ids)), Arc::new(Int64Array::from(parts)),
            Arc::new(StringViewArray::from_iter_values(syms.iter().map(String::as_str))),
            Arc::new(StringViewArray::from_iter_values(regs.iter().map(String::as_str))),
            Arc::new(StringViewArray::from_iter_values(notes.iter().map(String::as_str))),
            Arc::new(Float64Array::from(prices)), Arc::new(Float64Array::from(vols)),
            Arc::new(Float64Array::from(bids)), Arc::new(Float64Array::from(asks)),
            Arc::new(Int64Array::from(seqs)),
        ],
    ).expect("wide batch");
    let env = FrameEnvelope::new_data(4, 1, 0, epoch, (epoch * 1_000) as i64, 1, rows as u32);
    ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, rb, None, None).expect("delta"))
}

fn print_report(label: &str, total_rows: u64, wall_ms: f64, timings: &PipelineStageTimings) {
    let t = &timings.total;
    println!("\n=== {label} ===");
    println!(
        "rows={} epochs={} wall_ms={:.2} throughput_krows_s={:.2} timed_total_us={}",
        total_rows, t.epochs_timed, wall_ms, (total_rows as f64) / wall_ms.max(0.001), t.total_us()
    );
    for (name, us, pct) in t.breakdown() {
        println!("  {name:<15} {:>10} us  ({:>5.1}%)", us, pct);
    }
}

fn median_of_3<F: FnMut() -> (f64, PipelineStageTimings)>(mut f: F) -> (f64, PipelineStageTimings) {
    let mut runs: Vec<(f64, PipelineStageTimings)> = (0..3).map(|_| f()).collect();
    runs.sort_by(|a, b| a.0.total_cmp(&b.0));
    runs.remove(1)
}

#[allow(clippy::too_many_arguments)]
fn run_multi_table_once<C: SyncCheckpointStore>(
    ckpt_store: C,
    ckpt_dir: &std::path::Path,
    lake_dir: Option<&std::path::Path>,
    n_tables: usize,
    rounds: usize,
    rows_per_round: usize,
    parallelism: usize,
    with_fp: bool,
) -> (f64, PipelineStageTimings) {
    let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let caps = SourceCapabilities {
        supports_cdc: true, supports_exported_snapshot: false,
        emits_full_before_image: true, emits_unchanged_large_cols: true,
    };
    let mut driver = MultiTableVoqDriver::new(1, caps, VoqConfig::default(), store, ckpt_store)
        .expect("driver")
        .with_table_parallelism(parallelism);

    let mut table_ids = Vec::with_capacity(n_tables);
    for t in 0..n_tables {
        let tid = TableId::new("public", format!("tbl_{t:03}"));
        let spec = TableSpec::new(tid.clone(), trade_schema(), vec!["id".into()]);
        let backend: Arc<dyn SyncObjectBackend> = match lake_dir {
            Some(dir) => Arc::new(LocalFsBackend::open_or_create(dir.join(format!("tbl_{t:03}"))).unwrap()),
            None => Arc::new(MemObjectBackend::new(&format!("tbl_{t:03}"))),
        };
        let committer = SyncIcebergV2Committer::open_or_create(backend, format!("tbl_{t:03}"), vec![]).unwrap();
        driver.register_table_sink(spec.clone(), Box::new(SyncIcebergTransactionalSink::new(tid.clone(), vec!["id".into()], committer)), WriteMode::Upsert).unwrap();
        if with_fp {
            let fp = TableFingerprintSession::open_or_init(ckpt_dir, (t + 1) as u32, 0, &spec, 1024, None, vec!["price".into()]).unwrap();
            driver.register_table_fingerprint(tid.clone(), fp);
        }
        table_ids.push(tid);
    }

    let mut events = Vec::with_capacity(n_tables * rounds);
    let mut lsn = 10u64;
    for r in 0..rounds {
        for (ti, tid) in table_ids.iter().enumerate() {
            events.push(CdcEvent::Data {
                table: tid.clone(),
                cursor: OpaqueCursor::from_u64(lsn),
                xid: None,
                batch: build_trade_batch((ti + 1) as u32, (r + 1) as u64, (r * rows_per_round) as i64, rows_per_round, true),
            });
            lsn += 1;
        }
    }
    let mut cdc = MockCdcStream::new(events);
    let t0 = Instant::now();
    for _ in 0..rounds { assert_eq!(driver.step_cdc_round(&mut cdc, n_tables).unwrap().table_epochs_committed, n_tables); }
    (t0.elapsed().as_secs_f64() * 1_000.0, driver.stage_timings().clone())
}

fn run_wide_8part_once(use_disk: bool, workers: usize) -> (f64, PipelineStageTimings) {
    let tmp = ScopedTempDir::new(&format!("prof_d_{use_disk}_w{workers}"));
    let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let caps = SourceCapabilities {
        supports_cdc: true, supports_exported_snapshot: false,
        emits_full_before_image: true, emits_unchanged_large_cols: true,
    };
    let tid = TableId::new("public", "events_wide_8p");
    let spec = TableSpec::new(tid.clone(), wide_schema(), vec!["id".into()]);
    let part_specs = vec![IcebergPartitionFieldSpec { column: "part_key".into(), transform: "identity".into(), name: Some("part_key".into()) }];
    let (rounds, rows_per_round) = (4usize, 131_072usize);
    let events: Vec<_> = (0..rounds).map(|r| CdcEvent::Data {
        table: tid.clone(), cursor: OpaqueCursor::from_u64((r + 1) as u64 * 100), xid: None,
        batch: build_wide_batch((r + 1) as u64, (r * rows_per_round) as i64, rows_per_round),
    }).collect();
    let mut cdc = MockCdcStream::new(events);

    if use_disk {
        let ckpt_store = FsSyncCheckpointStore::new(tmp.path().join("ckpt")).unwrap();
        let mut driver = MultiTableVoqDriver::new(4, caps, VoqConfig::default(), store, ckpt_store).unwrap();
        let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(tmp.path().join("lake")).unwrap());
        let com = SyncIcebergV2Committer::open_or_create(be, "events_wide_8p", part_specs).unwrap()
            .with_parallel_encode_chunk_rows(0).with_parallel_encode_workers(workers);
        driver.register_table_sink(spec, Box::new(SyncIcebergTransactionalSink::new(tid, vec!["id".into()], com)), WriteMode::Append).unwrap();
        let t0 = Instant::now();
        for _ in 0..rounds { assert_eq!(driver.step_cdc_round(&mut cdc, 1).unwrap().table_epochs_committed, 1); }
        (t0.elapsed().as_secs_f64() * 1_000.0, driver.stage_timings().clone())
    } else {
        let mut driver = MultiTableVoqDriver::new(4, caps, VoqConfig::default(), store, MemorySyncCheckpointStore::default()).unwrap();
        let be: Arc<dyn SyncObjectBackend> = Arc::new(MemObjectBackend::new("events_wide_8p"));
        let com = SyncIcebergV2Committer::open_or_create(be, "events_wide_8p", part_specs).unwrap()
            .with_parallel_encode_chunk_rows(0).with_parallel_encode_workers(workers);
        driver.register_table_sink(spec, Box::new(SyncIcebergTransactionalSink::new(tid, vec!["id".into()], com)), WriteMode::Append).unwrap();
        let t0 = Instant::now();
        for _ in 0..rounds { assert_eq!(driver.step_cdc_round(&mut cdc, 1).unwrap().table_epochs_committed, 1); }
        (t0.elapsed().as_secs_f64() * 1_000.0, driver.stage_timings().clone())
    }
}

fn run_single_table_b_and_c() {
    let (b_ms, b_t) = median_of_3(|| {
        let tmp = ScopedTempDir::new("prof_b");
        let ckpt_dir = tmp.path().join("ckpt");
        let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
        let ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
        let caps = SourceCapabilities { supports_cdc: true, supports_exported_snapshot: false, emits_full_before_image: true, emits_unchanged_large_cols: true };
        let mut driver = MultiTableVoqDriver::new(2, caps, VoqConfig::default(), store, ckpt_store).unwrap();
        let tid = TableId::new("public", "orders_big");
        let spec = TableSpec::new(tid.clone(), trade_schema(), vec!["id".into()]);
        let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(tmp.path().join("lake")).unwrap());
        let com = SyncIcebergV2Committer::open_or_create(be, "orders_big", vec![]).unwrap();
        driver.register_table_sink(spec.clone(), Box::new(SyncIcebergTransactionalSink::new(tid.clone(), vec!["id".into()], com)), WriteMode::Upsert).unwrap();
        let fp = TableFingerprintSession::open_or_init(&ckpt_dir, 1, 0, &spec, 4096, None, vec!["price".into()]).unwrap();
        driver.register_table_fingerprint(tid.clone(), fp);
        let events: Vec<_> = (0..8usize).map(|r| CdcEvent::Data {
            table: tid.clone(), cursor: OpaqueCursor::from_u64((r + 1) as u64 * 100), xid: None,
            batch: build_trade_batch(1, (r + 1) as u64, (r * 16_384) as i64, 16_384, true),
        }).collect();
        let mut cdc = MockCdcStream::new(events);
        let t0 = Instant::now();
        for _ in 0..8 { assert_eq!(driver.step_cdc_round(&mut cdc, 1).unwrap().table_epochs_committed, 1); }
        (t0.elapsed().as_secs_f64() * 1_000.0, driver.stage_timings().clone())
    });
    print_report("Scenario B (Disk median/3): 1 large table 8x16k Upsert/Del -> Iceberg v2 + FP", 131_072, b_ms, &b_t);

    let (c_ms, c_t) = median_of_3(|| {
        let tmp = ScopedTempDir::new("prof_c");
        let ckpt_dir = tmp.path().join("ckpt");
        let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
        let ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
        let caps = SourceCapabilities { supports_cdc: true, supports_exported_snapshot: false, emits_full_before_image: true, emits_unchanged_large_cols: true };
        let mut driver = MultiTableVoqDriver::new(3, caps, VoqConfig::default(), store, ckpt_store).unwrap();
        let tid = TableId::new("public", "trades_vwap");
        let spec = TableSpec::new(tid.clone(), trade_schema(), vec!["id".into()]);
        let out_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false), Field::new("symbol", DataType::Utf8View, false),
            Field::new("price", DataType::Float64, false), Field::new("volume", DataType::Float64, false),
            Field::new("vwap_factor", DataType::Float64, false),
        ]));
        let out_spec = TableSpec::new(tid.clone(), Arc::clone(&out_schema), vec!["id".into()]);
        let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(tmp.path().join("lake")).unwrap());
        let com = SyncIcebergV2Committer::open_or_create(be, "trades_vwap", vec![]).unwrap();
        let rt = DeterministicRingRuntime::new(None, vec![Box::new(CausalVwapCartridge::new())], Some("vwap_factor".into()));
        let coord = CheckpointCoordinator::new(ckpt_dir.join("ring_t1"), 3);
        let probe = Arc::clone(&out_schema);
        let stage = RingTransformStage::new(3, 1, true, rt, Some(coord))
            .with_schema_probe(Box::new(move |_| Ok(Arc::clone(&probe))));
        driver.register_table_sink_with_transform(spec, Box::new(SyncIcebergTransactionalSink::new(tid.clone(), vec!["id".into()], com)), WriteMode::Upsert, Some(Box::new(stage))).unwrap();
        let fp = TableFingerprintSession::open_or_init(&ckpt_dir, 1, 0, &out_spec, 4096, None, vec!["vwap_factor".into()]).unwrap();
        driver.register_table_fingerprint(tid.clone(), fp);
        let events: Vec<_> = (0..8usize).map(|r| CdcEvent::Data {
            table: tid.clone(), cursor: OpaqueCursor::from_u64((r + 1) as u64 * 100), xid: None,
            batch: build_trade_batch(1, (r + 1) as u64, (r * 16_384) as i64, 16_384, false),
        }).collect();
        let mut cdc = MockCdcStream::new(events);
        let t0 = Instant::now();
        for _ in 0..8 { assert_eq!(driver.step_cdc_round(&mut cdc, 1).unwrap().table_epochs_committed, 1); }
        (t0.elapsed().as_secs_f64() * 1_000.0, driver.stage_timings().clone())
    });
    print_report("Scenario C (Disk median/3): 1 table + Stateful VWAP Ring + Iceberg v2 + FP", 131_072, c_ms, &c_t);
}

fn main() {
    // 1. Pure-CPU scaling (MemObjectBackend + MemorySyncCheckpointStore): zero disk fsync/AV noise.
    let (a2c_1_ms, a2c_1_t) = median_of_3(|| {
        let tmp = ScopedTempDir::new("prof_a2cpu_1t");
        run_multi_table_once(MemorySyncCheckpointStore::default(), tmp.path(), None, 200, 2, 1_024, 1, false)
    });
    let (a2c_8_ms, a2c_8_t) = median_of_3(|| {
        let tmp = ScopedTempDir::new("prof_a2cpu_8t");
        run_multi_table_once(MemorySyncCheckpointStore::default(), tmp.path(), None, 200, 2, 1_024, 8, false)
    });
    print_report("Scenario A2-CPU (1T median/3): 200 tables CDC -> Iceberg v2", 409_600, a2c_1_ms, &a2c_1_t);
    print_report("Scenario A2-CPU (8T median/3): 200 tables CDC -> Iceberg v2", 409_600, a2c_8_ms, &a2c_8_t);
    println!("\n>> SUMMARY A2-CPU (200 tables): 1T={a2c_1_ms:.2}ms vs 8T={a2c_8_ms:.2}ms (speedup={:.2}x)", a2c_1_ms / a2c_8_ms);

    let (dc_1_ms, dc_1_t) = median_of_3(|| run_wide_8part_once(false, 1));
    let (dc_8_ms, dc_8_t) = median_of_3(|| run_wide_8part_once(false, 8));
    print_report("Scenario D-CPU (1T median/3): 1 wide 8-partition table 4x131k", 524_288, dc_1_ms, &dc_1_t);
    print_report("Scenario D-CPU (8T median/3): 1 wide 8-partition table 4x131k", 524_288, dc_8_ms, &dc_8_t);
    println!("\n>> SUMMARY D-CPU (8-part wide): wall={:.2}x ({dc_1_ms:.1}->{dc_8_ms:.1}ms) | sink_prepare={:.2}x ({:.1}->{:.1}ms)",
        dc_1_ms / dc_8_ms, dc_1_t.total.sink_prepare_us as f64 / dc_8_t.total.sink_prepare_us.max(1) as f64,
        dc_1_t.total.sink_prepare_us as f64 / 1000.0, dc_8_t.total.sink_prepare_us as f64 / 1000.0);

    // 2. Real-Disk end-to-end (LocalFsBackend + FsSyncCheckpointStore + C1 Fingerprint):
    let (a1d_1_ms, a1d_1_t) = median_of_3(|| {
        let tmp = ScopedTempDir::new("prof_a1d_1t");
        let ck = tmp.path().join("ckpt");
        let lk = tmp.path().join("lake");
        run_multi_table_once(FsSyncCheckpointStore::new(&ck).unwrap(), &ck, Some(&lk), 64, 3, 1_024, 1, true)
    });
    let (a1d_8_ms, a1d_8_t) = median_of_3(|| {
        let tmp = ScopedTempDir::new("prof_a1d_8t");
        let ck = tmp.path().join("ckpt");
        let lk = tmp.path().join("lake");
        run_multi_table_once(FsSyncCheckpointStore::new(&ck).unwrap(), &ck, Some(&lk), 64, 3, 1_024, 8, true)
    });
    print_report("Scenario A1-Disk (1T median/3): 64 tables CDC -> Iceberg v2 + FP", 196_608, a1d_1_ms, &a1d_1_t);
    print_report("Scenario A1-Disk (8T median/3): 64 tables CDC -> Iceberg v2 + FP", 196_608, a1d_8_ms, &a1d_8_t);
    println!("\n>> SUMMARY A1-Disk (64 tables): 1T={a1d_1_ms:.2}ms vs 8T={a1d_8_ms:.2}ms (8T/1T={:.2}x, vs S0 8968ms={:.2}x)",
        a1d_1_ms / a1d_8_ms, 8968.16 / a1d_8_ms);

    let (dd_1_ms, dd_1_t) = median_of_3(|| run_wide_8part_once(true, 1));
    let (dd_8_ms, dd_8_t) = median_of_3(|| run_wide_8part_once(true, 8));
    print_report("Scenario D-Disk (1T median/3): 1 wide 8-partition table 4x131k", 524_288, dd_1_ms, &dd_1_t);
    print_report("Scenario D-Disk (8T median/3): 1 wide 8-partition table 4x131k", 524_288, dd_8_ms, &dd_8_t);
    println!("\n>> SUMMARY D-Disk (8-part wide): wall={:.2}x ({dd_1_ms:.1}->{dd_8_ms:.1}ms) | sink_prepare={:.2}x ({:.1}->{:.1}ms)",
        dd_1_ms / dd_8_ms, dd_1_t.total.sink_prepare_us as f64 / dd_8_t.total.sink_prepare_us.max(1) as f64,
        dd_1_t.total.sink_prepare_us as f64 / 1000.0, dd_8_t.total.sink_prepare_us as f64 / 1000.0);

    run_single_table_b_and_c();
}
