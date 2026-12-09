//! L3 Multi-Tenant Zero-Downtime Microkernel Daemon (`deltaringd`).
//!
//! Default/edge builds stay strictly free of `tokio` and `datafusion-*` (`< 25 MB`).

#![forbid(unsafe_code)]

#[cfg(feature = "control-plane")]
mod control_plane;

#[cfg(all(target_os = "linux", feature = "jemalloc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::sync::Arc;

use arrow_array::{Float64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    DbLogConfig, DbLogCursor, DbLogWatermarkMachine, SidecarFrame, SidecarFrameReader,
    SidecarFrameWriter, WalMutation,
};
use deltaring_core::{CoreError, FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_gateway::{ControlPlaneCatalog, PgFrontendMessage, PgWireSession};
use deltaring_ring::{
    AutoSkewCombiner, CausalVwapCartridge, CheckpointCoordinator, DeterministicRingRuntime,
    FugueMigrationCoordinator, OperatorCartridge, SkewCombinerConfig, VNodePartitionRouter,
};
use deltaring_state::{FjallStateStore, ScopedTempDir, StateStore};

struct SelfCheckReport {
    committed_alp_bytes: usize,
    snapshot_bytes: usize,
    dblog_emitted_frames: usize,
    recovered_epoch: u64,
    wasm_hotswap_gen: u64,
    phase4_checks_ok: bool,
}

fn run_kernel_self_check() -> Result<SelfCheckReport, CoreError> {
    let base_dir = ScopedTempDir::new("deltaringd_self_check");
    let (fjall_dir, ckpt_dir) = (base_dir.join("fjall"), base_dir.join("ckpt"));

    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(StringViewArray::from(vec!["BTC", "ETH"])),
        Arc::new(Float64Array::from(vec![95_000.0, 3_200.0])),
        Arc::new(Float64Array::from(vec![1.5, 10.0])),
    ])?;

    // Phase-2 DBLog watermark state machine verification (Begin/Insert/Commit -> Z-set + LSN):
    let dblog_cfg = DbLogConfig {
        pipeline_id: 1, table_id: 1, vnode_id: 0, schema_ver: 1, epoch_id: 1,
        pk_columns: vec!["symbol".into()], min_chunk_rows: 1, max_chunk_rows: 1024,
        initial_chunk_rows: 64, target_chunk_bytes: 65_536, target_chunk_delta_ts: 1_000,
    };
    let mut cursor = DbLogCursor::initial(1, 64);
    cursor.backfill_complete = true;
    let mut dblog = DbLogWatermarkMachine::from_cursor(dblog_cfg, Arc::clone(&schema), cursor)
        .map_err(|e| CoreError::StateStore(format!("dblog init: {e}")))?;
    dblog.on_wal_mutation(WalMutation::Begin { xid: 1, lsn: 100, ts: 1_000 })
        .map_err(|e| CoreError::StateStore(format!("dblog begin: {e}")))?;
    dblog.on_wal_mutation(WalMutation::Insert { xid: 1, row: rb.slice(0, 1) })
        .map_err(|e| CoreError::StateStore(format!("dblog insert: {e}")))?;
    let dblog_frames = dblog.on_wal_mutation(WalMutation::Commit { xid: 1, lsn: 200, ts: 1_000 })
        .map_err(|e| CoreError::StateStore(format!("dblog commit: {e}")))?;
    if dblog_frames.is_empty() || dblog.cursor().confirmed_lsn != 200 {
        return Err(CoreError::StateStore("dblog self-check LSN/emission mismatch".into()));
    }
    let cursor_bytes = dblog.cursor().confirmed_lsn.to_le_bytes().to_vec();

    let frame = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 2), rb, None, None)?;
    let barrier = DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 1, 2_000, 1),
        Arc::clone(&schema),
    );

    // Inner scope guarantees first FjallStateStore releases exclusive lock before recovery reopen:
    let (committed_alp_bytes, snapshot_bytes) = {
        let store = Arc::new(FjallStateStore::open(&fjall_dir, 4 * 1024 * 1024)?);
        store.write_batch(0, 0, &[(b"self_check", Some(b"ok"))])?;
        let ops: Vec<Box<dyn OperatorCartridge>> = vec![Box::new(CausalVwapCartridge::new())];
        let mut rt = DeterministicRingRuntime::new(None, ops, Some("vwap_factor".into())).with_mode_b(store);
        rt.step_frame(frame.clone())?;
        rt.step_frame(barrier)?;
        let (alp_pq, snap_pq) = (rt.export_committed_alp_parquet()?, rt.snapshots[0].to_parquet_bytes()?);
        let mut coord = CheckpointCoordinator::new(&ckpt_dir, 1);
        coord.commit_epoch(&mut rt, 1, cursor_bytes)?;
        if !rt.snapshots.is_empty() || !rt.committed_batches.is_empty() || !rt.aux_dlq_batches.is_empty() {
            return Err(CoreError::StateStore("post-commit runtime drain failed".into()));
        }
        (alp_pq.len(), snap_pq.len())
    };

    // Reopen fresh FjallStateStore + runtime and verify CheckpointManifest crash-recovery roundtrip:
    let store2 = Arc::new(FjallStateStore::open(&fjall_dir, 4 * 1024 * 1024)?);
    let ops2: Vec<Box<dyn OperatorCartridge>> = vec![Box::new(CausalVwapCartridge::new())];
    let mut rt2 = DeterministicRingRuntime::new(None, ops2, Some("vwap_factor".into()))
        .with_mode_b(Arc::clone(&store2) as Arc<dyn StateStore>);
    let mut coord2 = CheckpointCoordinator::new(&ckpt_dir, 1);
    let manifest = coord2.recover_and_catch_up(&mut rt2, |_from, _to| Ok(vec![frame]))?;
    let recovered_pq = coord2.export_all_committed_parquet(&rt2.committed_batches)?;
    if manifest.committed_epoch != 1 || recovered_pq.is_empty() || !rt2.committed_batches.is_empty()
        || store2.get(0, 0, b"self_check")?.as_deref() != Some(b"ok")
    {
        return Err(CoreError::StateStore("checkpoint recovery self-check mismatch".into()));
    }

    Ok(SelfCheckReport {
        committed_alp_bytes,
        snapshot_bytes,
        dblog_emitted_frames: dblog_frames.len(),
        recovered_epoch: manifest.committed_epoch,
        wasm_hotswap_gen: run_wasm_hotswap_self_check()?,
        phase4_checks_ok: run_phase4_self_check()?,
    })
}

fn run_phase4_self_check() -> Result<bool, CoreError> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    // 1. AutoSkewCombiner heavy-hitter activation & consolidation check:
    let mut skew_cfg = SkewCombinerConfig::for_key_column("symbol");
    skew_cfg.window_rows = 4;
    let mut combiner = AutoSkewCombiner::try_new(skew_cfg)?;
    let skew_rb = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(StringViewArray::from(vec!["BTC", "BTC", "BTC", "BTC"])),
        Arc::new(Float64Array::from(vec![100.0, 100.0, 100.0, 100.0])),
        Arc::new(Float64Array::from(vec![1.0, 1.0, 1.0, 1.0])),
    ])?;
    let weights = arrow_array::Int32Array::from(vec![1i32, -1, 1, 1]).values().clone();
    let skew_frame = DeltaBatch::try_new(
        FrameEnvelope::new_data(10, 1, 0, 1, 1_000, 1, 4), skew_rb.clone(), None, Some(weights),
    )?;
    let (combined, eliminated, did_combine) = combiner.maybe_combine(skew_frame, true)?;
    if !did_combine || eliminated == 0 || combined.num_rows() >= 4 {
        return Err(CoreError::StateStore("AutoSkewCombiner self-check failed".into()));
    }

    // 2. FugueMigrationCoordinator 3-phase cutover check:
    let mut router = VNodePartitionRouter::uniform(2)?;
    let mut src_rt = DeterministicRingRuntime::new(None, vec![Box::new(CausalVwapCartridge::new())], None);
    let mut dst_rt = DeterministicRingRuntime::new(None, vec![Box::new(CausalVwapCartridge::new())], None);
    let f0 = DeltaBatch::try_new(FrameEnvelope::new_data(10, 1, 0, 1, 1_000, 1, 4), skew_rb.clone(), None, None)?;
    src_rt.step_frame(f0.clone())?;
    let pkg = FugueMigrationCoordinator::begin_precopy(&mut src_rt, 0, 1, 1)?;
    src_rt.step_frame(DeltaBatch::try_new(FrameEnvelope::new_data(10, 1, 0, 1, 2_000, 1, 4), skew_rb, None, None)?)?;
    let mig_bar = DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::VNodeMigration, 10, 1, 0, 1, 3_000, 1),
        Arc::clone(&schema),
    );
    let delta = FugueMigrationCoordinator::cutover_on_barrier(&mut src_rt, &mut router, 0, 1, mig_bar)?;
    FugueMigrationCoordinator::install_and_catchup(&mut dst_rt, &pkg, &delta)?;
    if router.node_of(0) != 1 || dst_rt.state_shards.shard(0).is_none() {
        return Err(CoreError::StateStore("FugueMigrationCoordinator self-check failed".into()));
    }

    // 3. ipc_sidecar roundtrip check:
    let mut wire = Vec::new();
    SidecarFrameWriter::new(&mut wire).write_batch(&f0)
        .map_err(|e| CoreError::StateStore(format!("sidecar write: {e}")))?;
    let Some(SidecarFrame::Batch(decoded)) = SidecarFrameReader::new(wire.as_slice()).read_frame()
        .map_err(|e| CoreError::StateStore(format!("sidecar read: {e}")))? else {
        return Err(CoreError::StateStore("ipc_sidecar self-check decode failed".into()));
    };
    if decoded.envelope != f0.envelope || decoded.num_rows() != f0.num_rows() {
        return Err(CoreError::StateStore("ipc_sidecar self-check mismatch".into()));
    }

    // 4. ControlPlaneCatalog + PgWireSession roundtrip check:
    let catalog = ControlPlaneCatalog::new();
    let (mut pg_sess, mut pg_out) = (PgWireSession::new(), Vec::new());
    pg_sess.handle_message(
        PgFrontendMessage::Query("CREATE PIPELINE self_check_pipe AS SELECT 1".into()), &catalog, &mut pg_out,
    );
    pg_out.clear();
    pg_sess.handle_message(PgFrontendMessage::Query("SHOW PIPELINES".into()), &catalog, &mut pg_out);
    if !pg_out.starts_with(b"T") || catalog.list_pipelines().len() != 1 {
        return Err(CoreError::StateStore("ControlPlaneCatalog PG Wire self-check failed".into()));
    }
    Ok(true)
}

#[cfg(feature = "wasm-jit")]
fn run_wasm_hotswap_self_check() -> Result<u64, CoreError> {
    use deltaring_wasm::{HotSwappableWasmCartridge, WasmRuntimeEngine, WasmSandboxConfig};

    let wat_for_mult = |mult: &str| {
        format!(
            r#"(module (memory (export "memory") 2) (global $bump (mut i32) (i32.const 1024))
              (func (export "deltaring_abi_version") (result i32) (i32.const 1))
              (func (export "deltaring_alloc") (param $len i32) (result i32) (local $ptr i32)
                (local.set $ptr (global.get $bump))
                (global.set $bump (i32.and (i32.add (i32.add (local.get $ptr) (local.get $len)) (i32.const 7)) (i32.const -8)))
                (local.get $ptr))
              (func (export "deltaring_process_f64") (param $in i32) (param $z i32) (param $valid i32)
                (param $out i32) (param $dlq i32) (param $len i32) (result i32) (local $i i32)
                (block $done (loop $lp (br_if $done (i32.ge_u (local.get $i) (local.get $len)))
                  (f64.store (i32.add (local.get $out) (i32.shl (local.get $i) (i32.const 3)))
                    (f64.mul (f64.load (i32.add (local.get $in) (i32.shl (local.get $i) (i32.const 3)))) (f64.const {mult})))
                  (local.set $i (i32.add (local.get $i) (i32.const 1))) (br $lp))) (i32.const 0)))"#
        )
    };

    let engine = WasmRuntimeEngine::new().map_err(|e| CoreError::StateStore(format!("wasm engine init: {e}")))?;
    let v1 = engine.prepare_module(wat_for_mult("2.0").as_bytes()).map_err(|e| CoreError::StateStore(format!("wasm v1 prepare: {e}")))?;
    let v2 = engine.prepare_module(wat_for_mult("10.0").as_bytes()).map_err(|e| CoreError::StateStore(format!("wasm v2 prepare: {e}")))?;
    let cartridge = HotSwappableWasmCartridge::new(WasmSandboxConfig::default(), v1)
        .map_err(|e| CoreError::StateStore(format!("wasm cartridge init: {e}")))?;
    let swap_handle = cartridge.hot_swap_handle();

    let schema = Arc::new(Schema::new(vec![Field::new("price", DataType::Float64, false)]));
    let rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Float64Array::from(vec![100.0, 250.0]))])?;
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(cartridge)], Some("wasm_out".into()));
    rt.step_frame(DeltaBatch::try_new(FrameEnvelope::new_data(9, 1, 0, 1, 1_000, 1, 2), rb.clone(), None, None)?)?;
    let new_gen = swap_handle.hot_swap(v2);
    rt.step_frame(DeltaBatch::try_new(FrameEnvelope::new_data(9, 1, 0, 2, 2_000, 1, 2), rb, None, None)?)?;
    rt.step_frame(DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 9, 1, 0, 3, 3_000, 1),
        Arc::clone(&schema),
    ))?;

    let b0 = rt.committed_batches[0].column_by_name("wasm_out")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
        .ok_or_else(|| CoreError::StateStore("missing wasm_out v1".into()))?;
    let b1 = rt.committed_batches[1].column_by_name("wasm_out")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
        .ok_or_else(|| CoreError::StateStore("missing wasm_out v2".into()))?;
    rt.sealed_ledgers.first()
        .ok_or_else(|| CoreError::StateStore("missing wasm self-check EpochIronLedger".into()))?
        .verify()?;
    if new_gen != 2 || b0.value(0) != 200.0 || b1.value(0) != 1_000.0 {
        return Err(CoreError::StateStore("wasm hot-swap self-check value mismatch".into()));
    }
    Ok(new_gen)
}

#[cfg(not(feature = "wasm-jit"))]
fn run_wasm_hotswap_self_check() -> Result<u64, CoreError> {
    Ok(0)
}

#[derive(Debug, PartialEq, Eq)]
enum CliAction {
    DefaultBanner,
    Help,
    Version,
    SelfCheck,
    ServeControlPlane {
        pg_addr: Option<String>,
        flight_addr: Option<String>,
    },
}

fn parse_flag_addr(flag: &str, inline: Option<&str>, iter: &mut std::slice::Iter<'_, String>) -> Result<String, String> {
    let val = match inline {
        Some(v) => v,
        None => iter.next().map(String::as_str).ok_or_else(|| format!("missing value for {flag}"))?,
    };
    if val.is_empty() || val.starts_with('-') {
        return Err(format!("missing or invalid value for {flag}"));
    }
    Ok(val.to_owned())
}

fn parse_cli_args(args: &[String]) -> Result<CliAction, String> {
    let (mut help, mut version, mut self_check) = (false, false, false);
    let (mut pg_addr, mut flight_addr) = (None, None);
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "-h" | "--help" => help = true,
            "-V" | "--version" => version = true,
            "--self-check" => self_check = true,
            "--serve-pg" => pg_addr = Some(parse_flag_addr("--serve-pg", None, &mut iter)?),
            "--serve-flight" => flight_addr = Some(parse_flag_addr("--serve-flight", None, &mut iter)?),
            _ if arg.starts_with("--serve-pg=") => {
                pg_addr = Some(parse_flag_addr("--serve-pg", arg.strip_prefix("--serve-pg="), &mut iter)?);
            }
            _ if arg.starts_with("--serve-flight=") => {
                flight_addr = Some(parse_flag_addr("--serve-flight", arg.strip_prefix("--serve-flight="), &mut iter)?);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    if help { return Ok(CliAction::Help); }
    if version { return Ok(CliAction::Version); }
    if self_check && (pg_addr.is_some() || flight_addr.is_some()) {
        return Err("--self-check cannot be combined with --serve-pg or --serve-flight".into());
    }
    if self_check { return Ok(CliAction::SelfCheck); }
    if pg_addr.is_some() || flight_addr.is_some() {
        return Ok(CliAction::ServeControlPlane { pg_addr, flight_addr });
    }
    Ok(CliAction::DefaultBanner)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let action = match parse_cli_args(&args) {
        Ok(action) => action,
        Err(err) => { eprintln!("deltaringd CLI error: {err} (pass --help for usage)"); std::process::exit(1); }
    };
    match action {
        CliAction::Help => println!(
            "Usage: deltaringd [--help|-h] [--version|-V] [--self-check] [--serve-pg <addr>] [--serve-flight <addr>]"
        ),
        CliAction::Version => println!("deltaringd v{}", env!("CARGO_PKG_VERSION")),
        CliAction::SelfCheck => {
            let rep = run_kernel_self_check().expect("Phase-0/1/2/3/4 microkernel self-check failed");
            println!(
                "deltaringd v{} self-check OK: FrameEnvelope={}B, alp_parquet={}B, snapshot_parquet={}B, dblog_frames={}, recovered_epoch={}, wasm_hotswap_gen={}, phase4_ok={}",
                env!("CARGO_PKG_VERSION"), core::mem::size_of::<FrameEnvelope>(),
                rep.committed_alp_bytes, rep.snapshot_bytes, rep.dblog_emitted_frames,
                rep.recovered_epoch, rep.wasm_hotswap_gen, rep.phase4_checks_ok
            );
        }
        CliAction::ServeControlPlane { pg_addr, flight_addr } => {
            #[cfg(feature = "control-plane")]
            if let Err(err) = control_plane::run_control_plane_cli(pg_addr, flight_addr) {
                eprintln!("deltaringd control-plane error: {err}");
                std::process::exit(1);
            }
            #[cfg(not(feature = "control-plane"))]
            {
                let _ = (pg_addr, flight_addr);
                eprintln!("--serve-pg / --serve-flight requires building deltaringd with `--features control-plane`");
                std::process::exit(1);
            }
        }
        CliAction::DefaultBanner => println!(
            "deltaringd v{} (FrameEnvelope={}B) — deterministic microkernel ready (pass --self-check to verify)",
            env!("CARGO_PKG_VERSION"), core::mem::size_of::<FrameEnvelope>()
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(items: &[&str]) -> Vec<String> {
        items.iter().map(|v| (*v).to_owned()).collect()
    }

    #[test]
    fn cli_parses_standard_actions() {
        assert_eq!(parse_cli_args(&s(&[])), Ok(CliAction::DefaultBanner));
        assert_eq!(parse_cli_args(&s(&["--help"])), Ok(CliAction::Help));
        assert_eq!(parse_cli_args(&s(&["-h"])), Ok(CliAction::Help));
        assert_eq!(parse_cli_args(&s(&["--version"])), Ok(CliAction::Version));
        assert_eq!(parse_cli_args(&s(&["-V"])), Ok(CliAction::Version));
        assert_eq!(parse_cli_args(&s(&["--self-check"])), Ok(CliAction::SelfCheck));
    }

    #[test]
    fn cli_parses_serve_flags_inline_and_spaced() {
        assert_eq!(
            parse_cli_args(&s(&["--serve-pg=127.0.0.1:5432"])),
            Ok(CliAction::ServeControlPlane {
                pg_addr: Some("127.0.0.1:5432".into()),
                flight_addr: None,
            })
        );
        assert_eq!(
            parse_cli_args(&s(&["--serve-pg", "127.0.0.1:5432", "--serve-flight=127.0.0.1:50051"])),
            Ok(CliAction::ServeControlPlane {
                pg_addr: Some("127.0.0.1:5432".into()),
                flight_addr: Some("127.0.0.1:50051".into()),
            })
        );
    }

    #[test]
    fn cli_rejects_missing_values_and_unknown_flags() {
        assert!(parse_cli_args(&s(&["--serve-pg"])).is_err());
        assert!(parse_cli_args(&s(&["--serve-pg="])).is_err());
        assert!(parse_cli_args(&s(&["--serve-pg", "--serve-flight=127.0.0.1:50051"])).is_err());
        assert!(parse_cli_args(&s(&["--serve-flight"])).is_err());
        assert!(parse_cli_args(&s(&["--serve-flight="])).is_err());
        assert!(parse_cli_args(&s(&["--bogus"])).is_err());
        assert!(parse_cli_args(&s(&["unexpected"])).is_err());
    }

    #[test]
    fn cli_rejects_self_check_combined_with_serve() {
        assert!(parse_cli_args(&s(&["--self-check", "--serve-pg", "127.0.0.1:5432"])).is_err());
        assert!(parse_cli_args(&s(&["--self-check", "--serve-flight=127.0.0.1:50051"])).is_err());
    }

    #[test]
    fn kernel_self_check_succeeds() {
        let rep = run_kernel_self_check().expect("run_kernel_self_check must succeed");
        assert!(rep.committed_alp_bytes > 0);
        assert!(rep.snapshot_bytes > 0);
        assert!(rep.dblog_emitted_frames > 0);
        assert_eq!(rep.recovered_epoch, 1);
        assert!(rep.phase4_checks_ok);
        #[cfg(feature = "wasm-jit")]
        assert_eq!(rep.wasm_hotswap_gen, 2);
    }
}
