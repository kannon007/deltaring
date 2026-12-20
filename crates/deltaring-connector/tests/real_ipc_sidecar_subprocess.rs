//! Real OS Subprocess `stdin`/`stdout` Pipe E2E Test for Arrow IPC Sidecar (`ipc_sidecar.rs`).
//!
//! Uses `harness = false` so the spawned child worker owns a 100% clean binary `stdin`/`stdout`
//! pipe with zero test-runner banner noise. Exercises:
//! 1. Streaming multiple `DeltaBatch` frames (`Utf8View`, `BinaryView`, 1-bit `dlq_mask`,
//!    `DlqEntry`, DBSP `z_weights`, `BROADCAST_VNODE` `EpochBarrier`) over real OS pipes.
//! 2. Worker transforms valid rows (`px * 2.0`), preserves `dlq_mask` & `z_weights`, and streams
//!    transformed frames + `SidecarAck` back over `stdout`.
//! 3. Abrupt child crash mid-stream (`exit(137)`) triggers clean `UnexpectedEof` (never hangs/panics).

#![forbid(unsafe_code)]

use std::io::{self, BufReader, BufWriter};
use std::process::{Command, Stdio};
use std::sync::Arc;

use std::time::{Duration, Instant};

use arrow_array::{Array, BinaryViewArray, Float64Array, RecordBatch, StringViewArray};
use arrow_buffer::{BooleanBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    ChildProcessSidecarTransport, SidecarAck, SidecarError, SidecarFrame, SidecarFrameReader,
    SidecarFrameWriter, SidecarLimits, SidecarTransport,
};
use deltaring_core::{
    assert_view_invariant, frame_flags, DlqEntry, DlqErrorCode, FrameEnvelope, FrameKind,
    DeltaBatch,
};

fn run_sidecar_worker(crash_after_first: bool) {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = SidecarFrameReader::new(BufReader::new(stdin.lock()));
    let mut writer = SidecarFrameWriter::new(BufWriter::new(stdout.lock()));
    let mut seen_batches = 0u64;

    while let Some(frame) = reader.read_frame().expect("worker read_frame") {
        match frame {
            SidecarFrame::Batch(qb) => {
                assert_view_invariant(&qb.payload).expect("worker view invariant");
                seen_batches += 1;
                if crash_after_first && seen_batches == 1 {
                    // Simulate abrupt partial write + crash (exit 137 without finishing frame)
                    use std::io::Write;
                    let mut out = io::stdout().lock();
                    let _ = out.write_all(b"DIPC\x00\x01\x02");
                    let _ = out.flush();
                    std::process::exit(137);
                }
                if qb.envelope.kind == FrameKind::Data {
                    let px = qb
                        .payload
                        .column_by_name("px")
                        .expect("px")
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .expect("f64");
                    let doubled: Float64Array =
                        (0..qb.num_rows()).map(|i| Some(px.value(i) * 2.0)).collect();
                    let out_qb = qb
                        .with_column("px2", Arc::new(doubled))
                        .expect("add px2");
                    writer.write_batch(&out_qb).expect("worker write batch");
                } else {
                    let ep = qb.envelope.epoch_id;
                    writer.write_batch(&qb).expect("worker echo control");
                    writer
                        .write_ack(&SidecarAck {
                            epoch_id: ep,
                            cursor_bytes: format!("worker_batches={seen_batches}").into_bytes(),
                        })
                        .expect("worker write ack");
                }
                writer.flush().expect("worker flush");
            }
            SidecarFrame::Ack(_) | SidecarFrame::Control(_) => {}
        }
    }
}

fn test_real_subprocess_pipe_roundtrip() {
    let exe = std::env::current_exe().expect("current_exe");
    let mut child = Command::new(exe)
        .env("DELTARING_SIDECAR_WORKER", "normal")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn sidecar worker");

    let child_in = child.stdin.take().expect("child stdin");
    let child_out = child.stdout.take().expect("child stdout");

    let schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("raw", DataType::BinaryView, true),
        Field::new("px", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(vec![
                "AAPL_PIPE_LONG_STRING_VIEW_001",
                "BAD_ROW_PIPE_LONG_VIEW_002",
                "NVDA",
            ])),
            Arc::new(BinaryViewArray::from(vec![
                Some(b"binary_payload_over_pipe_01".as_slice()),
                None,
                Some(b"ok".as_slice()),
            ])),
            Arc::new(Float64Array::from(vec![125.5, 0.0, 900.25])),
        ],
    )
    .expect("rb");

    let mut env = FrameEnvelope::new_data(77, 10, 3, 5, 1_700_000_000_000, 1, 3);
    env.flags = frame_flags::PARTIAL_SLICE;
    let dlq_mask = BooleanBuffer::from(vec![false, true, false]);
    let z_weights = ScalarBuffer::from(vec![1i32, -1, 1]);
    let mut data_qb = DeltaBatch::try_new(env, rb, Some(dlq_mask), Some(z_weights)).expect("qb");
    data_qb.dlq_entries = vec![DlqEntry { row_offset: 1, code: DlqErrorCode::ParseError }];

    let mut ctrl_env =
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 77, 10, 0, 5, 1_700_000_001_000, 1);
    ctrl_env.flags = frame_flags::BROADCAST_VNODE;
    let ctrl_qb = DeltaBatch::new_control(ctrl_env, Arc::clone(&schema));

    // Write 10 data batches + 1 EpochBarrier on a writer thread to avoid pipe buffer deadlock.
    let writer_handle = std::thread::spawn(move || {
        let mut w = SidecarFrameWriter::new(BufWriter::new(child_in));
        for seq in 0..10u64 {
            let mut f = data_qb.clone();
            f.envelope.watermark_ts += seq as i64;
            w.write_batch(&f).expect("parent write data");
        }
        w.write_batch(&ctrl_qb).expect("parent write barrier");
        w.flush().expect("parent flush");
        // Drop stdin to send clean EOF to worker
    });

    let mut r = SidecarFrameReader::new(BufReader::new(child_out));
    let mut got_data = 0usize;
    let mut got_ctrl = false;
    let mut got_ack = None;

    while let Some(frame) = r.read_frame().expect("parent read frame") {
        match frame {
            SidecarFrame::Batch(qb) if qb.envelope.kind == FrameKind::Data => {
                assert_view_invariant(&qb.payload).expect("parent view invariant");
                assert_eq!(qb.dlq_count(), 1);
                assert!(!qb.is_row_valid(1));
                assert_eq!(
                    qb.dlq_entries,
                    vec![DlqEntry { row_offset: 1, code: DlqErrorCode::ParseError }]
                );
                assert_eq!(qb.z_weights.as_ref().expect("z").as_ref(), &[1, -1, 1]);
                let px2 = qb
                    .payload
                    .column_by_name("px2")
                    .expect("px2")
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .expect("f64");
                assert_eq!(px2.value(0), 251.0);
                assert_eq!(px2.value(2), 1800.5);
                assert_eq!(qb.col_str_view("sym").unwrap().value(0), "AAPL_PIPE_LONG_STRING_VIEW_001");
                got_data += 1;
            }
            SidecarFrame::Batch(qb) => {
                assert_eq!(qb.envelope.kind, FrameKind::EpochBarrier);
                assert_eq!(qb.envelope.flags, frame_flags::BROADCAST_VNODE);
                got_ctrl = true;
            }
            SidecarFrame::Ack(ack) => {
                got_ack = Some(ack);
            }
            SidecarFrame::Control(_) => {}
        }
    }

    writer_handle.join().expect("writer thread");
    let status = child.wait().expect("wait worker");
    assert!(status.success(), "sidecar worker exited non-zero: {status}");
    assert_eq!(got_data, 10);
    assert!(got_ctrl);
    assert_eq!(
        got_ack,
        Some(SidecarAck { epoch_id: 5, cursor_bytes: b"worker_batches=11".to_vec() })
    );
}

fn test_real_subprocess_abrupt_crash_returns_unexpected_eof() {
    let exe = std::env::current_exe().expect("current_exe");
    let mut child = Command::new(exe)
        .env("DELTARING_SIDECAR_WORKER", "crash")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn crash worker");

    let child_in = child.stdin.take().expect("stdin");
    let child_out = child.stdout.take().expect("stdout");

    let schema = Arc::new(Schema::new(vec![Field::new("px", DataType::Float64, false)]));
    let rb = RecordBatch::try_new(schema, vec![Arc::new(Float64Array::from(vec![1.0]))]).unwrap();
    let qb = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 1), rb, None, None)
        .unwrap();

    {
        let mut w = SidecarFrameWriter::new(BufWriter::new(child_in));
        w.write_batch(&qb).expect("write");
        w.flush().expect("flush");
    }

    let mut r = SidecarFrameReader::new(BufReader::new(child_out));
    let err = r
        .read_frame()
        .expect_err("truncated pipe from crashed worker must fail with UnexpectedEof");
    assert!(
        matches!(err, SidecarError::UnexpectedEof),
        "expected UnexpectedEof, got {err:?}"
    );
    let status = child.wait().expect("wait crash worker");
    assert!(!status.success(), "crash worker must exit non-zero");
}

fn run_flood_worker() {
    let stdout = io::stdout();
    let mut writer = SidecarFrameWriter::new(BufWriter::new(stdout.lock()));
    for ep in 1..=24u64 {
        if writer
            .write_ack(&SidecarAck { epoch_id: ep, cursor_bytes: vec![ep as u8; 32] })
            .is_err()
        {
            break;
        }
        if writer.flush().is_err() {
            break;
        }
    }
    std::thread::sleep(Duration::from_secs(10));
}

fn test_child_transport_terminate_with_full_channel_never_deadlocks() {
    let exe = std::env::current_exe().expect("current_exe");
    let mut cmd = Command::new(exe);
    cmd.env("DELTARING_SIDECAR_WORKER", "flood");
    let mut limits = SidecarLimits::default();
    limits.extra_envs.push(("DELTARING_SIDECAR_WORKER".into(), "flood".into()));
    let mut transport =
        ChildProcessSidecarTransport::spawn_bounded(&mut cmd, &limits).expect("spawn flood worker");
    // Give the reader thread time to fill the bounded sync_channel(8) and block in tx.send().
    std::thread::sleep(Duration::from_millis(120));
    let t0 = Instant::now();
    transport.terminate();
    assert!(
        t0.elapsed() < Duration::from_secs(5),
        "terminate() must drop rx before join and never deadlock"
    );
}

fn main() {
    if let Ok(mode) = std::env::var("DELTARING_SIDECAR_WORKER") {
        if mode == "flood" {
            run_flood_worker();
        } else {
            run_sidecar_worker(mode == "crash");
        }
        return;
    }
    test_real_subprocess_pipe_roundtrip();
    test_real_subprocess_abrupt_crash_returns_unexpected_eof();
    test_child_transport_terminate_with_full_channel_never_deadlocks();
    println!("real_ipc_sidecar_subprocess: 3 real OS pipe tests passed.");
}
