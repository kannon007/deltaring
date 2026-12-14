use std::sync::Arc;

use arrow_array::{Array, BinaryViewArray, Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Encoding;
use parquet::file::metadata::ParquetMetaDataReader;
use deltaring_connectors::pg_wal::{
    decode_standby_status_update, encode_dblog_watermark, encode_pgoutput, encode_primary_keepalive,
    encode_xlog_data, OldTuple, PgColumn, PgOutputMessage, PgRelation, PgWalDbLogBridge,
    PrimaryKeepalive, TupleField, XLogData, DBLOG_WATERMARK_PREFIX,
};
use deltaring_connectors::{DbLogConfig, DbLogWatermarkMachine, WatermarkBound};
use deltaring_core::{DlqErrorCode, FrameEnvelope, FrameKind};
use deltaring_ring::{DeterministicRingRuntime, SchemaEvolutionAligner};

fn base_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("price", DataType::Float64, true),
        Field::new("note", DataType::Utf8View, true),
        Field::new("blob", DataType::BinaryView, true),
    ]))
}

fn rel_v1() -> PgRelation {
    PgRelation {
        rel_id: 16384,
        namespace: "public".into(),
        name: "trades".into(),
        replica_identity: b'd',
        columns: vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "price".into(), type_oid: 701, atttypmod: -1 },
            PgColumn { flags: 0, name: "note".into(), type_oid: 25, atttypmod: -1 },
            PgColumn { flags: 0, name: "blob".into(), type_oid: 17, atttypmod: -1 },
        ],
    }
}

fn rel_v2_with_discount() -> PgRelation {
    let mut r = rel_v1();
    r.columns.push(PgColumn { flags: 0, name: "discount".into(), type_oid: 701, atttypmod: -1 });
    r
}

fn wrap_w(lsn: u64, ts_us: i64, msg: &PgOutputMessage<'_>) -> Vec<u8> {
    let payload = encode_pgoutput(msg);
    encode_xlog_data(&XLogData {
        wal_start: lsn,
        wal_end: lsn + 10_000, // deliberately larger than payload to verify received_lsn never uses wal_end
        server_ts_us: ts_us,
        payload: &payload,
    })
}

#[test]
fn e2e_pg_wal_dblog_ring_to_alp_parquet_lakehouse() {
    let cfg = DbLogConfig {
        pipeline_id: 7,
        table_id: 42,
        vnode_id: 0,
        schema_ver: 1,
        epoch_id: 1,
        pk_columns: vec!["id".into()],
        min_chunk_rows: 1,
        max_chunk_rows: 1000,
        initial_chunk_rows: 100,
        target_chunk_bytes: 1024 * 1024,
        target_chunk_delta_ts: 1_000_000,
    };
    let schema_v1 = base_schema();
    let dblog = DbLogWatermarkMachine::new(cfg.clone(), Arc::clone(&schema_v1)).expect("dblog");
    let mut bridge = PgWalDbLogBridge::new(dblog).with_target_table("public", "trades");
    let mut runtime = DeterministicRingRuntime::new(
        Some(SchemaEvolutionAligner::new(Arc::clone(&schema_v1), 1).expect("aligner")),
        Vec::new(),
        Some("price".into()),
    );

    // 1. Multi-table ignored Relation + Insert, followed by initial target Relation (NO spurious SchemaEvolution)
    let other_rel = PgRelation {
        rel_id: 99999,
        namespace: "public".into(),
        name: "audit_log".into(),
        replica_identity: b'd',
        columns: vec![PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 }],
    };
    assert!(bridge.on_copy_data(&wrap_w(100, 1000, &PgOutputMessage::Relation(other_rel))).unwrap().frames.is_empty());
    let init_r = bridge.on_copy_data(&wrap_w(120, 1000, &PgOutputMessage::Relation(rel_v1()))).unwrap();
    assert!(init_r.frames.is_empty(), "initial matching Relation must not emit spurious SchemaEvolution");

    // 2. DBLog backfill chunk 0: non-transactional LOW watermark (flags=0) -> snapshot -> intra-window WAL override -> transactional HIGH watermark (flags=1)
    let spec = bridge.dblog().plan_next_chunk(None, true);
    bridge.dblog_mut().register_chunk(spec).expect("register chunk 0");

    let lw_payload = encode_dblog_watermark(0, WatermarkBound::Low);
    bridge.on_copy_data(&wrap_w(200, 2000, &PgOutputMessage::Message {
        flags: 0, lsn: 200, prefix: DBLOG_WATERMARK_PREFIX, content: &lw_payload,
    })).expect("LW");

    let snap = RecordBatch::try_new(
        Arc::clone(&schema_v1),
        vec![
            Arc::new(Int64Array::from(vec![Some(1), Some(2)])),
            Arc::new(Float64Array::from(vec![Some(10.5), Some(20.25)])),
            Arc::new(StringViewArray::from(vec![Some("init_1"), Some("init_2")])),
            Arc::new(BinaryViewArray::from(vec![Some(&[0x01u8, 0x02][..]), Some(&[0x03u8][..])])),
        ],
    ).expect("snap");
    bridge.dblog_mut().supply_chunk_snapshot(0, snap, None, true).expect("supply snap");

    // While [LW, HW] is open, confirm_epoch_durable(u64::MAX) MUST NOT advance flush_lsn!
    bridge.confirm_epoch_durable(u64::MAX);
    assert_eq!(bridge.durable_flush_lsn(), 0, "flush_lsn cannot advance while [LW, HW] window is open");

    // Intra-window WAL Commit (xid=10, end_lsn=400) overrides id=2 to price=25.5 and adds id=3, then transactional HIGH watermark closes chunk 0
    let mut emitted_id_weights: Vec<(i64, i32)> = Vec::new();
    let mut record_valid_id_weights = |f: &deltaring_core::DeltaBatch| {
        if f.envelope.kind == FrameKind::Data {
            let ids = f.payload.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..f.num_rows() {
                if f.is_row_valid(i) {
                    emitted_id_weights.push((ids.value(i), f.z_weight(i)));
                }
            }
        }
    };
    let hw_payload = encode_dblog_watermark(0, WatermarkBound::High);
    for raw in [
        wrap_w(200, 3000, &PgOutputMessage::Begin { final_lsn: 360, commit_ts_us: 3000, xid: 10 }),
        wrap_w(230, 3000, &PgOutputMessage::Insert {
            rel_id: 99999,
            tuple: vec![TupleField::Text(b"999")], // ignored non-target table
        }),
        wrap_w(250, 3000, &PgOutputMessage::Insert {
            rel_id: 16384,
            tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"25.5"), TupleField::Text(b"override_2"), TupleField::Text(b"\\xdeadbeef")],
        }),
        wrap_w(300, 3000, &PgOutputMessage::Insert {
            rel_id: 16384,
            tuple: vec![TupleField::Text(b"3"), TupleField::Text(b"30.125"), TupleField::Text(b"long_toast_note_3"), TupleField::Binary(&[0xaa, 0xbb])],
        }),
        wrap_w(355, 3000, &PgOutputMessage::Message {
            flags: 1, lsn: 355, prefix: DBLOG_WATERMARK_PREFIX, content: &hw_payload,
        }),
        wrap_w(374, 3000, &PgOutputMessage::Commit { flags: 0, commit_lsn: 374, end_lsn: 400, commit_ts_us: 3000 }),
    ] {
        for f in bridge.on_copy_data(&raw).expect("step").frames {
            record_valid_id_weights(&f);
            runtime.step_frame(f).expect("ring step");
        }
    }
    assert!(bridge.dblog().cursor().backfill_complete);

    // Keepalive before EpochBarrier: flush_lsn must still be 0!
    let ka_before = bridge.on_copy_data(&encode_primary_keepalive(&PrimaryKeepalive {
        wal_end: 999_999, server_ts_us: 3500, reply_requested: true,
    })).expect("keepalive");
    let st_before = decode_standby_status_update(&ka_before.status_reply.expect("reply")).expect("decode r");
    assert_eq!(st_before.flush_lsn, 0, "flush_lsn must remain 0 prior to EpochBarrier durability");
    assert_eq!(st_before.write_lsn, 400, "write_lsn tracks received WAL bytes, never keepalive.wal_end");

    // 3. Uncommitted / orphaned txn (xid=11) aborted cleanly when xid=12 begins
    bridge.on_copy_data(&wrap_w(410, 4000, &PgOutputMessage::Begin { final_lsn: 450, commit_ts_us: 4000, xid: 11 })).unwrap();
    bridge.on_copy_data(&wrap_w(430, 4000, &PgOutputMessage::Insert {
        rel_id: 16384,
        tuple: vec![TupleField::Text(b"999"), TupleField::Text(b"999.9"), TupleField::Text(b"aborted"), TupleField::Null],
    })).unwrap();

    // 4. Realtime xid=12:
    //    - Update id=3 with unchanged TOAST ('u') on note & blob
    //    - Update id=2 -> PK changed to id=20 using OldTuple::Key + unchanged TOAST ('u') on note
    //    - Delete id=20 using OldTuple::Key (emits DeleteByKey retraction & evicts staged_toast)
    for raw in [
        wrap_w(500, 5000, &PgOutputMessage::Begin { final_lsn: 680, commit_ts_us: 5000, xid: 12 }),
        wrap_w(530, 5000, &PgOutputMessage::Update {
            rel_id: 16384,
            old_tuple: None,
            new_tuple: vec![TupleField::Text(b"3"), TupleField::Text(b"31.75"), TupleField::UnchangedToast, TupleField::UnchangedToast],
        }),
        wrap_w(580, 5000, &PgOutputMessage::Update {
            rel_id: 16384,
            old_tuple: Some(OldTuple::Key(vec![TupleField::Text(b"2"), TupleField::Null, TupleField::Null, TupleField::Null])),
            new_tuple: vec![TupleField::Text(b"20"), TupleField::Text(b"26.0"), TupleField::UnchangedToast, TupleField::UnchangedToast],
        }),
        wrap_w(640, 5000, &PgOutputMessage::Delete {
            rel_id: 16384,
            old_tuple: OldTuple::Key(vec![TupleField::Text(b"20"), TupleField::Null, TupleField::Null, TupleField::Null]),
        }),
        wrap_w(680, 5000, &PgOutputMessage::Commit { flags: 0, commit_lsn: 680, end_lsn: 720, commit_ts_us: 5000 }),
    ] {
        for f in bridge.on_copy_data(&raw).expect("realtime").frames {
            record_valid_id_weights(&f);
            runtime.step_frame(f).expect("ring step");
        }
    }

    // 5. Online DDL: ALTER TABLE ADD COLUMN discount FLOAT8 -> FrameKind::SchemaEvolution
    let ddl_out = bridge.on_copy_data(&wrap_w(750, 6000, &PgOutputMessage::Relation(rel_v2_with_discount()))).expect("ddl");
    assert_eq!(ddl_out.frames.len(), 1);
    assert_eq!(ddl_out.frames[0].envelope.kind, FrameKind::SchemaEvolution);
    for f in ddl_out.frames {
        runtime.step_frame(f).expect("ring schema evolution");
    }

    // 6. Post-DDL xid=13:
    //    - Update pre-DDL id=3 with unchanged TOAST ('u') on note & blob + new discount=0.125 (proves toast_cache remap!)
    //    - Malformed float ("not_a_float"), non-finite float ("NaN"), and invalid bytea hex ("\\xZZ") -> ParseError DLQ!
    let mut dlq_codes = Vec::new();
    for raw in [
        wrap_w(850, 7000, &PgOutputMessage::Begin { final_lsn: 1100, commit_ts_us: 7000, xid: 13 }),
        wrap_w(880, 7000, &PgOutputMessage::Update {
            rel_id: 16384,
            old_tuple: None,
            new_tuple: vec![
                TupleField::Text(b"3"),
                TupleField::Text(b"32.5"),
                TupleField::UnchangedToast,
                TupleField::UnchangedToast,
                TupleField::Text(b"0.125"),
            ],
        }),
        wrap_w(940, 7000, &PgOutputMessage::Insert {
            rel_id: 16384,
            tuple: vec![TupleField::Text(b"4"), TupleField::Text(b"not_a_float"), TupleField::Text(b"bad1"), TupleField::Null, TupleField::Null],
        }),
        wrap_w(1000, 7000, &PgOutputMessage::Insert {
            rel_id: 16384,
            tuple: vec![TupleField::Text(b"5"), TupleField::Text(b"NaN"), TupleField::Text(b"bad2"), TupleField::Null, TupleField::Null],
        }),
        wrap_w(1050, 7000, &PgOutputMessage::Insert {
            rel_id: 16384,
            tuple: vec![TupleField::Text(b"6"), TupleField::Text(b"10.0"), TupleField::Text(b"bad_hex"), TupleField::Text(b"\\xZZ"), TupleField::Null],
        }),
        wrap_w(1120, 7000, &PgOutputMessage::Commit { flags: 0, commit_lsn: 1120, end_lsn: 1200, commit_ts_us: 7000 }),
    ] {
        for f in bridge.on_copy_data(&raw).expect("post-ddl").frames {
            for entry in &f.dlq_entries {
                dlq_codes.push(entry.code);
            }
            record_valid_id_weights(&f);
            runtime.step_frame(f).expect("ring step");
        }
    }
    assert_eq!(dlq_codes, vec![DlqErrorCode::ParseError, DlqErrorCode::ParseError, DlqErrorCode::ParseError]);

    // 7. Seal EpochBarrier -> verify EpochIronLedger 100% balanced -> confirm_epoch_durable -> verify StandbyStatusUpdate
    let barrier_env = FrameEnvelope::new_control(
        FrameKind::EpochBarrier, cfg.pipeline_id, cfg.table_id, cfg.vnode_id, 1, 7000, 2,
    );
    let barrier = deltaring_core::DeltaBatch::new_control(barrier_env, Arc::clone(bridge.dblog().table_schema()));
    runtime.step_frame(barrier).expect("epoch barrier");
    assert_eq!(runtime.sealed_ledgers().len(), 1);
    assert!(runtime.sealed_ledgers()[0].is_balanced(), "EpochIronLedger must be 100% balanced");
    assert_eq!(runtime.sealed_ledgers()[0].aux_dlq_rows, 3);
    let dlq_total: usize = runtime.aux_dlq_batches().iter().map(|b| b.num_rows()).sum();
    assert_eq!(dlq_total, 3);

    bridge.confirm_epoch_durable(bridge.received_lsn());
    let status_wire = bridge.encode_status_update(false);
    let st_after = decode_standby_status_update(&status_wire).expect("decode r");
    assert_eq!(st_after.flush_lsn, 1200);
    assert_eq!(st_after.apply_lsn, 1200);

    // Verify exact (id, z_weight) sequence across valid emitted frames before Parquet export.
    assert_eq!(
        emitted_id_weights,
        vec![(1, 1), (2, 1), (3, 1), (3, 1), (2, -1), (20, 1), (20, -1), (3, 1)],
        "committed (id, z_weight) stream must match exact DBSP retraction & upsert sequence"
    );

    // 8. Export committed batches to Parquet(ALP) and verify Encoding::ALP + bit-exact roundtrip
    let alp_bytes = runtime.export_committed_alp_parquet().expect("alp parquet export");
    assert!(!alp_bytes.is_empty());

    let meta = ParquetMetaDataReader::new()
        .parse_and_finish(&Bytes::copy_from_slice(&alp_bytes))
        .expect("parquet meta");
    let rg = meta.row_group(0);
    for col_name in ["price", "discount"] {
        let chunk = rg.columns().iter().find(|c| c.column_descr().name() == col_name).expect("col");
        assert!(
            chunk.encodings().any(|e| e == Encoding::ALP),
            "expected Encoding::ALP on '{col_name}', got {:?}",
            chunk.encodings().collect::<Vec<_>>()
        );
    }

    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(alp_bytes))
        .expect("reader builder")
        .build()
        .expect("reader");
    let out_batches: Vec<RecordBatch> = reader.map(|r| r.expect("batch")).collect();
    let mut final_row_id3_note = None;
    let mut final_row_id3_price_bits = None;
    let mut final_row_id3_discount_bits = None;
    for b in &out_batches {
        let ids = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let prices = b.column_by_name("price").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let notes = b.column_by_name("note").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let discs = b.column_by_name("discount").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        for i in 0..b.num_rows() {
            assert_ne!(ids.value(i), 999, "aborted txn row must never appear");
            assert!(!matches!(ids.value(i), 4..=6), "dirty DLQ rows must never pollute committed batches");
            if ids.value(i) == 3 && !discs.is_null(i) {
                final_row_id3_note = Some(notes.value(i).to_string());
                final_row_id3_price_bits = Some(prices.value(i).to_bits());
                final_row_id3_discount_bits = Some(discs.value(i).to_bits());
            }
        }
    }
    assert_eq!(final_row_id3_note.as_deref(), Some("long_toast_note_3"));
    assert_eq!(final_row_id3_price_bits, Some(32.5_f64.to_bits()));
    assert_eq!(final_row_id3_discount_bits, Some(0.125_f64.to_bits()));
}
