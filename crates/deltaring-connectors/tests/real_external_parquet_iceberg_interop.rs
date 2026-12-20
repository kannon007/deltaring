//! Real External Reader Interoperability Tests (`DuckDB` + `PyArrow` + `fastavro` + `PyIceberg`).
//!
//! Exports real Iceberg v2 tables, Mode-A snapshots, and explicit `ParquetFloatEncoding::Alp`
//! Parquet artifacts into a `ScopedTempDir` (auto-deleted on Drop), then invokes real external
//! **DuckDB**, **PyArrow**, **fastavro**, and **PyIceberg** via a single `uv run` invocation
//! (using an ephemeral `<ScopedTempDir>/uv_cache` auto-deleted on Drop) to verify end-to-end
//! cross-engine interoperability beyond Rust-reads-Rust self-tests:
//! 1. Multi-epoch standard Iceberg v2 table with schema evolution & rich types (`Int64`,
//!    `Int16 -> Int32`, `Float64` with `-0.0`/`NaN`, `Float32` with `+Inf`, `Utf8View`,
//!    `BinaryView`, `Timestamp(ms) -> Timestamp(us)`, evolved nullable `venue` & `score`), plus
//!    additional rich physical types (`Boolean`, `Decimal128`, `Date64 -> Date32`, `timestamptz`).
//! 2. Direct PyArrow & DuckDB Parquet verification on BOTH Epoch 1 and Epoch 2 data files
//!    (exact values including `-0.0` sign bit via `math.copysign`, `NaN`, `+Inf`, microsecond
//!    timestamps, widened `int32`, `Utf8View`/`BinaryView`, and `PARQUET:field_id` in both
//!    PyArrow schema metadata and DuckDB `parquet_schema(...)`), plus Mode-A
//!    `FrozenGroupSnapshot::to_parquet_bytes()` in both PyArrow and DuckDB.
//! 3. Independent `fastavro` OCF parsing of `metadata/snap-*.avro` (Manifest List) and BOTH
//!    `metadata/*-m0.avro` (Manifest Files), validating OCF header metadata keys, manifest list
//!    counts & exact `manifest_length`, and `data_file` metrics (`lower_bounds`, `upper_bounds`,
//!    `value_counts`, `null_value_counts`, `nan_value_counts` with NaN excluded from float bounds).
//! 4. Official `pyiceberg` `StaticTable.from_metadata(v2_metadata_path)` full 3-layer table scan
//!    (`tbl.scan().to_arrow()`) across schema evolution AND file pruning via `plan_files()`
//!    (`id > 200`, `id < 150`, `price > 150.0`, `id > 999`).
//! 5. Explicit `ParquetFloatEncoding::Alp` bit-exact roundtrip verification in Rust `parquet 60.2`.
//!
//! Run via:
//! `cargo test -p deltaring-connectors --test real_external_parquet_iceberg_interop -- --ignored --nocapture --test-threads=1`

#![forbid(unsafe_code)]

use std::fs;
use std::process::Command;
use std::sync::Arc;

use arrow_array::{
    Array, BinaryViewArray, BooleanArray, Date64Array, Decimal128Array, Float32Array, Float64Array,
    Int16Array, Int64Array, RecordBatch, StringViewArray, TimestampMillisecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Encoding;
use parquet::file::metadata::ParquetMetaDataReader;
use deltaring_connectors::{IcebergCommitRequest, LocalFsBackend, SyncIcebergV2Committer};
use deltaring_ring::{export_batches_to_parquet_with_encoding, ParquetFloatEncoding};
use deltaring_state::{ScopedTempDir, StaggeredStateShardMap};

fn verify_explicit_alp_bit_exact_roundtrip(alp_dir: &std::path::Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("price", DataType::Float64, false),
        Field::new("qty", DataType::Float32, false),
        Field::new("sym", DataType::Utf8View, false),
    ]));
    let expected_f64 = vec![100.25, -0.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
    let expected_f32 = vec![1.5f32, -0.0f32, f32::INFINITY, 3.25f32, f32::NAN];
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
            Arc::new(Float64Array::from(expected_f64.clone())),
            Arc::new(Float32Array::from(expected_f32.clone())),
            Arc::new(StringViewArray::from(vec![
                "AAPL",
                "MSFT",
                "LONG_SYMBOL_EXCEEDING_12_BYTES",
                "GOOG",
                "META",
            ])),
        ],
    )
    .expect("alp batch");

    // 1. Direct export_batches_to_parquet_with_encoding(..., ParquetFloatEncoding::Alp)
    let pq_bytes =
        export_batches_to_parquet_with_encoding(std::slice::from_ref(&batch), ParquetFloatEncoding::Alp)
            .expect("export explicit ALP parquet");
    let meta = ParquetMetaDataReader::new()
        .parse_and_finish(&Bytes::copy_from_slice(&pq_bytes))
        .expect("parse ALP parquet metadata");
    for col_name in ["price", "qty"] {
        let col_meta = meta
            .row_group(0)
            .columns()
            .iter()
            .find(|c| c.column_descr().name() == col_name)
            .unwrap_or_else(|| panic!("missing column {col_name}"));
        assert!(
            col_meta.encodings().any(|e| e == Encoding::ALP),
            "expected Encoding::ALP on column '{col_name}', got {:?}",
            col_meta.encodings().collect::<Vec<_>>()
        );
    }

    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(pq_bytes))
        .expect("build ALP reader")
        .build()
        .expect("open ALP reader");
    let decoded: Vec<RecordBatch> = reader.collect::<Result<_, _>>().expect("read ALP batches");
    assert_eq!(decoded.len(), 1);
    let out = &decoded[0];
    assert_eq!(out.num_rows(), 5);

    let got_f64 = out.column(1).as_any().downcast_ref::<Float64Array>().expect("price f64");
    for (i, &exp) in expected_f64.iter().enumerate() {
        let act = got_f64.value(i);
        if exp.is_nan() {
            assert!(act.is_nan(), "row {i}: expected NaN, got {act}");
        } else {
            assert_eq!(
                act.to_bits(),
                exp.to_bits(),
                "row {i}: f64 bit mismatch ({act} vs {exp})"
            );
        }
    }
    let got_f32 = out.column(2).as_any().downcast_ref::<Float32Array>().expect("qty f32");
    for (i, &exp) in expected_f32.iter().enumerate() {
        let act = got_f32.value(i);
        if exp.is_nan() {
            assert!(act.is_nan(), "row {i}: expected f32 NaN, got {act}");
        } else {
            assert_eq!(
                act.to_bits(),
                exp.to_bits(),
                "row {i}: f32 bit mismatch ({act} vs {exp})"
            );
        }
    }

    // 2. Also verify SyncIcebergV2Committer::with_float_encoding(ParquetFloatEncoding::Alp)
    let alp_be = Arc::new(LocalFsBackend::open_or_create(alp_dir).expect("open alp backend"));
    let mut alp_committer = SyncIcebergV2Committer::open_or_create(alp_be, "alp_ticks", Vec::new())
        .expect("open alp iceberg")
        .with_float_encoding(ParquetFloatEncoding::Alp);
    assert_eq!(alp_committer.float_encoding(), ParquetFloatEncoding::Alp);
    let r = alp_committer
        .commit_epoch(&IcebergCommitRequest {
            epoch_id: 1,
            committed_at_ms: 1_710_000_005_000,
            batches: &[batch],
        })
        .expect("commit ALP iceberg epoch");
    let ice_pq = fs::read(alp_dir.join(&r.data_file_path)).expect("read ALP iceberg parquet");
    let ice_meta = ParquetMetaDataReader::new()
        .parse_and_finish(&Bytes::copy_from_slice(&ice_pq))
        .expect("parse ALP iceberg parquet metadata");
    let px_col = ice_meta
        .row_group(0)
        .columns()
        .iter()
        .find(|c| c.column_descr().name() == "price")
        .expect("price col");
    assert!(
        px_col.encodings().any(|e| e == Encoding::ALP),
        "expected Encoding::ALP in SyncIcebergV2Committer with_float_encoding(Alp)"
    );
}

#[test]
#[ignore = "Requires `uv` and network access to run ephemeral external DuckDB + PyArrow + fastavro + PyIceberg readers"]
fn real_external_parquet_fastavro_and_pyiceberg_full_v2_interop() {
    let work = ScopedTempDir::new("ext_parquet_iceberg_v2");
    let root = work.path();

    // (1) Standard Iceberg v2 Multi-Epoch Table with Schema Evolution & Rich Types
    let iceberg_dir = root.join("iceberg_v2_main");
    let ice_be = Arc::new(LocalFsBackend::open_or_create(&iceberg_dir).expect("open iceberg backend"));
    let mut committer =
        SyncIcebergV2Committer::open_or_create(ice_be, "ticks_interop", Vec::new()).expect("open iceberg");

    let s1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("small_cnt", DataType::Int16, false),
        Field::new("price", DataType::Float64, false),
        Field::new("qty", DataType::Float32, false),
        Field::new("sym", DataType::Utf8View, false),
        Field::new("raw_bin", DataType::BinaryView, true),
        Field::new("ts_ms", DataType::Timestamp(TimeUnit::Millisecond, None), false),
    ]));
    let b1 = RecordBatch::try_new(
        s1,
        vec![
            Arc::new(Int64Array::from(vec![101, 102, 103])),
            Arc::new(Int16Array::from(vec![1, 2, 3])),
            Arc::new(Float64Array::from(vec![100.25, -0.0, f64::NAN])),
            Arc::new(Float32Array::from(vec![1.5, f32::INFINITY, 3.25])),
            Arc::new(StringViewArray::from(vec![
                "AAPL",
                "MSFT",
                "LONG_SYMBOL_EXCEEDING_12_BYTES",
            ])),
            Arc::new(BinaryViewArray::from(vec![
                Some(b"\xde\xad\xbe\xef".as_slice()),
                None,
                Some(b"deltaring_binary_payload_1234567890".as_slice()),
            ])),
            Arc::new(TimestampMillisecondArray::from(vec![
                1_700_000_000_123,
                1_700_000_001_456,
                1_700_000_002_789,
            ])),
        ],
    )
    .expect("epoch 1 batch");
    let r1 = committer
        .commit_epoch(&IcebergCommitRequest {
            epoch_id: 1,
            committed_at_ms: 1_710_000_001_000,
            batches: &[b1],
        })
        .expect("commit epoch 1");
    assert_eq!(r1.metadata_version, 1);
    assert_eq!(r1.sequence_number, 1);
    assert_eq!(r1.added_records, 3);

    let s2 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("small_cnt", DataType::Int16, false),
        Field::new("price", DataType::Float64, false),
        Field::new("qty", DataType::Float32, false),
        Field::new("sym", DataType::Utf8View, false),
        Field::new("raw_bin", DataType::BinaryView, true),
        Field::new("ts_ms", DataType::Timestamp(TimeUnit::Millisecond, None), false),
        Field::new("venue", DataType::Utf8View, true),
        Field::new("score", DataType::Float64, true),
    ]));
    let b2 = RecordBatch::try_new(
        s2,
        vec![
            Arc::new(Int64Array::from(vec![201, 202])),
            Arc::new(Int16Array::from(vec![4, 5])),
            Arc::new(Float64Array::from(vec![200.5, 201.75])),
            Arc::new(Float32Array::from(vec![4.5, 5.25])),
            Arc::new(StringViewArray::from(vec![
                "GOOG",
                "META_LONG_SYMBOL_EXCEEDING_12B",
            ])),
            Arc::new(BinaryViewArray::from(vec![
                Some(b"\x01\x02".as_slice()),
                Some(b"epoch2_binary_payload_9876543210".as_slice()),
            ])),
            Arc::new(TimestampMillisecondArray::from(vec![
                1_700_000_003_111,
                1_700_000_004_222,
            ])),
            Arc::new(StringViewArray::from(vec![Some("NYSE"), None])),
            Arc::new(Float64Array::from(vec![Some(99.5), None])),
        ],
    )
    .expect("epoch 2 batch");
    let r2 = committer
        .commit_epoch(&IcebergCommitRequest {
            epoch_id: 2,
            committed_at_ms: 1_710_000_002_000,
            batches: &[b2],
        })
        .expect("commit epoch 2");
    assert_eq!(r2.metadata_version, 2);
    assert_eq!(r2.sequence_number, 2);
    assert_eq!(r2.added_records, 2);

    // Additional rich-types Iceberg v2 table (Boolean, Decimal128, Date64->Date32, timestamptz)
    let rich_dir = root.join("iceberg_v2_rich");
    let rich_be = Arc::new(LocalFsBackend::open_or_create(&rich_dir).expect("open rich backend"));
    let mut rich_committer =
        SyncIcebergV2Committer::open_or_create(rich_be, "rich_types", Vec::new()).expect("open rich");
    let rich_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("flag", DataType::Boolean, false),
        Field::new("amount", DataType::Decimal128(10, 2), false),
        Field::new("trade_date", DataType::Date64, false),
        Field::new(
            "ts_utc",
            DataType::Timestamp(TimeUnit::Millisecond, Some("America/New_York".into())),
            false,
        ),
    ]));
    let rich_batch = RecordBatch::try_new(
        rich_schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(BooleanArray::from(vec![true, false, true])),
            Arc::new(
                Decimal128Array::from(vec![-129, 0, 128])
                    .with_precision_and_scale(10, 2)
                    .expect("dec128"),
            ),
            Arc::new(Date64Array::from(vec![0, 86_400_000, 172_800_000])),
            Arc::new(
                TimestampMillisecondArray::from(vec![
                    1_700_000_000_000,
                    1_700_000_001_000,
                    1_700_000_002_000,
                ])
                .with_timezone("America/New_York"),
            ),
        ],
    )
    .expect("rich batch");
    let _r_rich = rich_committer
        .commit_epoch(&IcebergCommitRequest {
            epoch_id: 1,
            committed_at_ms: 1_710_000_003_000,
            batches: &[rich_batch],
        })
        .expect("commit rich");

    // Mode-A FrozenGroupSnapshot::to_parquet_bytes()
    let mut shards = StaggeredStateShardMap::new();
    {
        let st = shards.shard_mut(5);
        let e0 = st.index.resolve_bytes(b"AAPL");
        let e1 = st.index.resolve_bytes(b"NVDA_LONG_ENTITY_KEY_9999");
        st.ensure_f64_col("vwap").write(e0, 185.25);
        st.ensure_f64_col("vwap").write(e1, 910.5);
        st.ensure_i64_col("cnt").write(e0, 42);
        st.ensure_i64_col("cnt").write(e1, 99);
    }
    let mode_a_pq = shards.freeze_group(5, 1).to_parquet_bytes().expect("mode-a parquet");
    let mode_a_path = root.join("mode_a_snapshot.parquet");
    fs::write(&mode_a_path, &mode_a_pq).expect("write mode_a_snapshot.parquet");

    // (5) Confirm explicit ParquetFloatEncoding::Alp roundtrips bit-exact in Rust parquet 60.2
    verify_explicit_alp_bit_exact_roundtrip(&root.join("iceberg_alp_rust"));

    // Ephemeral uv cache inside ScopedTempDir (auto-cleaned on Drop) unless overridden
    let uv_cache = std::env::var("DELTARING_UV_CACHE_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| root.join("uv_cache"));

    let py_script = r#"
import datetime, decimal, json, math, os, pathlib, struct, sys
import duckdb
import fastavro
import pyarrow as pa
import pyarrow.parquet as pq
import pyiceberg
from pyiceberg.table import StaticTable

(
    ice_dir_s,
    pq1_rel,
    pq2_rel,
    mf1_rel,
    mf2_rel,
    ml2_rel,
    snap1_id_s,
    snap2_id_s,
    mode_a_path,
    rich_dir_s,
) = sys.argv[1:11]

ice_dir = pathlib.Path(ice_dir_s)
pq1_path = ice_dir / pq1_rel
pq2_path = ice_dir / pq2_rel
mf1_path = ice_dir / mf1_rel
mf2_path = ice_dir / mf2_rel
ml2_path = ice_dir / ml2_rel
v2_meta_path = ice_dir / "metadata" / "v2.metadata.json"
rich_v1_meta_path = pathlib.Path(rich_dir_s) / "metadata" / "v1.metadata.json"

def kv_map(items):
    assert items is not None, "expected non-null Iceberg map field"
    return {entry["key"]: entry["value"] for entry in items}

def assert_neg_zero(val, label):
    assert val == 0.0 and math.copysign(1.0, val) == -1.0, f"{label}: expected -0.0, got {val!r} (sign={math.copysign(1.0, val)})"

def assert_pos_inf(val, label):
    assert math.isinf(val) and val > 0, f"{label}: expected +Inf, got {val!r}"

exp_ts_e1_us = [1_700_000_000_123_000, 1_700_000_001_456_000, 1_700_000_002_789_000]
exp_ts_e2_us = [1_700_000_003_111_000, 1_700_000_004_222_000]
exp_bin_e1 = [b"\xde\xad\xbe\xef", None, b"deltaring_binary_payload_1234567890"]
exp_bin_e2 = [b"\x01\x02", b"epoch2_binary_payload_9876543210"]

# ============================================================================
# (2) Direct PyArrow & DuckDB Parquet verification (Epoch 1, Epoch 2, Mode-A)
# ============================================================================
pa_e1 = pq.read_table(pq1_path)
pa_e2 = pq.read_table(pq2_path)
assert pa_e1.num_rows == 3, f"e1 rows={pa_e1.num_rows}"
assert pa_e2.num_rows == 2, f"e2 rows={pa_e2.num_rows}"

# Check widened Arrow types & PARQUET:field_id metadata in PyArrow
assert pa_e1.schema.field("small_cnt").type == pa.int32(), f"expected int32, got {pa_e1.schema.field('small_cnt').type}"
assert pa_e1.schema.field("ts_ms").type == pa.timestamp("us"), f"expected timestamp[us], got {pa_e1.schema.field('ts_ms').type}"
assert pa_e2.schema.field("small_cnt").type == pa.int32()
assert pa_e2.schema.field("ts_ms").type == pa.timestamp("us")

e1_fids = [pa_e1.schema.field(i).metadata.get(b"PARQUET:field_id") for i in range(len(pa_e1.schema))]
e2_fids = [pa_e2.schema.field(i).metadata.get(b"PARQUET:field_id") for i in range(len(pa_e2.schema))]
assert e1_fids == [b"1", b"2", b"3", b"4", b"5", b"6", b"7"], f"e1 field_ids={e1_fids}"
assert e2_fids == [b"1", b"2", b"3", b"4", b"5", b"6", b"7", b"8", b"9"], f"e2 field_ids={e2_fids}"

# PyArrow Epoch 1 values
assert pa_e1.column("id").to_pylist() == [101, 102, 103]
assert pa_e1.column("small_cnt").to_pylist() == [1, 2, 3]
pa_p1 = pa_e1.column("price").to_pylist()
assert pa_p1[0] == 100.25
assert_neg_zero(pa_p1[1], "pyarrow e1 price[1]")
assert math.isnan(pa_p1[2]), f"pyarrow e1 price[2]={pa_p1[2]!r}"
pa_q1 = pa_e1.column("qty").to_pylist()
assert pa_q1[0] == 1.5
assert_pos_inf(pa_q1[1], "pyarrow e1 qty[1]")
assert pa_q1[2] == 3.25
assert pa_e1.column("sym").to_pylist() == ["AAPL", "MSFT", "LONG_SYMBOL_EXCEEDING_12_BYTES"]
assert pa_e1.column("raw_bin").to_pylist() == exp_bin_e1
assert pa_e1.column("ts_ms").cast(pa.int64()).to_pylist() == exp_ts_e1_us

# PyArrow Epoch 2 values
assert pa_e2.column("id").to_pylist() == [201, 202]
assert pa_e2.column("small_cnt").to_pylist() == [4, 5]
assert pa_e2.column("price").to_pylist() == [200.5, 201.75]
assert pa_e2.column("qty").to_pylist() == [4.5, 5.25]
assert pa_e2.column("sym").to_pylist() == ["GOOG", "META_LONG_SYMBOL_EXCEEDING_12B"]
assert pa_e2.column("raw_bin").to_pylist() == exp_bin_e2
assert pa_e2.column("ts_ms").cast(pa.int64()).to_pylist() == exp_ts_e2_us
assert pa_e2.column("venue").to_pylist() == ["NYSE", None]
assert pa_e2.column("score").to_pylist() == [99.5, None]

# DuckDB direct Parquet verification (BOTH Epoch 1 and Epoch 2)
con = duckdb.connect(":memory:")
dk_s1 = con.execute("SELECT name, field_id FROM parquet_schema(?) WHERE field_id IS NOT NULL", [str(pq1_path)]).fetchall()
dk_s2 = con.execute("SELECT name, field_id FROM parquet_schema(?) WHERE field_id IS NOT NULL", [str(pq2_path)]).fetchall()
assert dk_s1 == [
    ("id", 1), ("small_cnt", 2), ("price", 3), ("qty", 4), ("sym", 5), ("raw_bin", 6), ("ts_ms", 7)
], f"duckdb e1 parquet_schema={dk_s1}"
assert dk_s2 == [
    ("id", 1), ("small_cnt", 2), ("price", 3), ("qty", 4), ("sym", 5), ("raw_bin", 6), ("ts_ms", 7), ("venue", 8), ("score", 9)
], f"duckdb e2 parquet_schema={dk_s2}"

dk_types1 = con.execute(
    "SELECT typeof(small_cnt), typeof(ts_ms) FROM read_parquet(?) LIMIT 1", [str(pq1_path)]
).fetchone()
assert dk_types1 == ("INTEGER", "TIMESTAMP"), f"duckdb widened types={dk_types1}"

dk_r1 = con.execute(
    "SELECT id, small_cnt, price, qty, sym, raw_bin, epoch_us(ts_ms) FROM read_parquet(?) ORDER BY id",
    [str(pq1_path)],
).fetchall()
assert len(dk_r1) == 3
assert [r[0] for r in dk_r1] == [101, 102, 103]
assert [r[1] for r in dk_r1] == [1, 2, 3]
assert dk_r1[0][2] == 100.25
assert_neg_zero(dk_r1[1][2], "duckdb e1 price[1]")
assert math.isnan(dk_r1[2][2]), f"duckdb e1 price[2]={dk_r1[2][2]!r}"
assert dk_r1[0][3] == 1.5
assert_pos_inf(dk_r1[1][3], "duckdb e1 qty[1]")
assert dk_r1[2][3] == 3.25
assert [r[4] for r in dk_r1] == ["AAPL", "MSFT", "LONG_SYMBOL_EXCEEDING_12_BYTES"]
assert [None if r[5] is None else bytes(r[5]) for r in dk_r1] == exp_bin_e1
assert [r[6] for r in dk_r1] == exp_ts_e1_us

dk_r2 = con.execute(
    "SELECT id, small_cnt, price, qty, sym, raw_bin, epoch_us(ts_ms), venue, score FROM read_parquet(?) ORDER BY id",
    [str(pq2_path)],
).fetchall()
assert len(dk_r2) == 2
assert [r[0] for r in dk_r2] == [201, 202]
assert [r[1] for r in dk_r2] == [4, 5]
assert [r[2] for r in dk_r2] == [200.5, 201.75]
assert [r[3] for r in dk_r2] == [4.5, 5.25]
assert [r[4] for r in dk_r2] == ["GOOG", "META_LONG_SYMBOL_EXCEEDING_12B"]
assert [None if r[5] is None else bytes(r[5]) for r in dk_r2] == exp_bin_e2
assert [r[6] for r in dk_r2] == exp_ts_e2_us
assert [r[7] for r in dk_r2] == ["NYSE", None]
assert [r[8] for r in dk_r2] == [99.5, None]

# Mode-A FrozenGroupSnapshot::to_parquet_bytes() in BOTH PyArrow and DuckDB
pa_ma = pq.read_table(mode_a_path)
assert pa_ma.num_rows == 2
pa_ma_rows = sorted(
    zip(
        pa_ma.column("vnode_id").to_pylist(),
        pa_ma.column("entity_id").to_pylist(),
        pa_ma.column("vwap").to_pylist(),
        pa_ma.column("cnt").to_pylist(),
    ),
    key=lambda r: r[1],
)
assert pa_ma_rows == [(5, 0, 185.25, 42), (5, 1, 910.5, 99)], f"pyarrow mode-a mismatch: {pa_ma_rows}"
dk_ma = con.execute(
    "SELECT vnode_id, entity_id, vwap, cnt FROM read_parquet(?) ORDER BY entity_id",
    [mode_a_path],
).fetchall()
assert dk_ma == [(5, 0, 185.25, 42), (5, 1, 910.5, 99)], f"duckdb mode-a mismatch: {dk_ma}"

# ============================================================================
# (3) Independent fastavro OCF verification (Manifest List + BOTH Manifest Files)
# ============================================================================
with open(ml2_path, "rb") as f:
    ml_reader = fastavro.reader(f)
    ml_meta = dict(ml_reader.metadata)
    ml_records = list(ml_reader)

assert ml_meta["format-version"] == "2", f"ml format-version={ml_meta.get('format-version')}"
assert ml_meta["snapshot-id"] == snap2_id_s, f"ml snapshot-id={ml_meta.get('snapshot-id')}"
assert ml_meta["parent-snapshot-id"] == snap1_id_s, f"ml parent-snapshot-id={ml_meta.get('parent-snapshot-id')}"
assert ml_meta["sequence-number"] == "2", f"ml sequence-number={ml_meta.get('sequence-number')}"
assert ml_meta["avro.codec"] == "null"
assert len(ml_records) == 2, f"expected 2 manifests in list, got {len(ml_records)}"
assert ml_records[0]["manifest_path"] != ml_records[1]["manifest_path"]
assert ml_records[0]["manifest_path"].endswith(mf1_rel.replace("\\", "/"))
assert ml_records[1]["manifest_path"].endswith(mf2_rel.replace("\\", "/"))
assert ml_records[0]["manifest_length"] == os.path.getsize(mf1_path)
assert ml_records[1]["manifest_length"] == os.path.getsize(mf2_path)
assert ml_records[0]["added_files_count"] == 1 and ml_records[1]["added_files_count"] == 1
assert ml_records[0]["added_rows_count"] == 3 and ml_records[1]["added_rows_count"] == 2
assert ml_records[0]["sequence_number"] == 1 and ml_records[1]["sequence_number"] == 2

with open(mf1_path, "rb") as f:
    mf1_reader = fastavro.reader(f)
    mf1_meta = dict(mf1_reader.metadata)
    mf1_records = list(mf1_reader)

assert mf1_meta["format-version"] == "2"
assert mf1_meta["content"] == "data"
assert mf1_meta["partition-spec"] == "[]"
assert mf1_meta["partition-spec-id"] == "0"
assert mf1_meta["schema-id"] == "0"
mf1_schema_json = json.loads(mf1_meta["schema"])
assert mf1_schema_json["schema-id"] == 0 and len(mf1_schema_json["fields"]) == 7
assert len(mf1_records) == 1
assert mf1_records[0]["status"] == 1
assert mf1_records[0]["sequence_number"] is None
df1 = mf1_records[0]["data_file"]
assert df1["file_format"] == "PARQUET"
assert df1["record_count"] == 3
assert df1["file_size_in_bytes"] == os.path.getsize(pq1_path)

vc1 = kv_map(df1["value_counts"])
nc1 = kv_map(df1["null_value_counts"])
nan1 = kv_map(df1["nan_value_counts"])
lo1 = kv_map(df1["lower_bounds"])
hi1 = kv_map(df1["upper_bounds"])
assert vc1 == {1: 3, 2: 3, 3: 3, 4: 3, 5: 3, 6: 3, 7: 3}, f"vc1={vc1}"
assert nc1 == {1: 0, 2: 0, 3: 0, 4: 0, 5: 0, 6: 1, 7: 0}, f"nc1={nc1}"
assert nan1[3] == 1, f"expected 1 NaN on price(fid=3), got {nan1}"
assert nan1[4] == 0, f"expected 0 NaN on qty(fid=4), got {nan1}"
assert struct.unpack("<q", lo1[1])[0] == 101 and struct.unpack("<q", hi1[1])[0] == 103
assert struct.unpack("<i", lo1[2])[0] == 1 and struct.unpack("<i", hi1[2])[0] == 3
px_lo1 = struct.unpack("<d", lo1[3])[0]
px_hi1 = struct.unpack("<d", hi1[3])[0]
assert not math.isnan(px_lo1) and not math.isnan(px_hi1), f"price bounds must not be NaN: lo={px_lo1}, hi={px_hi1}"
assert_neg_zero(px_lo1, "manifest e1 price lower_bound")
assert px_hi1 == 100.25, f"expected price upper_bound=100.25, got {px_hi1}"
qty_lo1 = struct.unpack("<f", lo1[4])[0]
qty_hi1 = struct.unpack("<f", hi1[4])[0]
assert qty_lo1 == 1.5 and math.isinf(qty_hi1) and qty_hi1 > 0
assert lo1[5] == b"AAPL" and hi1[5] == b"MSFT"
assert struct.unpack("<q", lo1[7])[0] == exp_ts_e1_us[0]
assert struct.unpack("<q", hi1[7])[0] == exp_ts_e1_us[2]

with open(mf2_path, "rb") as f:
    mf2_reader = fastavro.reader(f)
    mf2_meta = dict(mf2_reader.metadata)
    mf2_records = list(mf2_reader)

assert mf2_meta["format-version"] == "2"
assert mf2_meta["content"] == "data"
assert mf2_meta["partition-spec"] == "[]"
assert mf2_meta["schema-id"] == "1"
mf2_schema_json = json.loads(mf2_meta["schema"])
assert mf2_schema_json["schema-id"] == 1 and len(mf2_schema_json["fields"]) == 9
assert len(mf2_records) == 1
df2 = mf2_records[0]["data_file"]
assert df2["record_count"] == 2
assert df2["file_size_in_bytes"] == os.path.getsize(pq2_path)
vc2 = kv_map(df2["value_counts"])
nc2 = kv_map(df2["null_value_counts"])
nan2 = kv_map(df2["nan_value_counts"])
lo2 = kv_map(df2["lower_bounds"])
hi2 = kv_map(df2["upper_bounds"])
assert vc2 == {i: 2 for i in range(1, 10)}, f"vc2={vc2}"
assert nc2[8] == 1 and nc2[9] == 1 and all(nc2[i] == 0 for i in range(1, 8))
assert nan2[3] == 0 and nan2[4] == 0 and nan2[9] == 0
assert struct.unpack("<q", lo2[1])[0] == 201 and struct.unpack("<q", hi2[1])[0] == 202
assert lo2[8] == b"NYSE" and hi2[8] == b"NYSE"
assert struct.unpack("<d", lo2[9])[0] == 99.5 and struct.unpack("<d", hi2[9])[0] == 99.5

# ============================================================================
# (4) Official pyiceberg Full 3-Layer Table Scan & Data Skipping (plan_files)
# ============================================================================
# Test StaticTable.from_metadata(v2_metadata_path) directly first; record which FileIO succeeded.
file_io_used = "PyArrowFileIO"
try:
    tbl = StaticTable.from_metadata(v2_meta_path.as_uri())
    # Force an actual file read through the default FileIO to verify it works end-to-end
    _probe = list(tbl.scan(row_filter="id > 200").plan_files())
except OSError as e:
    # Upstream apache/iceberg-python #1005: PyArrowFileIO keeps leading '/' on Windows RFC 8089 file:///C:/ URIs.
    if sys.platform == "win32" and (getattr(e, "winerror", None) == 123 or "WinError 123" in str(e)):
        file_io_used = "FsspecFileIO (win32 PyArrowFileIO file:///C:/ upstream #1005 fallback)"
        tbl = StaticTable.from_metadata(
            v2_meta_path.as_uri(),
            properties={"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"},
        )
    else:
        raise

assert tbl.metadata.format_version == 2
assert len(tbl.metadata.snapshots) == 2
assert len(tbl.metadata.metadata_log) == 1
assert "main" in tbl.metadata.refs

full = tbl.scan().to_arrow().sort_by("id")
assert full.num_rows == 5, f"expected 5 total rows, got {full.num_rows}"
assert full.column("id").to_pylist() == [101, 102, 103, 201, 202]
assert full.column("small_cnt").to_pylist() == [1, 2, 3, 4, 5]
full_px = full.column("price").to_pylist()
assert full_px[0] == 100.25
assert_neg_zero(full_px[1], "pyiceberg full price[1]")
assert math.isnan(full_px[2]), f"pyiceberg full price[2]={full_px[2]!r}"
assert full_px[3:] == [200.5, 201.75]
full_qty = full.column("qty").to_pylist()
assert full_qty[0] == 1.5
assert_pos_inf(full_qty[1], "pyiceberg full qty[1]")
assert full_qty[2:] == [3.25, 4.5, 5.25]
assert full.column("sym").to_pylist() == [
    "AAPL", "MSFT", "LONG_SYMBOL_EXCEEDING_12_BYTES", "GOOG", "META_LONG_SYMBOL_EXCEEDING_12B"
]
assert full.column("raw_bin").to_pylist() == exp_bin_e1 + exp_bin_e2
assert full.column("ts_ms").cast(pa.int64()).to_pylist() == exp_ts_e1_us + exp_ts_e2_us
assert full.column("venue").to_pylist() == [None, None, None, "NYSE", None]
assert full.column("score").to_pylist() == [None, None, None, 99.5, None]

# Data Skipping via lower_bounds / upper_bounds in Manifest Files
planned_gt = list(tbl.scan(row_filter="id > 200").plan_files())
assert len(planned_gt) == 1, f"expected 1 planned file for 'id > 200', got {len(planned_gt)}"
assert planned_gt[0].file.file_path.endswith(pq2_rel.replace("\\", "/"))
scan_gt = tbl.scan(row_filter="id > 200").to_arrow().sort_by("id")
assert scan_gt.column("id").to_pylist() == [201, 202]

planned_lt = list(tbl.scan(row_filter="id < 150").plan_files())
assert len(planned_lt) == 1, f"expected 1 planned file for 'id < 150', got {len(planned_lt)}"
assert planned_lt[0].file.file_path.endswith(pq1_rel.replace("\\", "/"))
scan_lt = tbl.scan(row_filter="id < 150").to_arrow().sort_by("id")
assert scan_lt.column("id").to_pylist() == [101, 102, 103]

# Float bounds pruning across NaN-containing Epoch 1 (proves NaN-excluded upper_bound=100.25 prunes Epoch 1)
planned_px = list(tbl.scan(row_filter="price > 150.0").plan_files())
assert len(planned_px) == 1, f"expected 1 planned file for 'price > 150.0', got {len(planned_px)}"
assert planned_px[0].file.file_path.endswith(pq2_rel.replace("\\", "/"))

planned_empty = list(tbl.scan(row_filter="id > 999").plan_files())
assert len(planned_empty) == 0, f"expected 0 planned files for 'id > 999', got {len(planned_empty)}"

# Verify additional rich types table (Boolean, Decimal128, Date64->Date32, timestamptz)
io_props = {"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"} if file_io_used != "PyArrowFileIO" else {}
rich_tbl = StaticTable.from_metadata(rich_v1_meta_path.as_uri(), properties=io_props)
rich_arrow = rich_tbl.scan().to_arrow().sort_by("id")
assert rich_arrow.num_rows == 3
assert rich_arrow.column("flag").to_pylist() == [True, False, True]
assert rich_arrow.column("amount").to_pylist() == [
    decimal.Decimal("-1.29"), decimal.Decimal("0.00"), decimal.Decimal("1.28")
]
assert rich_arrow.column("trade_date").to_pylist() == [
    datetime.date(1970, 1, 1), datetime.date(1970, 1, 2), datetime.date(1970, 1, 3)
]
assert rich_arrow.column("ts_utc").cast(pa.int64()).to_pylist() == [
    1_700_000_000_000_000, 1_700_000_001_000_000, 1_700_000_002_000_000
]

report = {
    "duckdb_version": duckdb.__version__,
    "pyarrow_version": pa.__version__,
    "fastavro_version": fastavro.__version__,
    "pyiceberg_version": pyiceberg.__version__,
    "file_io_used": file_io_used,
    "parquet_e1_e2_pyarrow_duckdb": "PASS",
    "mode_a_snapshot_pyarrow_duckdb": "PASS",
    "fastavro_manifest_list_and_files": "PASS",
    "pyiceberg_full_scan_rows": full.num_rows,
    "pyiceberg_plan_id_gt_200": len(planned_gt),
    "pyiceberg_plan_id_lt_150": len(planned_lt),
    "pyiceberg_plan_price_gt_150": len(planned_px),
    "pyiceberg_plan_id_gt_999": len(planned_empty),
    "pyiceberg_rich_types_rows": rich_arrow.num_rows,
}
print("INTEROP_V2_PASS=" + json.dumps(report, ensure_ascii=False))
"#;

    let out = Command::new("uv")
        .args([
            "run",
            "--cache-dir",
            uv_cache.to_str().unwrap(),
            "--with",
            "duckdb",
            "--with",
            "pyarrow",
            "--with",
            "fastavro",
            "--with",
            "pyiceberg",
            "python",
            "-c",
            py_script,
            iceberg_dir.to_str().unwrap(),
            &r1.data_file_path,
            &r2.data_file_path,
            &r1.manifest_file_path,
            &r2.manifest_file_path,
            &r2.manifest_list_path,
            &r1.snapshot_id.to_string(),
            &r2.snapshot_id.to_string(),
            mode_a_path.to_str().unwrap(),
            rich_dir.to_str().unwrap(),
        ])
        .output()
        .expect("failed to execute `uv run` with duckdb + pyarrow + fastavro + pyiceberg");

    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    println!("{stdout}");
    assert!(
        out.status.success(),
        "external DuckDB/PyArrow/fastavro/PyIceberg interop failed:\nSTDOUT:\n{stdout}\nSTDERR:\n{stderr}"
    );
    assert!(
        stdout.contains("INTEROP_V2_PASS="),
        "missing INTEROP_V2_PASS in stdout:\n{stdout}"
    );
}
