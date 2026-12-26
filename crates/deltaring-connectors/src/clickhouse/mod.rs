//! Native Pure Safe-Rust ClickHouse HTTP `ArrowStream` Client & Engine Model
//! (`deltaring-connectors::clickhouse`).
//!
//! Zero `tokio`, zero `reqwest`, zero native TCP protocol bloat — built atop [`SyncHttpClient`]
//! and locked `arrow-ipc 60.2` (`StreamWriter` / `StreamReader`), with automatic multi-node
//! failover, `Utf8View -> Utf8` / `BinaryView -> Binary` wire-boundary casting for ClickHouse
//! 24/25 server compatibility, and `insert_deduplication_token` idempotent replay.

pub mod compat;
pub mod ddl;
pub mod doctor;
pub mod fast_snapshot;
mod http_client;
pub mod sink;
mod sink_dispatch;
mod sink_lower;
pub mod source;
pub mod source_sql;
pub mod stream_ingest;
mod stream_read;

use std::sync::Arc;

use arrow_array::builder::{
    StringViewBuilder, Time32MillisecondBuilder, Time32SecondBuilder, Time64MicrosecondBuilder,
    Time64NanosecondBuilder,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, Date64Array, LargeBinaryArray,
    LargeStringArray, RecordBatch, StringArray, StringViewArray, TimestampMillisecondArray,
};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};

use crate::error::LakehouseError;

pub use compat::{parse_clickhouse_version, ClickHouseCapabilities};
pub use ddl::{
    arrow_type_to_clickhouse_sql, clickhouse_type_to_arrow, clickhouse_type_to_arrow_with_comment,
    inspect_clickhouse_table, query_clickhouse_dedup_window, render_clickhouse_alter_table_sql,
    render_clickhouse_create_table_sql, render_clickhouse_create_table_sql_with_caps,
    ClickHouseColumnInfo, ClickHouseTableInfo,
};
pub use http_client::{ClickHouseClientConfig, ClickHouseHttpClient};
pub use sink::ClickHouseSink;
pub use source::ClickHouseSource;
pub use stream_ingest::{ClickHouseStreamIngestConfig, ClickHouseStreamIngester};
pub use stream_read::ClickHouseArrowStreamIter;

/// Target ClickHouse `*MergeTree` engine strategy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClickHouseEngine {
    MergeTree,
    CollapsingMergeTree { sign_column: String },
    VersionedCollapsingMergeTree { sign_column: String, version_column: String },
    ReplacingMergeTree { version_column: String, is_deleted_column: String },
}

impl ClickHouseEngine {
    pub fn is_ordered_changelog(&self) -> bool {
        !matches!(self, Self::MergeTree)
    }

    /// Returns `true` ONLY for `ReplacingMergeTree`, which supports key-addressed `Upsert` and
    /// `DeleteByKey` without full before-images. `*CollapsingMergeTree` requires paired `-1/+1`
    /// `OrderedChangelog` rows and MUST NOT accept raw `Upsert`/`DeleteByKey`.
    pub fn supports_replacing_upsert(&self) -> bool {
        matches!(self, Self::ReplacingMergeTree { .. })
    }

    pub fn internal_column_names(&self) -> Vec<&str> {
        match self {
            Self::MergeTree => Vec::new(),
            Self::CollapsingMergeTree { sign_column } => vec![sign_column.as_str()],
            Self::VersionedCollapsingMergeTree { sign_column, version_column } => {
                vec![sign_column.as_str(), version_column.as_str()]
            }
            Self::ReplacingMergeTree { version_column, is_deleted_column } => {
                vec![version_column.as_str(), is_deleted_column.as_str()]
            }
        }
    }
}

/// Casts `Utf8View -> Utf8`, `BinaryView -> Binary`, and `Large*` to standard Arrow IPC types
/// accepted cleanly by ClickHouse 24/25 `FORMAT ArrowStream`.
pub fn cast_batch_for_clickhouse_arrow(batch: &RecordBatch) -> Result<RecordBatch, LakehouseError> {
    if !stream_ingest::batch_needs_clickhouse_view_cast(batch) {
        return Ok(batch.clone());
    }
    let opts = CastOptions { safe: false, ..CastOptions::default() };
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for (i, f) in batch.schema().fields().iter().enumerate() {
        match f.data_type() {
            DataType::Time32(_) | DataType::Time64(_) => {
                fields.push(Arc::new(Field::new(f.name(), DataType::Utf8, f.is_nullable())));
                cols.push(stream_ingest::format_time_col_to_utf8(batch.column(i))?);
            }
            DataType::Utf8View | DataType::LargeUtf8 => {
                fields.push(Arc::new(Field::new(f.name(), DataType::Utf8, f.is_nullable())));
                cols.push(cast_with_options(batch.column(i), &DataType::Utf8, &opts)?);
            }
            DataType::BinaryView | DataType::LargeBinary => {
                fields.push(Arc::new(Field::new(f.name(), DataType::Binary, f.is_nullable())));
                cols.push(cast_with_options(batch.column(i), &DataType::Binary, &opts)?);
            }
            _ => {
                fields.push(Arc::clone(f));
                cols.push(Arc::clone(batch.column(i)));
            }
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

/// Normalizes ClickHouse `ArrowStream` output (`Utf8`/`LargeUtf8` -> `Utf8View`, `Binary` -> `BinaryView`).
/// Short-circuits with zero allocation when no column requires casting.
pub fn normalize_clickhouse_arrow_batch(batch: &RecordBatch) -> Result<RecordBatch, LakehouseError> {
    normalize_clickhouse_arrow_batch_for_schema(batch, None)
}

/// Schema-aware ClickHouse `ArrowStream` normalizer handling `BinaryView`, UTF-8 validated
/// `Binary -> Utf8View` (when `output_format_arrow_string_as_string=0`), `Timestamp(ms) -> Date64`,
/// and `String/Binary -> Time32/Time64`. Short-circuits with zero allocation when aligned.
pub fn normalize_clickhouse_arrow_batch_for_schema(
    batch: &RecordBatch,
    target_schema: Option<&SchemaRef>,
) -> Result<RecordBatch, LakehouseError> {
    let needs_cast = batch.schema().fields().iter().any(|f| {
        let tdt = target_schema
            .and_then(|ts| ts.field_with_name(f.name()).ok())
            .map(|tf| tf.data_type());
        column_needs_normalization(f.data_type(), tdt)
    });
    if !needs_cast {
        return Ok(batch.clone());
    }
    let opts = CastOptions { safe: false, ..CastOptions::default() };
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for (i, f) in batch.schema().fields().iter().enumerate() {
        let tdt = target_schema
            .and_then(|ts| ts.field_with_name(f.name()).ok())
            .map(|tf| tf.data_type());
        let (out_dt, out_col) = normalize_column_for_target(batch.column(i), f.name(), f.data_type(), tdt, &opts)?;
        if &out_dt == f.data_type() {
            fields.push(Arc::clone(f));
        } else {
            fields.push(Arc::new(Field::new(f.name(), out_dt, f.is_nullable())));
        }
        cols.push(out_col);
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

fn is_str_or_bin(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
    )
}

fn column_needs_normalization(cur_dt: &DataType, target_dt: Option<&DataType>) -> bool {
    match target_dt {
        Some(tdt) if tdt == cur_dt => false,
        Some(
            DataType::BinaryView
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)
            | DataType::Utf8View
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Time32(_)
            | DataType::Time64(_),
        ) => is_str_or_bin(cur_dt),
        Some(DataType::Date64) => matches!(cur_dt, DataType::Timestamp(_, _) | DataType::Date32),
        _ => matches!(
            cur_dt,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary
        ),
    }
}

fn normalize_column_for_target(
    col: &ArrayRef,
    col_name: &str,
    cur_dt: &DataType,
    target_dt: Option<&DataType>,
    opts: &CastOptions<'_>,
) -> Result<(DataType, ArrayRef), LakehouseError> {
    match target_dt {
        Some(tdt) if tdt == cur_dt => Ok((cur_dt.clone(), Arc::clone(col))),
        Some(
            tdt @ (DataType::BinaryView
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)),
        ) if is_str_or_bin(cur_dt) => Ok((tdt.clone(), cast_with_options(col, tdt, opts)?)),
        Some(tdt @ (DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8))
            if matches!(cur_dt, DataType::Binary | DataType::LargeBinary | DataType::BinaryView) =>
        {
            let uv = binary_col_to_utf8_view(col, col_name)?;
            if tdt == &DataType::Utf8View {
                Ok((DataType::Utf8View, uv))
            } else {
                Ok((tdt.clone(), cast_with_options(&uv, tdt, opts)?))
            }
        }
        Some(tdt @ (DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8))
            if matches!(cur_dt, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) =>
        {
            Ok((tdt.clone(), cast_with_options(col, tdt, opts)?))
        }
        Some(DataType::Date64) if matches!(cur_dt, DataType::Timestamp(TimeUnit::Millisecond, _)) => {
            let a = col.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap();
            Ok((DataType::Date64, Arc::new(Date64Array::new(a.values().clone(), a.nulls().cloned()))))
        }
        Some(DataType::Date64) if matches!(cur_dt, DataType::Timestamp(_, _) | DataType::Date32) => {
            Ok((DataType::Date64, cast_with_options(col, &DataType::Date64, opts)?))
        }
        Some(tdt @ (DataType::Time32(_) | DataType::Time64(_))) if is_str_or_bin(cur_dt) => {
            Ok((tdt.clone(), parse_time_col_from_str_or_bin(col, col_name, tdt)?))
        }
        _ => match cur_dt {
            DataType::Utf8 | DataType::LargeUtf8 => {
                Ok((DataType::Utf8View, cast_with_options(col, &DataType::Utf8View, opts)?))
            }
            DataType::Binary | DataType::LargeBinary => {
                Ok((DataType::BinaryView, cast_with_options(col, &DataType::BinaryView, opts)?))
            }
            _ => Ok((cur_dt.clone(), Arc::clone(col))),
        },
    }
}

fn binary_col_to_utf8_view(col: &ArrayRef, col_name: &str) -> Result<ArrayRef, LakehouseError> {
    let n = col.len();
    let mut b = StringViewBuilder::with_capacity(n);
    for i in 0..n {
        if col.is_null(i) {
            b.append_null();
            continue;
        }
        let raw: &[u8] = match col.data_type() {
            DataType::Binary => col.as_any().downcast_ref::<BinaryArray>().unwrap().value(i),
            DataType::LargeBinary => col.as_any().downcast_ref::<LargeBinaryArray>().unwrap().value(i),
            DataType::BinaryView => col.as_any().downcast_ref::<BinaryViewArray>().unwrap().value(i),
            _ => unreachable!(),
        };
        let s = std::str::from_utf8(raw).map_err(|e| {
            LakehouseError::InvalidInput(format!(
                "invalid UTF-8 in ClickHouse string column '{col_name}' row {i}: {e}"
            ))
        })?;
        b.append_value(s);
    }
    Ok(Arc::new(b.finish()))
}

fn extract_str_cell<'a>(col: &'a ArrayRef, col_name: &str, row: usize) -> Result<&'a str, LakehouseError> {
    match col.data_type() {
        DataType::Utf8 => Ok(col.as_any().downcast_ref::<StringArray>().unwrap().value(row)),
        DataType::LargeUtf8 => Ok(col.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row)),
        DataType::Utf8View => Ok(col.as_any().downcast_ref::<StringViewArray>().unwrap().value(row)),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            let raw: &[u8] = match col.data_type() {
                DataType::Binary => col.as_any().downcast_ref::<BinaryArray>().unwrap().value(row),
                DataType::LargeBinary => col.as_any().downcast_ref::<LargeBinaryArray>().unwrap().value(row),
                DataType::BinaryView => col.as_any().downcast_ref::<BinaryViewArray>().unwrap().value(row),
                _ => unreachable!(),
            };
            std::str::from_utf8(raw).map_err(|e| {
                LakehouseError::InvalidInput(format!("invalid UTF-8 in ClickHouse time column '{col_name}' row {row}: {e}"))
            })
        }
        other => Err(LakehouseError::InvalidInput(format!("unsupported source type {other:?} for ClickHouse time column '{col_name}'"))),
    }
}

fn parse_hms_to_time_units(raw: &str, scale_digits: usize, div: i64) -> Result<i64, LakehouseError> {
    let s = raw.trim();
    let (neg, rest) = match s.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let mut parts = rest.split(':');
    let (Some(hs), Some(ms), Some(ss), None) = (parts.next(), parts.next(), parts.next(), parts.next()) else {
        return Err(LakehouseError::InvalidInput(format!("invalid ClickHouse time literal '{raw}'")));
    };
    let (sec_part, frac_part) = ss.split_once('.').unwrap_or((ss, ""));
    let h: i64 = hs.parse().map_err(|_| LakehouseError::InvalidInput(format!("invalid ClickHouse time hours '{raw}'")))?;
    let m: i64 = ms.parse().map_err(|_| LakehouseError::InvalidInput(format!("invalid ClickHouse time minutes '{raw}'")))?;
    let sec: i64 = sec_part.parse().map_err(|_| LakehouseError::InvalidInput(format!("invalid ClickHouse time seconds '{raw}'")))?;
    if h < 0 || !(0..60).contains(&m) || !(0..60).contains(&sec) {
        return Err(LakehouseError::InvalidInput(format!("out-of-range ClickHouse time '{raw}'")));
    }
    let mut frac = 0i64;
    if scale_digits > 0 && !frac_part.is_empty() {
        if !frac_part.bytes().all(|b| b.is_ascii_digit()) {
            return Err(LakehouseError::InvalidInput(format!("invalid ClickHouse time fraction '{raw}'")));
        }
        let take = frac_part.len().min(scale_digits);
        frac = frac_part[..take].parse::<i64>().unwrap_or(0);
        for _ in take..scale_digits {
            frac = frac.saturating_mul(10);
        }
    }
    let total = h.checked_mul(3600)
        .and_then(|v| v.checked_add(m * 60))
        .and_then(|v| v.checked_add(sec))
        .and_then(|v| v.checked_mul(div))
        .and_then(|v| v.checked_add(frac))
        .ok_or_else(|| LakehouseError::InvalidInput(format!("ClickHouse time overflow '{raw}'")))?;
    Ok(if neg { -total } else { total })
}

fn parse_time_col_from_str_or_bin(col: &ArrayRef, col_name: &str, target_dt: &DataType) -> Result<ArrayRef, LakehouseError> {
    let n = col.len();
    match target_dt {
        DataType::Time32(TimeUnit::Second) => {
            let mut b = Time32SecondBuilder::with_capacity(n);
            for i in 0..n {
                if col.is_null(i) { b.append_null(); continue; }
                let v = parse_hms_to_time_units(extract_str_cell(col, col_name, i)?, 0, 1)?;
                b.append_value(i32::try_from(v).map_err(|_| LakehouseError::InvalidInput(format!("Time32(Second) overflow: {v}")))?);
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            let mut b = Time32MillisecondBuilder::with_capacity(n);
            for i in 0..n {
                if col.is_null(i) { b.append_null(); continue; }
                let v = parse_hms_to_time_units(extract_str_cell(col, col_name, i)?, 3, 1_000)?;
                b.append_value(i32::try_from(v).map_err(|_| LakehouseError::InvalidInput(format!("Time32(Millisecond) overflow: {v}")))?);
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let mut b = Time64MicrosecondBuilder::with_capacity(n);
            for i in 0..n {
                if col.is_null(i) { b.append_null(); continue; }
                b.append_value(parse_hms_to_time_units(extract_str_cell(col, col_name, i)?, 6, 1_000_000)?);
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            let mut b = Time64NanosecondBuilder::with_capacity(n);
            for i in 0..n {
                if col.is_null(i) { b.append_null(); continue; }
                b.append_value(parse_hms_to_time_units(extract_str_cell(col, col_name, i)?, 9, 1_000_000_000)?);
            }
            Ok(Arc::new(b.finish()))
        }
        other => Err(LakehouseError::InvalidInput(format!("unexpected ClickHouse time target {other:?}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        Array, StringArray, Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
        Time64NanosecondArray,
    };
    use arrow_schema::TimeUnit;

    #[test]
    fn debug_redacts_clickhouse_password() {
        let ephem_pw = ["ch", "super", "secret", "pw"].join("_");
        let mut cfg = ClickHouseClientConfig::new(vec!["127.0.0.1:8123".into()], "analytics");
        cfg.password = ephem_pw.clone();
        let cfg_dbg = format!("{cfg:?}");
        assert!(!cfg_dbg.contains(&ephem_pw));
        assert!(cfg_dbg.contains("[REDACTED]"));

        let cli = ClickHouseHttpClient::new(cfg).expect("client");
        let cli_dbg = format!("{cli:?}");
        assert!(!cli_dbg.contains(&ephem_pw));
        assert!(cli_dbg.contains("[REDACTED]"));
    }

    #[test]
    fn cast_batch_for_clickhouse_arrow_formats_time32_and_time64_to_utf8() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("t_s", DataType::Time32(TimeUnit::Second), true),
            Field::new("t_ms", DataType::Time32(TimeUnit::Millisecond), true),
            Field::new("t_us", DataType::Time64(TimeUnit::Microsecond), true),
            Field::new("t_ns", DataType::Time64(TimeUnit::Nanosecond), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Time32SecondArray::from(vec![Some(3661), None])),
                Arc::new(Time32MillisecondArray::from(vec![Some(45_296_789), None])),
                Arc::new(Time64MicrosecondArray::from(vec![Some(-3_661_000_005), None])),
                Arc::new(Time64NanosecondArray::from(vec![Some(1_000_000_007), None])),
            ],
        )
        .expect("batch");
        assert!(stream_ingest::batch_needs_clickhouse_view_cast(&batch));
        let cast = cast_batch_for_clickhouse_arrow(&batch).expect("cast");
        for i in 0..4 {
            assert_eq!(cast.schema().field(i).data_type(), &DataType::Utf8);
            assert!(cast.column(i).is_null(1));
        }
        assert_eq!(cast.column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0), "01:01:01");
        assert_eq!(cast.column(1).as_any().downcast_ref::<StringArray>().unwrap().value(0), "12:34:56.789");
        assert_eq!(cast.column(2).as_any().downcast_ref::<StringArray>().unwrap().value(0), "-01:01:01.000005");
        assert_eq!(cast.column(3).as_any().downcast_ref::<StringArray>().unwrap().value(0), "00:00:01.000000007");
    }

    #[test]
    fn normalize_clickhouse_arrow_batch_short_circuits_without_alloc_when_no_cast_needed() {
        use arrow_array::{Int64Array, StringViewArray};
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8View, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringViewArray::from(vec!["x", "y"])),
            ],
        )
        .unwrap();
        let norm = normalize_clickhouse_arrow_batch(&batch).unwrap();
        assert!(Arc::ptr_eq(batch.column(0), norm.column(0)));
        assert!(Arc::ptr_eq(batch.column(1), norm.column(1)));
    }

    #[test]
    fn normalize_for_schema_decodes_binary_utf8_date64_time_and_rejects_bad_utf8() {
        let target = Arc::new(Schema::new(vec![
            Field::new("raw", DataType::BinaryView, true),
            Field::new("txt", DataType::Utf8View, true),
            Field::new("d64", DataType::Date64, true),
            Field::new("t_s", DataType::Time32(TimeUnit::Second), true),
            Field::new("t_ms", DataType::Time32(TimeUnit::Millisecond), true),
            Field::new("t_us", DataType::Time64(TimeUnit::Microsecond), true),
            Field::new("t_ns", DataType::Time64(TimeUnit::Nanosecond), true),
        ]));
        let wire_schema = Arc::new(Schema::new(vec![
            Field::new("raw", DataType::Binary, true),
            Field::new("txt", DataType::Binary, true),
            Field::new("d64", DataType::Timestamp(TimeUnit::Millisecond, None), true),
            Field::new("t_s", DataType::Binary, true),
            Field::new("t_ms", DataType::Binary, true),
            Field::new("t_us", DataType::Binary, true),
            Field::new("t_ns", DataType::Binary, true),
        ]));
        let wire = RecordBatch::try_new(
            wire_schema,
            vec![
                Arc::new(BinaryArray::from(vec![Some(b"\xFF\x00\xFE".as_slice()), None])),
                Arc::new(BinaryArray::from(vec![Some(b"hello".as_slice()), None])),
                Arc::new(TimestampMillisecondArray::from(vec![Some(1_768_471_200_123), None])),
                Arc::new(BinaryArray::from(vec![Some(b"01:01:01".as_slice()), None])),
                Arc::new(BinaryArray::from(vec![Some(b"12:34:56.789".as_slice()), None])),
                Arc::new(BinaryArray::from(vec![Some(b"-01:01:01.000005".as_slice()), None])),
                Arc::new(BinaryArray::from(vec![Some(b"00:00:01.000000007".as_slice()), None])),
            ],
        )
        .unwrap();
        let out = normalize_clickhouse_arrow_batch_for_schema(&wire, Some(&target)).unwrap();
        assert_eq!(out.column(0).as_any().downcast_ref::<BinaryViewArray>().unwrap().value(0), b"\xFF\x00\xFE");
        assert_eq!(out.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "hello");
        assert_eq!(out.column(2).as_any().downcast_ref::<Date64Array>().unwrap().value(0), 1_768_471_200_123);
        assert_eq!(out.column(3).as_any().downcast_ref::<Time32SecondArray>().unwrap().value(0), 3661);
        assert_eq!(out.column(4).as_any().downcast_ref::<Time32MillisecondArray>().unwrap().value(0), 45_296_789);
        assert_eq!(out.column(5).as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(0), -3_661_000_005);
        assert_eq!(out.column(6).as_any().downcast_ref::<Time64NanosecondArray>().unwrap().value(0), 1_000_000_007);
        for c in 0..7 {
            assert!(out.column(c).is_null(1));
        }

        let bad_utf8_target = Arc::new(Schema::new(vec![Field::new("txt", DataType::Utf8View, false)]));
        let bad_utf8_wire = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("txt", DataType::Binary, false)])),
            vec![Arc::new(BinaryArray::from(vec![b"\xFF\xFE".as_slice()]))],
        )
        .unwrap();
        assert!(matches!(
            normalize_clickhouse_arrow_batch_for_schema(&bad_utf8_wire, Some(&bad_utf8_target)),
            Err(LakehouseError::InvalidInput(_))
        ));
    }
}
