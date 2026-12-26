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

use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType, Field, Schema};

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
    let needs_cast = batch.schema().fields().iter().any(|f| {
        matches!(
            f.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary
        )
    });
    if !needs_cast {
        return Ok(batch.clone());
    }
    let opts = CastOptions { safe: false, ..CastOptions::default() };
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for (i, f) in batch.schema().fields().iter().enumerate() {
        let target_dt = match f.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 => Some(DataType::Utf8View),
            DataType::Binary | DataType::LargeBinary => Some(DataType::BinaryView),
            _ => None,
        };
        if let Some(dt) = target_dt {
            fields.push(Arc::new(Field::new(f.name(), dt.clone(), f.is_nullable())));
            cols.push(cast_with_options(batch.column(i), &dt, &opts)?);
        } else {
            fields.push(Arc::clone(f));
            cols.push(Arc::clone(batch.column(i)));
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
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
}
