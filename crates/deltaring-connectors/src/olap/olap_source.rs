//! StarRocks / Apache Doris Multi-FE Parallel Split Source (`olap::olap_source`)
//! & Dynamic Date-Partition Extraction Helpers.

use std::collections::BTreeSet;

use arrow_array::{
    Array, Date32Array, Date64Array, RecordBatch, StringArray, StringViewArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use arrow_schema::{DataType, TimeUnit};

use crate::error::LakehouseError;

/// Extracts distinct sorted epoch-day keys from a batch's date/timestamp/ISO-string partition column.
pub fn extract_batch_date_days(batch: &RecordBatch, column: &str) -> Result<Vec<i64>, LakehouseError> {
    let idx = batch.schema().index_of(column).map_err(|_| {
        LakehouseError::InvalidInput(format!("partition column '{column}' missing from batch"))
    })?;
    let col = batch.column(idx);
    let mut days = BTreeSet::new();
    for r in 0..batch.num_rows() {
        if col.is_null(r) { continue; }
        let d = match col.data_type() {
            DataType::Date32 => i64::from(col.as_any().downcast_ref::<Date32Array>().unwrap().value(r)),
            DataType::Date64 => col.as_any().downcast_ref::<Date64Array>().unwrap().value(r).div_euclid(86_400_000),
            DataType::Timestamp(TimeUnit::Second, _) => col.as_any().downcast_ref::<TimestampSecondArray>().unwrap().value(r).div_euclid(86_400),
            DataType::Timestamp(TimeUnit::Millisecond, _) => col.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap().value(r).div_euclid(86_400_000),
            DataType::Timestamp(TimeUnit::Microsecond, _) => col.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(r).div_euclid(86_400_000_000),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => col.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().value(r).div_euclid(86_400_000_000_000),
            DataType::Utf8 => parse_iso_date_days(col.as_any().downcast_ref::<StringArray>().unwrap().value(r))?,
            DataType::Utf8View => parse_iso_date_days(col.as_any().downcast_ref::<StringViewArray>().unwrap().value(r))?,
            other => return Err(LakehouseError::InvalidInput(format!("unsupported date partition type {other:?}"))),
        };
        days.insert(d);
    }
    Ok(days.into_iter().collect())
}

fn parse_iso_date_days(raw: &str) -> Result<i64, LakehouseError> {
    let s = raw.trim();
    if s.len() < 10 || s.as_bytes()[4] != b'-' || s.as_bytes()[7] != b'-' {
        return Err(LakehouseError::InvalidInput(format!("invalid ISO date '{raw}'")));
    }
    let (Some(ys), Some(ms), Some(ds)) = (s.get(0..4), s.get(5..7), s.get(8..10)) else {
        return Err(LakehouseError::InvalidInput(format!("invalid ISO date '{raw}'")));
    };
    let (y, m, d): (i64, u32, u32) = (
        ys.parse().map_err(|_| LakehouseError::InvalidInput(format!("bad year in '{raw}'")))?,
        ms.parse().map_err(|_| LakehouseError::InvalidInput(format!("bad month in '{raw}'")))?,
        ds.parse().map_err(|_| LakehouseError::InvalidInput(format!("bad day in '{raw}'")))?,
    );
    if !(1..=12).contains(&m) {
        return Err(LakehouseError::InvalidInput(format!("invalid month {m} in ISO date '{raw}'")));
    }
    let is_leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let max_day = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => if is_leap { 29 } else { 28 },
        _ => 0,
    };
    if d == 0 || d > max_day {
        return Err(LakehouseError::InvalidInput(format!("invalid day {d} in ISO date '{raw}'")));
    }
    let y_adj = y - i64::from(m <= 2);
    let era = y_adj.div_euclid(400);
    let yoe = y_adj.rem_euclid(400) as u64;
    let mp = if m > 2 { m - 3 } else { m + 9 } as u64;
    let doy = (153 * mp + 2) / 5 + u64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Ok(era * 146_097 + doe as i64 - 719_468)
}

pub(crate) fn olap_civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    (y + i64::from(m <= 2), m, d)
}

#[cfg(feature = "mysql")]
mod mysql_fe {
    use std::sync::Arc;
    use std::time::Duration;

    use deltaring_connector::{
        ConnectorError, NamespaceFilter, OpaqueCursor, SourceCapabilities, SourceMetadata,
        SplitCursor, SplitDesc, SplitEnumerator, SplitReader, TableId, TableSpec, TlsConfigSpec,
    };
    use deltaring_core::{deterministic_hash64, DeltaBatch};
    use serde::{Deserialize, Serialize};

    use crate::mysql::{
        MysqlCatalogSplitAdapter, MysqlClientConfig, MysqlColumnarTextBuilder, MysqlRowStreamIter,
        MysqlWireClient,
    };

    /// Parses `"host:port"` (defaulting to port 9030) and connects across a list of FE MySQL endpoints
    /// with automatic dead-FE -> live-FE failover.
    pub fn connect_fe_mysql_with_failover(
        primary_addr: &str, failover_addrs: &[String], user: &str, password: Option<&str>,
        database: Option<&str>, connect_timeout: Duration, io_timeout: Duration,
    ) -> Result<MysqlWireClient, ConnectorError> {
        connect_fe_mysql_with_failover_tls(
            primary_addr, failover_addrs, user, password, database, connect_timeout, io_timeout, None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn connect_fe_mysql_with_failover_tls(
        primary_addr: &str, failover_addrs: &[String], user: &str, password: Option<&str>,
        database: Option<&str>, connect_timeout: Duration, io_timeout: Duration, tls: Option<&TlsConfigSpec>,
    ) -> Result<MysqlWireClient, ConnectorError> {
        let mut addrs = vec![primary_addr.trim().to_string()];
        for a in failover_addrs {
            let t = a.trim().to_string();
            if !t.is_empty() && !addrs.contains(&t) { addrs.push(t); }
        }
        let mut last_err = String::new();
        for addr in &addrs {
            let (host, port) = split_host_port(addr, 9030)?;
            let mut cfg = MysqlClientConfig::new(host, port, user, database.map(str::to_string));
            (cfg.auth_credential, cfg.connect_timeout, cfg.io_timeout, cfg.tls) =
                (password.map(str::to_string), connect_timeout, io_timeout, tls.cloned());
            match MysqlWireClient::connect(&cfg) {
                Ok(client) => return Ok(client),
                Err(e) => last_err = format!("{addr}: {e}"),
            }
        }
        Err(ConnectorError::Transport(format!("all StarRocks/Doris FE MySQL endpoints failed ({last_err})")))
    }

    fn split_host_port(raw: &str, default_port: u16) -> Result<(String, u16), ConnectorError> {
        let s = raw.trim().strip_prefix("mysql://").unwrap_or_else(|| raw.trim());
        crate::tcp_util::split_host_port(s, default_port)
            .map_err(|e| ConnectorError::InvalidInput(format!("invalid FE MySQL address '{raw}': {e}")))
    }

    fn default_olap_batch_rows() -> usize { 4096 }

    #[derive(Serialize, Deserialize)]
    struct OlapPartitionSplit {
        partition_name: String,
        #[serde(default = "default_olap_batch_rows")]
        target_rows: usize,
    }

    /// Tagged mode-sticky split cursor for [`OlapParallelSource`].
    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    pub enum OlapSplitCursor {
        Partition { last_partition: String },
        Fallback { inner: Vec<u8> },
    }

    struct OlapPartitionBatchIter<'a> {
        rows: MysqlRowStreamIter<'a>,
        builder: MysqlColumnarTextBuilder,
        done: bool,
    }

    impl Iterator for OlapPartitionBatchIter<'_> {
        type Item = Result<DeltaBatch, ConnectorError>;

        fn next(&mut self) -> Option<Self::Item> {
            if self.done { return None; }
            loop {
                match self.rows.next_row_with(|cells| {
                    self.builder.push_row(cells).map_err(|e| ConnectorError::Transport(format!("OLAP decode rows failed: {e}")))
                }) {
                    Ok(Some(Some(qb))) => return Some(Ok(qb)),
                    Ok(Some(None)) => continue,
                    Ok(None) => {
                        self.done = true;
                        return self.builder.flush_batch()
                            .map_err(|e| ConnectorError::Transport(format!("OLAP decode rows failed: {e}")))
                            .transpose();
                    }
                    Err(e) => { self.done = true; return Some(Err(e)); }
                }
            }
        }
    }

    /// Parallel split reader for StarRocks / Apache Doris over FE MySQL port (9030) with multi-FE failover.
    /// Enumerates partition-level parallel splits via `SHOW PARTITIONS` when present, falling back
    /// seamlessly to [`MysqlCatalogSplitAdapter`] PK cursor splits.
    pub struct OlapParallelSource {
        adapter: MysqlCatalogSplitAdapter<MysqlWireClient>,
        partition_client: MysqlWireClient,
        pipeline_id: u32,
    }

    impl OlapParallelSource {
        #[allow(clippy::too_many_arguments)]
        pub fn connect(
            primary_addr: &str, failover_addrs: &[String], user: &str, password: Option<&str>,
            database: &str, pipeline_id: u32, connect_timeout: Duration, io_timeout: Duration,
        ) -> Result<Self, ConnectorError> {
            Self::connect_with_tls(
                primary_addr, failover_addrs, user, password, database, pipeline_id, connect_timeout, io_timeout, None,
            )
        }

        #[allow(clippy::too_many_arguments)]
        pub fn connect_with_tls(
            primary_addr: &str, failover_addrs: &[String], user: &str, password: Option<&str>,
            database: &str, pipeline_id: u32, connect_timeout: Duration, io_timeout: Duration, tls: Option<&TlsConfigSpec>,
        ) -> Result<Self, ConnectorError> {
            let c1 = connect_fe_mysql_with_failover_tls(primary_addr, failover_addrs, user, password, Some(database), connect_timeout, io_timeout, tls)?;
            let c2 = connect_fe_mysql_with_failover_tls(primary_addr, failover_addrs, user, password, Some(database), connect_timeout, io_timeout, tls)?;
            let adapter = MysqlCatalogSplitAdapter::new(c1, pipeline_id, 1).with_consistent_snapshot(false);
            Ok(Self { adapter, partition_client: c2, pipeline_id })
        }

        fn ensure_partition_client_open(&mut self) -> Result<(), ConnectorError> {
            if self.partition_client.is_closed() {
                self.partition_client.reconnect()
                    .map_err(|e| ConnectorError::Transport(format!("OLAP partition client reconnect failed: {e}")))?;
            }
            Ok(())
        }

        fn discover_partitions(&mut self, table: &TableId) -> Result<Vec<String>, ConnectorError> {
            self.ensure_partition_client_open()?;
            let sql = format!("SHOW PARTITIONS FROM `{}`.`{}`", table.namespace.replace('`', "``"), table.name.replace('`', "``"));
            let qr = match self.partition_client.query(&sql) {
                Ok(qr) => qr,
                Err(e) if e.to_string().to_ascii_lowercase().contains("not partitioned") => return Ok(Vec::new()),
                Err(e) => return Err(ConnectorError::Transport(format!("OLAP SHOW PARTITIONS failed for '{table}': {e}"))),
            };
            let name_idx = qr.columns.iter().position(|c| c.name.eq_ignore_ascii_case("PartitionName")).unwrap_or(1);
            let mut parts: Vec<String> = qr.rows.iter()
                .filter_map(|row| row.get(name_idx).and_then(Option::as_deref).and_then(|b| std::str::from_utf8(b).ok()))
                .map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect();
            parts.sort();
            parts.dedup();
            Ok(parts)
        }

        fn make_partition_split(part: String, target_rows: usize) -> Result<(SplitDesc, SplitCursor), ConnectorError> {
            let split_id = deterministic_hash64(part.as_bytes());
            let payload = serde_json::to_vec(&OlapPartitionSplit { partition_name: part.clone(), target_rows: target_rows.max(1) })
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            let cur = serde_json::to_vec(&OlapSplitCursor::Partition { last_partition: part })
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            Ok((SplitDesc { split_id, payload }, SplitCursor(cur)))
        }

        fn next_fallback_split(
            &mut self, spec: &TableSpec, inner: Option<&SplitCursor>, target_rows: usize,
        ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
            match self.adapter.next_split(spec, inner, target_rows)? {
                Some((desc, next_inner)) => {
                    let wrapped = serde_json::to_vec(&OlapSplitCursor::Fallback { inner: next_inner.0 })
                        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
                    Ok(Some((desc, SplitCursor(wrapped))))
                }
                None => Ok(None),
            }
        }
    }

    impl SourceMetadata for OlapParallelSource {
        fn capabilities(&self) -> SourceCapabilities {
            SourceCapabilities {
                supports_cdc: false, supports_exported_snapshot: false,
                emits_full_before_image: false, emits_unchanged_large_cols: true,
            }
        }
        fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { self.adapter.list_tables(filter) }
        fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> { self.adapter.table_spec(table) }
    }

    impl SplitEnumerator for OlapParallelSource {
        fn next_split(
            &mut self, spec: &TableSpec, cursor: Option<&SplitCursor>, target_rows: usize,
        ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
            match cursor {
                Some(raw) => {
                    let parsed: OlapSplitCursor = serde_json::from_slice(&raw.0)
                        .map_err(|e| ConnectorError::Protocol(format!("bad OLAP SplitCursor: {e}")))?;
                    match parsed {
                        OlapSplitCursor::Partition { last_partition } => {
                            let parts = self.discover_partitions(&spec.id)?;
                            match parts.into_iter().find(|p| p.as_str() > last_partition.as_str()) {
                                Some(next_part) => Self::make_partition_split(next_part, target_rows).map(Some),
                                None => Ok(None),
                            }
                        }
                        OlapSplitCursor::Fallback { inner } => {
                            let inner_cur = SplitCursor(inner);
                            self.next_fallback_split(spec, Some(&inner_cur), target_rows)
                        }
                    }
                }
                None => {
                    let parts = self.discover_partitions(&spec.id)?;
                    if parts.len() > 1 {
                        return Self::make_partition_split(parts.into_iter().next().expect("len>1"), target_rows).map(Some);
                    }
                    self.next_fallback_split(spec, None, target_rows)
                }
            }
        }

        fn incremental_high_water(&mut self, table: &TableId) -> Result<Option<OpaqueCursor>, ConnectorError> {
            self.adapter.incremental_high_water(table)
        }
    }

    impl SplitReader for OlapParallelSource {
        fn read_split(
            &mut self, spec: &TableSpec, split: &SplitDesc,
        ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
            if let Ok(ps) = serde_json::from_slice::<OlapPartitionSplit>(&split.payload) {
                self.ensure_partition_client_open()?;
                let cols = spec.schema.fields().iter()
                    .map(|f| format!("`{}`", f.name().replace('`', "``")))
                    .collect::<Vec<_>>().join(", ");
                let sql = format!(
                    "SELECT {cols} FROM `{}`.`{}` PARTITION(`{}`)",
                    spec.id.namespace.replace('`', "``"), spec.id.name.replace('`', "``"), ps.partition_name.replace('`', "``")
                );
                let rows = self.partition_client.query_rows_iter(&sql)
                    .map_err(|e| ConnectorError::Transport(format!("OLAP partition read failed: {e}")))?;
                let builder = MysqlColumnarTextBuilder::new(
                    Arc::clone(&spec.schema), ps.target_rows.max(1), self.pipeline_id, 1, split.split_id.saturating_add(1),
                );
                return Ok(Box::new(OlapPartitionBatchIter { rows, builder, done: false }));
            }
            self.adapter.read_split(spec, split)
        }
    }
}

#[cfg(feature = "mysql")]
pub use mysql_fe::{
    connect_fe_mysql_with_failover, connect_fe_mysql_with_failover_tls, OlapParallelSource,
    OlapSplitCursor,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_iso_date_days_validates_civil_bounds_and_leap_years() {
        assert_eq!(parse_iso_date_days("1970-01-01").unwrap(), 0);
        assert_eq!(parse_iso_date_days("2024-02-29").unwrap(), 19_782);
        assert!(parse_iso_date_days("2025-02-29").is_err(), "non-leap Feb 29 must fail");
        assert!(parse_iso_date_days("2026-00-10").is_err(), "month 0 must fail");
        assert!(parse_iso_date_days("2026-13-01").is_err(), "month 13 must fail");
        assert!(parse_iso_date_days("2026-01-00").is_err(), "day 0 must not underflow");
        assert!(parse_iso_date_days("2026-04-31").is_err(), "April 31 must fail");
        assert!(parse_iso_date_days("2026/01/01").is_err(), "bad separators must fail");
    }
}
