//! Google BigQuery SQL Quoting, MERGE Deduplication, Unique Job IDs & Upload Helpers (`bigquery::sql`).

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_schema::TimeUnit;
use deltaring_connector::ConnectorError;
use deltaring_core::{civil_from_days, deterministic_hash64};

use crate::bigquery::types::{parse_bq_timestamp, BQ_STAGING_OP_COLUMN, BQ_STAGING_SEQ_COLUMN};

/// BigQuery / GCS resumable upload chunk granularity (`256 KiB`).
pub const BQ_RESUMABLE_CHUNK_GRANULARITY: usize = 256 * 1024;

/// Escapes a single BigQuery backtick-quoted identifier (`\` -> `\\` BEFORE `` ` `` -> `` \` ``).
pub(crate) fn esc_ident(name: &str) -> String {
    name.replace('\\', "\\\\").replace('`', "\\`")
}

/// Formats a fully-qualified BigQuery table reference with each segment quoted separately:
/// `` `{project}`.`{dataset}`.`{table}` ``.
pub(crate) fn fq_table(project: &str, dataset: &str, table: &str) -> String {
    format!("`{}`.`{}`.`{}`", esc_ident(project), esc_ident(dataset), esc_ident(table))
}

/// Generates a globally unique BigQuery `jobId` (nanosecond timestamp + PID + monotonic counter)
/// for non-epoch-idempotent source queries and DDL jobs so restarts never collide on `409`.
pub(crate) fn unique_bq_job_id(prefix: &str) -> String {
    static NONCE_SEQ: AtomicU64 = AtomicU64::new(1);
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos());
    let seq = NONCE_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    sanitize_bq_job_id(&format!("deltaring_{prefix}_{pid}_{nanos}_{seq}"))
}

pub(crate) fn sanitize_bq_job_id(label: &str) -> String {
    let mut out: String = label
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' })
        .collect();
    if out.is_empty() {
        out.push_str("deltaring_job");
    }
    out.truncate(1024);
    out
}

pub(crate) fn staging_table_for_label(txn_label: &str) -> String {
    let clean = sanitize_bq_job_id(txn_label).replace('-', "_");
    clean
        .strip_prefix("deltaring_")
        .map_or_else(|| format!("_deltaring_stg_{clean}"), |r| format!("_deltaring_stg_{r}"))
}

pub(crate) fn merge_job_id_for_label(txn_label: &str) -> String {
    let clean = sanitize_bq_job_id(txn_label);
    clean
        .strip_prefix("deltaring_")
        .map_or_else(|| format!("deltaring_m_{clean}"), |r| format!("deltaring_m_{r}"))
}

pub(crate) fn truncate_job_id_for_label(txn_label: &str) -> String {
    let clean = sanitize_bq_job_id(txn_label);
    let raw = clean
        .strip_prefix("deltaring_")
        .map_or_else(|| format!("deltaring_t_{clean}"), |r| format!("deltaring_t_{r}"));
    sanitize_bq_job_id(&raw)
}

/// Renders an atomic, deduplicating BigQuery `MERGE INTO` statement using `_dr_seq` last-write-wins
/// `QUALIFY ROW_NUMBER()` and null-safe `IS NOT DISTINCT FROM` PK matching.
pub(crate) fn build_merge_sql(
    target_fq: &str,
    staging_fq: &str,
    columns: &[String],
    pk_columns: &[String],
) -> String {
    let part_pks = pk_columns
        .iter()
        .map(|pk| format!("`{}`", esc_ident(pk)))
        .collect::<Vec<_>>()
        .join(", ");
    let on = pk_columns
        .iter()
        .map(|pk| format!("T.`{0}` IS NOT DISTINCT FROM S.`{0}`", esc_ident(pk)))
        .collect::<Vec<_>>()
        .join(" AND ");
    let non_pk: Vec<&String> = columns
        .iter()
        .filter(|c| !pk_columns.iter().any(|pk| pk.eq_ignore_ascii_case(c)))
        .collect();
    let upd = if non_pk.is_empty() {
        String::new()
    } else {
        let sets = non_pk
            .iter()
            .map(|c| format!("T.`{0}` = S.`{0}`", esc_ident(c)))
            .collect::<Vec<_>>()
            .join(", ");
        format!(" WHEN MATCHED THEN UPDATE SET {sets}")
    };
    let ins_c = columns
        .iter()
        .map(|c| format!("`{}`", esc_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let ins_v = columns
        .iter()
        .map(|c| format!("S.`{}`", esc_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "MERGE INTO {target_fq} AS T \
         USING (SELECT * FROM {staging_fq} QUALIFY ROW_NUMBER() OVER (PARTITION BY {part_pks} ORDER BY `{BQ_STAGING_SEQ_COLUMN}` DESC) = 1) AS S \
         ON {on} \
         WHEN MATCHED AND S.`{BQ_STAGING_OP_COLUMN}` < 0 THEN DELETE{upd} \
         WHEN NOT MATCHED AND S.`{BQ_STAGING_OP_COLUMN}` > 0 THEN INSERT ({ins_c}) VALUES ({ins_v})"
    )
}

/// Picks a collision-free randomized multipart boundary verified absent from both `meta` and `payload`.
pub(crate) fn pick_multipart_boundary(meta: &[u8], payload: &[u8]) -> String {
    static BOUNDARY_SEQ: AtomicU64 = AtomicU64::new(1);
    let mut salt = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos() as u64);
    let mut seed = [0u8; 24];
    loop {
        let seq = BOUNDARY_SEQ.fetch_add(1, Ordering::Relaxed);
        seed[..8].copy_from_slice(&salt.to_le_bytes());
        seed[8..16].copy_from_slice(&seq.to_le_bytes());
        seed[16..24].copy_from_slice(&(payload.len() as u64).to_le_bytes());
        let h = deterministic_hash64(&seed);
        let candidate = format!("deltaring_bq_{h:016x}_{seq:x}");
        let needle = candidate.as_bytes();
        if !bytes_contains(meta, needle) && !bytes_contains(payload, needle) {
            return candidate;
        }
        salt = salt.wrapping_add(0x9e37_79b9_7f4a_7c15);
    }
}

fn bytes_contains(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.len() >= needle.len() && haystack.windows(needle.len()).any(|w| w == needle)
}

/// Aligns a BigQuery resumable chunk size to a non-zero multiple of `256 KiB`.
pub(crate) fn align_resumable_chunk_bytes(bytes: usize) -> usize {
    let gran = BQ_RESUMABLE_CHUNK_GRANULARITY;
    if bytes <= gran { gran } else { (bytes / gran) * gran }
}

/// Parses a BigQuery `308 Resume Incomplete` `Range` header (`bytes=0-<inclusive_end>`) into
/// the next byte offset to upload. Missing `Range` means `0` bytes committed so far.
pub(crate) fn parse_resumable_range_next_offset(
    range_hdr: Option<&str>,
    sent_end: usize,
    total: usize,
) -> Result<usize, ConnectorError> {
    let Some(raw) = range_hdr.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(0);
    };
    let rest = if raw.as_bytes().get(..6).is_some_and(|b| b.eq_ignore_ascii_case(b"bytes=")) {
        &raw[6..]
    } else {
        return Err(ConnectorError::Protocol(format!("invalid BigQuery 308 Range header '{raw}'")));
    };
    let (start_s, end_s) = rest
        .split_once('-')
        .ok_or_else(|| ConnectorError::Protocol(format!("malformed BigQuery 308 Range header '{raw}'")))?;
    let start: usize = start_s
        .trim()
        .parse()
        .map_err(|_| ConnectorError::Protocol(format!("invalid BigQuery 308 Range start '{raw}'")))?;
    let end_inc: usize = end_s
        .trim()
        .parse()
        .map_err(|_| ConnectorError::Protocol(format!("invalid BigQuery 308 Range end '{raw}'")))?;
    if start != 0 {
        return Err(ConnectorError::Protocol(format!("unexpected BigQuery 308 Range start != 0: '{raw}'")));
    }
    let next_off = end_inc
        .checked_add(1)
        .ok_or_else(|| ConnectorError::Protocol("BigQuery 308 Range offset overflow".into()))?;
    if next_off > sent_end || next_off > total {
        return Err(ConnectorError::Protocol(format!(
            "BigQuery 308 Range end {end_inc} exceeds sent_end={sent_end} (total={total})"
        )));
    }
    Ok(next_off)
}

/// Returns `true` when `raw` looks like an ISO-8601 date/timestamp (`YYYY-MM-DD...` or contains `:`),
/// distinguishing ISO strings from numeric/scientific epoch seconds (including negative/pre-1970 or `e-`).
pub(crate) fn is_iso_datetime(raw: &str) -> bool {
    let b = raw.trim().as_bytes();
    (b.len() >= 10
        && b[4] == b'-'
        && b[7] == b'-'
        && b[0..4].iter().all(u8::is_ascii_digit)
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[8..10].iter().all(u8::is_ascii_digit))
        || b.contains(&b':')
}

pub(crate) fn normalize_watermark_param(raw: &str, bq_type: &str) -> String {
    let trimmed = raw.trim();
    if bq_type.eq_ignore_ascii_case("TIMESTAMP") && !is_iso_datetime(trimmed) {
        if let Some(us) = parse_bq_timestamp(trimmed, TimeUnit::Microsecond) {
            let secs = us.div_euclid(1_000_000);
            let rem_us = us.rem_euclid(1_000_000) as u32;
            let (y, m, d) = civil_from_days(secs.div_euclid(86_400));
            let rem = secs.rem_euclid(86_400) as u32;
            let (hh, mm, ss) = (rem / 3600, (rem % 3600) / 60, rem % 60);
            return if rem_us == 0 {
                format!("{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}Z")
            } else {
                format!("{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}.{rem_us:06}Z")
            };
        }
    }
    trimmed.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bq_esc_ident_quotes_backslash_before_backtick_and_fq_table_separates_segments() {
        assert_eq!(esc_ident(r"bad\`col\"), r"bad\\\`col\\");
        assert_eq!(
            fq_table("my-proj", "ds\\1", "tbl`2"),
            "`my-proj`.`ds\\\\1`.`tbl\\`2`"
        );
        assert_eq!(align_resumable_chunk_bytes(1), BQ_RESUMABLE_CHUNK_GRANULARITY);
        assert_eq!(align_resumable_chunk_bytes(300_000), BQ_RESUMABLE_CHUNK_GRANULARITY);
        assert_eq!(align_resumable_chunk_bytes(600_000), 2 * BQ_RESUMABLE_CHUNK_GRANULARITY);
        assert_eq!(parse_resumable_range_next_offset(None, 262_144, 524_288).unwrap(), 0);
        assert_eq!(parse_resumable_range_next_offset(Some("bytes=0-131071"), 262_144, 524_288).unwrap(), 131_072);
        assert!(parse_resumable_range_next_offset(Some("bytes=0-999999"), 262_144, 524_288).is_err());
        // Multi-byte UTF-8 at byte index 6 must return Err cleanly without char-boundary panic
        assert!(parse_resumable_range_next_offset(Some("12345€"), 262_144, 524_288).is_err());
        assert!(parse_resumable_range_next_offset(Some("€€€"), 262_144, 524_288).is_err());
        assert_eq!(normalize_watermark_param("5.0E-3", "TIMESTAMP"), "1970-01-01T00:00:00.005000Z");
        assert_eq!(normalize_watermark_param("-12345.5", "TIMESTAMP"), "1969-12-31T20:34:14.500000Z");
        assert_eq!(normalize_watermark_param("2026-01-15T00:00:00Z", "TIMESTAMP"), "2026-01-15T00:00:00Z");
    }
}
