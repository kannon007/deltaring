//! O(1) ClickHouse Numeric Primary-Key Range Planner (`clickhouse::fast_snapshot`).
//!
//! Pure Safe Rust (`#![forbid(unsafe_code)]`, zero `tokio`). Replaces repeated
//! per-split `FINAL` boundary/existence queries with a single `SELECT MIN(pk), MAX(pk), count()`
//! query that plans contiguous, non-overlapping `(lower_excl, upper_incl)` ranges cleanly,
//! falling back to exact keyset pagination for composite or non-numeric PKs.

#![forbid(unsafe_code)]

use arrow_schema::DataType;
use deltaring_connector::{ConnectorError, SplitCursor, SplitDesc, TableId, TableSpec};
use serde::{Deserialize, Serialize};

use crate::clickhouse::ddl::quote_ch_ident;
use crate::clickhouse::ClickHouseHttpClient;
use crate::error::LakehouseError;

pub(crate) const DEFAULT_MAX_PLANNED_RANGES: usize = 256;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ChSplitPayload {
    /// Keyset range bounds: `(low_excl_literals, high_incl_literals)` over `pk_columns`.
    pub(crate) low_excl: Option<Vec<String>>,
    pub(crate) high_incl: Option<Vec<String>>,
    /// If true, single full-table scan (for keyless tables).
    pub(crate) full_scan: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ChCursorState {
    pub(crate) last_pk: Vec<String>,
    pub(crate) exhausted: bool,
}

pub(crate) type PlannedRangeCache = (TableId, Vec<ClickHousePkRangeBounds>, usize, String);

pub(crate) enum PlannedSplitStep {
    Split(SplitDesc, SplitCursor),
    Empty,
    Fallback,
}

/// Exclusive lower bound and inclusive upper bound for a planned ClickHouse numeric PK range.
pub type ClickHousePkRangeBounds = (Option<String>, Option<String>);

/// Outcome of attempting O(1) numeric PK range planning on a ClickHouse table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PlannedClickHouseRanges {
    /// Table (after optional base WHERE filter) has zero rows (`count() == 0`).
    Empty,
    /// Successfully planned contiguous non-overlapping numeric ranges plus table `max_pk`.
    Ranges { ranges: Vec<ClickHousePkRangeBounds>, max_pk: String },
    /// PK is non-numeric or `MIN`/`MAX` could not be parsed; fall back to keyset pagination.
    Fallback,
}

/// Returns `true` if an Arrow [`DataType`] represents a signed or unsigned integer primary key.
#[inline]
pub(crate) fn is_numeric_clickhouse_pk(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
}

/// Uniformly splits a numeric primary-key span `[min_val, max_val]` into up to
/// `desired_ranges` contiguous, non-overlapping `(lower_excl, upper_incl)` ranges
/// using overflow-free `abs_diff` arithmetic.
///
/// The first range is always lower-unbounded (`lower = None`) and the last range is
/// always upper-unbounded (`upper = None`), guaranteeing zero gaps and zero overlaps.
pub fn build_numeric_pk_ranges_clickhouse(
    min_val: i128,
    max_val: i128,
    desired_ranges: usize,
) -> Vec<ClickHousePkRangeBounds> {
    let desired = desired_ranges.max(1);
    if desired <= 1 || min_val >= max_val {
        return vec![(None, None)];
    }
    let span = max_val.abs_diff(min_val);
    let k = (desired as u128).min(span.saturating_add(1)) as usize;
    if k <= 1 {
        return vec![(None, None)];
    }
    let ku = k as u128;
    let q = span / ku;
    let r = span % ku;
    let mut splits: Vec<String> = Vec::with_capacity(k - 1);
    let mut prev: Option<i128> = None;
    for i in 1..k {
        let iu = i as u128;
        let offset = q * iu + (r * iu) / ku;
        let cut = min_val.wrapping_add(offset as i128);
        if prev != Some(cut) {
            splits.push(cut.to_string());
            prev = Some(cut);
        }
    }
    if splits.is_empty() {
        return vec![(None, None)];
    }
    let count = splits.len() + 1;
    (0..count)
        .map(|i| {
            let lo = (i > 0).then(|| splits[i - 1].clone());
            let hi = (i < splits.len()).then(|| splits[i].clone());
            (lo, hi)
        })
        .collect()
}

/// Executes ONE `SELECT MIN(pk), MAX(pk), count() FROM {from_clause} [WHERE {base_where}]`
/// query to plan up to `max_ranges` contiguous non-overlapping numeric PK ranges.
pub(crate) fn plan_clickhouse_numeric_pk_ranges(
    client: &mut ClickHouseHttpClient,
    from_clause: &str,
    base_where: Option<&str>,
    pk_col: &str,
    target_rows: usize,
    max_ranges: usize,
) -> Result<PlannedClickHouseRanges, LakehouseError> {
    let pk_q = quote_ch_ident(pk_col)?;
    let where_sql = match base_where {
        Some(bp) => format!(" WHERE {bp}"),
        None => String::new(),
    };
    let sql = format!("SELECT MIN({pk_q}), MAX({pk_q}), count() FROM {from_clause}{where_sql}");
    let rows = client.query_tsv(&sql)?;
    let Some(row) = rows.first() else {
        return Ok(PlannedClickHouseRanges::Empty);
    };
    if row.len() < 3 {
        return Ok(PlannedClickHouseRanges::Fallback);
    }
    let Ok(total_rows) = row[2].trim().parse::<u128>() else {
        return Ok(PlannedClickHouseRanges::Fallback);
    };
    if total_rows == 0 {
        return Ok(PlannedClickHouseRanges::Empty);
    }
    let (Ok(min_val), Ok(max_val)) = (row[0].trim().parse::<i128>(), row[1].trim().parse::<i128>())
    else {
        return Ok(PlannedClickHouseRanges::Fallback);
    };
    if min_val > max_val {
        return Ok(PlannedClickHouseRanges::Fallback);
    }
    let step = target_rows.max(1) as u128;
    let cap = max_ranges.max(1);
    let desired = usize::try_from(total_rows.div_ceil(step))
        .unwrap_or(cap)
        .clamp(1, cap);
    let ranges = build_numeric_pk_ranges_clickhouse(min_val, max_val, desired);
    Ok(PlannedClickHouseRanges::Ranges {
        ranges,
        max_pk: max_val.to_string(),
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn step_planned_numeric_split(
    client: &mut ClickHouseHttpClient,
    planned_ranges: &mut Option<PlannedRangeCache>,
    spec: &TableSpec,
    from: &str,
    base_where: Option<&str>,
    pks: &[String],
    pk_types: &[DataType],
    prev_state: Option<&ChCursorState>,
    target_rows: usize,
) -> Result<PlannedSplitStep, ConnectorError> {
    if pks.len() != 1 || !is_numeric_clickhouse_pk(&pk_types[0]) {
        *planned_ranges = None;
        return Ok(PlannedSplitStep::Fallback);
    }
    if prev_state.is_none() {
        match plan_clickhouse_numeric_pk_ranges(
            client,
            from,
            base_where,
            &pks[0],
            target_rows.max(1),
            DEFAULT_MAX_PLANNED_RANGES,
        )? {
            PlannedClickHouseRanges::Empty => {
                *planned_ranges = None;
                return Ok(PlannedSplitStep::Empty);
            }
            PlannedClickHouseRanges::Fallback => {
                *planned_ranges = None;
                return Ok(PlannedSplitStep::Fallback);
            }
            PlannedClickHouseRanges::Ranges { ranges, max_pk } => {
                *planned_ranges = Some((spec.id.clone(), ranges, 0, max_pk));
            }
        }
    }
    let Some((tid, ranges, idx, max_pk)) = planned_ranges.as_mut() else {
        return Ok(PlannedSplitStep::Fallback);
    };
    if *tid != spec.id || *idx >= ranges.len() {
        *planned_ranges = None;
        return Ok(PlannedSplitStep::Fallback);
    }
    let (lo, hi) = ranges[*idx].clone();
    let cursor_matches = match (lo.as_deref(), prev_state) {
        (None, None) => true,
        (Some(lo_s), Some(st)) => st.last_pk.len() == 1 && st.last_pk[0] == lo_s,
        _ => false,
    };
    if !cursor_matches {
        *planned_ranges = None;
        return Ok(PlannedSplitStep::Fallback);
    }
    let cur_idx = *idx;
    let max_pk_str = max_pk.clone();
    *idx += 1;
    let exhausted = *idx >= ranges.len();
    if exhausted {
        *planned_ranges = None;
    }
    let low_excl = lo.map(|v| vec![v]);
    let high_incl = hi.map(|v| vec![v]);
    let last_pk = if exhausted {
        vec![max_pk_str]
    } else {
        high_incl.clone().or_else(|| low_excl.clone()).unwrap_or_default()
    };
    let split_id = deltaring_core::deterministic_hash64(
        format!("{cur_idx}:{low_excl:?}:{high_incl:?}").as_bytes(),
    );
    let payload = serde_json::to_vec(&ChSplitPayload {
        low_excl,
        high_incl,
        full_scan: false,
    })
    .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    let next = serde_json::to_vec(&ChCursorState { last_pk, exhausted })
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    Ok(PlannedSplitStep::Split(
        SplitDesc { split_id, payload },
        SplitCursor(next),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_pk_detection_covers_signed_and_unsigned_integers_only() {
        for dt in [
            DataType::Int8, DataType::Int16, DataType::Int32, DataType::Int64,
            DataType::UInt8, DataType::UInt16, DataType::UInt32, DataType::UInt64,
        ] {
            assert!(is_numeric_clickhouse_pk(&dt));
        }
        for dt in [DataType::Utf8, DataType::Utf8View, DataType::Float64, DataType::Date32] {
            assert!(!is_numeric_clickhouse_pk(&dt));
        }
    }

    #[test]
    fn build_ranges_contiguous_negative_and_extreme_i128_without_gaps_or_overlaps() {
        assert_eq!(build_numeric_pk_ranges_clickhouse(7, 7, 4), vec![(None, None)]);
        assert_eq!(build_numeric_pk_ranges_clickhouse(1, 100, 1), vec![(None, None)]);

        let r10 = build_numeric_pk_ranges_clickhouse(1, 10, 4);
        assert_eq!(
            r10,
            vec![
                (None, Some("3".into())),
                (Some("3".into()), Some("5".into())),
                (Some("5".into()), Some("7".into())),
                (Some("7".into()), None),
            ]
        );

        let neg = build_numeric_pk_ranges_clickhouse(-100, 100, 4);
        assert_eq!(
            neg,
            vec![
                (None, Some("-50".into())),
                (Some("-50".into()), Some("0".into())),
                (Some("0".into()), Some("50".into())),
                (Some("50".into()), None),
            ]
        );

        let extreme = build_numeric_pk_ranges_clickhouse(i128::MIN, i128::MAX, 4);
        assert_eq!(extreme.len(), 4);
        assert!(extreme[0].0.is_none());
        assert!(extreme[3].1.is_none());
        for i in 1..extreme.len() {
            assert_eq!(extreme[i].0, extreme[i - 1].1);
        }
    }
}
