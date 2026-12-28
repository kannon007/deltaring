//! O(1) Zero-Scan MySQL Numeric Primary-Key Range Planner (`mysql::fast_snapshot`).
//!
//! Pure Safe Rust (`#![forbid(unsafe_code)]`, zero `tokio`). Replaces repeated
//! `LIMIT 2 OFFSET {step - 1}` index walks with a single O(1) `MIN`/`MAX` index
//! extreme lookup plus `information_schema.TABLES.TABLE_ROWS` cardinality estimate.

use arrow_schema::DataType;
use deltaring_connector::ConnectorError;

use super::source::{escape_mysql_str_mode, quote_mysql_ident, MysqlSqlExecutor};

/// Returns `true` if a MySQL column type string (e.g. `bigint`, `BIGINT(20) UNSIGNED`,
/// `int`, `tinyint`, `smallint`, `mediumint`, `integer`) represents an integer primary key.
pub fn is_numeric_mysql_pk(col_type: &str) -> bool {
    let base = col_type
        .trim()
        .split(|c: char| c.is_ascii_whitespace() || c == '(')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    matches!(
        base.as_str(),
        "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint"
    )
}

/// Returns `true` if an Arrow `DataType` represents a signed or unsigned integer PK.
pub(crate) fn is_numeric_arrow_pk(dt: &DataType) -> bool {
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

/// Exclusive lower bound and inclusive upper bound for a planned numeric PK range.
pub type MysqlPkRangeBounds = (Option<String>, Option<String>);

/// Uniformly splits a numeric primary-key span `[min_val, max_val]` into up to
/// `desired_ranges` contiguous, non-overlapping `(lower_excl, upper_incl)` ranges
/// using overflow-free `abs_diff` arithmetic.
///
/// The first range is always lower-unbounded (`lower = None`) and the last range is
/// always upper-unbounded (`upper = None`), guaranteeing zero gaps and zero overlaps.
pub fn build_numeric_pk_ranges_mysql(
    min_val: i128,
    max_val: i128,
    desired_ranges: usize,
) -> Vec<MysqlPkRangeBounds> {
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

fn cell_str(row: &[Option<Vec<u8>>], idx: usize) -> Option<&str> {
    row.get(idx)
        .and_then(Option::as_deref)
        .and_then(|b| std::str::from_utf8(b).ok())
        .map(str::trim)
}

/// Plans O(1) numeric primary-key ranges via a single index-only `SELECT MIN(pk), MAX(pk)`
/// query plus `information_schema.TABLES.TABLE_ROWS` cardinality estimation.
///
/// Returns `Ok(None)` when the table is empty, the primary key is non-numeric, or the
/// metadata query fails so callers can seamlessly fall back to keyset pagination.
pub fn plan_mysql_numeric_pk_ranges<E: MysqlSqlExecutor + ?Sized>(
    exec: &mut E,
    db: &str,
    tbl: &str,
    pk_col: &str,
    target_rows_per_range: usize,
    max_ranges: usize,
) -> Result<Option<Vec<MysqlPkRangeBounds>>, ConnectorError> {
    Ok(plan_mysql_numeric_pk_ranges_with_max(exec, db, tbl, pk_col, target_rows_per_range, max_ranges)?
        .map(|(ranges, _)| ranges))
}

pub(crate) fn plan_mysql_numeric_pk_ranges_with_max<E: MysqlSqlExecutor + ?Sized>(
    exec: &mut E,
    db: &str,
    tbl: &str,
    pk_col: &str,
    target_rows_per_range: usize,
    max_ranges: usize,
) -> Result<Option<(Vec<MysqlPkRangeBounds>, String)>, ConnectorError> {
    let qdb = quote_mysql_ident(db).map_err(|e| ConnectorError::Transport(e.to_string()))?;
    let qtbl = quote_mysql_ident(tbl).map_err(|e| ConnectorError::Transport(e.to_string()))?;
    let qpk = quote_mysql_ident(pk_col).map_err(|e| ConnectorError::Transport(e.to_string()))?;

    let mm_sql = format!("SELECT MIN({qpk}), MAX({qpk}) FROM {qdb}.{qtbl}");
    let Ok(mm_res) = exec.query_mysql(&mm_sql) else {
        return Ok(None);
    };
    let Some(row) = mm_res.rows.first() else {
        return Ok(None);
    };
    let (Some(lo_s), Some(hi_s)) = (cell_str(row, 0), cell_str(row, 1)) else {
        return Ok(None);
    };
    let (Ok(min_val), Ok(max_val)) = (lo_s.parse::<i128>(), hi_s.parse::<i128>()) else {
        return Ok(None);
    };
    if min_val > max_val {
        return Ok(None);
    }

    let span_rows = max_val.abs_diff(min_val).saturating_add(1);
    let est_rows = estimate_table_rows(exec, db, tbl).unwrap_or(span_rows);
    let step = target_rows_per_range.max(1) as u128;
    let cap = max_ranges.max(1);
    let desired = usize::try_from(est_rows.div_ceil(step))
        .unwrap_or(cap)
        .clamp(1, cap);

    Ok(Some((build_numeric_pk_ranges_mysql(min_val, max_val, desired), max_val.to_string())))
}

fn estimate_table_rows<E: MysqlSqlExecutor + ?Sized>(
    exec: &mut E,
    db: &str,
    tbl: &str,
) -> Option<u128> {
    let nbe = exec.no_backslash_escapes();
    let edb = escape_mysql_str_mode(db, nbe).ok()?;
    let etbl = escape_mysql_str_mode(tbl, nbe).ok()?;
    let sql = format!(
        "SELECT TABLE_ROWS FROM information_schema.TABLES \
         WHERE TABLE_SCHEMA = {edb} AND TABLE_NAME = {etbl} LIMIT 1"
    );
    let res = exec.query_mysql(&sql).ok()?;
    let raw = cell_str(res.rows.first()?, 0)?;
    let n = raw.parse::<u64>().ok()?;
    (n > 0).then(|| u128::from(n))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mysql::wire::{MysqlError, MysqlQueryResult};

    #[test]
    fn numeric_mysql_pk_detection() {
        for ty in [
            "tinyint",
            "TINYINT(4)",
            "smallint unsigned",
            "mediumint",
            "int",
            "INT(11) UNSIGNED",
            "integer",
            "bigint",
            "bigint(20) unsigned",
        ] {
            assert!(is_numeric_mysql_pk(ty), "expected numeric PK for {ty}");
        }
        for ty in ["varchar(32)", "char(16)", "decimal(18,4)", "datetime", "binary(16)", ""] {
            assert!(!is_numeric_mysql_pk(ty), "expected non-numeric PK for {ty}");
        }
    }

    #[test]
    fn build_ranges_single_and_min_eq_max() {
        assert_eq!(build_numeric_pk_ranges_mysql(42, 42, 8), vec![(None, None)]);
        assert_eq!(build_numeric_pk_ranges_mysql(100, 10, 4), vec![(None, None)]);
        assert_eq!(build_numeric_pk_ranges_mysql(1, 1000, 1), vec![(None, None)]);
        assert_eq!(build_numeric_pk_ranges_mysql(1, 1000, 0), vec![(None, None)]);
    }

    #[test]
    fn build_ranges_multi_contiguous_no_gaps_no_overlaps() {
        let ranges = build_numeric_pk_ranges_mysql(1, 100, 4);
        assert_eq!(
            ranges,
            vec![
                (None, Some("25".into())),
                (Some("25".into()), Some("50".into())),
                (Some("50".into()), Some("75".into())),
                (Some("75".into()), None),
            ]
        );

        let tiny = build_numeric_pk_ranges_mysql(1, 2, 10);
        assert_eq!(
            tiny,
            vec![
                (None, Some("1".into())),
                (Some("1".into()), None),
            ]
        );
    }

    #[test]
    fn build_ranges_negative_and_extreme_i128_spans() {
        let neg = build_numeric_pk_ranges_mysql(-100, 100, 4);
        assert_eq!(neg.len(), 4);
        assert_eq!(neg[0], (None, Some("-50".into())));
        assert_eq!(neg[1], (Some("-50".into()), Some("0".into())));
        assert_eq!(neg[2], (Some("0".into()), Some("50".into())));
        assert_eq!(neg[3], (Some("50".into()), None));

        let extreme = build_numeric_pk_ranges_mysql(i128::MIN, i128::MAX, 4);
        assert_eq!(extreme.len(), 4);
        assert!(extreme[0].0.is_none());
        assert!(extreme[3].1.is_none());
        let mut prev: Option<i128> = None;
        for i in 0..extreme.len() {
            if i > 0 {
                assert_eq!(extreme[i].0, extreme[i - 1].1);
            }
            if let Some(ref hi) = extreme[i].1 {
                let v: i128 = hi.parse().unwrap();
                if let Some(p) = prev {
                    assert!(v > p, "boundaries must strictly increase: {v} <= {p}");
                }
                prev = Some(v);
            }
        }

        let u64_full = build_numeric_pk_ranges_mysql(0, i128::from(u64::MAX), 8);
        assert_eq!(u64_full.len(), 8);
        assert!(u64_full[0].0.is_none());
        assert!(u64_full[7].1.is_none());
    }

    struct MockPlanExec {
        mm_resp: Result<MysqlQueryResult, MysqlError>,
        est_resp: Result<MysqlQueryResult, MysqlError>,
    }

    impl MysqlSqlExecutor for MockPlanExec {
        fn query_mysql(&mut self, sql: &str) -> Result<MysqlQueryResult, MysqlError> {
            if sql.starts_with("SELECT MIN(") {
                match &self.mm_resp {
                    Ok(r) => Ok(r.clone()),
                    Err(e) => Err(MysqlError::Protocol(e.to_string())),
                }
            } else {
                match &self.est_resp {
                    Ok(r) => Ok(r.clone()),
                    Err(e) => Err(MysqlError::Protocol(e.to_string())),
                }
            }
        }
    }

    #[test]
    fn plan_mysql_numeric_pk_ranges_handles_normal_empty_non_numeric_and_error() {
        let mut ok_exec = MockPlanExec {
            mm_resp: Ok(MysqlQueryResult {
                columns: Vec::new(),
                rows: vec![vec![Some(b"1".to_vec()), Some(b"1000".to_vec())]],
                affected_rows: 0,
            }),
            est_resp: Ok(MysqlQueryResult {
                columns: Vec::new(),
                rows: vec![vec![Some(b"1000".to_vec())]],
                affected_rows: 0,
            }),
        };
        let planned = plan_mysql_numeric_pk_ranges(&mut ok_exec, "shop", "orders", "id", 250, 16)
            .unwrap()
            .unwrap();
        assert_eq!(planned.len(), 4);
        assert!(planned[0].0.is_none());
        assert!(planned[3].1.is_none());

        let mut empty_exec = MockPlanExec {
            mm_resp: Ok(MysqlQueryResult {
                columns: Vec::new(),
                rows: vec![vec![None, None]],
                affected_rows: 0,
            }),
            est_resp: Ok(MysqlQueryResult::default()),
        };
        assert!(plan_mysql_numeric_pk_ranges(&mut empty_exec, "shop", "orders", "id", 250, 16)
            .unwrap()
            .is_none());

        let mut str_exec = MockPlanExec {
            mm_resp: Ok(MysqlQueryResult {
                columns: Vec::new(),
                rows: vec![vec![Some(b"abc".to_vec()), Some(b"xyz".to_vec())]],
                affected_rows: 0,
            }),
            est_resp: Ok(MysqlQueryResult::default()),
        };
        assert!(plan_mysql_numeric_pk_ranges(&mut str_exec, "shop", "orders", "k", 250, 16)
            .unwrap()
            .is_none());

        let mut err_exec = MockPlanExec {
            mm_resp: Err(MysqlError::Protocol("boom".into())),
            est_resp: Ok(MysqlQueryResult::default()),
        };
        assert!(plan_mysql_numeric_pk_ranges(&mut err_exec, "shop", "orders", "id", 250, 16)
            .unwrap()
            .is_none());
    }
}
