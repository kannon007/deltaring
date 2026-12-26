//! Snapshot-Pinned Concurrent-Tie-Safe Incremental Cursor & Lexicographic Disjunction Helpers
//! (`bigquery::inc_cursor`).
//!
//! Eliminates inter-poll concurrent-tie drops on BigQuery (and shares lexicographic disjunction
//! SQL expansion for both BigQuery and Snowflake without invalid tuple inequalities):
//! - Pins a single consistent snapshot (`FOR SYSTEM_TIME AS OF TIMESTAMP_MILLIS(...)`) across both
//!   `incremental_high_water` and `next_split` (with clean fallback when unsupported).
//! - Keyed tables (`!pk_columns.is_empty()`): persist `(tie_count_at_wm, tie_pk_values)` at `hi_wm`,
//!   short-circuiting ONLY when `hi_wm == prev_wm && tie_count == prev_tie_count && tie_pks == prev_tie_pks`,
//!   and otherwise reading `wm >= prev_wm AND wm <= hi_wm` (idempotently deduplicated by PK `Upsert`).
//! - Keyless tables (`pk_columns.is_empty()`): strictly read completed watermarks `wm < hi_wm`
//!   so append-only keyless sinks never duplicate and never drop concurrent equal-`wm` rows.

#![forbid(unsafe_code)]

use std::time::{SystemTime, UNIX_EPOCH};

use arrow_schema::SchemaRef;
use deltaring_connector::{ConnectorError, OpaqueCursor};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::bigquery::client::{BigQueryClient, BqQueryParam, BqQueryResultsPage};
use crate::bigquery::sql::{esc_ident, unique_bq_job_id};

/// Snapshot-pinned, concurrent-tie-safe watermark cursor stored inside [`OpaqueCursor`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BqWatermarkCursor {
    pub value: String,
    pub bq_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tie_count_at_wm: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tie_pk_values: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_ts_ms: Option<i64>,
}

impl BqWatermarkCursor {
    pub fn new(value: impl Into<String>, bq_type: impl Into<String>) -> Self {
        Self {
            value: value.into(),
            bq_type: bq_type.into(),
            tie_count_at_wm: None,
            tie_pk_values: None,
            snapshot_ts_ms: None,
        }
    }
}

/// Renders an expanded lexicographic strict-`>` disjunction across composite columns:
/// - 1 col:  `c0 > v0`
/// - N cols: `(c0 > v0 OR (c0 = v0 AND c1 > v1) OR ...)`
///
/// Never emits `(c0, c1) > (v0, v1)` tuple inequalities (unsupported in BigQuery & Snowflake).
pub fn render_lex_gt_disjunction(
    quoted_cols: &[String],
    rhs_exprs: &[String],
) -> Result<String, ConnectorError> {
    if quoted_cols.is_empty() || quoted_cols.len() != rhs_exprs.len() {
        return Err(ConnectorError::InvalidInput(
            "lexicographic disjunction requires equal non-empty column and value slices".into(),
        ));
    }
    if quoted_cols.len() == 1 {
        return Ok(format!("{} > {}", quoted_cols[0], rhs_exprs[0]));
    }
    let mut branches = Vec::with_capacity(quoted_cols.len());
    for i in 0..quoted_cols.len() {
        if i == 0 {
            branches.push(format!("{} > {}", quoted_cols[0], rhs_exprs[0]));
        } else {
            let mut terms = Vec::with_capacity(i + 1);
            for j in 0..i {
                terms.push(format!("{} = {}", quoted_cols[j], rhs_exprs[j]));
            }
            terms.push(format!("{} > {}", quoted_cols[i], rhs_exprs[i]));
            branches.push(format!("({})", terms.join(" AND ")));
        }
    }
    Ok(format!("({})", branches.join(" OR ")))
}

pub(crate) fn current_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().min(i64::MAX as u128) as i64)
}

pub(crate) fn bq_snapshot_table_expr(fq_table: &str, snap_ms: Option<i64>) -> String {
    match snap_ms {
        Some(ms) => format!("{fq_table} FOR SYSTEM_TIME AS OF TIMESTAMP_MILLIS({ms})"),
        None => fq_table.to_string(),
    }
}

pub(crate) fn is_time_travel_unsupported_err(err: &ConnectorError) -> bool {
    let ConnectorError::Protocol(msg) = err else { return false; };
    let l = msg.to_ascii_lowercase();
    l.contains("system_time")
        || l.contains("time travel")
        || l.contains("time-travel")
        || l.contains("as of")
        || l.contains("before table creation")
        || l.contains("at(")
        || (l.contains("unsupported") && l.contains("timestamp"))
}

pub(crate) fn encode_wm_cursor(c: Option<&BqWatermarkCursor>) -> Result<Option<OpaqueCursor>, ConnectorError> {
    c.map(|v| {
        serde_json::to_vec(v)
            .map(OpaqueCursor::opaque_token)
            .map_err(|e| ConnectorError::Protocol(e.to_string()))
    })
    .transpose()
}

pub(crate) fn extract_first_row_strings(rows: &[Value]) -> Option<Vec<Option<String>>> {
    let cells = rows.first()?.get("f")?.as_array()?;
    Some(
        cells
            .iter()
            .map(|c| match c.get("v") {
                Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
                Some(Value::Number(n)) => Some(n.to_string()),
                Some(Value::Bool(b)) => Some(b.to_string()),
                _ => None,
            })
            .collect(),
    )
}

pub(crate) fn keyed_cursor_unchanged(
    prev: &BqWatermarkCursor,
    hi_wm: &str,
    tie_count: Option<u64>,
    tie_pks: Option<&[String]>,
) -> bool {
    prev.value == hi_wm
        && prev.tie_count_at_wm.is_some()
        && prev.tie_count_at_wm == tie_count
        && prev.tie_pk_values.as_deref() == tie_pks
}

pub(crate) fn run_bq_scalar_with_snap_fallback<F>(
    client: &BigQueryClient,
    pipeline_id: u32,
    tag: &str,
    fq_table: &str,
    snap_ms: &mut Option<i64>,
    build_sql: F,
    params: &[BqQueryParam],
) -> Result<BqQueryResultsPage, ConnectorError>
where
    F: Fn(&str) -> String,
{
    let tbl_expr = bq_snapshot_table_expr(fq_table, *snap_ms);
    let sql = build_sql(&tbl_expr);
    let jid = unique_bq_job_id(&format!("{tag}_p{pipeline_id}"));
    match client.run_query_job(&jid, &sql, params) {
        Ok(out) => client.get_query_results(&out.job_id, 1, None),
        Err(e) if snap_ms.is_some() && is_time_travel_unsupported_err(&e) => {
            *snap_ms = None;
            let fallback_sql = build_sql(fq_table);
            let fallback_jid = unique_bq_job_id(&format!("{tag}_fb_p{pipeline_id}"));
            let out = client.run_query_job(&fallback_jid, &fallback_sql, params)?;
            client.get_query_results(&out.job_id, 1, None)
        }
        Err(e) => Err(e),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn query_bq_keyed_tie_signature(
    client: &BigQueryClient,
    pipeline_id: u32,
    fq_table: &str,
    snap_ms: Option<i64>,
    wm_col: &str,
    hi_wm: &str,
    bq_type: &str,
    pk_columns: &[String],
) -> Result<(Option<u64>, Option<Vec<String>>), ConnectorError> {
    let tbl_expr = bq_snapshot_table_expr(fq_table, snap_ms);
    let pk_sel = pk_columns.iter().map(|c| format!("`{}`", esc_ident(c))).collect::<Vec<_>>().join(", ");
    let pk_ord = pk_columns.iter().map(|c| format!("`{}` DESC", esc_ident(c))).collect::<Vec<_>>().join(", ");
    let sql = format!(
        "SELECT COUNT(*) OVER () AS _dr_tie_cnt, {pk_sel} FROM {tbl_expr} WHERE `{}` = @hi_wm ORDER BY {pk_ord} LIMIT 1",
        esc_ident(wm_col)
    );
    let params = vec![BqQueryParam { name: "hi_wm".into(), bq_type: bq_type.to_string(), value: hi_wm.to_string() }];
    let jid = unique_bq_job_id(&format!("tie_p{pipeline_id}"));
    let out = client.run_query_job(&jid, &sql, &params)?;
    let page = client.get_query_results(&out.job_id, 1, None)?;
    let Some(cells) = extract_first_row_strings(&page.rows) else {
        return Ok((None, None));
    };
    let tie_cnt = cells.first().and_then(|c| c.as_deref()).and_then(|s| s.parse::<u64>().ok());
    let tie_pks = if cells.len() > 1 {
        Some(cells[1..].iter().map(|c| c.clone().unwrap_or_default()).collect())
    } else {
        None
    };
    Ok((tie_cnt, tie_pks))
}

pub(crate) type BqHighWaterOutcome = (Option<i64>, Option<BqWatermarkCursor>, Option<BqWatermarkCursor>, bool);

pub(crate) fn run_bq_high_water(
    client: &BigQueryClient,
    pipeline_id: u32,
    fq_table: &str,
    wm_col: &str,
    bq_type: &str,
    pks: &[String],
    since: Option<&BqWatermarkCursor>,
) -> Result<BqHighWaterOutcome, ConnectorError> {
    use crate::bigquery::sql::normalize_watermark_param;
    let mut snap = Some(current_unix_ms());
    let esc_wm = esc_ident(wm_col);
    let mut params = Vec::new();
    if let Some(s) = since {
        params.push(BqQueryParam { name: "last".into(), bq_type: s.bq_type.clone(), value: s.value.clone() });
    }
    let op = if pks.is_empty() { ">" } else { ">=" };
    let page = run_bq_scalar_with_snap_fallback(
        client, pipeline_id, "hw", fq_table, &mut snap,
        |tbl| match since {
            Some(_) => format!("SELECT MAX(`{esc_wm}`) FROM {tbl} WHERE `{esc_wm}` {op} @last"),
            None => format!("SELECT MAX(`{esc_wm}`) FROM {tbl}"),
        },
        &params,
    )?;
    let Some(raw_max) = extract_first_row_strings(&page.rows).and_then(|mut v| v.drain(..).next().flatten()) else {
        return Ok((snap, None, None, true));
    };
    let norm_max = normalize_watermark_param(&raw_max, bq_type);
    if !pks.is_empty() {
        let (tie_count, tie_pks) = query_bq_keyed_tie_signature(
            client, pipeline_id, fq_table, snap, wm_col, &norm_max, bq_type, pks,
        )?;
        if since.is_some_and(|prev| keyed_cursor_unchanged(prev, &norm_max, tie_count, tie_pks.as_deref())) {
            return Ok((snap, None, None, true));
        }
        let hw = BqWatermarkCursor {
            value: norm_max, bq_type: bq_type.to_string(),
            tie_count_at_wm: tie_count, tie_pk_values: tie_pks, snapshot_ts_ms: snap,
        };
        return Ok((snap, Some(hw), None, false));
    }
    params.push(BqQueryParam { name: "cur_max".into(), bq_type: bq_type.to_string(), value: norm_max.clone() });
    let comp_page = run_bq_scalar_with_snap_fallback(
        client, pipeline_id, "hwc", fq_table, &mut snap,
        |tbl| match since {
            Some(_) => format!("SELECT MAX(`{esc_wm}`) FROM {tbl} WHERE `{esc_wm}` > @last AND `{esc_wm}` < @cur_max"),
            None => format!("SELECT MAX(`{esc_wm}`) FROM {tbl} WHERE `{esc_wm}` < @cur_max"),
        },
        &params,
    )?;
    let Some(raw_comp) = extract_first_row_strings(&comp_page.rows).and_then(|mut v| v.drain(..).next().flatten()) else {
        return Ok((snap, None, None, true));
    };
    let norm_comp = normalize_watermark_param(&raw_comp, bq_type);
    let hw = BqWatermarkCursor {
        value: norm_comp, bq_type: bq_type.to_string(),
        tie_count_at_wm: None, tie_pk_values: None, snapshot_ts_ms: snap,
    };
    Ok((snap, Some(hw), Some(BqWatermarkCursor::new(norm_max, bq_type)), false))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_bq_incremental_select(
    schema: &SchemaRef,
    fq_table: &str,
    snap_ms: Option<i64>,
    wm_col: &str,
    pk_columns: &[String],
    since: Option<&BqWatermarkCursor>,
    until: Option<&BqWatermarkCursor>,
    upper_excl: Option<&BqWatermarkCursor>,
) -> (String, Vec<BqQueryParam>) {
    let cols = schema.fields().iter().map(|f| format!("`{}`", esc_ident(f.name()))).collect::<Vec<_>>().join(", ");
    let tbl_expr = bq_snapshot_table_expr(fq_table, snap_ms);
    let q_wm = format!("`{}`", esc_ident(wm_col));
    let (mut params, mut preds) = (Vec::new(), Vec::new());
    if pk_columns.is_empty() {
        if let Some(s) = since {
            preds.push(format!("{q_wm} > @last"));
            params.push(BqQueryParam { name: "last".into(), bq_type: s.bq_type.clone(), value: s.value.clone() });
        }
        if let Some(hi_ex) = upper_excl {
            preds.push(format!("{q_wm} < @upper_excl"));
            params.push(BqQueryParam { name: "upper_excl".into(), bq_type: hi_ex.bq_type.clone(), value: hi_ex.value.clone() });
        }
    } else {
        if let Some(s) = since {
            preds.push(format!("{q_wm} >= @last"));
            params.push(BqQueryParam { name: "last".into(), bq_type: s.bq_type.clone(), value: s.value.clone() });
        }
        if let Some(u) = until {
            preds.push(format!("{q_wm} <= @until"));
            params.push(BqQueryParam { name: "until".into(), bq_type: u.bq_type.clone(), value: u.value.clone() });
        }
    }
    let where_sql = if preds.is_empty() { String::new() } else { format!(" WHERE {}", preds.join(" AND ")) };
    let mut order_terms = vec![format!("{q_wm} ASC")];
    for pk in pk_columns {
        if !pk.eq_ignore_ascii_case(wm_col) {
            order_terms.push(format!("`{}` ASC", esc_ident(pk)));
        }
    }
    (format!("SELECT {cols} FROM {tbl_expr}{where_sql} ORDER BY {}", order_terms.join(", ")), params)
}

/// Formats a Snowflake table reference with optional snapshot time-travel (`AT(TIMESTAMP => ...)`).
pub(crate) fn sf_snapshot_table_expr(fq_table: &str, snap_ms: Option<i64>) -> String {
    match snap_ms {
        Some(ms) => format!("{fq_table} AT(TIMESTAMP => TO_TIMESTAMP_LTZ({ms}, 3))"),
        None => fq_table.to_string(),
    }
}

pub(crate) fn build_sf_tie_sql(
    fq_table: &str, snap_ms: Option<i64>, q_wm: &str, hi_lit: &str, pk_cols: &[String],
) -> String {
    let q = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let pk_sel = pk_cols.iter().map(|c| q(c)).collect::<Vec<_>>().join(", ");
    let pk_ord = pk_cols.iter().map(|c| format!("{} DESC", q(c))).collect::<Vec<_>>().join(", ");
    format!(
        "SELECT COUNT(*) OVER () AS \"_dr_tie_cnt\", {pk_sel} FROM {} WHERE {q_wm} = {hi_lit} ORDER BY {pk_ord} LIMIT 1",
        sf_snapshot_table_expr(fq_table, snap_ms)
    )
}

pub(crate) fn parse_sf_tie_row(rows: &[Vec<Option<String>>]) -> (Option<u64>, Option<Vec<String>>) {
    match rows.first() {
        Some(row) => (
            row.first().and_then(|c| c.as_deref()).and_then(|s| s.trim().parse::<u64>().ok()),
            (row.len() > 1).then(|| row[1..].iter().map(|c| c.clone().unwrap_or_default()).collect()),
        ),
        None => (None, None),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_sf_incremental_select(
    cols: &str, fq_table: &str, snap_ms: Option<i64>, wm_col: &str, q_wm: &str,
    pks: &[String], lo_lit: Option<&str>, hi_lit: Option<&str>, hi_excl_lit: Option<&str>,
) -> String {
    let q = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let mut preds = Vec::new();
    if pks.is_empty() {
        if let Some(lo) = lo_lit { preds.push(format!("{q_wm} > {lo}")); }
        if let Some(hi) = hi_excl_lit { preds.push(format!("{q_wm} < {hi}")); }
    } else {
        if let Some(lo) = lo_lit { preds.push(format!("{q_wm} >= {lo}")); }
        if let Some(hi) = hi_lit { preds.push(format!("{q_wm} <= {hi}")); }
    }
    let where_sql = if preds.is_empty() { String::new() } else { format!(" WHERE {}", preds.join(" AND ")) };
    let mut ord = vec![format!("{q_wm} ASC")];
    for pk in pks { if !pk.eq_ignore_ascii_case(wm_col) { ord.push(format!("{} ASC", q(pk))); } }
    format!("SELECT {cols} FROM {}{where_sql} ORDER BY {}", sf_snapshot_table_expr(fq_table, snap_ms), ord.join(", "))
}
