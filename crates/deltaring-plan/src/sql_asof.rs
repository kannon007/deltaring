//! Compile-time causal `AS OF JOIN` (`t_right <= t_left`) SQL parser pre-pass and validator.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.
//! Enforces a hard compile-time causal gate: rejects `r.ts >= l.ts`, `r.ts > l.ts`, `l.ts < r.ts`,
//! `l.ts <= r.ts`, or missing temporal bounds with `PlanError::SqlCompile` (zero lookahead leakage).

use arrow_schema::DataType;
use datafusion_sql::sqlparser::ast::{
    BinaryOperator, Expr as SqlExpr, JoinConstraint, JoinOperator, SetExpr, Statement, TableFactor,
    Value,
};

use crate::error::PlanError;
use crate::sql_compiler::SqlCompiler;

/// Validated compile-time causal `AS OF JOIN` specification extracted from the SQL AST.
#[derive(Clone, Debug)]
pub(crate) struct ValidatedAsOfSpec {
    pub(crate) timestamp_column: String,
    pub(crate) max_lookback: Option<i64>,
}

/// Normalizes `AS OF JOIN` (outside quotes) -> `ASOF JOIN` and reports whether the SQL contains
/// an `AS OF` / `ASOF` join.
pub(crate) fn preprocess_asof_sql(sql: &str) -> (String, bool) {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0usize;
    let mut in_sq = false;
    let mut in_dq = false;
    let mut saw_asof = false;

    while i < bytes.len() {
        let ch = bytes[i];
        if ch == b'\'' && !in_dq {
            in_sq = !in_sq;
            out.push('\'');
            i += 1;
            continue;
        }
        if ch == b'"' && !in_sq {
            in_dq = !in_dq;
            out.push('"');
            i += 1;
            continue;
        }
        if !in_sq && !in_dq && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_') {
            let rest = &sql[i..];
            if let Some(consumed) = match_as_of_join_kw(rest) {
                saw_asof = true;
                out.push_str("ASOF JOIN");
                i += consumed;
                continue;
            }
            if rest.as_bytes().get(..9).is_some_and(|b| b.eq_ignore_ascii_case(b"asof join"))
                && !rest
                    .as_bytes()
                    .get(9)
                    .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
            {
                saw_asof = true;
            }
        }
        let c = sql[i..].chars().next().expect("char");
        out.push(c);
        i += c.len_utf8();
    }
    if !saw_asof {
        return (out, false);
    }
    // If MATCH_CONDITION is omitted (`ASOF JOIN r ON ...`), rewrite `ASOF JOIN` -> `LEFT JOIN`
    // for sqlparser while preserving `saw_asof = true` so our AST pass enforces the causal gate.
    let upper = out.to_ascii_uppercase();
    if !upper.contains("MATCH_CONDITION") {
        let rewritten = replace_asof_outside_quotes(&out, "LEFT JOIN");
        return (rewritten, true);
    }
    (out, true)
}

fn match_as_of_join_kw(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut p = 0usize;
    if bytes.get(p..p + 2).is_none_or(|b| !b.eq_ignore_ascii_case(b"as")) { return None; }
    p += 2;
    let ws1 = p;
    while p < bytes.len() && bytes[p].is_ascii_whitespace() { p += 1; }
    if p == ws1 { return None; }
    if bytes.get(p..p + 2).is_none_or(|b| !b.eq_ignore_ascii_case(b"of")) { return None; }
    p += 2;
    let ws2 = p;
    while p < bytes.len() && bytes[p].is_ascii_whitespace() { p += 1; }
    if p == ws2 { return None; }
    if bytes.get(p..p + 4).is_none_or(|b| !b.eq_ignore_ascii_case(b"join")) { return None; }
    p += 4;
    if bytes.get(p).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_') { return None; }
    Some(p)
}

fn replace_asof_outside_quotes(sql: &str, replacement: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 8);
    let (mut i, mut in_sq, mut in_dq) = (0usize, false, false);
    while i < bytes.len() {
        let ch = bytes[i];
        if ch == b'\'' && !in_dq { in_sq = !in_sq; out.push('\''); i += 1; continue; }
        if ch == b'"' && !in_sq { in_dq = !in_dq; out.push('"'); i += 1; continue; }
        if !in_sq && !in_dq && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_') {
            if let Some(sub) = sql.get(i..i + 9) {
                if sub.eq_ignore_ascii_case("asof join")
                    && !bytes.get(i + 9).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
                {
                    out.push_str(replacement);
                    i += 9;
                    continue;
                }
            }
        }
        let c = sql[i..].chars().next().expect("char");
        out.push(c);
        i += c.len_utf8();
    }
    out
}

fn table_factor_alias(tf: &TableFactor) -> Option<String> {
    match tf {
        TableFactor::Table { name, alias, .. } => Some(
            alias
                .as_ref()
                .map(|a| a.name.value.clone())
                .unwrap_or_else(|| name.0.last().map(|p| p.to_string()).unwrap_or_default()),
        ),
        _ => None,
    }
}

fn split_and_conjuncts(expr: &SqlExpr, out: &mut Vec<SqlExpr>) {
    match expr {
        SqlExpr::BinaryOp { left, op: BinaryOperator::And, right } => {
            split_and_conjuncts(left, out);
            split_and_conjuncts(right, out);
        }
        SqlExpr::Nested(inner) => split_and_conjuncts(inner, out),
        other => out.push(other.clone()),
    }
}

fn extract_qual_col(expr: &SqlExpr) -> Option<(String, String)> {
    match expr {
        SqlExpr::CompoundIdentifier(parts) if parts.len() == 2 => {
            Some((parts[0].value.to_ascii_lowercase(), parts[1].value.clone()))
        }
        SqlExpr::Nested(inner) => extract_qual_col(inner),
        _ => None,
    }
}

fn extract_i64_val(expr: &SqlExpr) -> Option<i64> {
    match expr {
        SqlExpr::Value(v) => match &v.value {
            Value::Number(s, _) => s.parse::<i64>().ok(),
            _ => None,
        },
        SqlExpr::UnaryOp { op: datafusion_sql::sqlparser::ast::UnaryOperator::Minus, expr } => {
            extract_i64_val(expr).and_then(i64::checked_neg)
        }
        SqlExpr::Nested(inner) => extract_i64_val(inner),
        _ => None,
    }
}

/// Validates and rewrites an `AS OF JOIN` `Statement::Query` AST BEFORE `SqlToRel`, enforcing
/// strict `r.ts <= l.ts` causality and stripping temporal bounds from `ON` into `ValidatedAsOfSpec`.
pub(crate) fn extract_and_validate_asof_ast(
    stmt: &mut Statement,
) -> Result<ValidatedAsOfSpec, PlanError> {
    let Statement::Query(query) = stmt else {
        return Err(PlanError::SqlCompile("AS OF JOIN requires a SELECT query".into()));
    };
    let SetExpr::Select(select) = query.body.as_mut() else {
        return Err(PlanError::SqlCompile("AS OF JOIN requires a simple SELECT body".into()));
    };
    if select.from.len() != 1 || select.from[0].joins.len() != 1 {
        return Err(PlanError::SqlCompile("AS OF JOIN requires exactly 2 joined tables".into()));
    }
    let left_alias = table_factor_alias(&select.from[0].relation)
        .ok_or_else(|| PlanError::SqlCompile("AS OF JOIN requires named left table".into()))?
        .to_ascii_lowercase();
    let join = &mut select.from[0].joins[0];
    let right_alias = table_factor_alias(&join.relation)
        .ok_or_else(|| PlanError::SqlCompile("AS OF JOIN requires named right table".into()))?
        .to_ascii_lowercase();

    let mut all_conds = Vec::new();
    match &join.join_operator {
        JoinOperator::AsOf { match_condition, constraint } => {
            split_and_conjuncts(match_condition, &mut all_conds);
            if let JoinConstraint::On(on_expr) = constraint {
                split_and_conjuncts(on_expr, &mut all_conds);
            }
        }
        JoinOperator::Left(JoinConstraint::On(on_expr))
        | JoinOperator::LeftOuter(JoinConstraint::On(on_expr))
        | JoinOperator::Inner(JoinConstraint::On(on_expr))
        | JoinOperator::Join(JoinConstraint::On(on_expr)) => {
            split_and_conjuncts(on_expr, &mut all_conds);
        }
        other => {
            return Err(PlanError::SqlCompile(format!("unsupported AS OF JOIN syntax: {other:?}")));
        }
    }

    let mut equi_conds = Vec::new();
    let mut causal_ts_col: Option<String> = None;
    let mut lookback_spec: Option<(String, String, i64)> = None;

    for cond in all_conds {
        if let SqlExpr::BinaryOp { left, op, right } = &cond {
            if *op == BinaryOperator::Eq {
                if let (Some((lq, _)), Some((rq, _))) = (extract_qual_col(left), extract_qual_col(right)) {
                    if (lq == left_alias && rq == right_alias) || (lq == right_alias && rq == left_alias) {
                        equi_conds.push(cond);
                        continue;
                    }
                }
            }
            // Check causal inequality: ONLY `r.ts <= l.ts` or `l.ts >= r.ts` is permitted!
            if let (Some((lq, lc)), Some((rq, rc))) = (extract_qual_col(left), extract_qual_col(right)) {
                let is_r_le_l = lq == right_alias && rq == left_alias && *op == BinaryOperator::LtEq;
                let is_l_ge_r = lq == left_alias && rq == right_alias && *op == BinaryOperator::GtEq;
                if is_r_le_l || is_l_ge_r {
                    if lc != rc {
                        return Err(PlanError::SqlCompile(format!(
                            "AS OF JOIN requires matching timestamp column name on both sides (got '{lc}' vs '{rc}')"
                        )));
                    }
                    if causal_ts_col.is_some() {
                        return Err(PlanError::SqlCompile(
                            "AS OF JOIN accepts exactly one causal temporal inequality (r.ts <= l.ts)".into(),
                        ));
                    }
                    causal_ts_col = Some(lc);
                    continue;
                }
                if (lq == right_alias && rq == left_alias) || (lq == left_alias && rq == right_alias) {
                    return Err(PlanError::SqlCompile(format!(
                        "AS OF JOIN causal violation: lookahead or non-causal predicate '{cond}' rejected; only t_right <= t_left is permitted"
                    )));
                }
            }
            // Optional bounded lookback: `l.ts - r.ts <= N` or `r.ts >= l.ts - N`
            if let Some(lb) = parse_lookback_bound(left, op, right, &left_alias, &right_alias)? {
                if lookback_spec.is_some() {
                    return Err(PlanError::SqlCompile(
                        "AS OF JOIN accepts at most one lookback bound predicate".into(),
                    ));
                }
                lookback_spec = Some(lb);
                continue;
            }
        }
        return Err(PlanError::SqlCompile(format!(
            "unsupported AS OF JOIN ON/MATCH_CONDITION predicate: '{cond}'"
        )));
    }

    let ts_col = causal_ts_col.ok_or_else(|| {
        PlanError::SqlCompile("AS OF JOIN requires explicit causal temporal bound (r.ts <= l.ts)".into())
    })?;
    let max_lookback = match lookback_spec {
        Some((l_col, r_col, n)) => {
            if l_col != ts_col || r_col != ts_col {
                return Err(PlanError::SqlCompile(format!(
                    "AS OF JOIN lookback bound columns ('{l_col}', '{r_col}') must match causal timestamp column '{ts_col}'"
                )));
            }
            Some(n)
        }
        None => None,
    };
    if equi_conds.is_empty() {
        return Err(PlanError::SqlCompile("AS OF JOIN requires at least one equality join key".into()));
    }
    let combined_equi = equi_conds
        .into_iter()
        .reduce(|a, b| SqlExpr::BinaryOp {
            left: Box::new(a),
            op: BinaryOperator::And,
            right: Box::new(b),
        })
        .expect("non-empty");
    join.join_operator = JoinOperator::Left(JoinConstraint::On(combined_equi));

    Ok(ValidatedAsOfSpec {
        timestamp_column: ts_col,
        max_lookback,
    })
}

fn parse_lookback_bound(
    left: &SqlExpr,
    op: &BinaryOperator,
    right: &SqlExpr,
    left_alias: &str,
    right_alias: &str,
) -> Result<Option<(String, String, i64)>, PlanError> {
    if *op == BinaryOperator::LtEq {
        if let (SqlExpr::BinaryOp { left: a, op: BinaryOperator::Minus, right: b }, Some(n)) =
            (left, extract_i64_val(right))
        {
            if let (Some((aq, ac)), Some((bq, bc))) = (extract_qual_col(a), extract_qual_col(b)) {
                if aq == left_alias && bq == right_alias {
                    if n < 0 {
                        return Err(PlanError::SqlCompile("AS OF JOIN max_lookback must be >= 0".into()));
                    }
                    return Ok(Some((ac, bc, n)));
                }
            }
        }
    }
    if *op == BinaryOperator::GtEq {
        if let (Some((rq, rc)), SqlExpr::BinaryOp { left: a, op: BinaryOperator::Minus, right: b }) =
            (extract_qual_col(left), right)
        {
            if let (Some((aq, ac)), Some(n)) = (extract_qual_col(a), extract_i64_val(b)) {
                if rq == right_alias && aq == left_alias {
                    if n < 0 {
                        return Err(PlanError::SqlCompile("AS OF JOIN max_lookback must be >= 0".into()));
                    }
                    return Ok(Some((ac, rc, n)));
                }
            }
        }
    }
    Ok(None)
}

/// Validates that all projected right value columns for `CausalAsOfJoinCartridge` are numeric.
pub(crate) fn validate_asof_right_numeric(
    compiler: &SqlCompiler,
    right_table: &str,
    right_cols: &[String],
) -> Result<(), PlanError> {
    let schema = compiler.table_schema(right_table).ok_or_else(|| {
        PlanError::SqlCompile(format!("AS OF JOIN right table '{right_table}' not registered"))
    })?;
    for col in right_cols {
        let field = schema.field_with_name(col).map_err(|_| {
            PlanError::SqlCompile(format!("AS OF JOIN right column '{col}' missing in '{right_table}'"))
        })?;
        let ok = matches!(
            field.data_type(),
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
                | DataType::Float32 | DataType::Float64 | DataType::Decimal128(_, _)
        );
        if !ok {
            return Err(PlanError::SqlCompile(format!(
                "AS OF JOIN right value column '{col}' has non-numeric type {:?}; CausalAsOfJoinCartridge requires numeric right columns",
                field.data_type()
            )));
        }
    }
    Ok(())
}
