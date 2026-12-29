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
use datafusion_sql::sqlparser::dialect::GenericDialect;
use datafusion_sql::sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer, Whitespace};

use crate::error::PlanError;
use crate::sql_compiler::SqlCompiler;

/// Validated compile-time causal `AS OF JOIN` specification extracted from the SQL AST.
#[derive(Clone, Debug)]
pub(crate) struct ValidatedAsOfSpec {
    pub(crate) timestamp_column: String,
    pub(crate) max_lookback: Option<i64>,
}

fn is_kw(tok: &Token, kw: &str) -> bool {
    matches!(tok, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(kw))
}

fn is_ws(tok: &Token) -> bool {
    matches!(
        tok,
        Token::Whitespace(Whitespace::Space | Whitespace::Newline | Whitespace::Tab)
    )
}

fn skip_ws_tokens(tokens: &[TokenWithSpan], mut i: usize) -> usize {
    while tokens.get(i).is_some_and(|t| is_ws(&t.token)) {
        i += 1;
    }
    i
}

fn loc_to_byte(sql: &str, line_starts: &[usize], loc: Location) -> usize {
    let base = line_starts
        .get(loc.line.saturating_sub(1) as usize)
        .copied()
        .unwrap_or(sql.len());
    let skip_chars = loc.column.saturating_sub(1) as usize;
    sql[base..]
        .char_indices()
        .nth(skip_chars)
        .map_or(sql.len(), |(off, _)| base + off)
}

/// Normalizes `AS OF JOIN` (outside quotes/comments) -> `ASOF JOIN` via `sqlparser::tokenizer`
/// and rewrites to `LEFT JOIN` when `MATCH_CONDITION` is omitted so `sqlparser` accepts it.
pub(crate) fn preprocess_asof_sql(sql: &str) -> (String, bool) {
    let Ok(tokens) = Tokenizer::new(&GenericDialect {}, sql)
        .with_unescape(false)
        .tokenize_with_location()
    else {
        return (sql.to_string(), false);
    };
    let mut has_match_cond = false;
    let mut spans: Vec<(Location, Location)> = Vec::new();
    let mut i = 0usize;
    while i < tokens.len() {
        if is_kw(&tokens[i].token, "match_condition") {
            has_match_cond = true;
            i += 1;
            continue;
        }
        if is_kw(&tokens[i].token, "as") {
            let p1 = skip_ws_tokens(&tokens, i + 1);
            if p1 > i + 1 && tokens.get(p1).is_some_and(|t| is_kw(&t.token, "of")) {
                let p2 = skip_ws_tokens(&tokens, p1 + 1);
                if p2 > p1 + 1 && tokens.get(p2).is_some_and(|t| is_kw(&t.token, "join")) {
                    spans.push((tokens[i].span.start, tokens[p2].span.end));
                    i = p2 + 1;
                    continue;
                }
            }
        }
        if is_kw(&tokens[i].token, "asof") {
            let p1 = skip_ws_tokens(&tokens, i + 1);
            if p1 > i + 1 && tokens.get(p1).is_some_and(|t| is_kw(&t.token, "join")) {
                spans.push((tokens[i].span.start, tokens[p1].span.end));
                i = p1 + 1;
                continue;
            }
        }
        i += 1;
    }
    if spans.is_empty() {
        return (sql.to_string(), false);
    }
    let replacement = if has_match_cond { "ASOF JOIN" } else { "LEFT JOIN" };
    let mut line_starts = vec![0usize];
    for (idx, b) in sql.bytes().enumerate() {
        if b == b'\n' {
            line_starts.push(idx + 1);
        }
    }
    let mut out = String::with_capacity(sql.len() + spans.len() * 2);
    let mut cursor = 0usize;
    for (s_loc, e_loc) in spans {
        let start = loc_to_byte(sql, &line_starts, s_loc);
        let end = loc_to_byte(sql, &line_starts, e_loc);
        if start >= cursor && end <= sql.len() && start <= end {
            out.push_str(&sql[cursor..start]);
            out.push_str(replacement);
            cursor = end;
        }
    }
    out.push_str(&sql[cursor..]);
    (out, true)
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
