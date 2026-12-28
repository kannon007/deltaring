//! Round-9 regression tests for `deltaring-plan` post-window bound validation (`R9-PE-1`).

#![cfg(feature = "sql-compiler")]
#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use deltaring_plan::expr::{BinaryOp, DlqSafeExpr, LiteralValue, VectorProjectFilterConfig};
use deltaring_plan::proto::PipelineTopology;
use deltaring_plan::{PlanError, SqlCompiler};

fn int_ticks_compiler() -> SqlCompiler {
    let schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("ts2", DataType::Int64, false),
        Field::new("px", DataType::Float64, false),
    ]));
    let mut compiler = SqlCompiler::new();
    compiler.register_table("ticks", schema);
    compiler
}

fn micro_ticks_compiler() -> SqlCompiler {
    let schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("px", DataType::Float64, false),
    ]));
    let mut compiler = SqlCompiler::new();
    compiler.register_table("mticks", schema);
    compiler
}

fn window_start_ts_compiler() -> SqlCompiler {
    let schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("window_start", DataType::Int64, false),
        Field::new("px", DataType::Float64, false),
    ]));
    let mut compiler = SqlCompiler::new();
    compiler.register_table("wticks", schema);
    compiler
}

fn prefix_col_compiler() -> SqlCompiler {
    let schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("px", DataType::Float64, false),
        Field::new("tumble_start(foo)", DataType::Int64, false),
        Field::new("tumble(other)", DataType::Int64, false),
    ]));
    let mut compiler = SqlCompiler::new();
    compiler.register_table("pticks", schema);
    compiler
}

fn assert_sql_compile_err(compiler: &SqlCompiler, sql: &str, expected_substr: &str) {
    let err = compiler
        .compile_sql(1, "r9_win_err", 1, sql)
        .expect_err(&format!("expected SQL compilation to fail for: {sql}"));
    match err {
        PlanError::SqlCompile(msg) => assert!(
            msg.contains(expected_substr),
            "expected SqlCompile containing {expected_substr:?}, got {msg:?} for SQL: {sql}"
        ),
        other => panic!(
            "expected PlanError::SqlCompile containing {expected_substr:?}, got {other:?} for SQL: {sql}"
        ),
    }
}

fn post_window_vpf(topo: &PipelineTopology) -> VectorProjectFilterConfig {
    let win_pos = topo
        .nodes
        .iter()
        .position(|n| n.operator_kind == "event_time_window")
        .expect("topology should contain event_time_window node");
    let post = topo.nodes[win_pos + 1..]
        .iter()
        .find(|n| n.operator_kind == "vector_project_filter")
        .expect("topology should contain post-window vector_project_filter node");
    serde_json::from_slice(&post.config_payload).expect("valid VectorProjectFilterConfig JSON")
}

#[test]
fn rejects_cross_family_window_bound_calls() {
    let c = int_ticks_compiler();
    let cases = [
        // TUMBLE GROUP BY with HOP functions in SELECT / HAVING / WHERE
        "SELECT sym, HOP_START(), SUM(px) FROM ticks GROUP BY sym, TUMBLE(ts, 10)",
        "SELECT sym, HOP_END(), SUM(px) FROM ticks GROUP BY sym, TUMBLE(ts, 10)",
        "SELECT sym, HOP(ts, 5, 20), SUM(px) FROM ticks GROUP BY sym, ts, TUMBLE(ts, 10)",
        "SELECT sym, HOP_END(ts, 5, 20), SUM(px) FROM ticks GROUP BY sym, ts, TUMBLE(ts, 10)",
        "SELECT sym, SUM(px) FROM ticks GROUP BY sym, TUMBLE(ts, 10) HAVING HOP_START() > 0",
        "SELECT sym, SUM(px) FROM ticks GROUP BY sym, TUMBLE(ts, 10) HAVING HOP_END() > 0",
        "SELECT sym, SUM(px) FROM ticks GROUP BY sym, ts, TUMBLE(ts, 10) HAVING HOP(ts, 5, 20) > 0",
        "SELECT sym, SUM(px) FROM ticks GROUP BY sym, ts, TUMBLE(ts, 10) HAVING HOP_END(ts, 5, 20) > 0",
        "SELECT sym, SUM(px) FROM ticks WHERE HOP_START() > 0 GROUP BY sym, TUMBLE(ts, 10)",
        "SELECT sym, SUM(px) FROM ticks WHERE HOP_END() > 0 GROUP BY sym, TUMBLE(ts, 10)",
        "SELECT sym, SUM(px) FROM ticks WHERE HOP(ts, 5, 20) > 0 GROUP BY sym, TUMBLE(ts, 10)",
        "SELECT sym, SUM(px) FROM ticks WHERE HOP_END(ts, 5, 20) > 0 GROUP BY sym, TUMBLE(ts, 10)",
        // Wrapped cross-family / mismatched duration calls
        "SELECT sym, COALESCE(HOP_START(), 0), SUM(px) FROM ticks GROUP BY sym, TUMBLE(ts, 10)",
        "SELECT sym, CAST(TUMBLE_END(ts, 99) AS VARCHAR), SUM(px) FROM ticks GROUP BY sym, ts, TUMBLE(ts, 10)",
    ];
    for sql in cases {
        let expect = if sql.contains("99") { "size" } else { "does not match TUMBLE" };
        assert_sql_compile_err(&c, sql, expect);
    }

    let hop_cases = [
        // HOP GROUP BY with TUMBLE functions in SELECT / HAVING / WHERE
        "SELECT sym, TUMBLE_START(), SUM(px) FROM ticks GROUP BY sym, HOP(ts, 5, 20)",
        "SELECT sym, TUMBLE_END(), SUM(px) FROM ticks GROUP BY sym, HOP(ts, 5, 20)",
        "SELECT sym, TUMBLE(ts, 10), SUM(px) FROM ticks GROUP BY sym, ts, HOP(ts, 5, 20)",
        "SELECT sym, TUMBLE_END(ts, 10), SUM(px) FROM ticks GROUP BY sym, ts, HOP(ts, 5, 20)",
        "SELECT sym, SUM(px) FROM ticks GROUP BY sym, HOP(ts, 5, 20) HAVING TUMBLE_START() > 0",
        "SELECT sym, SUM(px) FROM ticks GROUP BY sym, HOP(ts, 5, 20) HAVING TUMBLE_END() > 0",
        "SELECT sym, SUM(px) FROM ticks GROUP BY sym, ts, HOP(ts, 5, 20) HAVING TUMBLE(ts, 10) > 0",
        "SELECT sym, SUM(px) FROM ticks GROUP BY sym, ts, HOP(ts, 5, 20) HAVING TUMBLE_END(ts, 10) > 0",
        "SELECT sym, SUM(px) FROM ticks WHERE TUMBLE_START() > 0 GROUP BY sym, HOP(ts, 5, 20)",
        "SELECT sym, SUM(px) FROM ticks WHERE TUMBLE_END() > 0 GROUP BY sym, HOP(ts, 5, 20)",
        "SELECT sym, SUM(px) FROM ticks WHERE TUMBLE(ts, 10) > 0 GROUP BY sym, HOP(ts, 5, 20)",
        "SELECT sym, SUM(px) FROM ticks WHERE TUMBLE_END(ts, 10) > 0 GROUP BY sym, HOP(ts, 5, 20)",
    ];
    for sql in hop_cases {
        assert_sql_compile_err(&c, sql, "does not match HOP");
    }
}

#[test]
fn rejects_mismatched_args_arity_nested_calls_and_unit_mismatch() {
    let c = int_ticks_compiler();
    let cases = [
        (
            "SELECT sym, SUM(px) FROM ticks WHERE TUMBLE_END(ts2, 10) > 100 GROUP BY sym, TUMBLE(ts, 10)",
            "timestamp argument must be column 'ts'",
        ),
        (
            "SELECT sym, SUM(px) FROM ticks WHERE TUMBLE(ts, 999) > 100 GROUP BY sym, TUMBLE(ts, 10)",
            "size (999 ticks) does not match GROUP BY window size (10 ticks)",
        ),
        (
            "SELECT sym, TUMBLE_END(ts, 99), SUM(px) FROM ticks GROUP BY sym, ts, TUMBLE(ts, 10)",
            "size (99 ticks) does not match GROUP BY window size (10 ticks)",
        ),
        (
            "SELECT sym, HOP_END(ts, 10, 20), SUM(px) FROM ticks GROUP BY sym, ts, HOP(ts, 5, 20)",
            "slide (10 ticks) does not match GROUP BY window slide (5 ticks)",
        ),
        (
            "SELECT sym, HOP_END(ts, 5, 30), SUM(px) FROM ticks GROUP BY sym, ts, HOP(ts, 5, 20)",
            "size (30 ticks) does not match GROUP BY window size (20 ticks)",
        ),
        (
            "SELECT sym, HOP_START(ts2, 5, 20), SUM(px) FROM ticks GROUP BY sym, ts2, HOP(ts, 5, 20)",
            "timestamp argument must be column 'ts'",
        ),
        (
            "SELECT sym, TUMBLE(), SUM(px) FROM ticks GROUP BY sym, TUMBLE(ts, 10)",
            "does not support zero arguments",
        ),
        (
            "SELECT sym, HOP(), SUM(px) FROM ticks GROUP BY sym, HOP(ts, 5, 20)",
            "does not support zero arguments",
        ),
        (
            "SELECT sym, TUMBLE_START(ts), SUM(px) FROM ticks GROUP BY sym, ts, TUMBLE(ts, 10)",
            "expects 0 or 2 arguments",
        ),
        (
            "SELECT sym, TUMBLE_END(ts, 10, 20), SUM(px) FROM ticks GROUP BY sym, ts, TUMBLE(ts, 10)",
            "expects 0 or 2 arguments",
        ),
        (
            "SELECT sym, HOP_START(ts, 5), SUM(px) FROM ticks GROUP BY sym, ts, HOP(ts, 5, 20)",
            "expects 0 or 3 arguments",
        ),
        (
            "SELECT sym, HOP_END(ts, 5, 20, 1), SUM(px) FROM ticks GROUP BY sym, ts, HOP(ts, 5, 20)",
            "expects 0 or 3 arguments",
        ),
    ];
    for (sql, expect) in cases {
        assert_sql_compile_err(&c, sql, expect);
    }

    // Proves transform_down validates outer call args before descending into inner TUMBLE(...)
    let wc = window_start_ts_compiler();
    assert_sql_compile_err(
        &wc,
        "SELECT sym, TUMBLE_END(TUMBLE(window_start, 10), 10), SUM(px) FROM wticks GROUP BY sym, window_start, TUMBLE(window_start, 10)",
        "timestamp argument must be column 'window_start'",
    );

    // Timestamp(Microsecond) interval vs mismatched integer tick literal
    let mc = micro_ticks_compiler();
    assert_sql_compile_err(
        &mc,
        "SELECT sym, SUM(px) FROM mticks WHERE TUMBLE_END(ts, 10) > 0 GROUP BY sym, TUMBLE(ts, INTERVAL '10' SECOND)",
        "size (10 ticks) does not match GROUP BY window size (10000000 ticks)",
    );
}

#[test]
fn accepts_matching_window_bounds_and_resolved_interval_ticks() {
    let c = int_ticks_compiler();
    let tumble_topo = c
        .compile_sql(
            10,
            "r9_tumble_ok",
            1,
            "SELECT sym, TUMBLE_START(ts, 10) AS ws, TUMBLE_END(ts, 10) AS we, TUMBLE(ts, 10) AS w, SUM(px) \
             FROM ticks WHERE TUMBLE_END(ts, 10) > 0 GROUP BY sym, ts, TUMBLE(ts, 10) HAVING TUMBLE_START(ts, 10) >= 0",
        )
        .expect("matching TUMBLE bound calls should compile");
    let tvpf = post_window_vpf(&tumble_topo);
    let proj_col = |alias: &str| {
        tvpf.projections
            .iter()
            .find(|p| p.alias == alias)
            .unwrap_or_else(|| panic!("missing projection alias {alias}"))
            .expr
            .clone()
    };
    assert_eq!(proj_col("ws"), DlqSafeExpr::Column("window_start".into()));
    assert_eq!(proj_col("we"), DlqSafeExpr::Column("window_end".into()));
    assert_eq!(proj_col("w"), DlqSafeExpr::Column("window_start".into()));
    assert!(tvpf.predicate.is_some());

    let hop_topo = c
        .compile_sql(
            11,
            "r9_hop_ok",
            1,
            "SELECT sym, HOP_START(ts, 5, 20) AS ws, HOP_END(ts, 5, 20) AS we, SUM(px) \
             FROM ticks WHERE HOP_END(ts, 5, 20) > 10 GROUP BY sym, ts, HOP(ts, 5, 20) HAVING HOP_START(ts, 5, 20) >= 0",
        )
        .expect("matching HOP bound calls should compile");
    let hvpf = post_window_vpf(&hop_topo);
    assert_eq!(
        hvpf.projections.iter().find(|p| p.alias == "ws").unwrap().expr,
        DlqSafeExpr::Column("window_start".into())
    );
    assert_eq!(
        hvpf.projections.iter().find(|p| p.alias == "we").unwrap().expr,
        DlqSafeExpr::Column("window_end".into())
    );

    // Nullary forms matching their family stay valid
    c.compile_sql(
        12,
        "r9_nullary_tumble_ok",
        1,
        "SELECT sym, TUMBLE_START() AS ws, TUMBLE_END() AS we, SUM(px) FROM ticks GROUP BY sym, TUMBLE(ts, 10)",
    )
    .expect("nullary TUMBLE_START/END with TUMBLE should compile");
    c.compile_sql(
        13,
        "r9_nullary_hop_ok",
        1,
        "SELECT sym, HOP_START() AS ws, HOP_END() AS we, SUM(px) FROM ticks GROUP BY sym, HOP(ts, 5, 20)",
    )
    .expect("nullary HOP_START/END with HOP should compile");

    // Timestamp(Microsecond) INTERVAL '10' SECOND == 10_000_000 ticks
    let mc = micro_ticks_compiler();
    let mtopo = mc
        .compile_sql(
            14,
            "r9_interval_equiv_ok",
            1,
            "SELECT sym, SUM(px) FROM mticks WHERE TUMBLE_END(ts, 10000000) > 0 GROUP BY sym, TUMBLE(ts, INTERVAL '10' SECOND)",
        )
        .expect("matching resolved microsecond tick literal should compile");
    let mvpf = post_window_vpf(&mtopo);
    assert_eq!(
        mvpf.predicate,
        Some(DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Column("window_end".into())),
            op: BinaryOp::Gt,
            right: Box::new(DlqSafeExpr::Literal(LiteralValue::Int64(0))),
        })
    );
}

#[test]
fn does_not_hijack_group_by_columns_with_window_prefixes() {
    let c = prefix_col_compiler();
    let topo = c
        .compile_sql(
            20,
            "r9_no_prefix_hijack",
            1,
            "SELECT sym, \"tumble_start(foo)\" AS real_ts, \"tumble(other)\" AS real_t, SUM(px) \
             FROM pticks WHERE \"tumble_start(foo)\" > 5 \
             GROUP BY sym, \"tumble_start(foo)\", \"tumble(other)\", TUMBLE(ts, 10)",
        )
        .expect("real GROUP BY columns with window-like prefixes should compile");
    let vpf = post_window_vpf(&topo);

    let real_ts = vpf
        .projections
        .iter()
        .find(|p| p.alias == "real_ts")
        .expect("real_ts projection");
    assert_eq!(real_ts.expr, DlqSafeExpr::Column("tumble_start(foo)".into()));

    let real_t = vpf
        .projections
        .iter()
        .find(|p| p.alias == "real_t")
        .expect("real_t projection");
    assert_eq!(real_t.expr, DlqSafeExpr::Column("tumble(other)".into()));

    assert_eq!(
        vpf.predicate,
        Some(DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Column("tumble_start(foo)".into())),
            op: BinaryOp::Gt,
            right: Box::new(DlqSafeExpr::Literal(LiteralValue::Int64(5))),
        })
    );
}
