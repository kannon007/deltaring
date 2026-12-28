//! Round-8 regression tests for `deltaring-plan` event-time window `GROUP BY` lowering (`R8-PE-1`).

#![cfg(feature = "sql-compiler")]
#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use deltaring_plan::{PlanError, SqlCompiler};

fn ticks_compiler() -> SqlCompiler {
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

fn assert_sql_compile_err_contains(sql: &str, expected_substr: &str) {
    let compiler = ticks_compiler();
    let err = compiler
        .compile_sql(1, "r8_win_test", 1, sql)
        .expect_err("expected SQL compilation to fail");
    match err {
        PlanError::SqlCompile(msg) => assert!(
            msg.contains(expected_substr),
            "expected SqlCompile error containing {expected_substr:?}, got {msg:?} for SQL: {sql}"
        ),
        other => panic!(
            "expected PlanError::SqlCompile containing {expected_substr:?}, got {other:?} for SQL: {sql}"
        ),
    }
}

#[test]
fn rejects_multiple_distinct_window_expressions_in_group_by() {
    let cases = [
        (
            "SELECT sym, TUMBLE(ts, 10) AS w1, HOP(ts, 5, 20) AS w2, SUM(px) FROM ticks GROUP BY sym, TUMBLE(ts, 10), HOP(ts, 5, 20)",
            "at most one TUMBLE or HOP",
        ),
        (
            "SELECT sym, HOP(ts, 5, 20) AS w1, TUMBLE(ts, 10) AS w2, SUM(px) FROM ticks GROUP BY sym, HOP(ts, 5, 20), TUMBLE(ts, 10)",
            "at most one TUMBLE or HOP",
        ),
        (
            "SELECT sym, TUMBLE(ts, 10) AS w1, TUMBLE(ts, 20) AS w2, SUM(px) FROM ticks GROUP BY sym, TUMBLE(ts, 10), TUMBLE(ts, 20)",
            "at most one TUMBLE or HOP",
        ),
        (
            "SELECT sym, TUMBLE(ts, 10) AS w1, TUMBLE(ts2, 10) AS w2, SUM(px) FROM ticks GROUP BY sym, TUMBLE(ts, 10), TUMBLE(ts2, 10)",
            "at most one TUMBLE or HOP",
        ),
        (
            "SELECT sym, HOP(ts, 5, 20) AS w1, HOP(ts, 10, 30) AS w2, SUM(px) FROM ticks GROUP BY sym, HOP(ts, 5, 20), HOP(ts, 10, 30)",
            "at most one TUMBLE or HOP",
        ),
        (
            "SELECT sym, TUMBLE(ts, 10) AS w1, SUM(px) FROM ticks GROUP BY sym, TUMBLE(ts, 10), TUMBLE(ts)",
            "unsupported GROUP BY function",
        ),
    ];

    for (sql, expected) in cases {
        assert_sql_compile_err_contains(sql, expected);
    }
}

#[test]
fn allows_single_window_expression_with_aliases_and_hop() {
    let compiler = ticks_compiler();

    let tumble_sql = "SELECT sym, TUMBLE(ts, 10) AS w1, TUMBLE(ts, 10) AS w2, SUM(px) FROM ticks GROUP BY sym, TUMBLE(ts, 10)";
    compiler
        .compile_sql(2, "r8_single_tumble_aliases", 1, tumble_sql)
        .expect("single TUMBLE with two SELECT aliases should compile");

    let hop_sql = "SELECT sym, HOP(ts, 5, 20) AS w, SUM(px) FROM ticks GROUP BY sym, HOP(ts, 5, 20)";
    compiler
        .compile_sql(3, "r8_single_hop", 1, hop_sql)
        .expect("single HOP window should compile");
}
