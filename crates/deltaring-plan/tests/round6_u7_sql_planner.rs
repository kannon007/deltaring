#![cfg(feature = "sql-compiler")]
//! Round-6 Unit U7 regression tests (`R6-PE-3`, `R6-PE-9`).

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_core::{DeltaBatch, FrameEnvelope, FrameKind};
use deltaring_plan::{PipelineAssembler, SqlCompiler};

fn run_sql_single_table(compiler: &SqlCompiler, rb: RecordBatch, sql: &str) -> RecordBatch {
    let topo = compiler.compile_sql(60, "r6_u7", 1, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut rt = PipelineAssembler::with_builtins()
        .assemble(&topo)
        .unwrap()
        .into_runtime(None, None);
    let n = rb.num_rows() as u32;
    rt.step_frame(DeltaBatch::try_new(FrameEnvelope::new_data(60, 1, 0, 1, 100, 1, n), rb, None, None).unwrap()).unwrap();
    rt.step_frame(DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 60, 1, 0, 1, 100, 1),
        Arc::new(Schema::empty()),
    ))
    .unwrap();
    rt.committed_batches().last().unwrap().clone()
}

#[test]
fn r6_pe3_wildcard_rn_disambiguation_and_qualify_collisions() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 1])),
            Arc::new(Int64Array::from(vec![10, 20])),
            Arc::new(Int64Array::from(vec![5, 7])),
        ],
    )
    .unwrap();
    let mut compiler = SqlCompiler::new();
    compiler.register_table_with_pk("t", 1, Arc::clone(&schema), vec!["id".into()]);

    for (sql, expected_rn) in [
        ("SELECT *, val AS rn FROM (SELECT id, val, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM t) WHERE rn = 1", 7i64),
        ("SELECT *, 1 AS rn FROM (SELECT id, val, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM t) WHERE rn = 1", 1),
        ("SELECT *, rn + 1 AS rn FROM (SELECT id, val, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM t) WHERE rn = 1", 2),
        ("SELECT *, rn FROM (SELECT id, val, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM t) WHERE rn = 1", 1),
        ("SELECT *, q.rn FROM (SELECT id, val, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM t) q WHERE q.rn = 1", 1),
        ("SELECT q.*, q.val AS rn FROM (SELECT id, val, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM t) q WHERE q.rn = 1", 7),
        ("SELECT *, val AS rn FROM (SELECT id, val * 1 AS val, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM t) WHERE rn = 1", 7),
        ("SELECT *, rn + 1 AS rn FROM (SELECT id, val * 2 AS v2, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM t) WHERE rn = 1", 2),
    ] {
        let out = run_sql_single_table(&compiler, rb.clone(), sql);
        let row = out.num_rows() - 1;
        assert_eq!(out.schema().fields().iter().filter(|f| f.name() == "rn").count(), 1, "{sql}: {:?}", out.schema());
        assert!(out.schema().index_of("__dr_rn_dedup").is_err(), "{sql}: {:?}", out.schema());
        let got = out.column_by_name("rn").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(row);
        assert_eq!(got, expected_rn, "{sql}");
    }

    // Quoted uppercase "RN" must match exact identifier semantics.
    let q_sql = "SELECT *, val AS \"RN\" FROM (SELECT id, val, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS \"RN\" FROM t) WHERE \"RN\" = 1";
    let q_out = run_sql_single_table(&compiler, rb, q_sql);
    assert!(q_out.schema().index_of("__dr_rn_dedup").is_err(), "{:?}", q_out.schema());
    assert_eq!(q_out.column_by_name("RN").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(q_out.num_rows() - 1), 7);

    // Table already containing __dr_rn, __dr_qualify_pred, __dr_q, and __dr_rn_dedup.
    let collide_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("__dr_rn", DataType::Int64, false),
        Field::new("__dr_qualify_pred", DataType::Int64, false),
        Field::new("__dr_q", DataType::Int64, false),
        Field::new("__dr_rn_dedup", DataType::Int64, false),
    ]));
    let collide_rb = RecordBatch::try_new(
        Arc::clone(&collide_schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 1])),
            Arc::new(Int64Array::from(vec![10, 20])),
            Arc::new(Int64Array::from(vec![11, 22])),
            Arc::new(Int64Array::from(vec![33, 44])),
            Arc::new(Int64Array::from(vec![55, 66])),
            Arc::new(Int64Array::from(vec![77, 88])),
        ],
    )
    .unwrap();
    let mut c2 = SqlCompiler::new();
    c2.register_table_with_pk("t", 1, Arc::clone(&collide_schema), vec!["id".into()]);
    let out_qual = run_sql_single_table(
        &c2,
        collide_rb.clone(),
        "SELECT * FROM t QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) = 1",
    );
    let r = out_qual.num_rows() - 1;
    assert_eq!(out_qual.column_by_name("__dr_rn").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(r), 22);
    assert_eq!(out_qual.column_by_name("__dr_qualify_pred").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(r), 44);
    assert_eq!(out_qual.column_by_name("__dr_q").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(r), 66);
    assert!(out_qual.schema().index_of("__dr_rn_1").is_err(), "{:?}", out_qual.schema());

    let out_dedup = run_sql_single_table(
        &c2,
        collide_rb,
        "SELECT *, __dr_rn AS rn FROM (SELECT id, __dr_rn, __dr_rn_dedup, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM t) WHERE rn = 1",
    );
    let r2 = out_dedup.num_rows() - 1;
    assert_eq!(out_dedup.column_by_name("rn").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(r2), 22);
    assert_eq!(out_dedup.column_by_name("__dr_rn_dedup").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(r2), 88);
    assert!(out_dedup.schema().index_of("__dr_rn_dedup_1").is_err(), "{:?}", out_dedup.schema());
}

#[test]
fn r6_pe9_asof_match_condition_quote_and_comment_aware_scan() {
    let trades = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("my_match_condition", DataType::Int64, true),
    ]));
    let quotes = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("px", DataType::Float64, false),
    ]));
    let mut compiler = SqlCompiler::new();
    compiler.register_table_with_id("trades", 1, Arc::clone(&trades));
    compiler.register_table_with_id("quotes", 2, quotes);

    for sql in [
        "SELECT l.sym, r.px, 'MATCH_CONDITION' AS note FROM trades l AS OF JOIN quotes r ON l.sym = r.sym AND r.ts <= l.ts",
        "SELECT l.sym, r.px, 'it''s MATCH_CONDITION' AS note FROM trades l AS OF JOIN quotes r ON l.sym = r.sym AND r.ts <= l.ts",
        "SELECT l.sym, r.px, l.my_match_condition FROM trades l AS OF JOIN quotes r ON l.sym = r.sym AND r.ts <= l.ts -- MATCH_CONDITION",
        "SELECT l.sym, r.px FROM trades l /* /* nested */ MATCH_CONDITION */ AS OF JOIN quotes r ON l.sym = r.sym AND r.ts <= l.ts",
    ] {
        let topo = compiler.compile_sql(61, "r6_pe9", 1, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert!(topo.nodes.iter().any(|n| n.operator_kind == "causal_asof_join"), "{sql}: {:?}", topo.nodes);
    }

    // Commented `AS OF JOIN` in a plain SELECT must not trigger ASOF AST validation.
    let plain_sql = "SELECT sym, ts FROM trades -- AS OF JOIN quotes r ON sym = r.sym";
    let topo = compiler.compile_sql(62, "plain", 1, plain_sql).expect("plain select with comment");
    assert_eq!(topo.nodes.len(), 1);
    assert_eq!(topo.nodes[0].operator_kind, "vector_project_filter");

    // Quoted `'AS OF JOIN'` literal in plain SELECT must remain untouched.
    let lit_sql = "SELECT sym, 'AS OF JOIN' AS note FROM trades";
    let topo_lit = compiler.compile_sql(63, "lit", 1, lit_sql).expect("plain select with literal");
    let rb = RecordBatch::try_new(
        trades,
        vec![
            Arc::new(StringViewArray::from(vec!["AAPL"])),
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![Some(0)])),
        ],
    )
    .unwrap();
    let mut rt = PipelineAssembler::with_builtins().assemble(&topo_lit).unwrap().into_runtime(None, None);
    rt.step_frame(DeltaBatch::try_new(FrameEnvelope::new_data(63, 1, 0, 1, 100, 1, 1), rb, None, None).unwrap()).unwrap();
    rt.step_frame(DeltaBatch::new_control(FrameEnvelope::new_control(FrameKind::EpochBarrier, 63, 1, 0, 1, 100, 1), Arc::new(Schema::empty()))).unwrap();
    let out = rt.committed_batches().last().unwrap();
    assert_eq!(out.column_by_name("note").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "AS OF JOIN");
}
