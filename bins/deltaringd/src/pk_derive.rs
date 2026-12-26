//! Output Primary Key Derivation for Stateful Join & Event-Time Window Topologies (`P0-6`).
//!
//! Strictly `#![forbid(unsafe_code)]`: prevents non-unique sink `PRIMARY KEY` declarations on
//! 1-to-N / M-to-N `join_route` and `TUMBLE`/`HOP` `event_time_window` pipelines.

#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use deltaring_connector::{CalloutTransformConfig, TableSpec, WasmTransformConfig};
use deltaring_plan::{
    CausalAsOfJoinConfig, DlqSafeExpr, EventTimeWindowConfig, MaskRuleKind, OperatorNode,
    PipelineTopology, PkDeduplicateUpsertConfig, PrivacyMaskConfig, ScdType2Config,
    StreamJoinConfig, StreamJoinType, StringViewJsonExtractConfig, VectorProjectFilterConfig,
};
use deltaring_wasm::WasmSandboxConfig;

/// Returns `true` only for deterministic, collision-resistant [`MaskRuleKind`]s that preserve
/// primary-key uniqueness (`HmacToken`, `HmacInt64`, and `Email { hash_local: true }`).
pub(crate) fn is_injective_mask_rule(kind: &MaskRuleKind) -> bool {
    matches!(
        kind,
        MaskRuleKind::HmacToken { .. }
            | MaskRuleKind::HmacInt64 { .. }
            | MaskRuleKind::Email { hash_local: true, .. }
    )
}

/// Strips the derived PK to `Vec::new()` if any PK column is masked by a non-injective rule in `privacy`.
pub(crate) fn apply_privacy_pk_filter(
    pk: Vec<String>,
    privacy: Option<&PrivacyMaskConfig>,
) -> Vec<String> {
    let Some(cfg) = privacy else { return pk; };
    let stripped = pk.iter().any(|c| {
        cfg.rules
            .iter()
            .rev()
            .find(|r| &r.column == c)
            .is_some_and(|r| !is_injective_mask_rule(&r.kind))
    });
    if stripped { Vec::new() } else { pk }
}

fn map_col_through_post_nodes(nodes: &[OperatorNode], col: &str) -> Option<String> {
    let mut cur = col.to_string();
    for node in nodes {
        match node.operator_kind.as_str() {
            "vector_project_filter" => {
                let cfg: VectorProjectFilterConfig = serde_json::from_slice(&node.config_payload).ok()?;
                if !cfg.projections.is_empty() {
                    let found = cfg.projections.iter().find(|p| {
                        matches!(&p.expr, DlqSafeExpr::Column(src) if src == &cur)
                    })?;
                    cur = found.alias.clone();
                }
            }
            "min_volume_filter" => {}
            "privacy_mask" => {
                let cfg: PrivacyMaskConfig = serde_json::from_slice(&node.config_payload).ok()?;
                if cfg
                    .rules
                    .iter()
                    .rev()
                    .find(|r| r.column == cur)
                    .is_some_and(|r| !is_injective_mask_rule(&r.kind))
                {
                    return None;
                }
            }
            "string_view_json_extract" | "json_extract" => {
                let cfg: StringViewJsonExtractConfig = serde_json::from_slice(&node.config_payload).ok()?;
                if (cfg.drop_source && cfg.source_column == cur)
                    || cfg.fields.iter().any(|f| f.alias == cur)
                {
                    return None;
                }
            }
            "wasm_sandbox" | "wasm_f64" => {
                let cfg: WasmSandboxConfig = if node.config_payload.iter().all(u8::is_ascii_whitespace) {
                    WasmSandboxConfig::default()
                } else {
                    serde_json::from_slice(&node.config_payload).ok()?
                };
                let overwritten = if !cfg.output_columns.is_empty() {
                    cfg.output_columns.iter().any(|c| c.name == cur)
                } else {
                    cfg.output_column == cur
                };
                if overwritten {
                    return None;
                }
            }
            _ => return None,
        }
    }
    Some(cur)
}

fn dedup_preserve_order(cols: Vec<String>) -> Vec<String> {
    let mut seen = BTreeSet::new();
    cols.into_iter().filter(|c| seen.insert(c.clone())).collect()
}

/// Derives a sound output primary key for a 2-table `join_route` topology:
/// - `causal_asof_join`: retains SQL-left PK (each left row emits at most 1 row).
/// - `stream_join`: retains SQL-left PK only when non-empty SQL-right PK is covered by
///   `key_columns` (N-to-1 / 1-to-1); otherwise for `INNER JOIN` emits deduplicated
///   `left.pk ∪ right.pk` mapped to output column names when both PKs are non-empty and
///   all columns survive post-projection, else `Vec::new()`; for 1-to-N `LEFT JOIN`
///   returns `Vec::new()` because unmatched left rows emit `NULL` right PK columns.
pub(crate) fn derive_join_output_pk(
    topo: &PipelineTopology,
    left: &TableSpec,
    right: &TableSpec,
) -> Vec<String> {
    for (idx, node) in topo.nodes.iter().enumerate() {
        let post = &topo.nodes[idx + 1..];
        match node.operator_kind.as_str() {
            "causal_asof_join" | "asof_join" => {
                let Ok(cfg) = serde_json::from_slice::<CausalAsOfJoinConfig>(&node.config_payload) else {
                    return Vec::new();
                };
                let sql_left = if cfg.right_table_id == Some(1) { right } else { left };
                if sql_left.pk_columns.is_empty() {
                    return Vec::new();
                }
                let mapped: Option<Vec<String>> = sql_left
                    .pk_columns
                    .iter()
                    .map(|c| map_col_through_post_nodes(post, c))
                    .collect();
                return mapped.map(dedup_preserve_order).unwrap_or_default();
            }
            "stream_join" | "wide_stream_join" => {
                let Ok(cfg) = serde_json::from_slice::<StreamJoinConfig>(&node.config_payload) else {
                    return Vec::new();
                };
                let (sql_left, sql_right) = if cfg.right_table_id == Some(1) {
                    (right, left)
                } else {
                    (left, right)
                };
                let right_pk_covered = !sql_right.pk_columns.is_empty()
                    && sql_right.pk_columns.iter().all(|c| cfg.key_columns.contains(c));
                if right_pk_covered {
                    if sql_left.pk_columns.is_empty() {
                        return Vec::new();
                    }
                    let mapped: Option<Vec<String>> = sql_left
                        .pk_columns
                        .iter()
                        .map(|c| map_col_through_post_nodes(post, c))
                        .collect();
                    return mapped.map(dedup_preserve_order).unwrap_or_default();
                }
                if cfg.join_type == StreamJoinType::Inner {
                    if sql_left.pk_columns.is_empty() || sql_right.pk_columns.is_empty() {
                        return Vec::new();
                    }
                    let mut out = Vec::with_capacity(
                        sql_left.pk_columns.len() + sql_right.pk_columns.len(),
                    );
                    for lpk in &sql_left.pk_columns {
                        let Some(m) = map_col_through_post_nodes(post, lpk) else {
                            return Vec::new();
                        };
                        out.push(m);
                    }
                    for rpk in &sql_right.pk_columns {
                        let prefixed = format!("{}{}", cfg.output_prefix, rpk);
                        let mapped = map_col_through_post_nodes(post, &prefixed).or_else(|| {
                            cfg.key_columns
                                .contains(rpk)
                                .then(|| map_col_through_post_nodes(post, rpk))
                                .flatten()
                        });
                        let Some(m) = mapped else {
                            return Vec::new();
                        };
                        out.push(m);
                    }
                    return dedup_preserve_order(out);
                }
                return Vec::new();
            }
            _ => {}
        }
    }
    Vec::new()
}

/// Returns `(sql_left_table_id, reversed_left_schema_override)` so schema probing feeds the
/// SQL-left side even when SQL reverses `join_route.tables` (`FROM tables[1] JOIN tables[0]`).
pub(crate) fn join_probe_left_binding(
    topo: &PipelineTopology,
    right: &TableSpec,
) -> (u32, Option<SchemaRef>) {
    for node in &topo.nodes {
        let right_tid = match node.operator_kind.as_str() {
            "stream_join" | "wide_stream_join" => {
                serde_json::from_slice::<StreamJoinConfig>(&node.config_payload)
                    .ok()
                    .and_then(|c| c.right_table_id)
            }
            "causal_asof_join" | "asof_join" => {
                serde_json::from_slice::<CausalAsOfJoinConfig>(&node.config_payload)
                    .ok()
                    .and_then(|c| c.right_table_id)
            }
            _ => None,
        };
        if right_tid == Some(1) {
            return (2, Some(Arc::clone(&right.schema)));
        }
    }
    (1, None)
}

/// Derives a sound output primary key for a single-table topology:
/// - `event_time_window` / `event_time_window_agg`: `(key_columns + window_start)` mapped through post nodes.
/// - `scd_type2` / `scd_type2_tracker`: `(key_columns + valid_from_column)` mapped through post nodes.
/// - `pk_deduplicate_upsert` / `pk_dedup_upsert`: `key_columns` mapped through post nodes.
/// - Other topologies: traces `source_pk` through every node via [`map_col_through_post_nodes`]
///   (stripping PK on non-identity projections, non-injective privacy masks, json/wasm overwrites, or unknown ops).
pub(crate) fn derive_single_table_output_pk(
    topo: &PipelineTopology,
    source_pk: &[String],
) -> Option<Vec<String>> {
    for (idx, node) in topo.nodes.iter().enumerate() {
        let post = &topo.nodes[idx + 1..];
        match node.operator_kind.as_str() {
            "event_time_window" | "event_time_window_agg" => {
                let Ok(cfg) = serde_json::from_slice::<EventTimeWindowConfig>(&node.config_payload) else {
                    return Some(Vec::new());
                };
                if cfg.key_columns.is_empty() {
                    return Some(Vec::new());
                }
                let mut raw = cfg.key_columns;
                if !raw.iter().any(|c| c == "window_start") {
                    raw.push("window_start".into());
                }
                let mapped: Option<Vec<String>> =
                    raw.iter().map(|c| map_col_through_post_nodes(post, c)).collect();
                return Some(mapped.map(dedup_preserve_order).unwrap_or_default());
            }
            "scd_type2" | "scd_type2_tracker" => {
                let Ok(cfg) = serde_json::from_slice::<ScdType2Config>(&node.config_payload) else {
                    return Some(Vec::new());
                };
                if cfg.key_columns.is_empty() {
                    return Some(Vec::new());
                }
                let mut raw = cfg.key_columns;
                if !raw.iter().any(|c| c == &cfg.valid_from_column) {
                    raw.push(cfg.valid_from_column);
                }
                let mapped: Option<Vec<String>> =
                    raw.iter().map(|c| map_col_through_post_nodes(post, c)).collect();
                return Some(mapped.map(dedup_preserve_order).unwrap_or_default());
            }
            "pk_deduplicate_upsert" | "pk_dedup_upsert" => {
                let Ok(cfg) = serde_json::from_slice::<PkDeduplicateUpsertConfig>(&node.config_payload) else {
                    return Some(Vec::new());
                };
                if cfg.key_columns.is_empty() {
                    return Some(Vec::new());
                }
                let mapped: Option<Vec<String>> =
                    cfg.key_columns.iter().map(|c| map_col_through_post_nodes(post, c)).collect();
                return Some(mapped.map(dedup_preserve_order).unwrap_or_default());
            }
            _ => {}
        }
    }
    if source_pk.is_empty() {
        return Some(Vec::new());
    }
    let mapped: Option<Vec<String>> =
        source_pk.iter().map(|c| map_col_through_post_nodes(&topo.nodes, c)).collect();
    Some(mapped.map(dedup_preserve_order).unwrap_or_default())
}

/// Derives the complete single-table stage output PK across `callout -> topo -> standalone_wasm -> privacy`.
pub(crate) fn derive_table_stage_output_pk(
    source_pk: &[String],
    callout: Option<&CalloutTransformConfig>,
    topo: Option<&PipelineTopology>,
    standalone_wasm: Option<&WasmTransformConfig>,
    privacy: Option<&PrivacyMaskConfig>,
) -> Vec<String> {
    let pre_topo_pk: Vec<String> = match callout {
        Some(co) if source_pk.iter().any(|pk| pk == &co.output_column) => Vec::new(),
        _ => source_pk.to_vec(),
    };
    let mut pk = match topo {
        Some(t) => derive_single_table_output_pk(t, &pre_topo_pk).unwrap_or_default(),
        None => pre_topo_pk,
    };
    if let Some(w) = standalone_wasm {
        let overwritten = if !w.output_columns.is_empty() {
            pk.iter().any(|c| w.output_columns.iter().any(|oc| &oc.name == c))
        } else {
            pk.iter().any(|c| c == &w.output_column)
        };
        if overwritten {
            pk.clear();
        }
    }
    apply_privacy_pk_filter(pk, privacy)
}

#[cfg(test)]
#[cfg(feature = "sql-compiler")]
mod tests {
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use deltaring_connector::{parse_job_yaml_expanded, JobConnectorHost, TableId, TableSpec};
    use deltaring_state::ScopedTempDir;

    use super::*;
    use crate::DefaultJobHost;

    fn join_yaml(dir: &ScopedTempDir, tables: &str, sql: &str) -> String {
        format!(
            "version: 1\nname: r12_p0_6_join\npipeline_id: 1206\nread_mode: cdc_only\nwrite_mode: upsert\n\
             source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             transform:\n  join_route:\n    tables: [{tables}]\n    target_table: public.joined_out\n  sql: \"{sql}\"\n\
             state:\n  checkpoint_dir: \"{}\"\n",
            dir.path().to_string_lossy().replace('\\', "/")
        )
    }

    fn window_yaml(dir: &ScopedTempDir, sql: &str) -> String {
        format!(
            "version: 1\nname: r12_p0_6_win\npipeline_id: 1207\nread_mode: cdc_only\nwrite_mode: upsert\n\
             source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             transform:\n  sql: \"{sql}\"\n\
             state:\n  checkpoint_dir: \"{}\"\n",
            dir.path().to_string_lossy().replace('\\', "/")
        )
    }

    fn cust_spec() -> TableSpec {
        let s = Arc::new(Schema::new(vec![
            Field::new("cust_id", DataType::Int64, false),
            Field::new("cname", DataType::Utf8View, true),
        ]));
        TableSpec::new(TableId::new("public", "customers"), s, vec!["cust_id".into()])
    }

    fn orders_spec() -> TableSpec {
        let s = Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("cust_id", DataType::Int64, false),
            Field::new("amount", DataType::Float64, false),
        ]));
        TableSpec::new(TableId::new("public", "orders"), s, vec!["order_id".into()])
    }

    #[test]
    fn r12_p0_6_join_route_derives_safe_output_pk_for_1_to_n_n_to_1_left_and_asof() {
        let dir = ScopedTempDir::new("r12_p0_6_join_pk");
        let mut host = DefaultJobHost::new(None, None).with_dry_run(true);
        let cust = cust_spec();
        let ord = orders_spec();

        // 1) 1-to-N INNER JOIN with both PKs projected -> composite [cust_id, order_id]
        let s1 = parse_job_yaml_expanded(&join_yaml(
            &dir,
            "public.customers, public.orders",
            "SELECT c.cust_id, o.order_id, o.amount FROM customers c JOIN orders o ON c.cust_id = o.cust_id",
        ))
        .unwrap();
        let mut st1 = host.build_join_transform(&s1, &cust, &ord, 1).unwrap();
        assert_eq!(st1.output_table_spec(&cust).unwrap().pk_columns, vec!["cust_id", "order_id"]);

        // 2) 1-to-N INNER JOIN omitting right PK -> MUST drop to keyless [] (NOT [cust_id]!)
        let s2 = parse_job_yaml_expanded(&join_yaml(
            &dir,
            "public.customers, public.orders",
            "SELECT c.cust_id, o.amount FROM customers c JOIN orders o ON c.cust_id = o.cust_id",
        ))
        .unwrap();
        let mut st2 = host.build_join_transform(&s2, &cust, &ord, 2).unwrap();
        assert!(st2.output_table_spec(&cust).unwrap().pk_columns.is_empty());

        // 3) 1-to-N INNER JOIN with aliases -> [cid, oid]
        let s3 = parse_job_yaml_expanded(&join_yaml(
            &dir,
            "public.customers, public.orders",
            "SELECT c.cust_id AS cid, o.order_id AS oid, o.amount FROM customers c JOIN orders o ON c.cust_id = o.cust_id",
        ))
        .unwrap();
        let mut st3 = host.build_join_transform(&s3, &cust, &ord, 3).unwrap();
        assert_eq!(st3.output_table_spec(&cust).unwrap().pk_columns, vec!["cid", "oid"]);

        // 4) 1-to-N LEFT JOIN -> MUST be keyless [] because unmatched left rows have NULL right PK!
        let s4 = parse_job_yaml_expanded(&join_yaml(
            &dir,
            "public.customers, public.orders",
            "SELECT c.cust_id, o.order_id, o.amount FROM customers c LEFT JOIN orders o ON c.cust_id = o.cust_id",
        ))
        .unwrap();
        let mut st4 = host.build_join_transform(&s4, &cust, &ord, 4).unwrap();
        assert!(st4.output_table_spec(&cust).unwrap().pk_columns.is_empty());

        // 5) N-to-1 LEFT JOIN (orders -> customers, right PK [cust_id] covered by key_columns) -> retains [order_id]
        let s5 = parse_job_yaml_expanded(&join_yaml(
            &dir,
            "public.orders, public.customers",
            "SELECT o.order_id, o.amount, c.cname FROM orders o LEFT JOIN customers c ON o.cust_id = c.cust_id",
        ))
        .unwrap();
        let mut st5 = host.build_join_transform(&s5, &ord, &cust, 5).unwrap();
        assert_eq!(st5.output_table_spec(&ord).unwrap().pk_columns, vec!["order_id"]);

        // 6) Reversed SQL join order (tables=[orders, customers], SQL `FROM customers c JOIN orders o`) -> [cust_id, order_id]
        let s6 = parse_job_yaml_expanded(&join_yaml(
            &dir,
            "public.orders, public.customers",
            "SELECT c.cust_id, o.order_id, o.amount FROM customers c JOIN orders o ON c.cust_id = o.cust_id",
        ))
        .unwrap();
        let mut st6 = host.build_join_transform(&s6, &ord, &cust, 6).unwrap();
        assert_eq!(st6.output_table_spec(&ord).unwrap().pk_columns, vec!["cust_id", "order_id"]);

        // 7) Causal AS OF JOIN -> retains left PK [trade_id]
        let trades = TableSpec::new(
            TableId::new("public", "trades"),
            Arc::new(Schema::new(vec![
                Field::new("trade_id", DataType::Int64, false),
                Field::new("sym", DataType::Utf8View, false),
                Field::new("ts", DataType::Int64, false),
            ])),
            vec!["trade_id".into()],
        );
        let quotes = TableSpec::new(
            TableId::new("public", "quotes"),
            Arc::new(Schema::new(vec![
                Field::new("sym", DataType::Utf8View, false),
                Field::new("ts", DataType::Int64, false),
                Field::new("bid", DataType::Float64, false),
            ])),
            vec!["sym".into(), "ts".into()],
        );
        let s7 = parse_job_yaml_expanded(&join_yaml(
            &dir,
            "public.trades, public.quotes",
            "SELECT t.trade_id, t.sym, q.bid FROM trades t AS OF JOIN quotes q ON t.sym = q.sym AND q.ts <= t.ts",
        ))
        .unwrap();
        let mut st7 = host.build_join_transform(&s7, &trades, &quotes, 7).unwrap();
        assert_eq!(st7.output_table_spec(&trades).unwrap().pk_columns, vec!["trade_id"]);
    }

    #[test]
    fn r12_p0_6_event_time_window_derives_group_keys_plus_window_start_or_keyless() {
        let dir = ScopedTempDir::new("r12_p0_6_win_pk");
        let mut host = DefaultJobHost::new(None, None).with_dry_run(true);
        let ticks = TableSpec::new(
            TableId::new("public", "ticks"),
            Arc::new(Schema::new(vec![
                Field::new("sym", DataType::Utf8View, false),
                Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), false),
                Field::new("vol", DataType::Float64, false),
            ])),
            vec!["sym".into()],
        );

        // 1) HOP window projecting window_start -> [sym, window_start]
        let s1 = parse_job_yaml_expanded(&window_yaml(
            &dir,
            "SELECT sym, HOP(ts, INTERVAL '10 seconds', INTERVAL '1 minute') AS window_start, SUM(vol) AS total_vol FROM ticks GROUP BY sym, HOP(ts, INTERVAL '10 seconds', INTERVAL '1 minute')",
        ))
        .unwrap();
        let mut st1 = host.build_table_transform(&s1, &ticks, 1).unwrap().unwrap();
        assert_eq!(st1.output_table_spec(&ticks).unwrap().pk_columns, vec!["sym", "window_start"]);

        // 2) TUMBLE window projecting aliased window_start -> [sym, win_ts]
        let s2 = parse_job_yaml_expanded(&window_yaml(
            &dir,
            "SELECT sym, TUMBLE(ts, INTERVAL '1 minute') AS win_ts, SUM(vol) AS total_vol FROM ticks GROUP BY sym, TUMBLE(ts, INTERVAL '1 minute')",
        ))
        .unwrap();
        let mut st2 = host.build_table_transform(&s2, &ticks, 2).unwrap().unwrap();
        assert_eq!(st2.output_table_spec(&ticks).unwrap().pk_columns, vec!["sym", "win_ts"]);

        // 3) TUMBLE window omitting window_start -> MUST be keyless [] (NOT [sym]!)
        let s3 = parse_job_yaml_expanded(&window_yaml(
            &dir,
            "SELECT sym, SUM(vol) AS total_vol FROM ticks GROUP BY sym, TUMBLE(ts, INTERVAL '1 minute')",
        ))
        .unwrap();
        let mut st3 = host.build_table_transform(&s3, &ticks, 3).unwrap().unwrap();
        assert!(
            st3.output_table_spec(&ticks).unwrap().pk_columns.is_empty(),
            "TUMBLE window omitting window_start MUST NOT reuse source pk [sym]"
        );
    }
}

#[cfg(test)]
mod unit_tests {
    use std::path::PathBuf;

    use deltaring_connector::WasmV2ColumnConfig;

    use super::*;

    #[test]
    fn r13_p0_4_standalone_wasm_v1_and_v2_pk_overwrite_strips_pk() {
        let pk = vec!["id".to_string()];
        let w_v1_hit = WasmTransformConfig {
            path: PathBuf::from("udf.wasm"),
            input_column: "price".into(),
            output_column: "id".into(),
            input_columns: Vec::new(),
            output_columns: Vec::new(),
            max_memory_mb: 16,
            fuel_per_row: None,
        };
        assert!(derive_table_stage_output_pk(&pk, None, None, Some(&w_v1_hit), None).is_empty());

        let w_v1_miss = WasmTransformConfig { output_column: "score".into(), ..w_v1_hit.clone() };
        assert_eq!(derive_table_stage_output_pk(&pk, None, None, Some(&w_v1_miss), None), vec!["id"]);

        let w_v2_hit = WasmTransformConfig {
            output_columns: vec![
                WasmV2ColumnConfig { name: "score".into(), data_type: "float64".into(), precision: None, scale: None },
                WasmV2ColumnConfig { name: "id".into(), data_type: "int64".into(), precision: None, scale: None },
            ],
            ..w_v1_miss.clone()
        };
        assert!(derive_table_stage_output_pk(&pk, None, None, Some(&w_v2_hit), None).is_empty());

        let w_v2_miss = WasmTransformConfig {
            output_columns: vec![WasmV2ColumnConfig {
                name: "score".into(),
                data_type: "float64".into(),
                precision: None,
                scale: None,
            }],
            ..w_v1_hit
        };
        assert_eq!(derive_table_stage_output_pk(&pk, None, None, Some(&w_v2_miss), None), vec!["id"]);
    }
}
