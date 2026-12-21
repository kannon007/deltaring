//! M2 Transform Helpers for `DefaultJobHost` (`P1` Wasm ABI v2, `C2` Privacy Masking,
//! `B4.1` 2-Table Streaming Join Compilation, `B4.2` Watermark & `B5.1` Retention Wiring).
//!
//! Strictly `#![forbid(unsafe_code)]`.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::{
    lookup_table_config, AsyncCheckpointReaper, BatchTransformStage, ConnectorError, JobSpec,
    PrivacyJobConfig, RingTransformStage, SinkConfig, TableId, TableSpec, WasmTransformConfig,
    WasmV2ColumnConfig,
};
use deltaring_plan::{
    PipelineAssembler, PipelineTopology, PrivacyColumnRule, PrivacyMaskCartridge,
    PrivacyMaskConfig,
};
use deltaring_ring::{CheckpointCoordinator, DeterministicRingRuntime, OperatorCartridge};
use deltaring_state::{
    CheckpointFs, FjallStateStore, LocalCheckpointFs, MirroredCheckpointFs,
};
use deltaring_wasm::{
    HotSwappableWasmCartridge, TrapPolicy, WasmArrowType, WasmColumnSpec, WasmHotSwapHandle,
    WasmRuntimeEngine, WasmSandboxConfig, DEFAULT_BASE_FUEL, DEFAULT_FUEL_PER_ROW,
};

pub(crate) type BuiltPrivacyCartridge =
    (Box<dyn OperatorCartridge>, Arc<RwLock<BTreeSet<String>>>, BTreeSet<String>);
pub(crate) type BuiltWasmCartridge = (Box<dyn OperatorCartridge>, WasmHotSwapHandle, Arc<WasmRuntimeEngine>);

pub(crate) fn build_standalone_wasm_cartridge(
    w: &WasmTransformConfig,
    embedded_wasm: Option<&[u8]>,
) -> Result<BuiltWasmCartridge, ConnectorError> {
    let engine = Arc::new(
        WasmRuntimeEngine::new().map_err(|e| ConnectorError::Protocol(format!("wasm engine init: {e}")))?,
    );
    let bytes = match embedded_wasm {
        Some(b) if !b.is_empty() => b.to_vec(),
        _ => fs::read(&w.path).map_err(|e| {
            ConnectorError::InvalidInput(format!("read wasm '{}': {e}", w.path.display()))
        })?,
    };
    let plugin = engine
        .prepare_module(&bytes)
        .map_err(|e| ConnectorError::InvalidInput(format!("compile wasm '{}': {e}", w.path.display())))?;
    let cfg = build_wasm_sandbox_cfg(w)?;
    let cart = HotSwappableWasmCartridge::new(cfg, plugin)
        .map_err(|e| ConnectorError::InvalidInput(format!("init wasm cartridge: {e}")))?;
    let handle = cart.hot_swap_handle();
    Ok((Box::new(cart), handle, engine))
}

pub(crate) fn make_wasm_reload_fn(
    path: PathBuf,
    max_memory_bytes: usize,
    base_fuel: u64,
    engine: Arc<WasmRuntimeEngine>,
    handles: Vec<WasmHotSwapHandle>,
) -> deltaring_connector::WasmReloadFn {
    Box::new(move || {
        let bytes = fs::read(&path).map_err(|e| {
            ConnectorError::InvalidInput(format!("reload read wasm '{}': {e}", path.display()))
        })?;
        let plugin = engine.prepare_module(&bytes).map_err(|e| {
            ConnectorError::InvalidInput(format!("reload compile wasm '{}': {e}", path.display()))
        })?;
        engine
            .validate_plugin(&plugin, max_memory_bytes, base_fuel)
            .map_err(|e| ConnectorError::InvalidInput(format!("reload validate wasm: {e}")))?;
        let mut last_gen = 0u64;
        for h in &handles {
            last_gen = h
                .try_hot_swap(Arc::clone(&plugin))
                .map_err(|e| ConnectorError::InvalidInput(format!("reload swap wasm: {e}")))?;
        }
        Ok(last_gen)
    })
}

pub(crate) fn parse_wasm_v2_arrow_type(c: &WasmV2ColumnConfig) -> Result<WasmArrowType, ConnectorError> {
    match c.data_type.trim().to_ascii_lowercase().as_str() {
        "int64" | "bigint" => Ok(WasmArrowType::Int64),
        "float64" | "double" => Ok(WasmArrowType::Float64),
        "decimal128" | "decimal" => Ok(WasmArrowType::Decimal128 {
            precision: c.precision.unwrap_or(18),
            scale: c.scale.unwrap_or(2),
        }),
        "timestamp" | "timestamp_micros" => Ok(WasmArrowType::TimestampMicros),
        "utf8view" | "utf8" | "string" => Ok(WasmArrowType::Utf8View),
        "binaryview" | "binary" | "bytes" => Ok(WasmArrowType::BinaryView),
        "boolean" | "bool" => Ok(WasmArrowType::Boolean),
        other => Err(ConnectorError::InvalidInput(format!(
            "unsupported Wasm ABI v2 output column type '{other}' for '{}'",
            c.name
        ))),
    }
}

pub(crate) fn build_wasm_sandbox_cfg(w: &WasmTransformConfig) -> Result<WasmSandboxConfig, ConnectorError> {
    let mut output_columns = Vec::with_capacity(w.output_columns.len());
    for c in &w.output_columns {
        output_columns.push(WasmColumnSpec {
            name: c.name.clone(),
            data_type: parse_wasm_v2_arrow_type(c)?,
        });
    }
    Ok(WasmSandboxConfig {
        max_memory_bytes: (w.max_memory_mb as usize).saturating_mul(1024 * 1024),
        base_fuel: DEFAULT_BASE_FUEL,
        fuel_per_row: w.fuel_per_row.unwrap_or(DEFAULT_FUEL_PER_ROW),
        trap_policy: TrapPolicy::BypassToDlq,
        input_column: w.input_column.clone(),
        output_column: w.output_column.clone(),
        input_columns: w.input_columns.clone(),
        output_columns,
    })
}

pub(crate) fn append_wasm_output_fields(in_schema: &SchemaRef, w: &WasmTransformConfig) -> Result<SchemaRef, ConnectorError> {
    let mut fields: Vec<Arc<Field>> = in_schema.fields().iter().cloned().collect();
    let specs: Vec<(String, DataType)> = if !w.output_columns.is_empty() {
        w.output_columns
            .iter()
            .map(|c| parse_wasm_v2_arrow_type(c).map(|t| (c.name.clone(), t.to_arrow_type())))
            .collect::<Result<Vec<_>, _>>()?
    } else {
        vec![(w.output_column.clone(), DataType::Float64)]
    };
    for (name, dt) in specs {
        let new_f = Arc::new(Field::new(name.clone(), dt, true));
        if let Some(pos) = fields.iter().position(|f| f.name() == &name) {
            fields[pos] = new_f;
        } else {
            fields.push(new_f);
        }
    }
    Ok(Arc::new(Schema::new_with_metadata(fields, in_schema.metadata().clone())))
}

/// Builds a stateless [`PrivacyMaskCartridge`] for `table` when `transform.privacy` has rules or
/// `mask_default` policy active, returning both the operator and its fail-closed column handle.
pub(crate) fn build_privacy_cartridge_for_table(
    priv_cfg: &PrivacyJobConfig,
    table: &TableId,
) -> Result<Option<BuiltPrivacyCartridge>, ConnectorError> {
    let raw_rules = priv_cfg.rules_for_table(table);
    let mut rules: Vec<PrivacyColumnRule> = Vec::new();
    if let Some(list) = raw_rules {
        for v in list {
            let parsed: PrivacyColumnRule = serde_json::from_value(v.clone()).map_err(|e| {
                ConnectorError::InvalidInput(format!(
                    "invalid transform.privacy rule for '{}': {e}",
                    table.qualified_name()
                ))
            })?;
            rules.push(parsed);
        }
    }
    let Some(key) = priv_cfg.resolve_key()? else {
        return Ok(None);
    };
    let rule_cols: BTreeSet<String> = rules.iter().map(|r| r.column.clone()).collect();
    let cart = PrivacyMaskCartridge::new(PrivacyMaskConfig {
        key,
        default_domain: priv_cfg.default_domain.clone(),
        rules,
    })
    .map_err(|e| ConnectorError::InvalidInput(format!("init privacy_mask: {e}")))?;
    let fc_handle = cart.fail_closed_columns_handle();
    Ok(Some((Box::new(cart), fc_handle, rule_cols)))
}

fn build_privacy_cartridge_for_join(
    priv_cfg: &PrivacyJobConfig, left: &TableId, right: &TableId,
    raw_target: Option<&TableId>, target_tbl: Option<&TableId>,
) -> Result<Option<BuiltPrivacyCartridge>, ConnectorError> {
    let Some(key) = priv_cfg.resolve_key()? else { return Ok(None); };
    let mut rules: Vec<PrivacyColumnRule> = Vec::new();
    let mut push_list = |list: Option<&Vec<serde_json::Value>>, label: &str| -> Result<(), ConnectorError> {
        for v in list.into_iter().flatten() {
            rules.push(serde_json::from_value(v.clone()).map_err(|e| {
                ConnectorError::InvalidInput(format!("invalid transform.privacy rule for '{label}': {e}"))
            })?);
        }
        Ok(())
    };
    push_list(priv_cfg.rules.get("*"), "*")?;
    push_list(lookup_table_config(&priv_cfg.rules, left), &left.qualified_name())?;
    push_list(lookup_table_config(&priv_cfg.rules, right), &right.qualified_name())?;
    if let Some(rt) = raw_target { push_list(lookup_table_config(&priv_cfg.rules, rt), &rt.qualified_name())?; }
    if let Some(tt) = target_tbl.filter(|t| Some(*t) != raw_target) {
        push_list(lookup_table_config(&priv_cfg.rules, tt), &tt.qualified_name())?;
    }
    let rule_cols: BTreeSet<String> = rules.iter().map(|r| r.column.clone()).collect();
    let cart = PrivacyMaskCartridge::new(PrivacyMaskConfig { key, default_domain: priv_cfg.default_domain.clone(), rules })
        .map_err(|e| ConnectorError::InvalidInput(format!("init join privacy_mask: {e}")))?;
    let fc_handle = cart.fail_closed_columns_handle();
    Ok(Some((Box::new(cart), fc_handle, rule_cols)))
}

/// Compiles & mounts a shared 2-table `route_to_table` streaming join stage (`B4.1`).
pub(crate) fn build_routed_join_stage(
    spec: &JobSpec,
    left: &TableSpec,
    right: &TableSpec,
    sink_ord: u32,
    dry_run_mode: bool,
    reaper: Arc<AsyncCheckpointReaper>,
    precompiled: Option<&PipelineTopology>,
) -> Result<Box<dyn BatchTransformStage>, ConnectorError> {
    let tx = spec.transform.as_ref().ok_or_else(|| {
        ConnectorError::InvalidInput("join_route requires transform block".into())
    })?;
    let topo = if let Some(pre) = precompiled {
        pre.clone()
    } else if let Some(ref pb) = tx.topology_pb {
        let bytes = std::fs::read(pb).map_err(|e| {
            ConnectorError::InvalidInput(format!("read topology_pb '{}': {e}", pb.display()))
        })?;
        deltaring_plan::decode_topology(&bytes).map_err(|e| {
            ConnectorError::InvalidInput(format!("decode topology_pb '{}': {e}", pb.display()))
        })?
    } else if let Some(ref sql) = tx.sql {
        compile_two_table_sql(spec, left, right, sql)?
    } else {
        return Err(ConnectorError::InvalidInput(
            "join_route requires transform.sql or transform.topology_pb".into(),
        ));
    };

    let pipeline_id = spec.resolved_pipeline_id();
    let (assembled, _, _) = PipelineAssembler::assemble_with_wasm_hotswap(&topo)
        .map_err(|e| ConnectorError::InvalidInput(format!("assemble join topology: {e}")))?;
    let mut operators = assembled.operators;
    let mut fail_closed_mask_cols = None;
    if let Some(ref priv_cfg) = tx.privacy {
        let raw_target = tx.join_route.as_ref().map(|jr| match jr.target_table.split_once('.') {
            Some((ns, name)) => TableId::new(ns, name),
            None => TableId::new(&left.id.namespace, &jr.target_table),
        });
        let target_tbl = raw_target.as_ref().map(|rt| spec.sink.target_table_for(rt));
        if let Some((cart, fc_handle, _)) = build_privacy_cartridge_for_join(
            priv_cfg, &left.id, &right.id, raw_target.as_ref(), target_tbl.as_ref(),
        )? {
            operators.push(cart);
            fail_closed_mask_cols = Some(fc_handle);
        }
    }
    let mut runtime = DeterministicRingRuntime::new(None, operators, None);
    let ckpt_coord = if !dry_run_mode {
        let ring_dir = spec.state.checkpoint_dir.join("ring").join(format!("t{sink_ord}"));
        let fjall_dir = ring_dir.join("fjall");
        let cache_bytes = (spec.limits.fjall_cache_bytes as u64).max(4 * 1024 * 1024);
        let retain = spec.state.retention.retain_checkpoints;
        let store = Arc::new(FjallStateStore::open_with_max_undo(
            &fjall_dir,
            cache_bytes,
            retain.max(32),
        )?);
        runtime = runtime.with_mode_b(store);
        let ckpt_fs = wrap_ring_checkpoint_fs(spec, &ring_dir, &format!("ring/t{sink_ord}"))?;
        Some(
            CheckpointCoordinator::new(&ring_dir, pipeline_id)
                .with_checkpoint_fs(ckpt_fs)
                .with_retain_checkpoints(retain)
                .with_deferred_gc(true),
        )
    } else {
        None
    };

    let mut src_ids = BTreeMap::new();
    src_ids.insert(left.id.clone(), 1);
    src_ids.insert(right.id.clone(), 2);

    let mut stage = RingTransformStage::new(pipeline_id, sink_ord, true, runtime, ckpt_coord)
        .with_source_table_ids(src_ids)
        .with_gc_reaper(reaper)
        .with_output_pk_override(crate::pk_derive::derive_join_output_pk(&topo, left, right));
    if let Some(ref wm) = tx.watermark {
        stage = stage.with_watermark(wm.clone());
    }
    if let Some(fc) = fail_closed_mask_cols {
        stage = stage.with_fail_closed_mask_cols(fc);
    }
    let (probe_tid, probe_override_schema) = crate::pk_derive::join_probe_left_binding(&topo, right);
    let probe_topo = topo;
    stage = stage.with_schema_probe(Box::new(move |in_schema: &SchemaRef| {
        let eff_in = probe_override_schema.as_ref().unwrap_or(in_schema);
        crate::transform_host::probe_topology_schema(&probe_topo, eff_in, probe_tid)
    }));
    Ok(Box::new(stage))
}

#[cfg(feature = "sql-compiler")]
fn compile_two_table_sql(
    spec: &JobSpec,
    left: &TableSpec,
    right: &TableSpec,
    sql: &str,
) -> Result<PipelineTopology, ConnectorError> {
    let mut compiler = deltaring_plan::SqlCompiler::new();
    compiler.register_table_with_pk(&left.id.name, 1, Arc::clone(&left.schema), left.pk_columns.clone());
    compiler.register_table_with_pk(&right.id.name, 2, Arc::clone(&right.schema), right.pk_columns.clone());
    compiler
        .compile_sql(spec.resolved_pipeline_id(), &spec.name, 1, sql)
        .map_err(|e| ConnectorError::InvalidInput(format!("join transform.sql compile failed: {e}")))
}

#[cfg(not(feature = "sql-compiler"))]
fn compile_two_table_sql(
    _spec: &JobSpec,
    _left: &TableSpec,
    _right: &TableSpec,
    _sql: &str,
) -> Result<PipelineTopology, ConnectorError> {
    Err(ConnectorError::InvalidInput(
        "join transform.sql requires deltaringd built with `--features sql-compiler`".into(),
    ))
}

/// Builds the optional S2 secondary [`CheckpointFs`] mirror (`dir`, explicit `s3`, or sink S3).
pub(crate) fn open_job_checkpoint_mirror_fs(
    spec: &JobSpec,
    sub_prefix: &str,
) -> Result<Option<Arc<dyn CheckpointFs>>, ConnectorError> {
    let Some(ref m) = spec.state.checkpoint_mirror else {
        return Ok(None);
    };
    if let Some(ref dir) = m.dir {
        let target = if sub_prefix.is_empty() { dir.clone() } else { dir.join(sub_prefix) };
        return Ok(Some(Arc::new(LocalCheckpointFs::new(target))));
    }
    let s3_spec = if let Some(ref s3) = m.s3 {
        s3
    } else if m.use_sink_s3 {
        match &spec.sink {
            SinkConfig::Iceberg { s3: Some(s3), .. } => s3,
            SinkConfig::IcebergRest(c) => c.s3.as_ref().ok_or_else(|| {
                ConnectorError::InvalidInput(
                    "state.checkpoint_mirror.use_sink_s3 requires sink.s3 on iceberg_rest sink".into(),
                )
            })?,
            SinkConfig::Files(c) => c.s3.as_ref().ok_or_else(|| {
                ConnectorError::InvalidInput(
                    "state.checkpoint_mirror.use_sink_s3 requires sink.s3 on files sink".into(),
                )
            })?,
            _ => {
                return Err(ConnectorError::InvalidInput(
                    "state.checkpoint_mirror.use_sink_s3 requires an S3-backed iceberg/iceberg_rest/files sink".into(),
                ));
            }
        }
    } else {
        return Ok(None);
    };
    let backend = deltaring_connectors::build_s3_backend(s3_spec)?;
    let prefix = if sub_prefix.is_empty() {
        format!("_deltaring_checkpoints/{}", spec.name)
    } else {
        format!("_deltaring_checkpoints/{}/{sub_prefix}", spec.name)
    };
    let obj_fs = deltaring_connectors::ObjectStoreCheckpointFs::new(backend, &prefix)?;
    Ok(Some(Arc::new(obj_fs)))
}

/// Wraps local `ring_dir` with [`MirroredCheckpointFs`] when `state.checkpoint_mirror` is configured.
pub(crate) fn wrap_ring_checkpoint_fs(
    spec: &JobSpec,
    ring_dir: &Path,
    sub_prefix: &str,
) -> Result<Arc<dyn CheckpointFs>, ConnectorError> {
    let primary: Arc<dyn CheckpointFs> = Arc::new(LocalCheckpointFs::new(ring_dir));
    if let Some(mirror) = open_job_checkpoint_mirror_fs(spec, sub_prefix)? {
        let policy = spec
            .state
            .checkpoint_mirror
            .as_ref()
            .map_or_else(Default::default, |m| m.on_mirror_error);
        return Ok(Arc::new(MirroredCheckpointFs::new(primary, mirror, policy)));
    }
    Ok(primary)
}
