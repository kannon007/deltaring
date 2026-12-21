//! Connector & Transform Stage Factory (`DefaultJobHost`) bridging `deltaring-connector`,
//! `deltaring-connectors`, `deltaring-plan`, `deltaring-wasm`, and `deltaring-ring`.

use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use deltaring_connector::{
    AsyncCheckpointReaper, BatchTransformStage, ConnectorError, JobConnectorHost, JobSpec,
    ManagedBatchSource, ManagedTableSink, MultiplexedCdcStream, OpaqueCursor, RingTransformStage,
    SinkConfig, SourceConfig, TableId, TableSpec,
};
use deltaring_connectors::factory;
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_plan::{PipelineAssembler, PipelineTopology};
use deltaring_ring::{
    CheckpointCoordinator, DeterministicRingRuntime, EvalContext, OperatorCartridge,
};
use deltaring_state::{CheckpointFs, FjallStateStore, VNodeState};
use deltaring_wasm::{WasmHotSwapHandle, WasmRuntimeEngine, DEFAULT_BASE_FUEL};

use crate::callout_host::{
    append_callout_output_field, build_callout_pre_enricher, CalloutCacheRegistry,
};
use crate::privacy_host::{build_privacy_cartridge_for_table, probe_privacy_schema};
use crate::transform_m2::{
    append_wasm_output_fields, build_routed_join_stage, build_standalone_wasm_cartridge,
    make_wasm_reload_fn, open_job_checkpoint_mirror_fs, wrap_ring_checkpoint_fs,
};

const STATELESS_OPERATOR_KINDS: &[&str] = &[
    "min_volume_filter",
    "vector_project_filter",
    "string_view_json_extract",
    "json_extract",
    "privacy_mask",
    "wasm_sandbox",
    "wasm_f64",
];

/// Host factory connecting declarative [`JobSpec`]s to real connectors and ring compute stages.
pub struct DefaultJobHost {
    precompiled_topology: Option<PipelineTopology>,
    embedded_wasm: Option<Vec<u8>>,
    dry_run_mode: bool,
    shadow_replay_mode: bool,
    shadow_callout_cache_path: Option<PathBuf>,
    gc_reaper: Arc<AsyncCheckpointReaper>,
    callout_caches: CalloutCacheRegistry,
}

impl DefaultJobHost {
    pub fn new(
        precompiled_topology: Option<PipelineTopology>,
        embedded_wasm: Option<Vec<u8>>,
    ) -> Self {
        Self {
            precompiled_topology,
            embedded_wasm,
            dry_run_mode: false,
            shadow_replay_mode: false,
            shadow_callout_cache_path: None,
            gc_reaper: Arc::new(AsyncCheckpointReaper::spawn()),
            callout_caches: CalloutCacheRegistry::default(),
        }
    }

    pub fn with_dry_run(mut self, enabled: bool) -> Self {
        self.dry_run_mode = enabled;
        self
    }

    /// Enables C3 shadow-diff replay mode: hard-blocks ALL live HTTP callouts (`external_http_calls == 0`)
    /// while preserving stateful ring checkpoint loading against isolated forked snapshot directories.
    pub fn with_shadow_replay(mut self, callout_cache_path: Option<PathBuf>) -> Self {
        self.shadow_replay_mode = true;
        self.shadow_callout_cache_path = callout_cache_path;
        self
    }

    fn compile_topology_for_table(
        &self,
        spec: &JobSpec,
        table: &TableSpec,
    ) -> Result<Option<PipelineTopology>, ConnectorError> {
        if let Some(ref topo) = self.precompiled_topology {
            let mut cloned = topo.clone();
            if let Some(ref wasm_bytes) = self.embedded_wasm {
                for node in &mut cloned.nodes {
                    if node.wasm_module.as_ref().is_some_and(Vec::is_empty) {
                        node.wasm_module = Some(wasm_bytes.clone());
                    }
                }
            }
            return Ok(Some(cloned));
        }
        let Some(ref tx) = spec.transform else { return Ok(None); };
        if let Some(ref pb_path) = tx.topology_pb {
            let bytes = fs::read(pb_path).map_err(|e| {
                ConnectorError::InvalidInput(format!("read topology_pb '{}': {e}", pb_path.display()))
            })?;
            let topo = deltaring_plan::decode_topology(&bytes).map_err(|e| {
                ConnectorError::InvalidInput(format!("decode topology_pb '{}': {e}", pb_path.display()))
            })?;
            return Ok(Some(topo));
        }
        let Some(ref sql) = tx.sql else { return Ok(None); };

        #[cfg(feature = "sql-compiler")]
        {
            let mut compiler = deltaring_plan::SqlCompiler::new();
            compiler.register_table(&table.id.name, Arc::clone(&table.schema));
            if table.id.name != "input" {
                compiler.register_table("input", Arc::clone(&table.schema));
            }
            let topo = compiler
                .compile_sql(spec.resolved_pipeline_id(), &spec.name, 1, sql)
                .map_err(|e| ConnectorError::InvalidInput(format!("transform.sql compile failed: {e}")))?;
            Ok(Some(topo))
        }
        #[cfg(not(feature = "sql-compiler"))]
        {
            let _ = (sql, table);
            Err(ConnectorError::InvalidInput(
                "transform.sql requires deltaringd built with `--features sql-compiler`; \
                 precompile via `deltaring compile job.yaml -o job.pb` for edge builds"
                    .into(),
            ))
        }
    }
}

fn transform_matches_table(target: Option<&str>, table: &TableId) -> bool {
    let Some(t) = target else { return true; };
    let fq = table.qualified_name();
    let ns_name = format!("{}.{}", table.namespace, table.name);
    t == table.name || t == ns_name || t == fq
}

fn topology_is_stateful(topo: &PipelineTopology) -> bool {
    topo.nodes
        .iter()
        .any(|n| !STATELESS_OPERATOR_KINDS.contains(&n.operator_kind.as_str()))
}

pub(crate) fn probe_topology_schema(topo: &PipelineTopology, in_schema: &SchemaRef, table_id: u32) -> Result<SchemaRef, ConnectorError> {
    let assembled = PipelineAssembler::with_builtins_and_wasm()
        .map_err(|e| ConnectorError::Protocol(format!("probe assembler: {e}")))?
        .assemble(topo)
        .map_err(|e| ConnectorError::Protocol(format!("probe assemble: {e}")))?;
    let mut frame = DeltaBatch::try_new(
        FrameEnvelope::new_data(topo.pipeline_id, table_id, 0, 1, 0, 1, 0),
        RecordBatch::new_empty(Arc::clone(in_schema)),
        None,
        None,
    )?;
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 0, filtered_rows: 0, synthesized_rows: 0 };
    let mut state = VNodeState::new(0);
    for (idx, mut op) in assembled.operators.into_iter().enumerate() {
        frame = op.process(&mut ctx, frame, state.slot_mut(idx))?;
    }
    Ok(frame.payload.schema())
}

impl JobConnectorHost for DefaultJobHost {
    fn open_batch_source(
        &mut self,
        cfg: &SourceConfig,
        pipeline_id: u32,
    ) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        factory::open_batch_source(cfg, pipeline_id)
    }

    fn open_cdc_stream(
        &mut self,
        cfg: &SourceConfig,
        pipeline_id: u32,
        tables: &[TableSpec],
        resume_cursor: Option<&OpaqueCursor>,
        poll_timeout: Duration,
    ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        factory::open_cdc_stream(cfg, pipeline_id, tables, resume_cursor, poll_timeout)
    }

    fn open_table_sink(
        &mut self,
        cfg: &SinkConfig,
        target_table: &TableId,
        pk_columns: &[String],
        pipeline_id: u32,
    ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        factory::open_table_sink(cfg, target_table, pk_columns, pipeline_id)
    }

    fn open_sink_as_batch_source(
        &mut self,
        cfg: &SinkConfig,
        target_table: &TableId,
        pk_columns: &[String],
        pipeline_id: u32,
    ) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        deltaring_connectors::open_sink_as_batch_source(cfg, target_table, pk_columns, pipeline_id)
    }

    fn validate_cdc_table_add(
        &mut self,
        cfg: &SourceConfig,
        table: &TableId,
    ) -> Result<(), ConnectorError> {
        factory::validate_cdc_table_add(cfg, table)
    }

    fn build_table_transform(
        &mut self,
        spec: &JobSpec,
        table: &TableSpec,
        table_ord: u32,
    ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        let Some(ref tx) = spec.transform else { return Ok(None); };
        let is_primary = transform_matches_table(tx.table.as_deref(), &table.id);
        if !is_primary && tx.privacy.is_none() {
            return Ok(None);
        }
        let pipeline_id = spec.resolved_pipeline_id();
        let pre_enricher = match tx.callout.as_ref().filter(|_| is_primary) {
            Some(co) => Some(build_callout_pre_enricher(
                co,
                &spec.state.checkpoint_dir,
                self.dry_run_mode,
                self.shadow_replay_mode,
                self.shadow_callout_cache_path.as_deref(),
                &mut self.callout_caches,
            )?),
            None => None,
        };
        let sql_input_table = match tx.callout.as_ref().filter(|_| is_primary) {
            Some(co) => TableSpec::new(
                table.id.clone(),
                append_callout_output_field(&table.schema, co),
                table.pk_columns.clone(),
            ),
            None => table.clone(),
        };
        let topo_opt = if is_primary {
            self.compile_topology_for_table(spec, &sql_input_table)?
        } else {
            None
        };

        let mut operators: Vec<Box<dyn OperatorCartridge>> = Vec::new();
        let mut handles: Vec<WasmHotSwapHandle> = Vec::new();
        let mut wasm_engine: Option<Arc<WasmRuntimeEngine>> = None;
        let mut is_stateful = false;
        let mut fail_closed_mask_cols = None;
        let mut privacy_probe = None;
        let mut privacy_read_cols: BTreeSet<String> = BTreeSet::new();

        if let Some(ref topo) = topo_opt {
            is_stateful = topology_is_stateful(topo);
            let (assembled, topo_handles, eng) = PipelineAssembler::assemble_with_wasm_hotswap(topo)
                .map_err(|e| ConnectorError::InvalidInput(format!("assemble topology: {e}")))?;
            operators.extend(assembled.operators);
            handles.extend(topo_handles);
            wasm_engine = Some(eng);
        }

        let mut standalone_wasm = false;
        if let Some(wcfg) = tx.wasm.as_ref().filter(|_| is_primary) {
            if handles.is_empty() {
                let (cart, handle, eng) = build_standalone_wasm_cartridge(wcfg, self.embedded_wasm.as_deref())?;
                operators.push(cart);
                handles.push(handle);
                wasm_engine = Some(eng);
                standalone_wasm = true;
            }
        }
        if let Some(ref priv_cfg) = tx.privacy {
            if let Some(built) = build_privacy_cartridge_for_table(priv_cfg, &table.id)? {
                operators.push(built.cartridge);
                fail_closed_mask_cols = Some(built.fail_closed_cols);
                privacy_read_cols.extend(built.rule_cols);
                privacy_probe = Some(built.config);
            }
        }
        if operators.is_empty() && pre_enricher.is_none() {
            return Ok(None);
        }

        let mut runtime = DeterministicRingRuntime::new(None, operators, None);
        let retain = spec.state.retention.retain_checkpoints;
        let ckpt_coord = if is_stateful && !self.dry_run_mode {
            let ring_dir = spec.state.checkpoint_dir.join("ring").join(format!("t{table_ord}"));
            let fjall_dir = ring_dir.join("fjall");
            let cache_bytes = (spec.limits.fjall_cache_bytes as u64).max(4 * 1024 * 1024);
            let store = Arc::new(FjallStateStore::open_with_max_undo(
                &fjall_dir,
                cache_bytes,
                retain.max(32),
            )?);
            runtime = runtime.with_mode_b(store);
            let ckpt_fs = wrap_ring_checkpoint_fs(spec, &ring_dir, &format!("ring/t{table_ord}"))?;
            Some(
                CheckpointCoordinator::new(&ring_dir, pipeline_id)
                    .with_checkpoint_fs(ckpt_fs)
                    .with_retain_checkpoints(retain)
                    .with_deferred_gc(true),
            )
        } else {
            None
        };

        let mut stage = RingTransformStage::new(pipeline_id, table_ord, is_stateful, runtime, ckpt_coord)
            .with_gc_reaper(Arc::clone(&self.gc_reaper));
        if let Some(enr) = pre_enricher {
            stage = stage.with_pre_enricher(enr);
        }
        if let Some(wm) = tx.watermark.as_ref().filter(|_| is_primary) {
            stage = stage.with_watermark(wm.clone());
        }
        let fc_probe = fail_closed_mask_cols.clone();
        if let Some(fc) = fail_closed_mask_cols { stage = stage.with_fail_closed_mask_cols(fc); }
        if !is_stateful && topo_opt.is_none() && !standalone_wasm {
            stage = stage.with_partial_mask_passthrough(privacy_read_cols);
        }
        if let (Some(wcfg), Some(eng)) = (tx.wasm.as_ref().filter(|_| is_primary), wasm_engine) {
            if !handles.is_empty() {
                let initial_gen = handles[0].generation();
                let reload_fn = make_wasm_reload_fn(
                    wcfg.path.clone(), (wcfg.max_memory_mb as usize).saturating_mul(1024 * 1024),
                    DEFAULT_BASE_FUEL, eng, handles,
                );
                stage = stage.with_wasm_reload(initial_gen, reload_fn);
            }
        }
        let callout_probe = is_primary.then(|| tx.callout.clone()).flatten();
        let wasm_probe = is_primary.then(|| tx.wasm.clone()).flatten();
        let derived_pk = crate::pk_derive::derive_table_stage_output_pk(
            &table.pk_columns,
            callout_probe.as_ref(),
            topo_opt.as_ref(),
            standalone_wasm.then_some(wasm_probe.as_ref()).flatten(),
            privacy_probe.as_ref(),
        );
        stage = stage.with_output_pk_override(derived_pk);
        let topo_probe = topo_opt;
        stage = stage.with_schema_probe(Box::new(move |in_schema: &SchemaRef| {
            let mut s = match &callout_probe {
                Some(co) => append_callout_output_field(in_schema, co),
                None => Arc::clone(in_schema),
            };
            if let Some(ref t) = topo_probe { s = probe_topology_schema(t, &s, 1)?; }
            if standalone_wasm { if let Some(ref w) = wasm_probe { s = append_wasm_output_fields(&s, w)?; } }
            if let (Some(ref pcfg), Some(ref fc)) = (&privacy_probe, &fc_probe) {
                s = probe_privacy_schema(pcfg, fc, &s)?;
            }
            Ok(s)
        }));
        Ok(Some(Box::new(stage)))
    }

    fn build_join_transform(
        &mut self,
        spec: &JobSpec,
        left: &TableSpec,
        right: &TableSpec,
        sink_ord: u32,
    ) -> Result<Box<dyn BatchTransformStage>, ConnectorError> {
        build_routed_join_stage(
            spec,
            left,
            right,
            sink_ord,
            self.dry_run_mode,
            Arc::clone(&self.gc_reaper),
            self.precompiled_topology.as_ref(),
        )
    }

    fn maybe_auto_compact_sink(
        &mut self,
        spec: &JobSpec,
        target_table: &TableId,
    ) -> Result<bool, ConnectorError> {
        deltaring_connectors::maybe_auto_compact_iceberg_sink(spec, target_table)
    }

    fn open_checkpoint_mirror_fs(
        &mut self,
        spec: &JobSpec,
        sub_prefix: &str,
    ) -> Result<Option<Arc<dyn CheckpointFs>>, ConnectorError> {
        open_job_checkpoint_mirror_fs(spec, sub_prefix)
    }
}
