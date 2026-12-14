//! Optional `deltaring-wasm` loader integration for `PipelineAssembler` (`#[cfg(feature = "wasm")]`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

#![forbid(unsafe_code)]

use std::sync::{Arc, Mutex};

use deltaring_ring::OperatorCartridge;
use deltaring_wasm::{
    HotSwappableWasmCartridge, WasmHotSwapHandle, WasmRuntimeEngine, WasmSandboxConfig,
};

use crate::assembler::{AssembledPipeline, OperatorRegistry, PipelineAssembler};
use crate::error::PlanError;
use crate::proto::{OperatorNode, PipelineTopology};

impl PipelineAssembler {
    /// Creates an assembler with all built-in operators AND the `deltaring-wasm` node loader wired.
    pub fn with_builtins_and_wasm() -> Result<Self, PlanError> {
        let engine = Arc::new(WasmRuntimeEngine::new().map_err(|err| PlanError::InvalidConfig {
            node_id: 0,
            kind: "wasm_sandbox".to_string(),
            reason: err.to_string(),
        })?);

        let registry = OperatorRegistry::with_builtins().with_wasm_loader(
            move |node: &OperatorNode, wasm_bytes: &[u8]| -> Result<Box<dyn OperatorCartridge>, PlanError> {
                let config: WasmSandboxConfig = if node
                    .config_payload
                    .iter()
                    .all(|b| b.is_ascii_whitespace())
                {
                    WasmSandboxConfig::default()
                } else {
                    serde_json::from_slice(&node.config_payload).map_err(|err| {
                        PlanError::InvalidConfig {
                            node_id: node.node_id,
                            kind: node.operator_kind.clone(),
                            reason: err.to_string(),
                        }
                    })?
                };

                let plugin =
                    engine
                        .prepare_module(wasm_bytes)
                        .map_err(|err| PlanError::InvalidConfig {
                            node_id: node.node_id,
                            kind: node.operator_kind.clone(),
                            reason: err.to_string(),
                        })?;

                let cartridge = HotSwappableWasmCartridge::new(config, plugin).map_err(|err| {
                    PlanError::InvalidConfig {
                        node_id: node.node_id,
                        kind: node.operator_kind.clone(),
                        reason: err.to_string(),
                    }
                })?;

                Ok(Box::new(cartridge))
            },
        );

        Ok(Self::new(registry))
    }

    /// Assembles `topology` with built-ins + Wasm support and returns the assembled pipeline,
    /// all live [`WasmHotSwapHandle`]s (in topological node order), and the shared
    /// [`WasmRuntimeEngine`] for `< 5ms` `SIGHUP` module hot-swapping.
    pub fn assemble_with_wasm_hotswap(
        topology: &PipelineTopology,
    ) -> Result<(AssembledPipeline, Vec<WasmHotSwapHandle>, Arc<WasmRuntimeEngine>), PlanError> {
        let engine = Arc::new(WasmRuntimeEngine::new().map_err(|err| PlanError::InvalidConfig {
            node_id: 0,
            kind: "wasm_sandbox".to_string(),
            reason: err.to_string(),
        })?);
        let handles: Arc<Mutex<Vec<WasmHotSwapHandle>>> = Arc::new(Mutex::new(Vec::new()));
        let engine_for_loader = Arc::clone(&engine);
        let handles_for_loader = Arc::clone(&handles);

        let registry = OperatorRegistry::with_builtins().with_wasm_loader(
            move |node: &OperatorNode, wasm_bytes: &[u8]| -> Result<Box<dyn OperatorCartridge>, PlanError> {
                let config: WasmSandboxConfig = if node
                    .config_payload
                    .iter()
                    .all(|b| b.is_ascii_whitespace())
                {
                    WasmSandboxConfig::default()
                } else {
                    serde_json::from_slice(&node.config_payload).map_err(|err| {
                        PlanError::InvalidConfig {
                            node_id: node.node_id,
                            kind: node.operator_kind.clone(),
                            reason: err.to_string(),
                        }
                    })?
                };
                let plugin =
                    engine_for_loader
                        .prepare_module(wasm_bytes)
                        .map_err(|err| PlanError::InvalidConfig {
                            node_id: node.node_id,
                            kind: node.operator_kind.clone(),
                            reason: err.to_string(),
                        })?;
                let cartridge = HotSwappableWasmCartridge::new(config, plugin).map_err(|err| {
                    PlanError::InvalidConfig {
                        node_id: node.node_id,
                        kind: node.operator_kind.clone(),
                        reason: err.to_string(),
                    }
                })?;
                handles_for_loader
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .push(cartridge.hot_swap_handle());
                Ok(Box::new(cartridge))
            },
        );
        let assembled = Self::new(registry).assemble(topology)?;
        let collected = handles
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        Ok((assembled, collected, engine))
    }
}

#[cfg(all(test, feature = "wasm-jit"))]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Float64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_core::{FrameEnvelope, DeltaBatch};

    use crate::assembler::PipelineAssembler;
    use crate::proto::{OperatorNode, PipelineTopology};

    const DOUBLE_PRICE_WAT: &str = r#"
        (module
          (memory (export "memory") 2)
          (global $bump (mut i32) (i32.const 1024))
          (func (export "deltaring_abi_version") (result i32) (i32.const 1))
          (func (export "deltaring_alloc") (param $len i32) (result i32)
            (local $ptr i32)
            (local.set $ptr (global.get $bump))
            (global.set $bump (i32.and (i32.add (i32.add (local.get $ptr) (local.get $len)) (i32.const 7)) (i32.const -8)))
            (local.get $ptr))
          (func (export "deltaring_process_f64")
            (param $in i32) (param $z i32) (param $valid i32)
            (param $out i32) (param $dlq i32) (param $len i32) (result i32)
            (local $i i32)
            (block $done
              (loop $lp
                (br_if $done (i32.ge_u (local.get $i) (local.get $len)))
                (f64.store
                  (i32.add (local.get $out) (i32.shl (local.get $i) (i32.const 3)))
                  (f64.mul
                    (f64.load (i32.add (local.get $in) (i32.shl (local.get $i) (i32.const 3))))
                    (f64.const 2.0)))
                (local.set $i (i32.add (local.get $i) (i32.const 1)))
                (br $lp)))
            (i32.const 0)))
    "#;

    #[test]
    fn assembles_and_runs_wasm_node_with_empty_config() {
        let assembler = PipelineAssembler::with_builtins_and_wasm().expect("wasm assembler");
        let topo = PipelineTopology {
            pipeline_id: 77,
            name: "wasm_double".to_string(),
            schema_version: 1,
            nodes: vec![OperatorNode {
                node_id: 1,
                operator_kind: "wasm_udf".to_string(),
                contract: None,
                config_payload: b"{}".to_vec(),
                wasm_module: Some(DOUBLE_PRICE_WAT.as_bytes().to_vec()),
            }],
            edges: vec![],
        };

        let assembled = assembler.assemble(&topo).expect("assemble wasm node");
        assert_eq!(assembled.contracts[0].name, "wasm_sandbox");
        assert_eq!(
            assembled.resolved_columns[0],
            (vec!["price".to_string()], vec!["wasm_out".to_string()])
        );

        let mut rt = assembled.into_runtime(None, Some("wasm_out".to_string()));
        let schema = Arc::new(Schema::new(vec![Field::new("price", DataType::Float64, false)]));
        let rb = RecordBatch::try_new(
            schema,
            vec![Arc::new(Float64Array::from(vec![10.0, 25.5]))],
        )
        .expect("rb");
        let frame = DeltaBatch::try_new(FrameEnvelope::new_data(77, 1, 0, 1, 100, 1, 2), rb, None, None)
            .expect("frame");
        rt.step_frame(frame).expect("step");
        assert_eq!(rt.committed_batches().len(), 1);
        let out = rt.committed_batches()[0]
            .column_by_name("wasm_out")
            .expect("wasm_out")
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("f64");
        assert_eq!(out.value(0), 20.0);
        assert_eq!(out.value(1), 51.0);
    }
}
