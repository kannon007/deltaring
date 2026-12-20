//! Optional `P4` Generic HTTP/JSON Micro-Batch Callout & Offline L0 Replay Host (`callout_host`).
//!
//! Strictly `#![forbid(unsafe_code)]` and gated behind Cargo feature `callout` so
//! `deltaringd --no-default-features` remains 100% free of `deltaring-gateway`, `tokio`, and `datafusion`.

#![forbid(unsafe_code)]

use std::path::Path;
use std::sync::Arc;

use arrow_schema::{Field, Schema, SchemaRef};
use deltaring_connector::{CalloutTransformConfig, ConnectorError, PreRingBatchEnricher};

/// Appends (or replaces) the nullable callout enrichment column onto `in_schema` before SQL/Wasm probing.
pub(crate) fn append_callout_output_field(
    in_schema: &SchemaRef,
    cfg: &CalloutTransformConfig,
) -> SchemaRef {
    let mut fields: Vec<Arc<Field>> = in_schema.fields().iter().cloned().collect();
    let new_f = Arc::new(Field::new(
        cfg.output_column.clone(),
        cfg.output_type.to_arrow_data_type(),
        true,
    ));
    if let Some(pos) = fields.iter().position(|f| f.name() == &cfg.output_column) {
        fields[pos] = new_f;
    } else {
        fields.push(new_f);
    }
    Arc::new(Schema::new_with_metadata(fields, in_schema.metadata().clone()))
}

#[cfg(feature = "callout")]
mod imp {
    use std::collections::BTreeMap;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use deltaring_connector::{
        CalloutDegradePolicySpec, CalloutOutputTypeSpec, CalloutTransformConfig, ConnectorError,
        PreRingBatchEnricher,
    };
    use deltaring_connectors::{
        CalloutValue, CalloutValueKind, HttpCalloutConfig, SyncHttpCalloutClient,
        DEFAULT_CALLOUT_MAX_RESPONSE_BYTES,
    };
    use deltaring_core::DeltaBatch;
    use deltaring_gateway::{
        AsyncBatchConfig, CachedResponse, DegradePolicy, DeterministicCacheEnrichCartridge,
        L0DeterministicCache, OutputColumnType, SyncBatchCalloutExecutor, SyncBatchCalloutProvider,
    };
    use deltaring_ring::{EvalContext, OperatorCartridge};
    use deltaring_state::VNodeState;
    use serde_json::{Map, Value};

    #[derive(Default)]
    pub(super) struct CalloutCacheRegistryInner {
        by_path: BTreeMap<PathBuf, (Arc<L0DeterministicCache>, Arc<Mutex<()>>)>,
    }

    impl CalloutCacheRegistryInner {
        pub(super) fn get_or_open(
            &mut self,
            path: &Path,
            max_entries: usize,
            max_bytes: usize,
        ) -> Result<(Arc<L0DeterministicCache>, Arc<Mutex<()>>), ConnectorError> {
            if let Some((cache, lock)) = self.by_path.get(path) {
                return Ok((Arc::clone(cache), Arc::clone(lock)));
            }
            let cache = SyncBatchCalloutExecutor::<HttpCalloutProviderAdapter>::load_or_new_cache(
                path,
                max_entries,
                max_bytes,
            )?;
            let lock = Arc::new(Mutex::new(()));
            self.by_path
                .insert(path.to_path_buf(), (Arc::clone(&cache), Arc::clone(&lock)));
            Ok((cache, lock))
        }
    }

    struct HttpCalloutProviderAdapter(SyncHttpCalloutClient);

    impl SyncBatchCalloutProvider for HttpCalloutProviderAdapter {
        fn call_json_batch(
            &self,
            columns: &[String],
            items: &[Map<String, Value>],
            output_type: OutputColumnType,
        ) -> Result<Vec<Option<CachedResponse>>, String> {
            let kind = match output_type {
                OutputColumnType::Float64 => CalloutValueKind::Float64,
                OutputColumnType::Int64 => CalloutValueKind::Int64,
                OutputColumnType::Utf8View => CalloutValueKind::Utf8View,
                OutputColumnType::BinaryView => CalloutValueKind::BinaryView,
            };
            let vals = self
                .0
                .call_json_batch(columns, items, kind)
                .map_err(|e| e.to_string())?;
            Ok(vals
                .into_iter()
                .map(|opt| {
                    opt.map(|v| match v {
                        CalloutValue::Float64(f) => CachedResponse::Float64(f),
                        CalloutValue::Int64(i) => CachedResponse::Int64(i),
                        CalloutValue::Utf8(s) => CachedResponse::Utf8(s),
                        CalloutValue::Binary(b) => CachedResponse::Binary(b),
                        CalloutValue::Null => CachedResponse::Null,
                    })
                })
                .collect())
        }
    }

    struct LiveCalloutPreRingEnricher {
        executor: SyncBatchCalloutExecutor<HttpCalloutProviderAdapter>,
        cache_path: Option<PathBuf>,
        flush_lock: Option<Arc<Mutex<()>>>,
        input_columns: Vec<String>,
        output_column: String,
    }

    impl PreRingBatchEnricher for LiveCalloutPreRingEnricher {
        fn enrich_batch(&mut self, batch: DeltaBatch) -> Result<DeltaBatch, ConnectorError> {
            Ok(self.executor.enrich_batch(batch)?)
        }

        fn flush_cache(&mut self) -> Result<bool, ConnectorError> {
            let Some(ref path) = self.cache_path else { return Ok(false); };
            let _guard = self.flush_lock.as_ref().map(|m| m.lock().unwrap_or_else(|p| p.into_inner()));
            Ok(self.executor.flush_cache_to_path(path)?)
        }

        fn output_column_name(&self) -> Option<&str> {
            Some(&self.output_column)
        }

        fn input_columns(&self) -> &[String] {
            &self.input_columns
        }
    }

    struct ReplayPreRingEnricher {
        cartridge: DeterministicCacheEnrichCartridge,
        input_columns: Vec<String>,
        output_column: String,
    }

    impl PreRingBatchEnricher for ReplayPreRingEnricher {
        fn enrich_batch(&mut self, batch: DeltaBatch) -> Result<DeltaBatch, ConnectorError> {
            let mut ctx = EvalContext {
                epoch_id: batch.envelope.epoch_id,
                watermark_ts: batch.envelope.watermark_ts,
                filtered_rows: 0,
                synthesized_rows: 0,
            };
            let mut dummy_state = VNodeState::new(batch.envelope.vnode_id);
            Ok(self.cartridge.process(&mut ctx, batch, &mut dummy_state)?)
        }

        fn output_column_name(&self) -> Option<&str> {
            Some(&self.output_column)
        }

        fn input_columns(&self) -> &[String] {
            &self.input_columns
        }
    }

    fn to_async_batch_config(cfg: &CalloutTransformConfig) -> AsyncBatchConfig {
        AsyncBatchConfig {
            input_columns: cfg.input_columns.clone(),
            output_column: cfg.output_column.clone(),
            output_type: match cfg.output_type {
                CalloutOutputTypeSpec::Float64 => OutputColumnType::Float64,
                CalloutOutputTypeSpec::Int64 => OutputColumnType::Int64,
                CalloutOutputTypeSpec::Utf8View => OutputColumnType::Utf8View,
                CalloutOutputTypeSpec::BinaryView => OutputColumnType::BinaryView,
            },
            max_in_flight_batches: cfg.max_in_flight_batches,
            batch_timeout_ms: cfg.batch_timeout_ms,
            max_session_calls: cfg.max_session_calls,
            max_session_items: cfg.max_session_items,
            degrade_policy: match cfg.degrade_policy {
                CalloutDegradePolicySpec::MarkDlq => DegradePolicy::MarkDlq,
                CalloutDegradePolicySpec::NullFallback => DegradePolicy::NullFallback,
            },
        }
    }

    pub(super) fn build_callout_pre_enricher_inner(
        cfg: &CalloutTransformConfig,
        checkpoint_dir: &Path,
        dry_run_mode: bool,
        shadow_replay_mode: bool,
        shadow_callout_cache_path: Option<&Path>,
        cache_registry: &mut CalloutCacheRegistryInner,
    ) -> Result<Box<dyn PreRingBatchEnricher>, ConnectorError> {
        let async_cfg = to_async_batch_config(cfg);
        if shadow_replay_mode || cfg.replay_cache_path.is_some() {
            let resolved_path = shadow_callout_cache_path.or(cfg.replay_cache_path.as_deref());
            let cache = if let Some(p) = resolved_path {
                let bytes = fs::read(p).map_err(|e| {
                    ConnectorError::InvalidInput(format!(
                        "read callout replay cache '{}': {e}",
                        p.display()
                    ))
                })?;
                Arc::new(L0DeterministicCache::from_bytes(&bytes)?)
            } else {
                Arc::new(L0DeterministicCache::new(0, 0))
            };
            let cartridge = DeterministicCacheEnrichCartridge::try_new(async_cfg, cache)?;
            return Ok(Box::new(ReplayPreRingEnricher {
                cartridge,
                input_columns: cfg.input_columns.clone(),
                output_column: cfg.output_column.clone(),
            }));
        }

        let cache_path = (!dry_run_mode).then(|| checkpoint_dir.join("callout_l0.bin"));
        let (cache, flush_lock) = match &cache_path {
            Some(p) => {
                let (c, lk) = cache_registry.get_or_open(p, cfg.cache_max_entries, cfg.cache_max_bytes)?;
                (c, Some(lk))
            }
            None => (
                Arc::new(L0DeterministicCache::new(cfg.cache_max_entries, cfg.cache_max_bytes)),
                None,
            ),
        };
        let total = Duration::from_millis(cfg.batch_timeout_ms.max(1));
        let http_cfg = HttpCalloutConfig {
            url: cfg.url.clone(),
            response_field: cfg.response_field.clone(),
            auth_header: cfg.auth_header.clone(),
            connect_timeout: total.min(Duration::from_secs(2)),
            io_timeout: total,
            total_timeout: total,
            max_response_bytes: DEFAULT_CALLOUT_MAX_RESPONSE_BYTES,
            batch_size: cfg.batch_size,
            max_in_flight_batches: cfg.max_in_flight_batches,
            tls: cfg.tls.clone(),
        };
        let client = SyncHttpCalloutClient::new(http_cfg)
            .map_err(|e| ConnectorError::InvalidInput(format!("callout HTTP config: {e}")))?;
        let executor = SyncBatchCalloutExecutor::try_new(
            async_cfg,
            cfg.batch_size,
            Arc::new(HttpCalloutProviderAdapter(client)),
            cache,
        )?;
        Ok(Box::new(LiveCalloutPreRingEnricher {
            executor,
            cache_path,
            flush_lock,
            input_columns: cfg.input_columns.clone(),
            output_column: cfg.output_column.clone(),
        }))
    }
}

/// Shared host-scoped L0 callout cache registry so multi-table jobs share ONE
/// `Arc<L0DeterministicCache>` + flush lock per `<checkpoint_dir>/callout_l0.bin`
/// instead of clobbering each other's recorded entries on flush.
#[derive(Default)]
pub(crate) struct CalloutCacheRegistry {
    #[cfg(feature = "callout")]
    inner: imp::CalloutCacheRegistryInner,
}

pub(crate) fn build_callout_pre_enricher(
    cfg: &CalloutTransformConfig,
    checkpoint_dir: &Path,
    dry_run_mode: bool,
    shadow_replay_mode: bool,
    shadow_callout_cache_path: Option<&Path>,
    cache_registry: &mut CalloutCacheRegistry,
) -> Result<Box<dyn PreRingBatchEnricher>, ConnectorError> {
    #[cfg(feature = "callout")]
    {
        imp::build_callout_pre_enricher_inner(
            cfg,
            checkpoint_dir,
            dry_run_mode,
            shadow_replay_mode,
            shadow_callout_cache_path,
            &mut cache_registry.inner,
        )
    }
    #[cfg(not(feature = "callout"))]
    {
        let _ = (cfg, checkpoint_dir, dry_run_mode, shadow_replay_mode, shadow_callout_cache_path, cache_registry);
        Err(ConnectorError::InvalidInput(
            "transform.callout requires deltaringd built with feature 'callout'".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "callout")]
    mod callout_tests {
        use super::super::*;
        use arrow_array::{Float64Array, Int64Array, RecordBatch, StringViewArray};
        use arrow_schema::DataType;
        use deltaring_connector::{BatchTransformStage, ChangelogBatch, RingTransformStage, TableId};
        use deltaring_core::{DeltaBatch, FrameEnvelope};
        use deltaring_gateway::{
            AsyncBatchConfig, CachedResponse, DegradePolicy, L0DeterministicCache,
            OutputColumnType, SyncBatchCalloutExecutor, SyncBatchCalloutProvider,
        };
        use deltaring_ring::DeterministicRingRuntime;
        use deltaring_state::ScopedTempDir;

        #[test]
        fn multi_table_callout_registry_shares_single_cache_arc_and_lock() {
            let dir = ScopedTempDir::new("callout_registry_share");
            let path = dir.join("callout_l0.bin");
            let mut reg = CalloutCacheRegistry::default();
            let (c1, l1) = reg.inner.get_or_open(&path, 128, 64 * 1024).unwrap();
            let (c2, l2) = reg.inner.get_or_open(&path, 128, 64 * 1024).unwrap();
            assert!(Arc::ptr_eq(&c1, &c2), "multi-table job must share one Arc<L0DeterministicCache>");
            assert!(Arc::ptr_eq(&l1, &l2), "multi-table job must share one flush Mutex");
        }

        #[test]
        fn replay_callout_inplace_column_replacement_sets_partial_mask_bit_true() {
            struct FixedScore;
            impl SyncBatchCalloutProvider for FixedScore {
                fn call_json_batch(
                    &self,
                    _: &[String],
                    items: &[serde_json::Map<String, serde_json::Value>],
                    _: OutputColumnType,
                ) -> Result<Vec<Option<CachedResponse>>, String> {
                    Ok(vec![Some(CachedResponse::Float64(0.99)); items.len()])
                }
            }
            let dir = ScopedTempDir::new("callout_inplace_mask");
            let cache_path = dir.join("l0.bin");
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("symbol", DataType::Utf8View, true),
                Field::new("risk_score", DataType::Float64, true),
                Field::new("bio", DataType::Utf8View, true),
            ]));
            let rb = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from(vec![1])),
                    Arc::new(StringViewArray::from(vec![Some("NVDA")])),
                    Arc::new(Float64Array::from(vec![None::<f64>])),
                    Arc::new(StringViewArray::from(vec![None::<&str>])),
                ],
            )
            .unwrap();
            let frame = DeltaBatch::try_new(
                FrameEnvelope::new_data(87, 1, 0, 1, 10, 1, 1),
                rb,
                None,
                None,
            )
            .unwrap();
            let rec_cache = Arc::new(L0DeterministicCache::new(64, 64 * 1024));
            let rec_exec = SyncBatchCalloutExecutor::try_new(
                AsyncBatchConfig {
                    input_columns: vec!["symbol".into()],
                    output_column: "risk_score".into(),
                    output_type: OutputColumnType::Float64,
                    max_in_flight_batches: 1,
                    batch_timeout_ms: 1000,
                    max_session_calls: 10,
                    max_session_items: 100,
                    degrade_policy: DegradePolicy::MarkDlq,
                },
                16,
                Arc::new(FixedScore),
                Arc::clone(&rec_cache),
            )
            .unwrap();
            let _ = rec_exec.enrich_batch(frame.clone()).unwrap();
            rec_exec.flush_cache_to_path(&cache_path).unwrap();

            let cfg: CalloutTransformConfig = serde_json::from_value(serde_json::json!({
                "url": "http://127.0.0.1:9/unused",
                "input_columns": ["symbol"],
                "output_column": "risk_score",
                "output_type": "float64",
                "replay_cache_path": cache_path,
            }))
            .unwrap();
            let mut reg = CalloutCacheRegistry::default();
            let enr = build_callout_pre_enricher(&cfg, dir.path(), false, true, None, &mut reg).unwrap();
            assert_eq!(enr.output_column_name(), Some("risk_score"));

            let cb = ChangelogBatch::from_deltaring(frame).with_changed_cols(vec![true, true, false, false]);
            let rt = DeterministicRingRuntime::new(None, Vec::new(), None);
            let mut stage = RingTransformStage::new(87, 1, false, rt, None).with_pre_enricher(enr);
            let tr = stage.transform_and_stage_epoch(&TableId::new("public", "orders"), 1, &[cb]).unwrap();
            assert_eq!(tr.batches[0].changed_cols_mask.as_deref(), Some(&[true, true, true, false][..]));
            let scores = tr.batches[0].batch.payload.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
            assert!((scores.value(0) - 0.99).abs() < 1e-9);
        }
    }
}
