//! Pure Safe-Rust Apache Iceberg REST Catalog OpenAPI v1 Source & Sink
//! (`deltaring-connectors::lakehouse::iceberg_rest`).
//!
//! Supports OAuth2, AWS SigV4 (Glue/S3 Tables), Bearer, Basic, and vended-credentials S3 I/O.
//! Stages Parquet encoding & parallel upload in `prepare_epoch`, retries ONLY Avro manifest +
//! REST commit on `409 Conflict`, and deletes staged objects on `abort_by_label`.

#![forbid(unsafe_code)]

use std::path::Path;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use deltaring_connector::{
    ColumnEvolution, CommitGuarantee, ConnectorError, IcebergPartitionFieldSpec, IcebergRestAuthMode,
    IcebergRestSinkConfig, IcebergRestSourceConfig, NamespaceFilter, OpaqueCursor, PreparedToken, S3EndpointSpec,
    SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SourceMetadata, SplitCursor,
    SplitDesc, SplitEnumerator, SplitReader, TableId, TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode,
};
use deltaring_core::DeltaBatch;

use crate::error::LakehouseError;
use crate::lakehouse::iceberg_backend_source::SyncIcebergV2Source;
use crate::lakehouse::iceberg_meta::{apply_iceberg_evolutions, evolve_fields_from_specs};
use crate::lakehouse::iceberg_model::{IcebergField, IcebergSchema, TableMetadataV2};
use crate::lakehouse::iceberg_parquet_scan::iceberg_schema_to_arrow;
use crate::lakehouse::iceberg_partition::resolve_partition_fields;
use crate::lakehouse::iceberg_rest_auth::VendedStorageOpts;
pub use crate::lakehouse::iceberg_rest_client::{
    IcebergRestClient, IcebergRestClientConfig, RestCatalogConfigResponse, RestLoadTableResponse,
};
use crate::lakehouse::iceberg_rest_commit::{
    build_schema_evolution_commit, commit_rest_staged_with_retry, has_epoch_snapshot,
    PreparedRestEpoch, RestTokenPayload, StagedRestEpoch,
};
use crate::lakehouse::iceberg_rest_stage::stage_nonempty_rest_epoch;
use crate::lakehouse::iceberg_rest_vended::VendedS3Backend;
use crate::lakehouse::iceberg_stats::{normalize_batch_for_iceberg, normalize_schema_for_iceberg};
use crate::lakehouse::storage::SyncObjectBackend;

fn is_legacy_rest(m: IcebergRestAuthMode, vended: bool) -> bool {
    !vended && matches!(m, IcebergRestAuthMode::None | IcebergRestAuthMode::Bearer | IcebergRestAuthMode::Basic)
}

fn client_for_source(c: &IcebergRestSourceConfig) -> Result<IcebergRestClient, ConnectorError> {
    if is_legacy_rest(c.resolved_auth_mode(), c.vended_credentials) {
        return crate::factory_m2::build_rest_client(&c.uri, c.warehouse.as_deref(), c.prefix.as_deref(), c.token.as_ref(), c.user.as_deref(), c.password.as_ref(), c.connect_timeout_ms, c.io_timeout_ms, c.tls.as_ref());
    }
    Ok(IcebergRestClient::connect(IcebergRestClientConfig::from_source_config(c)?)?)
}
fn client_for_sink(c: &IcebergRestSinkConfig) -> Result<IcebergRestClient, ConnectorError> {
    if is_legacy_rest(c.resolved_auth_mode(), c.vended_credentials) {
        return crate::factory_m2::build_rest_client(&c.uri, c.warehouse.as_deref(), c.prefix.as_deref(), c.token.as_ref(), c.user.as_deref(), c.password.as_ref(), c.connect_timeout_ms, c.io_timeout_ms, c.tls.as_ref());
    }
    Ok(IcebergRestClient::connect(IcebergRestClientConfig::from_sink_config(c)?)?)
}

#[allow(clippy::too_many_arguments)]
fn open_rest_source(
    client: &IcebergRestClient, tid: TableId, vended: bool, s3: Option<&S3EndpointSpec>,
    local_dir: Option<&Path>, opts: &VendedStorageOpts, pk: Vec<String>, batch: usize, from_snap: Option<i64>,
) -> Result<IcebergRestSource, ConnectorError> {
    let loaded = client.load_table(&tid.namespace, &tid.name)?
        .ok_or_else(|| ConnectorError::InvalidInput(format!("REST table '{tid}' not found")))?;
    let vended_be: Option<Arc<dyn SyncObjectBackend>> = if vended {
        VendedS3Backend::try_new(
            client.clone(), &tid.namespace, &tid.name, &loaded.metadata.location,
            &loaded.effective_storage_config(), opts.clone(),
        )?
        .map(|b| b as Arc<dyn SyncObjectBackend>)
    } else {
        None
    };
    let backend = match vended_be { Some(be) => be, None => crate::factory_m2::build_rest_storage_backend(s3, local_dir, &tid)? };
    let inner = SyncIcebergV2Source::from_metadata(backend, tid, loaded.metadata)
        .with_pk_columns(pk).with_batch_size(batch).with_initial_from_snapshot(from_snap);
    Ok(IcebergRestSource { inner })
}

/// Pure-sync Iceberg REST Catalog Batch Source.
pub struct IcebergRestSource { inner: SyncIcebergV2Source }

impl IcebergRestSource {
    pub fn open(client: &IcebergRestClient, backend: Arc<dyn SyncObjectBackend>, table_id: TableId, pk_columns: Vec<String>, batch_size: usize, from_snapshot_id: Option<i64>) -> Result<Self, LakehouseError> {
        let loaded = client.load_table(&table_id.namespace, &table_id.name)?.ok_or_else(|| LakehouseError::InvalidInput(format!("REST table '{table_id}' not found")))?;
        let eff_be = if client.vended_credentials_enabled() {
            VendedS3Backend::try_new(
                client.clone(), &table_id.namespace, &table_id.name, &loaded.metadata.location,
                &loaded.effective_storage_config(), VendedStorageOpts::default(),
            )?
            .map(|b| b as Arc<dyn SyncObjectBackend>)
            .unwrap_or(backend)
        } else { backend };
        Ok(Self { inner: SyncIcebergV2Source::from_metadata(eff_be, table_id, loaded.metadata).with_pk_columns(pk_columns).with_batch_size(batch_size).with_initial_from_snapshot(from_snapshot_id) })
    }

    pub fn open_from_source_config(c: &IcebergRestSourceConfig) -> Result<Self, ConnectorError> {
        let opts = VendedStorageOpts::from_parts(c.s3.as_ref(), c.connect_timeout_ms, c.io_timeout_ms, c.tls.as_ref());
        open_rest_source(&client_for_source(c)?, TableId::new(&c.namespace, &c.table), c.vended_credentials, c.s3.as_ref(), c.local_warehouse_dir.as_deref(), &opts, c.pk_columns.clone(), c.batch_size, c.from_snapshot_id)
    }

    pub fn open_from_sink_config(c: &IcebergRestSinkConfig, target: &TableId, pk_columns: &[String]) -> Result<Self, ConnectorError> {
        let opts = VendedStorageOpts::from_parts(c.s3.as_ref(), c.connect_timeout_ms, c.io_timeout_ms, c.tls.as_ref());
        open_rest_source(&client_for_sink(c)?, target.clone(), c.vended_credentials, c.s3.as_ref(), c.local_warehouse_dir.as_deref(), &opts, pk_columns.to_vec(), 4096, None)
    }
}

impl SourceMetadata for IcebergRestSource {
    fn capabilities(&self) -> SourceCapabilities { self.inner.capabilities() }
    fn list_tables(&mut self, f: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { self.inner.list_tables(f) }
    fn table_spec(&mut self, t: &TableId) -> Result<TableSpec, ConnectorError> { self.inner.table_spec(t) }
}
impl SplitEnumerator for IcebergRestSource {
    fn next_split(&mut self, s: &TableSpec, c: Option<&SplitCursor>, n: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> { self.inner.next_split(s, c, n) }
    fn incremental_high_water(&mut self, t: &TableId) -> Result<Option<OpaqueCursor>, ConnectorError> { self.inner.incremental_high_water(t) }
    fn configure_incremental_from(&mut self, t: &TableId, s: Option<&OpaqueCursor>) -> Result<(), ConnectorError> { self.inner.configure_incremental_from(t, s) }
}
impl SplitReader for IcebergRestSource {
    fn read_split(&mut self, s: &TableSpec, sp: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> { self.inner.read_split(s, sp) }
}

/// Pure-sync Iceberg REST Catalog Transactional Sink: stages Parquet in `prepare_epoch`,
/// retries manifest+commit on `409` (reconciling schema field IDs on concurrent DDL),
/// supports auto-refreshing vended S3 credentials, and cleans up safely on abort.
pub struct IcebergRestSink {
    client: IcebergRestClient,
    backend: Option<Arc<dyn SyncObjectBackend>>,
    vended_backend: Option<Arc<VendedS3Backend>>,
    vended_opts: VendedStorageOpts,
    table_id: TableId,
    pk_columns: Vec<String>,
    partition_specs: Vec<IcebergPartitionFieldSpec>,
    committed_at_ms: i64,
    active_mode: WriteMode,
    staged: Vec<RecordBatch>,
    prepared: Option<PreparedRestEpoch>,
    last_ambiguous_attempt: Option<(u64, Option<i64>, Vec<String>)>,
    last_conflict_retries: usize,
}

impl IcebergRestSink {
    pub fn new(client: IcebergRestClient, backend: Arc<dyn SyncObjectBackend>, table_id: TableId, pk_columns: Vec<String>, partition_specs: Vec<IcebergPartitionFieldSpec>) -> Self {
        Self::build(client, Some(backend), VendedStorageOpts::default(), table_id, pk_columns, partition_specs)
    }

    /// Creates a sink backed purely by catalog vended credentials (zero static `s3:` keys required).
    pub fn new_vended(client: IcebergRestClient, table_id: TableId, pk_columns: Vec<String>, partition_specs: Vec<IcebergPartitionFieldSpec>) -> Self {
        Self::build(client, None, VendedStorageOpts::default(), table_id, pk_columns, partition_specs)
    }

    fn build(client: IcebergRestClient, backend: Option<Arc<dyn SyncObjectBackend>>, vended_opts: VendedStorageOpts, table_id: TableId, pk_columns: Vec<String>, partition_specs: Vec<IcebergPartitionFieldSpec>) -> Self {
        Self {
            client, backend, vended_backend: None, vended_opts, table_id, pk_columns,
            partition_specs, committed_at_ms: 0, active_mode: WriteMode::Append, staged: Vec::new(),
            prepared: None, last_ambiguous_attempt: None, last_conflict_retries: 0,
        }
    }

    pub fn from_sink_config(c: &IcebergRestSinkConfig, target: &TableId, pk_columns: &[String]) -> Result<Self, ConnectorError> {
        let client = client_for_sink(c)?;
        let backend = if c.s3.is_some() || c.local_warehouse_dir.is_some() {
            Some(crate::factory_m2::build_rest_storage_backend(c.s3.as_ref(), c.local_warehouse_dir.as_deref(), target)?)
        } else if c.vended_credentials { None } else {
            return Err(ConnectorError::InvalidInput("iceberg_rest sink requires 's3', 'local_warehouse_dir', or 'vended_credentials: true'".into()));
        };
        let opts = VendedStorageOpts::from_parts(c.s3.as_ref(), c.connect_timeout_ms, c.io_timeout_ms, c.tls.as_ref());
        Ok(Self::build(client, backend, opts, target.clone(), pk_columns.to_vec(), c.partition_by.clone()))
    }

    pub fn set_commit_timestamp_ms(&mut self, ts_ms: i64) { self.committed_at_ms = ts_ms; }
    pub fn last_conflict_retries(&self) -> usize { self.last_conflict_retries }

    fn refresh_backend(&mut self, resp: &RestLoadTableResponse) -> Result<(), LakehouseError> {
        if !self.client.vended_credentials_enabled() && self.backend.is_some() { return Ok(()); }
        let eff_cfg = resp.effective_storage_config();
        if let Some(ref existing) = self.vended_backend {
            existing.update_from_config(&resp.metadata.location, &eff_cfg)?;
            return Ok(());
        }
        if let Some(v) = VendedS3Backend::try_new(
            self.client.clone(), &self.table_id.namespace, &self.table_id.name,
            &resp.metadata.location, &eff_cfg, self.vended_opts.clone(),
        )? {
            self.backend = Some(Arc::clone(&v) as Arc<dyn SyncObjectBackend>);
            self.vended_backend = Some(v);
        }
        Ok(())
    }

    fn require_backend(&self) -> Result<Arc<dyn SyncObjectBackend>, LakehouseError> {
        self.backend.clone().ok_or_else(|| LakehouseError::InvalidInput("iceberg_rest storage backend unavailable (no vended S3 credentials)".into()))
    }

    fn commit_rest_schema_fields(
        &mut self, prev: Option<TableMetadataV2>, ice_fields: Vec<IcebergField>, last_col_id: i32,
    ) -> Result<TableMetadataV2, LakehouseError> {
        if let Some(meta) = prev {
            if meta.schemas.iter().find(|s| s.schema_id == meta.current_schema_id).is_some_and(|s| s.fields == ice_fields) { return Ok(meta); }
            let next_sid = meta.schemas.iter().map(|s| s.schema_id).max().map_or(0, |m| m + 1);
            let new_schema = IcebergSchema { schema_type: "struct".into(), schema_id: next_sid, fields: ice_fields };
            let (reqs, updates) = build_schema_evolution_commit(&meta.table_uuid, &new_schema, last_col_id);
            let updated = self.client.commit_table(&self.table_id.namespace, &self.table_id.name, &reqs, &updates)?;
            self.refresh_backend(&updated)?;
            return Ok(updated.metadata);
        }
        let ice_schema = IcebergSchema { schema_type: "struct".into(), schema_id: 0, fields: ice_fields };
        let (_, pspec, _) = resolve_partition_fields(&ice_schema, &self.partition_specs)?;
        let loc_opt = self.backend.as_ref().map(|b| b.root_uri().to_string());
        let resp = self.client.create_table(&self.table_id.namespace, &self.table_id.name, &ice_schema, Some(&pspec), loc_opt.as_deref())?;
        self.refresh_backend(&resp)?;
        Ok(resp.metadata)
    }

    fn load_rest_metadata(&mut self) -> Result<Option<TableMetadataV2>, LakehouseError> {
        match self.client.load_table(&self.table_id.namespace, &self.table_id.name)? {
            Some(loaded) => { self.refresh_backend(&loaded)?; Ok(Some(loaded.metadata)) }
            None => Ok(None),
        }
    }

    fn ensure_rest_schema(&mut self, schema: &Schema) -> Result<TableMetadataV2, LakehouseError> {
        if schema.fields().is_empty() { return Err(LakehouseError::InvalidInput("cannot create Iceberg table with zero columns".into())); }
        let norm = normalize_schema_for_iceberg(schema)?;
        let specs: Vec<_> = norm.fields().iter().map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable())).collect();
        let prev = self.load_rest_metadata()?;
        let (_, ice_fields, _, last_col_id) = evolve_fields_from_specs(prev.as_ref(), specs)?;
        self.commit_rest_schema_fields(prev, ice_fields, last_col_id)
    }

    fn evolve_rest_schema(&mut self, actions: &[ColumnEvolution]) -> Result<TableMetadataV2, LakehouseError> {
        let prev = self.load_rest_metadata()?;
        let (ice_fields, last_col_id) = apply_iceberg_evolutions(prev.as_ref(), actions)?;
        self.commit_rest_schema_fields(prev, ice_fields, last_col_id)
    }

    fn stage_epoch_parquet(&mut self, epoch_id: u64, batches: &[RecordBatch]) -> Result<RestTokenPayload, LakehouseError> {
        let overwrite = self.active_mode == WriteMode::OverwriteTable;
        let (mut norm, mut total_rows) = (Vec::with_capacity(batches.len()), 0u64);
        for b in batches { if b.num_rows() > 0 { total_rows += b.num_rows() as u64; norm.push(normalize_batch_for_iceberg(b)?); } }
        if total_rows == 0 {
            if !overwrite {
                self.prepared = None;
                return Ok(RestTokenPayload { epoch_id, noop: true, staged_rels: Vec::new(), base_snapshot_id: None, has_base_snapshot: false });
            }
            let Some(meta) = self.load_rest_metadata()? else {
                self.prepared = None;
                return Ok(RestTokenPayload { epoch_id, noop: true, staged_rels: Vec::new(), base_snapshot_id: None, has_base_snapshot: false });
            };
            if has_epoch_snapshot(&meta, epoch_id) {
                self.prepared = Some(PreparedRestEpoch::AlreadyCommitted { version: meta.last_sequence_number.max(0) as u64 });
                return Ok(RestTokenPayload { epoch_id, noop: false, staged_rels: Vec::new(), base_snapshot_id: meta.current_snapshot_id, has_base_snapshot: true });
            }
            let base_snapshot_id = meta.current_snapshot_id;
            self.prepared = Some(PreparedRestEpoch::Staged(Box::new(StagedRestEpoch { total_rows: 0, overwrite: true, base_meta: meta, data: None })));
            return Ok(RestTokenPayload { epoch_id, noop: false, staged_rels: Vec::new(), base_snapshot_id, has_base_snapshot: true });
        }
        let meta = match self.load_rest_metadata()? {
            Some(m) => m,
            None => self.ensure_rest_schema(norm[0].schema().as_ref())?,
        };
        if has_epoch_snapshot(&meta, epoch_id) {
            self.prepared = Some(PreparedRestEpoch::AlreadyCommitted { version: meta.last_sequence_number.max(0) as u64 });
            return Ok(RestTokenPayload { epoch_id, noop: false, staged_rels: Vec::new(), base_snapshot_id: meta.current_snapshot_id, has_base_snapshot: true });
        }
        let backend = self.require_backend()?;
        let (prepared, payload) = stage_nonempty_rest_epoch(meta, backend.as_ref(), epoch_id, total_rows, overwrite, &norm)?;
        self.prepared = Some(prepared);
        Ok(payload)
    }

    fn caps(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::AtomicCas, accepts_ordered_op_stream: false,
            supports_upsert: false, supports_delete_by_key: false, supports_exact_keyless_delete: false,
            supports_partial_column_update: false, supports_partition_overwrite: false,
            supports_online_ddl: true, case_sensitive_identifiers: true,
        }
    }
}

impl SinkSchemaAdmin for IcebergRestSink {
    fn capabilities(&self) -> SinkCapabilities { self.caps() }
    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let Some(resp) = self.client.load_table(&table.namespace, &table.name)? else { return Ok(None); };
        self.refresh_backend(&resp)?;
        let Some(act) = resp.metadata.schemas.iter().find(|s| s.schema_id == resp.metadata.current_schema_id) else { return Ok(None); };
        Ok(Some(TableSpec::new(table.clone(), iceberg_schema_to_arrow(act)?, self.pk_columns.clone())))
    }
    fn apply_plan(&mut self, _: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        match plan {
            TableSchemaPlan::NoOp => Ok(()),
            TableSchemaPlan::CreateTable { schema, pk_columns } => { self.pk_columns = pk_columns.clone(); self.ensure_rest_schema(schema.as_ref())?; Ok(()) }
            TableSchemaPlan::Evolve(actions) => { self.evolve_rest_schema(actions)?; Ok(()) }
        }
    }
}

impl TransactionalTableSink for IcebergRestSink {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.caps() }
    fn begin_epoch(&mut self, _: &str, _: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        if matches!(mode, WriteMode::OverwritePartition(_)) {
            return Err(ConnectorError::PreflightRejected(
                "IcebergRestSink does not support WriteMode::OverwritePartition".into(),
            ));
        }
        self.active_mode = mode; self.staged.clear(); self.prepared = None; self.last_ambiguous_attempt = None; Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Append(b) => { let n = b.num_rows() as u64; if n > 0 { self.staged.push(b.clone()); } Ok(n) }
            _ => Err(ConnectorError::InvalidInput("IcebergRestSink is append-only (Upsert/DeleteByKey unsupported)".into())),
        }
    }
    fn prepare_epoch(&mut self, _: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let batches = std::mem::take(&mut self.staged);
        let payload = self.stage_epoch_parquet(epoch_id, &batches)?;
        Ok(PreparedToken(serde_json::to_vec(&payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?))
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let p: RestTokenPayload = serde_json::from_slice(&token.0).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        if p.noop { self.prepared = None; return Ok(SinkReceipt { sink_kind: "iceberg-rest", epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: false }); }
        match self.prepared.take() {
            Some(PreparedRestEpoch::AlreadyCommitted { version }) => Ok(SinkReceipt { sink_kind: "iceberg-rest", epoch_or_version: version, physical_rows_written: 0, skipped_duplicate: true }),
            Some(PreparedRestEpoch::Staged(mut st)) => {
                let client = self.client.clone();
                let tid = self.table_id.clone();
                let cfg_ts = self.committed_at_ms;
                let mut retries = 0usize;
                let mut ambig_parent = None;
                let res = commit_rest_staged_with_retry(
                    &client, &tid, cfg_ts, p.epoch_id, &mut st, &mut retries, &mut ambig_parent,
                    |r| {
                        if let Some(resp) = r {
                            self.refresh_backend(resp)?;
                        }
                        self.require_backend()
                    },
                );
                self.last_conflict_retries = retries;
                self.last_ambiguous_attempt = ambig_parent.map(|ps| (p.epoch_id, ps, st.take_written_rels()));
                let (ver, rows, dup) = res?;
                Ok(SinkReceipt { sink_kind: "iceberg-rest", epoch_or_version: ver, physical_rows_written: rows, skipped_duplicate: dup })
            }
            None => Err(ConnectorError::Transport("missing staged REST epoch".into())),
        }
    }
    fn abort_by_label(&mut self, _: &str, token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.active_mode = WriteMode::Append;
        self.staged.clear();
        let local_rels = match self.prepared.take() {
            Some(PreparedRestEpoch::Staged(st)) => st.take_written_rels(),
            _ => Vec::new(),
        };
        if !local_rels.is_empty() {
            if let Some(ref be) = self.backend {
                for rel in &local_rels { let _ = be.delete(rel); }
            }
        }
        let Some(tok) = token else { return Ok(()); };
        let Ok(p) = serde_json::from_slice::<RestTokenPayload>(&tok.0) else { return Ok(()); };
        let Some((ep, expected_parent, ambig_rels)) = self.last_ambiguous_attempt.take() else {
            return Ok(());
        };
        if ep != p.epoch_id {
            self.last_ambiguous_attempt = Some((ep, expected_parent, ambig_rels));
            return Ok(());
        }
        let mut del_rels = Vec::new();
        for r in ambig_rels.iter().chain(p.staged_rels.iter()) {
            if !local_rels.contains(r) && !del_rels.contains(r) { del_rels.push(r.clone()); }
        }
        if del_rels.is_empty() { return Ok(()); }
        match self.client.load_table(&self.table_id.namespace, &self.table_id.name) {
            Ok(Some(loaded)) => {
                let _ = self.refresh_backend(&loaded);
                if has_epoch_snapshot(&loaded.metadata, ep) { return Ok(()); }
                if loaded.metadata.current_snapshot_id != expected_parent {
                    if let Some(ref be) = self.backend {
                        for rel in &del_rels { let _ = be.delete(rel); }
                    }
                } else {
                    self.last_ambiguous_attempt = Some((ep, expected_parent, ambig_rels));
                }
            }
            Ok(None) => {
                if let Some(ref be) = self.backend {
                    for rel in &del_rels { let _ = be.delete(rel); }
                }
            }
            Err(_) => {
                self.last_ambiguous_attempt = Some((ep, expected_parent, ambig_rels));
            }
        }
        Ok(())
    }
}
