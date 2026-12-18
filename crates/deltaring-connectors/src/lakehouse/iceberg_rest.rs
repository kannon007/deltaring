//! Pure Safe-Rust Apache Iceberg REST Catalog OpenAPI v1 Client, Source & Sink
//! (`deltaring-connectors::lakehouse::iceberg_rest`).
//!
//! Built on [`SyncHttpClient`] + [`SyncObjectBackend`] (zero `tokio`/`reqwest`/`iceberg` crates):
//! - `GET /v1/config`, `POST /v1/{prefix}namespaces`, `GET/POST /v1/{prefix}namespaces/{ns}/tables/{tbl}`
//! - Optimistic-lock commit (`assert-table-uuid` + `assert-ref-snapshot-id`) with automatic
//!   `409 Conflict` reload + retry loop, and full hidden-partition support.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use arrow_select::concat::concat_batches;
use deltaring_connector::{
    apply_evolutions_to_schema, CommitGuarantee, ConnectorError, IcebergPartitionFieldSpec,
    NamespaceFilter, OpaqueCursor, PreparedToken, SinkCapabilities, SinkReceipt, SinkSchemaAdmin,
    SinkWriteOp, SourceCapabilities, SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator,
    SplitReader, TableId, TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode,
};
use deltaring_core::{deterministic_hash64, DeltaBatch};
use deltaring_ring::ParquetFloatEncoding;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::{decode_manifest_list, encode_manifest_list, ManifestListEntry};
use crate::lakehouse::iceberg_backend::{
    write_partitioned_parquet_files, DEFAULT_PARALLEL_ENCODE_CHUNK_ROWS,
};
use crate::lakehouse::iceberg_backend_source::SyncIcebergV2Source;
use crate::lakehouse::iceberg_meta::{
    align_batch_to_schema, evolve_fields_from_specs, hash_commit_artifact, unify_arrow_fields,
};
use crate::lakehouse::iceberg_model::{
    IcebergPartitionSpec, IcebergSchema, IcebergSnapshot, IcebergTableState, TableMetadataV2,
};
use crate::lakehouse::iceberg_parquet_scan::iceberg_schema_to_arrow;
use crate::lakehouse::iceberg_partition::{
    compute_partition_summaries, encode_partitioned_manifest_file, parse_partition_fields_from_spec,
    resolve_partition_fields,
};
pub use crate::lakehouse::iceberg_rest_client::{
    IcebergRestClient, IcebergRestClientConfig, RestCatalogConfigResponse, RestLoadTableResponse,
};
use crate::lakehouse::iceberg_stats::{normalize_batch_for_iceberg, normalize_schema_for_iceberg};
use crate::lakehouse::storage::SyncObjectBackend;

/// Pure-sync Iceberg REST Catalog Batch Source.
pub struct IcebergRestSource {
    inner: SyncIcebergV2Source,
}

impl IcebergRestSource {
    pub fn open(
        client: &IcebergRestClient,
        backend: Arc<dyn SyncObjectBackend>,
        table_id: TableId,
        pk_columns: Vec<String>,
        batch_size: usize,
        from_snapshot_id: Option<i64>,
    ) -> Result<Self, LakehouseError> {
        let loaded = client.load_table(&table_id.namespace, &table_id.name)?
            .ok_or_else(|| LakehouseError::InvalidInput(format!("REST table '{table_id}' not found")))?;
        let inner = SyncIcebergV2Source::from_metadata(backend, table_id, loaded.metadata)
            .with_pk_columns(pk_columns)
            .with_batch_size(batch_size)
            .with_initial_from_snapshot(from_snapshot_id);
        Ok(Self { inner })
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

#[derive(Serialize, Deserialize)]
struct RestTokenPayload { epoch_id: u64, noop: bool }

/// Pure-sync Iceberg REST Catalog Transactional Sink with optimistic `409` reload+retry & hidden partitions.
pub struct IcebergRestSink {
    client: IcebergRestClient,
    backend: Arc<dyn SyncObjectBackend>,
    table_id: TableId,
    pk_columns: Vec<String>,
    partition_specs: Vec<IcebergPartitionFieldSpec>,
    committed_at_ms: i64,
    staged: Vec<RecordBatch>,
    prepared: Option<(u64, Vec<RecordBatch>)>,
    last_conflict_retries: usize,
}

impl IcebergRestSink {
    pub fn new(
        client: IcebergRestClient,
        backend: Arc<dyn SyncObjectBackend>,
        table_id: TableId,
        pk_columns: Vec<String>,
        partition_specs: Vec<IcebergPartitionFieldSpec>,
    ) -> Self {
        Self {
            client, backend, table_id, pk_columns, partition_specs,
            committed_at_ms: 0, staged: Vec::new(), prepared: None, last_conflict_retries: 0,
        }
    }

    pub fn last_conflict_retries(&self) -> usize { self.last_conflict_retries }

    fn ensure_rest_schema(&self, schema: &Schema) -> Result<TableMetadataV2, LakehouseError> {
        let norm = normalize_schema_for_iceberg(schema)?;
        let specs: Vec<_> = norm.fields().iter().map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable())).collect();
        if let Some(loaded) = self.client.load_table(&self.table_id.namespace, &self.table_id.name)? {
            let meta = loaded.metadata;
            let (_, ice_fields, _, last_col_id) = evolve_fields_from_specs(Some(&meta), specs)?;
            if meta.schemas.iter().find(|s| s.schema_id == meta.current_schema_id).is_some_and(|s| s.fields == ice_fields) {
                return Ok(meta);
            }
            let next_sid = meta.schemas.iter().map(|s| s.schema_id).max().unwrap_or(0) + 1;
            let new_schema = IcebergSchema { schema_type: "struct".into(), schema_id: next_sid, fields: ice_fields };
            let reqs = [json!({ "type": "assert-table-uuid", "uuid": meta.table_uuid })];
            let updates = [
                json!({ "action": "add-schema", "schema": new_schema, "last-column-id": last_col_id }),
                json!({ "action": "set-current-schema", "schema-id": next_sid }),
            ];
            return Ok(self.client.commit_table(&self.table_id.namespace, &self.table_id.name, &reqs, &updates)?.metadata);
        }
        let (_, ice_fields, _, _) = evolve_fields_from_specs(None, specs)?;
        let ice_schema = IcebergSchema { schema_type: "struct".into(), schema_id: 0, fields: ice_fields };
        let (_, pspec, _) = resolve_partition_fields(&ice_schema, &self.partition_specs)?;
        let resp = self.client.create_table(
            &self.table_id.namespace, &self.table_id.name, &ice_schema, Some(&pspec), Some(self.backend.root_uri()),
        )?;
        Ok(resp.metadata)
    }

    fn commit_batches_with_retry(&mut self, epoch_id: u64, batches: &[RecordBatch]) -> Result<(u64, u64, bool), LakehouseError> {
        let mut norm = Vec::with_capacity(batches.len());
        let mut total_rows = 0u64;
        for b in batches {
            if b.num_rows() > 0 { total_rows += b.num_rows() as u64; norm.push(normalize_batch_for_iceberg(b)?); }
        }
        if total_rows == 0 { return Ok((0, 0, false)); }
        self.last_conflict_retries = 0;

        for attempt in 0..self.client.max_commit_retries() {
            let meta = match self.client.load_table(&self.table_id.namespace, &self.table_id.name)? {
                Some(r) => r.metadata,
                None => self.ensure_rest_schema(norm[0].schema().as_ref())?,
            };
            let ep_s = epoch_id.to_string();
            if meta.snapshots.iter().any(|s| s.summary.get("deltaring.epoch_id").map(String::as_str) == Some(ep_s.as_str())) {
                return Ok((meta.last_sequence_number.max(0) as u64, 0, true));
            }
            let (target_schema, ice_fields, field_ids, last_col_id) =
                evolve_fields_from_specs(Some(&meta), unify_arrow_fields(&norm)?)?;
            let aligned: Vec<RecordBatch> = norm.iter().map(|b| align_batch_to_schema(b, &target_schema)).collect::<Result<_, _>>()?;
            let combined = concat_batches(&target_schema, &aligned)?;
            let active_ice = meta.schemas.iter().find(|s| s.schema_id == meta.current_schema_id).cloned()
                .unwrap_or(IcebergSchema { schema_type: "struct".into(), schema_id: 0, fields: ice_fields.clone() });
            let schema_changed = active_ice.fields != ice_fields;
            let (eff_sid, eff_schema) = if schema_changed {
                let ns = meta.schemas.iter().map(|s| s.schema_id).max().unwrap_or(0) + 1;
                (ns, IcebergSchema { schema_type: "struct".into(), schema_id: ns, fields: ice_fields })
            } else { (active_ice.schema_id, active_ice) };
            let eff_schema_json = serde_json::to_string(&eff_schema)?;

            let pspec = meta.partition_specs.iter().find(|s| s.spec_id == meta.default_spec_id).cloned()
                .unwrap_or(IcebergPartitionSpec { spec_id: 0, fields: Vec::new() });
            let part_fields = parse_partition_fields_from_spec(&eff_schema, &pspec)?;
            let seq = meta.last_sequence_number + 1;
            let parent_sid = meta.current_snapshot_id;
            let trimmed_loc = meta.location.trim_end_matches('/');

            let prior_manifests = match parent_sid {
                Some(pid) => {
                    let ps = meta.snapshots.iter().find(|s| s.snapshot_id == pid)
                        .ok_or_else(|| LakehouseError::InvalidInput("missing parent snapshot".into()))?;
                    let rel = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &ps.manifest_list)?;
                    decode_manifest_list(&self.backend.get(&rel)?)?
                }
                None => Vec::new(),
            };

            let mut written = write_partitioned_parquet_files(
                self.backend.as_ref(), trimmed_loc, &combined, &field_ids, &part_fields,
                &format!("epoch_{epoch_id:020}_s{seq}"), ParquetFloatEncoding::ByteStreamSplit,
                epoch_id ^ (attempt as u64), DEFAULT_PARALLEL_ENCODE_CHUNK_ROWS, 0,
            )?;
            let mut seed = meta.table_uuid.as_bytes().to_vec();
            seed.extend_from_slice(&seq.to_le_bytes());
            seed.extend_from_slice(&written.hash_mix.to_le_bytes());
            let mut snap_id = (deterministic_hash64(&seed) & (i64::MAX as u64)) as i64;
            if snap_id == 0 || Some(snap_id) == parent_sid { snap_id = snap_id.saturating_add(1); }
            for (e, _) in &mut written.mf_entries { e.snapshot_id = Some(snap_id); }

            let mf_avro = encode_partitioned_manifest_file(&written.mf_entries, &eff_schema_json, eff_sid, pspec.spec_id, &part_fields, b"data");
            let mf_hash = hash_commit_artifact(b"mf:", &meta.table_uuid, seq, snap_id, &mf_avro);
            let mf_rel = format!("metadata/{mf_hash:016x}-m0.avro");
            self.backend.put(&mf_rel, &mf_avro)?;

            let mut manifests = prior_manifests;
            manifests.push(ManifestListEntry {
                manifest_path: format!("{trimmed_loc}/{mf_rel}"), manifest_length: mf_avro.len() as i64,
                partition_spec_id: pspec.spec_id, content: 0, sequence_number: seq, min_sequence_number: seq,
                added_snapshot_id: snap_id, added_files_count: written.mf_entries.len() as i32,
                existing_files_count: 0, deleted_files_count: 0, added_rows_count: total_rows as i64,
                existing_rows_count: 0, deleted_rows_count: 0,
                partitions: Some(compute_partition_summaries(&written.tuples, &part_fields)), key_metadata: None,
            });
            let ml_avro = encode_manifest_list(&manifests, snap_id, parent_sid, seq);
            let ml_hash = hash_commit_artifact(b"ml:", &meta.table_uuid, seq, snap_id, &ml_avro);
            let ml_rel = format!("metadata/snap-{snap_id}-1-{ml_hash:016x}.avro");
            self.backend.put(&ml_rel, &ml_avro)?;

            let snap = IcebergSnapshot {
                snapshot_id: snap_id, parent_snapshot_id: parent_sid, sequence_number: seq,
                timestamp_ms: self.committed_at_ms, manifest_list: format!("{trimmed_loc}/{ml_rel}"),
                summary: BTreeMap::from([
                    ("operation".into(), "append".into()), ("added-data-files".into(), written.mf_entries.len().to_string()),
                    ("added-records".into(), total_rows.to_string()), ("added-files-size".into(), written.added_bytes.to_string()),
                    ("deltaring.epoch_id".into(), ep_s),
                ]),
                schema_id: eff_sid,
            };
            let reqs = vec![
                json!({ "type": "assert-table-uuid", "uuid": meta.table_uuid }),
                json!({ "type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": parent_sid }),
            ];
            let mut updates = Vec::new();
            if schema_changed {
                updates.push(json!({ "action": "add-schema", "schema": eff_schema, "last-column-id": last_col_id }));
                updates.push(json!({ "action": "set-current-schema", "schema-id": eff_sid }));
            }
            updates.push(json!({ "action": "add-snapshot", "snapshot": snap }));
            updates.push(json!({ "action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": snap_id }));

            match self.client.commit_table(&self.table_id.namespace, &self.table_id.name, &reqs, &updates) {
                Ok(resp) => return Ok((resp.metadata.last_sequence_number.max(0) as u64, total_rows, false)),
                Err(LakehouseError::OptimisticLockConflict { .. }) if attempt + 1 < self.client.max_commit_retries() => {
                    for rel in &written.written_rels { let _ = self.backend.delete(rel); }
                    let _ = self.backend.delete(&mf_rel);
                    let _ = self.backend.delete(&ml_rel);
                    self.last_conflict_retries += 1;
                    continue;
                }
                Err(e) => {
                    for rel in &written.written_rels { let _ = self.backend.delete(rel); }
                    let _ = self.backend.delete(&mf_rel);
                    let _ = self.backend.delete(&ml_rel);
                    return Err(e);
                }
            }
        }
        Err(LakehouseError::OptimisticLockConflict { expected_version: 0, next_version: 1 })
    }

    fn caps(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::AtomicCas, accepts_ordered_op_stream: false,
            supports_upsert: false, supports_delete_by_key: false,
            supports_exact_keyless_delete: false, supports_partial_column_update: false,
            supports_partition_overwrite: false, supports_online_ddl: true, case_sensitive_identifiers: true,
        }
    }
}

impl SinkSchemaAdmin for IcebergRestSink {
    fn capabilities(&self) -> SinkCapabilities { self.caps() }
    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let Some(resp) = self.client.load_table(&table.namespace, &table.name)? else { return Ok(None); };
        let Some(act) = resp.metadata.schemas.iter().find(|s| s.schema_id == resp.metadata.current_schema_id) else { return Ok(None); };
        Ok(Some(TableSpec::new(table.clone(), iceberg_schema_to_arrow(act)?, self.pk_columns.clone())))
    }
    fn apply_plan(&mut self, _: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        match plan {
            TableSchemaPlan::NoOp => Ok(()),
            TableSchemaPlan::CreateTable { schema, pk_columns } => { self.pk_columns = pk_columns.clone(); self.ensure_rest_schema(schema.as_ref())?; Ok(()) }
            TableSchemaPlan::Evolve(actions) => {
                let tid = self.table_id.clone();
                let cur = self.inspect_table(&tid)?.map(|s| s.schema);
                let next = apply_evolutions_to_schema(cur.as_deref(), actions);
                self.ensure_rest_schema(next.as_ref())?;
                Ok(())
            }
        }
    }
}

impl TransactionalTableSink for IcebergRestSink {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.caps() }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> { self.staged.clear(); self.prepared = None; Ok(()) }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Append(b) => {
                let n = b.num_rows() as u64;
                if n > 0 { self.staged.push(b.clone()); }
                Ok(n)
            }
            _ => Err(ConnectorError::InvalidInput("IcebergRestSink is append-only (Upsert/DeleteByKey unsupported)".into())),
        }
    }
    fn prepare_epoch(&mut self, _: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let batches = std::mem::take(&mut self.staged);
        let noop = batches.is_empty();
        self.prepared = Some((epoch_id, batches));
        Ok(PreparedToken(serde_json::to_vec(&RestTokenPayload { epoch_id, noop }).map_err(|e| ConnectorError::Protocol(e.to_string()))?))
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let p: RestTokenPayload = serde_json::from_slice(&token.0).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        if p.noop {
            self.prepared = None;
            return Ok(SinkReceipt { sink_kind: "iceberg-rest", epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: false });
        }
        let (_, batches) = self.prepared.take().ok_or_else(|| ConnectorError::Transport("missing staged REST epoch".into()))?;
        let (ver, rows, dup) = self.commit_batches_with_retry(p.epoch_id, &batches)?;
        Ok(SinkReceipt { sink_kind: "iceberg-rest", epoch_or_version: ver, physical_rows_written: rows, skipped_duplicate: dup })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> { self.staged.clear(); self.prepared = None; Ok(()) }
}
