//! Cloud Object-Store Iceberg v2 Committer (`#[cfg(feature = "lakehouse-cloud")]`).

use std::sync::Arc;

use arrow_schema::Schema;
use object_store::path::Path as ObjectPath;
use object_store::{Error as ObjectStoreError, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use deltaring_ring::ParquetFloatEncoding;

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::decode_manifest_list;
use crate::lakehouse::iceberg_meta::{
    prepare_iceberg_commit, prepare_iceberg_schema_only, IcebergCommitReceipt,
    IcebergCommitRequest, IcebergTableState, TableMetadataV2,
};
use crate::lakehouse::iceberg_v2::current_manifest_rel_path;

fn validate_cloud_table_location(location: &str) -> Result<String, LakehouseError> {
    let trimmed = location.trim().trim_end_matches('/');
    let Some((scheme, rest)) = trimmed.split_once("://") else {
        return Err(LakehouseError::InvalidInput(format!("cloud location '{location}' requires scheme")));
    };
    if scheme.is_empty()
        || !scheme.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
        || scheme.eq_ignore_ascii_case("object")
    {
        return Err(LakehouseError::InvalidInput(format!("invalid cloud URI scheme '{scheme}://' in '{location}'")));
    }
    if rest.trim_matches('/').is_empty() {
        return Err(LakehouseError::InvalidInput(format!("cloud location '{location}' missing authority")));
    }
    Ok(trimmed.to_string())
}

/// Cloud object-store Iceberg v2 committer using `PutMode::Create` optimistic CAS.
#[derive(Debug)]
pub struct CloudIcebergV2Committer {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    float_encoding: ParquetFloatEncoding,
    state: IcebergTableState,
}

impl CloudIcebergV2Committer {
    async fn get_bytes(&self, rel: &str) -> Result<Option<Vec<u8>>, LakehouseError> {
        let path = self.object_path(rel)?;
        match self.store.get(&path).await {
            Ok(resp) => resp
                .bytes()
                .await
                .map(|b| Some(b.to_vec()))
                .map_err(|e| LakehouseError::ObjectStore(e.to_string())),
            Err(ObjectStoreError::NotFound { .. }) => Ok(None),
            Err(e) => Err(LakehouseError::ObjectStore(e.to_string())),
        }
    }

    pub async fn open_or_create(
        store: Arc<dyn ObjectStore>,
        prefix: impl Into<String>,
        table_name: impl Into<String>,
        table_location: impl Into<String>,
    ) -> Result<Self, LakehouseError> {
        let location = validate_cloud_table_location(&table_location.into())?;
        let prefix = prefix.into().trim_matches('/').to_string();
        let mut committer = Self {
            store,
            prefix,
            float_encoding: ParquetFloatEncoding::ByteStreamSplit,
            state: IcebergTableState::new(table_name.into(), location),
        };
        let start_v: u64 = match committer.get_bytes("metadata/version-hint.text").await? {
            Some(bytes) => {
                let raw = String::from_utf8_lossy(&bytes);
                raw.trim()
                    .parse()
                    .map_err(|_| LakehouseError::InvalidInput(format!("corrupt cloud version-hint: '{raw}'")))?
            }
            None => 0,
        };
        let mut latest_v = start_v;
        let mut latest_bytes = if start_v > 0 {
            let rel = format!("metadata/v{start_v}.metadata.json");
            Some(
                committer
                    .get_bytes(&rel)
                    .await?
                    .ok_or_else(|| LakehouseError::ObjectStore(format!("missing hinted metadata '{rel}'")))?,
            )
        } else {
            None
        };
        let mut probe_v = start_v.saturating_add(1);
        while let Some(bytes) = committer.get_bytes(&format!("metadata/v{probe_v}.metadata.json")).await? {
            latest_v = probe_v;
            latest_bytes = Some(bytes);
            probe_v = probe_v.saturating_add(1);
        }
        if let Some(meta_bytes) = latest_bytes {
            let metadata: TableMetadataV2 = serde_json::from_slice(&meta_bytes)?;
            let active_manifests = match current_manifest_rel_path(&metadata)? {
                Some(rel) => {
                    let bytes = committer
                        .get_bytes(&rel)
                        .await?
                        .ok_or_else(|| LakehouseError::ObjectStore(format!("missing manifest list '{rel}'")))?;
                    decode_manifest_list(&bytes)?
                }
                None => Vec::new(),
            };
            committer.state.location = metadata.location.clone();
            committer.state.apply_commit(latest_v, metadata, active_manifests);
        }
        Ok(committer)
    }

    pub fn with_float_encoding(mut self, encoding: ParquetFloatEncoding) -> Self {
        self.float_encoding = encoding;
        self
    }
    pub fn float_encoding(&self) -> ParquetFloatEncoding { self.float_encoding }
    pub fn current_version(&self) -> u64 { self.state.current_version }
    pub fn current_metadata(&self) -> Option<&TableMetadataV2> { self.state.current_metadata.as_ref() }

    fn object_path(&self, rel: &str) -> Result<ObjectPath, LakehouseError> {
        let full = if self.prefix.is_empty() { rel.to_string() } else { format!("{}/{rel}", self.prefix) };
        ObjectPath::parse(&full).map_err(|e| LakehouseError::ObjectStore(e.to_string()))
    }

    async fn put_cas_meta(&self, rel: &str, json: Vec<u8>, next_v: u64) -> Result<(), LakehouseError> {
        let meta_path = self.object_path(rel)?;
        match self.store.put_opts(&meta_path, PutPayload::from(json), PutOptions::from(PutMode::Create)).await {
            Ok(_) => Ok(()),
            Err(ObjectStoreError::AlreadyExists { .. }) => Err(LakehouseError::OptimisticLockConflict {
                expected_version: self.state.current_version,
                next_version: next_v,
            }),
            Err(e) => Err(LakehouseError::ObjectStore(e.to_string())),
        }
    }

    /// Auto-creates an empty cloud Iceberg v2 table or commits a 0-row metadata schema evolution.
    pub async fn ensure_schema(&mut self, schema: &Schema, committed_at_ms: i64) -> Result<(u64, bool), LakehouseError> {
        let Some(prepared) = prepare_iceberg_schema_only(
            &self.state.table_name,
            &self.state.location,
            self.state.current_version,
            self.state.current_metadata.as_ref(),
            schema,
            committed_at_ms,
        )?
        else {
            return Ok((self.state.current_version, false));
        };
        self.put_cas_meta(&prepared.metadata_rel_path, prepared.metadata_json, prepared.next_version).await?;
        let active = self.state.active_manifests.clone();
        self.state.apply_commit(prepared.next_version, prepared.metadata, active);
        let hint_path = self.object_path("metadata/version-hint.text")?;
        let _ = self.store.put(&hint_path, PutPayload::from(format!("{}\n", prepared.next_version))).await;
        Ok((prepared.next_version, true))
    }

    pub async fn commit_epoch(&mut self, req: &IcebergCommitRequest<'_>) -> Result<IcebergCommitReceipt, LakehouseError> {
        let prepared = prepare_iceberg_commit(
            &self.state.table_name,
            &self.state.location,
            self.state.current_version,
            self.state.current_metadata.as_ref(),
            &self.state.active_manifests,
            req,
            self.float_encoding,
        )?;
        for (rel, bytes) in [
            (&prepared.data_rel_path, prepared.parquet_bytes),
            (&prepared.manifest_file_rel_path, prepared.manifest_file_avro),
            (&prepared.manifest_list_rel_path, prepared.manifest_list_avro),
        ] {
            let p = self.object_path(rel)?;
            self.store.put(&p, PutPayload::from(bytes)).await.map_err(|e| LakehouseError::ObjectStore(e.to_string()))?;
        }
        self.put_cas_meta(&prepared.metadata_rel_path, prepared.metadata_json, prepared.next_version).await?;
        self.state.apply_commit(prepared.next_version, prepared.metadata, prepared.active_manifests);
        let hint_path = self.object_path("metadata/version-hint.text")?;
        let _ = self.store.put(&hint_path, PutPayload::from(format!("{}\n", prepared.next_version))).await;
        Ok(prepared.receipt)
    }
}
