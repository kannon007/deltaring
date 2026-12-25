//! Zero-Alloc Canonical Row Observation Kernels (`observe_zset_batch`, `observe_keyed_upsert`,
//! `observe_keyed_delete`) for [`crate::fingerprint::VNodeFingerprintTracker`].

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch};
use deltaring_core::{
    deterministic_hash64, normalize_to_views, split_valid_and_dlq_with_weights, DeltaBatch,
    DeterministicHasher64,
};

use crate::fingerprint::VNodeFingerprintTracker;
use crate::fingerprint_canon::canonicalize_hash_column;
use crate::fingerprint_fast::FastCanonCol;
use crate::model::ConnectorError;

impl VNodeFingerprintTracker {
    pub fn observe_zset_batch(&mut self, qbatch: &DeltaBatch) -> Result<(), ConnectorError> {
        let filtered_storage;
        let (clean_ref, weights_slice): (&RecordBatch, Option<&[i32]>) = if qbatch.dlq_mask.is_none() {
            (&qbatch.payload, qbatch.z_weights.as_deref())
        } else {
            filtered_storage = split_valid_and_dlq_with_weights(
                &qbatch.payload, qbatch.dlq_mask.as_ref(), qbatch.z_weights.as_ref(),
            )?;
            (&filtered_storage.0, filtered_storage.1.as_deref())
        };
        if clean_ref.columns().len() != self.view_schema.fields().len() {
            return Err(ConnectorError::InvalidInput(format!(
                "fingerprint batch column count {} != tracker schema column count {}",
                clean_ref.columns().len(), self.view_schema.fields().len()
            )));
        }
        let rows = clean_ref.num_rows();
        if rows == 0 { return Ok(()); }

        if let Some(fast_cols) = clean_ref.columns().iter().enumerate()
            .map(|(i, c)| FastCanonCol::try_from_array(c.as_ref(), self.view_schema.field(i)))
            .collect::<Option<Vec<_>>>()
        {
            let has_pk_nulls = self.pk_indices.iter().any(|&i| clean_ref.column(i).null_count() > 0);
            let pk_len = self.pk_indices.len();
            let pk_is_prefix = pk_len > 0 && self.pk_indices.iter().enumerate().all(|(k, &pi)| pi == k);
            for r in 0..rows {
                if has_pk_nulls && self.pk_indices.iter().any(|&i| clean_ref.column(i).is_null(r)) { continue; }
                let weight = weights_slice.map_or(1i32, |w| w[r]);
                if weight == 0 { continue; }
                let (row_hash, key_hash) = if pk_is_prefix {
                    let mut full_h = DeterministicHasher64::new();
                    let mut kh = 0u64;
                    for (ci, col) in fast_cols.iter().enumerate() {
                        col.encode_cell(r, &mut full_h);
                        if ci + 1 == pk_len { kh = full_h.clone().finish(); }
                    }
                    (full_h.finish(), kh)
                } else {
                    let mut full_h = DeterministicHasher64::new();
                    for col in &fast_cols { col.encode_cell(r, &mut full_h); }
                    let rh = full_h.finish();
                    let kh = if pk_len == 0 {
                        rh
                    } else {
                        let mut pk_h = DeterministicHasher64::new();
                        for &pi in &self.pk_indices { fast_cols[pi].encode_cell(r, &mut pk_h); }
                        pk_h.finish()
                    };
                    (rh, kh)
                };
                let vnode = self.vnode_from_hash(key_hash);
                let idx = usize::from(vnode);
                let mag = i64::from(weight).unsigned_abs().wrapping_mul(row_hash);
                self.buckets[idx] = if weight > 0 { self.buckets[idx].wrapping_add(mag) } else { self.buckets[idx].wrapping_sub(mag) };
                self.mark_dirty_vnode(vnode);
            }
            return Ok(());
        }

        let clean = normalize_to_views(clean_ref.clone())?;
        let norm_cols: Vec<ArrayRef> = clean.columns().iter().enumerate()
            .map(|(i, c)| canonicalize_hash_column(c, self.view_schema.field(i))).collect();
        let pk_cols: Vec<ArrayRef> = self.pk_indices.iter().map(|&i| Arc::clone(&norm_cols[i])).collect();
        let has_pk_nulls = pk_cols.iter().any(|c| c.null_count() > 0);
        let full_rows = self.full_converter.convert_columns(&norm_cols)?;
        let pk_rows = (!pk_cols.is_empty()).then(|| self.pk_converter.convert_columns(&pk_cols)).transpose()?;
        for r in 0..rows {
            if has_pk_nulls && pk_cols.iter().any(|c| c.is_null(r)) { continue; }
            let weight = weights_slice.map_or(1i32, |w| w[r]);
            if weight == 0 { continue; }
            let row_hash = deterministic_hash64(full_rows.row(r).as_ref());
            let key_hash = match pk_rows { Some(ref pr) => deterministic_hash64(pr.row(r).as_ref()), None => row_hash };
            let vnode = self.vnode_from_hash(key_hash);
            let idx = usize::from(vnode);
            let mag = i64::from(weight).unsigned_abs().wrapping_mul(row_hash);
            self.buckets[idx] = if weight > 0 { self.buckets[idx].wrapping_add(mag) } else { self.buckets[idx].wrapping_sub(mag) };
            self.mark_dirty_vnode(vnode);
        }
        Ok(())
    }

    pub fn observe_keyed_upsert(&mut self, batch: &RecordBatch) -> Result<(), ConnectorError> {
        let Some((store, operator_id, table_ord)) = self.mode.tracked_store() else {
            return Err(ConnectorError::InvalidInput("observe_keyed_upsert requires FingerprintMode::KeyTracked".into()));
        };
        let store = Arc::clone(store);
        if self.pk_indices.is_empty() { return Err(ConnectorError::InvalidInput("keyed upsert requires pk_columns".into())); }
        if batch.columns().len() != self.view_schema.fields().len() {
            return Err(ConnectorError::InvalidInput(format!(
                "fingerprint keyed upsert column count {} != tracker schema column count {}",
                batch.columns().len(), self.view_schema.fields().len()
            )));
        }
        let rows = batch.num_rows();
        if rows == 0 { return Ok(()); }

        if let Some(fast_cols) = batch.columns().iter().enumerate()
            .map(|(i, c)| FastCanonCol::try_from_array(c.as_ref(), self.view_schema.field(i)))
            .collect::<Option<Vec<_>>>()
        {
            let has_pk_nulls = self.pk_indices.iter().any(|&i| batch.column(i).null_count() > 0);
            let mut pk_buf = Vec::with_capacity(64);
            for r in 0..rows {
                if has_pk_nulls && self.pk_indices.iter().any(|&i| batch.column(i).is_null(r)) { continue; }
                pk_buf.clear();
                for &pi in &self.pk_indices { fast_cols[pi].encode_cell(r, &mut pk_buf); }
                let vnode = self.vnode_for_key(&pk_buf);
                let mut full_h = DeterministicHasher64::new();
                for col in &fast_cols { col.encode_cell(r, &mut full_h); }
                let new_hash = full_h.finish();
                if let Some(old_hash) = Self::lookup_prior_hash(store.as_ref(), operator_id, table_ord, &self.staged_keys, vnode, &pk_buf, self.pending_overwrite)? {
                    self.buckets[usize::from(vnode)] = self.buckets[usize::from(vnode)].wrapping_sub(old_hash);
                }
                self.buckets[usize::from(vnode)] = self.buckets[usize::from(vnode)].wrapping_add(new_hash);
                self.mark_dirty_vnode(vnode);
                self.staged_keys.entry(vnode).or_default().insert(pk_buf.clone(), Some(new_hash));
            }
            return Ok(());
        }

        let view_batch = normalize_to_views(batch.clone())?;
        let norm_cols: Vec<ArrayRef> = view_batch.columns().iter().enumerate()
            .map(|(i, c)| canonicalize_hash_column(c, self.view_schema.field(i))).collect();
        let pk_cols: Vec<ArrayRef> = self.pk_indices.iter().map(|&i| Arc::clone(&norm_cols[i])).collect();
        let has_pk_nulls = pk_cols.iter().any(|c| c.null_count() > 0);
        let pk_rows = self.pk_converter.convert_columns(&pk_cols)?;
        let full_rows = self.full_converter.convert_columns(&norm_cols)?;
        for r in 0..rows {
            if has_pk_nulls && pk_cols.iter().any(|c| c.is_null(r)) { continue; }
            let pk_bytes = pk_rows.row(r);
            let vnode = self.vnode_for_key(pk_bytes.as_ref());
            let new_hash = deterministic_hash64(full_rows.row(r).as_ref());
            if let Some(old_hash) = Self::lookup_prior_hash(store.as_ref(), operator_id, table_ord, &self.staged_keys, vnode, pk_bytes.as_ref(), self.pending_overwrite)? {
                self.buckets[usize::from(vnode)] = self.buckets[usize::from(vnode)].wrapping_sub(old_hash);
            }
            self.buckets[usize::from(vnode)] = self.buckets[usize::from(vnode)].wrapping_add(new_hash);
            self.mark_dirty_vnode(vnode);
            self.staged_keys.entry(vnode).or_default().insert(pk_bytes.as_ref().to_vec(), Some(new_hash));
        }
        Ok(())
    }

    pub fn observe_keyed_delete(&mut self, key_batch: &RecordBatch) -> Result<(), ConnectorError> {
        let Some((store, operator_id, table_ord)) = self.mode.tracked_store() else {
            return Err(ConnectorError::InvalidInput("observe_keyed_delete requires FingerprintMode::KeyTracked".into()));
        };
        let store = Arc::clone(store);
        if self.pk_names.is_empty() { return Err(ConnectorError::InvalidInput("keyed delete requires pk_columns".into())); }
        let rows = key_batch.num_rows();
        if rows == 0 { return Ok(()); }
        let schema = key_batch.schema();
        let mut src_pk_indices = Vec::with_capacity(self.pk_names.len());
        for pk in &self.pk_names {
            let idx = schema.index_of(pk).ok().or_else(|| {
                schema.fields().iter().position(|f| f.name().eq_ignore_ascii_case(pk))
            }).ok_or_else(|| ConnectorError::InvalidInput(format!("delete batch missing pk '{pk}'")))?;
            src_pk_indices.push(idx);
        }
        if let Some(fast_pks) = src_pk_indices.iter().enumerate()
            .map(|(ki, &si)| FastCanonCol::try_from_array(key_batch.column(si).as_ref(), self.view_schema.field(self.pk_indices[ki])))
            .collect::<Option<Vec<_>>>()
        {
            let has_pk_nulls = src_pk_indices.iter().any(|&si| key_batch.column(si).null_count() > 0);
            let mut pk_buf = Vec::with_capacity(64);
            for r in 0..rows {
                if has_pk_nulls && src_pk_indices.iter().any(|&si| key_batch.column(si).is_null(r)) { continue; }
                pk_buf.clear();
                for col in &fast_pks { col.encode_cell(r, &mut pk_buf); }
                let vnode = self.vnode_for_key(&pk_buf);
                if let Some(old_hash) = Self::lookup_prior_hash(store.as_ref(), operator_id, table_ord, &self.staged_keys, vnode, &pk_buf, self.pending_overwrite)? {
                    self.buckets[usize::from(vnode)] = self.buckets[usize::from(vnode)].wrapping_sub(old_hash);
                    self.mark_dirty_vnode(vnode);
                    self.staged_keys.entry(vnode).or_default().insert(pk_buf.clone(), None);
                }
            }
            return Ok(());
        }

        let view_keys = normalize_to_views(key_batch.clone())?;
        let pk_cols: Vec<ArrayRef> = src_pk_indices.iter().enumerate()
            .map(|(ki, &si)| canonicalize_hash_column(view_keys.column(si), self.view_schema.field(self.pk_indices[ki]))).collect();
        let has_pk_nulls = pk_cols.iter().any(|c| c.null_count() > 0);
        let pk_rows = self.pk_converter.convert_columns(&pk_cols)?;
        for r in 0..rows {
            if has_pk_nulls && pk_cols.iter().any(|c| c.is_null(r)) { continue; }
            let pk_bytes = pk_rows.row(r);
            let vnode = self.vnode_for_key(pk_bytes.as_ref());
            if let Some(old_hash) = Self::lookup_prior_hash(store.as_ref(), operator_id, table_ord, &self.staged_keys, vnode, pk_bytes.as_ref(), self.pending_overwrite)? {
                self.buckets[usize::from(vnode)] = self.buckets[usize::from(vnode)].wrapping_sub(old_hash);
                self.mark_dirty_vnode(vnode);
                self.staged_keys.entry(vnode).or_default().insert(pk_bytes.as_ref().to_vec(), None);
            }
        }
        Ok(())
    }
}
