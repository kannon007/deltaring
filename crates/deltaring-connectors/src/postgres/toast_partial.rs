//! Partial-Column Unchanged-TOAST (`'u'`) Degradation & Batch Fallback Resolution (`postgres::toast_partial`).
//!
//! Resolves PostgreSQL `'u'` (`TupleField::UnchangedToast`) columns from cached/old tuples when
//! available (`changed_cols_mask[i] = true`). On cache miss:
//! - fails closed with [`PgWalError::UnresolvedToastColumn`] if column `i` is a primary key column
//!   (or if the table has no primary key),
//! - otherwise emits `NULL` with `changed_cols_mask[i] = false`, returning `Some(mask)` ONLY when
//!   at least one bit is `false` (cache hits return `None` for zero partial-fold overhead).

#![forbid(unsafe_code)]

use std::borrow::Cow;

use arrow_schema::SchemaRef;

use crate::pg_wal::cdc_stream_dml::PgTrackedTable;
use crate::pg_wal::pgoutput::{PgRelation, TupleField};
use crate::pg_wal::toast_cache::{CachedColRef, CachedRow};
use crate::pg_wal::tuple_codec::{decode_tuple_to_row, DecodedRow};
use crate::pg_wal::wal_columnar::{encode_pk_from_cells_into, WalCell};
use crate::pg_wal::wire::PgWalError;

/// Single-row `UPDATE` / `OldTuple::Full` decode outcome supporting partial-column TOAST omission.
pub(crate) struct PartialDecodedRow {
    pub(crate) row: DecodedRow,
    pub(crate) changed_cols_mask: Option<Vec<bool>>,
    pub(crate) had_unresolved_toast: bool,
}

/// Columnar micro-batch TOAST resolution outcome for `dispatch_update` / `dispatch_delete`.
pub(crate) struct ResolvedToastBatch<'a> {
    pub(crate) fallback: Option<Cow<'a, CachedRow>>,
    pub(crate) partial_mask: Option<Vec<bool>>,
}

/// Decodes a single `UPDATE` (or `OldTuple::Full`) tuple, resolving `'u'` from `fallback_old`
/// when available and degrading non-PK cache misses to `NULL` + `changed_cols_mask[i] = false`.
///
/// Primary-key columns (and keyless tables) always fail closed with `UnresolvedToastColumn`.
pub(crate) fn decode_tuple_for_update(
    schema: &SchemaRef,
    rel: &PgRelation,
    pk_columns: &[String],
    fields: &[TupleField<'_>],
    fallback_old: Option<&CachedRow>,
) -> Result<PartialDecodedRow, PgWalError> {
    if fields.len() != rel.columns.len() || schema.fields().len() != rel.columns.len() {
        return Err(PgWalError::Protocol(format!(
            "tuple column count {} != relation '{}' column count {}",
            fields.len(),
            rel.name,
            rel.columns.len()
        )));
    }
    let fb = fallback_old.filter(|f| f.len() == fields.len());
    let mut resolved_fields = Vec::with_capacity(fields.len());
    let mut changed_mask = vec![true; fields.len()];
    let mut had_unresolved_toast = false;

    for (i, f) in fields.iter().enumerate() {
        match f {
            TupleField::Null | TupleField::Text(_) | TupleField::Binary(_) => {
                resolved_fields.push(*f);
            }
            TupleField::UnchangedToast => match fb.and_then(|r| r.get(i)) {
                Some(CachedColRef::Null) => resolved_fields.push(TupleField::Null),
                Some(CachedColRef::Text(b)) => resolved_fields.push(TupleField::Text(b)),
                Some(CachedColRef::Binary(b)) => resolved_fields.push(TupleField::Binary(b)),
                None | Some(CachedColRef::Unknown) => {
                    let col_name = &rel.columns[i].name;
                    if pk_columns.is_empty() || pk_columns.iter().any(|pk| pk == col_name) {
                        return Err(PgWalError::UnresolvedToastColumn {
                            relation: rel.name.clone(),
                            column: col_name.clone(),
                        });
                    }
                    changed_mask[i] = false;
                    had_unresolved_toast = true;
                    resolved_fields.push(TupleField::Null);
                }
            },
        }
    }

    let mut row = decode_tuple_to_row(schema, rel, &resolved_fields, None)?;
    if had_unresolved_toast {
        row.raw_cols = CachedRow::from_tuple_varlena(fields, Some(rel), fb);
    }
    Ok(PartialDecodedRow {
        row,
        changed_cols_mask: had_unresolved_toast.then_some(changed_mask),
        had_unresolved_toast,
    })
}

/// Resolves TOAST fallback for the columnar fast path (`cdc_stream_batch.rs`).
///
/// - Returns `Ok(Some(ResolvedToastBatch { fallback, partial_mask: None }))` on full cache hit or
///   when no `'u'` column requires cache lookup.
/// - When `allow_partial` is `true` and only non-PK `'u'` columns miss cache, returns
///   `Ok(Some(ResolvedToastBatch { fallback, partial_mask: Some(mask) }))` so consecutive
///   same-mask updates stay on the columnar path.
/// - Fails closed with `Err(PgWalError::UnresolvedToastColumn)` when `allow_partial` is `true`
///   and a PK column (or any column on a keyless table) misses cache.
/// - Returns `Ok(None)` when the caller should fall back to single-row `handle_update`/`handle_delete`.
pub(crate) fn resolve_toast_for_batch<'a>(
    entry: &'a PgTrackedTable,
    pk_scratch: &mut Vec<u8>,
    xid: Option<u64>,
    fields: &[TupleField<'_>],
    fallback_old: Option<&'a CachedRow>,
    allow_partial: bool,
) -> Result<Option<ResolvedToastBatch<'a>>, PgWalError> {
    let ncols = entry.spec.schema.fields().len();
    if fields.len() != ncols {
        return Ok(None);
    }
    let fb_old = fallback_old.filter(|fb| fb.len() == ncols);
    let needs_cache = fields.iter().enumerate().any(|(i, f)| {
        matches!(f, TupleField::UnchangedToast)
            && fb_old.and_then(|fb| fb.get(i)).is_none_or(|c| matches!(c, CachedColRef::Unknown))
    });
    if !needs_cache {
        return Ok(Some(ResolvedToastBatch { fallback: None, partial_mask: None }));
    }
    let pk_ok = encode_pk_from_cells_into(
        entry,
        |i| WalCell::from_tuple(&fields[i], fb_old.and_then(|fb| fb.get(i))),
        pk_scratch,
    );
    let cached = if pk_ok {
        entry.resolve_cached_ref(xid, pk_scratch).filter(|c| c.len() == ncols)
    } else {
        None
    };
    let eff: Option<Cow<'a, CachedRow>> = match (cached, fb_old) {
        (Some(c), Some(ov)) => Some(Cow::Owned(CachedRow::merge_toast_fallback(
            c,
            ov,
            fields,
            entry.active_rel.as_ref(),
        ))),
        (Some(c), None) => Some(Cow::Borrowed(c)),
        (None, Some(ov)) => Some(Cow::Borrowed(ov)),
        (None, None) => None,
    };

    let mut mask: Option<Vec<bool>> = None;
    for (i, f) in fields.iter().enumerate() {
        if !matches!(f, TupleField::UnchangedToast) {
            continue;
        }
        let resolved = eff
            .as_deref()
            .and_then(|r| r.get(i))
            .is_some_and(|c| !matches!(c, CachedColRef::Unknown));
        if resolved {
            continue;
        }
        if !allow_partial {
            return Ok(None);
        }
        let col_name = entry.spec.schema.field(i).name();
        if entry.spec.pk_columns.is_empty() || entry.spec.pk_columns.iter().any(|pk| pk == col_name) {
            let rel_name = entry
                .active_rel
                .as_ref()
                .map_or_else(|| entry.spec.id.name.clone(), |r| r.name.clone());
            return Err(PgWalError::UnresolvedToastColumn {
                relation: rel_name,
                column: col_name.clone(),
            });
        }
        mask.get_or_insert_with(|| vec![true; ncols])[i] = false;
    }

    if !pk_ok && mask.is_none() {
        return Ok(None);
    }
    Ok(Some(ResolvedToastBatch { fallback: eff, partial_mask: mask }))
}
