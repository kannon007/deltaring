//! Compact Single-Allocation Varlena-Only Packed Row for PostgreSQL TOAST Cache (`postgres::toast_row`).

#![forbid(unsafe_code)]

use crate::pg_wal::pgoutput::{PgColumn, PgRelation, TupleField};

const TAG_NULL: u8 = 0;
const TAG_UNKNOWN: u8 = 1;
const TAG_TEXT: u8 = 2;
const TAG_BINARY: u8 = 3;

/// Returns `true` iff PostgreSQL type `oid` may be a varlena (`typlen == -1`) eligible for TOAST.
///
/// Conservative: returns `false` ONLY for known fixed-width (`attlen > 0`, `typstorage = 'p'`)
/// built-in PostgreSQL types that PostgreSQL can never TOAST.
#[inline]
pub(crate) fn pg_oid_is_toastable(oid: u32) -> bool {
    !matches!(
        oid,
        16 | 18 | 19 | 20 | 21 | 23 | 24 | 26..=29
            | 600 | 601 | 603 | 628
            | 700 | 701 | 718 | 774 | 790 | 829 | 1033
            | 1082 | 1083 | 1114 | 1184 | 1186 | 1266
            | 2950 | 3220 | 5069
    )
}

/// Owned raw column representation used by single-row fallback/key overlay helpers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CachedCol {
    Null,
    Unknown,
    Text(Vec<u8>),
    Binary(Vec<u8>),
}

impl CachedCol {
    #[inline]
    pub(crate) fn as_ref(&self) -> CachedColRef<'_> {
        match self {
            Self::Null => CachedColRef::Null,
            Self::Unknown => CachedColRef::Unknown,
            Self::Text(b) => CachedColRef::Text(b.as_slice()),
            Self::Binary(b) => CachedColRef::Binary(b.as_slice()),
        }
    }
}

/// Borrowed raw column view into a packed [`CachedRow`] or [`CachedCol`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum CachedColRef<'a> {
    Null,
    Unknown,
    Text(&'a [u8]),
    Binary(&'a [u8]),
}

#[inline]
const fn header_bytes(ncols: usize) -> usize {
    ncols + (ncols + 1) * 4
}

#[inline]
fn is_wire_compatible_remap(oc: &PgColumn, nc: &PgColumn) -> bool {
    (oc.type_oid == nc.type_oid && oc.atttypmod == nc.atttypmod)
        || matches!((oc.type_oid, nc.type_oid), (1043, 1043) | (1043, 25))
        || (oc.type_oid == 25 && nc.type_oid == 1043 && nc.atttypmod == -1)
}

/// Compact single-allocation packed TOAST row storing ONLY varlena (TOAST-eligible) columns.
///
/// Binary layout inside `buf` (1 heap allocation per row):
/// - `[0..ncols]`: per-column tag (`Null` / `Unknown` / `Text` / `Binary`)
/// - `[ncols..ncols + (ncols + 1) * 4]`: little-endian `u32` payload offsets
/// - `[header_bytes(ncols)..]`: contiguous payload bytes of all cached varlena columns
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CachedRow {
    ncols: u16,
    buf: Box<[u8]>,
}

impl CachedRow {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        usize::from(self.ncols)
    }

    #[inline]
    pub(crate) fn heap_bytes(&self) -> usize {
        self.buf.len()
    }

    #[inline]
    pub(crate) fn get(&self, idx: usize) -> Option<CachedColRef<'_>> {
        let ncols = usize::from(self.ncols);
        if idx >= ncols { return None; }
        let tag = self.buf[idx];
        match tag {
            TAG_NULL => Some(CachedColRef::Null),
            TAG_UNKNOWN => Some(CachedColRef::Unknown),
            TAG_TEXT | TAG_BINARY => {
                let o = ncols + idx * 4;
                let s = u32::from_le_bytes([self.buf[o], self.buf[o + 1], self.buf[o + 2], self.buf[o + 3]]) as usize;
                let e = u32::from_le_bytes([self.buf[o + 4], self.buf[o + 5], self.buf[o + 6], self.buf[o + 7]]) as usize;
                let base = header_bytes(ncols);
                let slice = &self.buf[base + s..base + e];
                Some(if tag == TAG_TEXT { CachedColRef::Text(slice) } else { CachedColRef::Binary(slice) })
            }
            _ => Some(CachedColRef::Unknown),
        }
    }

    fn pack<'a>(ncols: usize, mut get_col: impl FnMut(usize) -> CachedColRef<'a>) -> Self {
        let hdr = header_bytes(ncols);
        let mut payload_len = 0usize;
        for i in 0..ncols {
            if let CachedColRef::Text(b) | CachedColRef::Binary(b) = get_col(i) {
                payload_len = payload_len.saturating_add(b.len());
            }
        }
        let mut buf = Vec::with_capacity(hdr.saturating_add(payload_len));
        buf.resize(hdr, 0);
        let mut cur_off = 0usize;
        for i in 0..ncols {
            let col = get_col(i);
            let o = ncols + i * 4;
            buf[o..o + 4].copy_from_slice(&(cur_off as u32).to_le_bytes());
            match col {
                CachedColRef::Null => buf[i] = TAG_NULL,
                CachedColRef::Unknown => buf[i] = TAG_UNKNOWN,
                CachedColRef::Text(b) | CachedColRef::Binary(b) => {
                    let is_txt = matches!(col, CachedColRef::Text(_));
                    if cur_off.checked_add(b.len()).and_then(|e| u32::try_from(e).ok()).is_some() {
                        buf[i] = if is_txt { TAG_TEXT } else { TAG_BINARY };
                        buf.extend_from_slice(b);
                        cur_off += b.len();
                    } else {
                        buf[i] = TAG_UNKNOWN;
                    }
                }
            }
        }
        let end_o = ncols + ncols * 4;
        buf[end_o..end_o + 4].copy_from_slice(&(cur_off as u32).to_le_bytes());
        Self { ncols: ncols as u16, buf: buf.into_boxed_slice() }
    }

    /// Packs ONLY varlena (TOAST-eligible) columns from `fields` (resolving `UnchangedToast` via
    /// `fallback`) into a single compact byte buffer.
    pub(crate) fn from_tuple_varlena(
        fields: &[TupleField<'_>],
        rel: Option<&PgRelation>,
        fallback: Option<&CachedRow>,
    ) -> Self {
        let fb = fallback.filter(|r| r.len() == fields.len());
        Self::pack(fields.len(), |i| {
            if rel.is_some_and(|r| r.columns.get(i).is_some_and(|c| !pg_oid_is_toastable(c.type_oid))) {
                return CachedColRef::Unknown;
            }
            match fields[i] {
                TupleField::Null => CachedColRef::Null,
                TupleField::Text(b) => CachedColRef::Text(b),
                TupleField::Binary(b) => CachedColRef::Binary(b),
                TupleField::UnchangedToast => fb.and_then(|r| r.get(i)).unwrap_or(CachedColRef::Unknown),
            }
        })
    }

    /// Merges `overlay` (from `OldTuple::Full`) on top of `base` (from `toast_cache`) for any
    /// `UnchangedToast` positions in `fields`.
    pub(crate) fn merge_toast_fallback(
        base: &CachedRow,
        overlay: &CachedRow,
        fields: &[TupleField<'_>],
        rel: Option<&PgRelation>,
    ) -> Self {
        Self::pack(fields.len(), |i| {
            if rel.is_some_and(|r| r.columns.get(i).is_some_and(|c| !pg_oid_is_toastable(c.type_oid))) {
                return CachedColRef::Unknown;
            }
            if matches!(fields[i], TupleField::UnchangedToast) {
                if let Some(ov) = overlay.get(i) {
                    if !matches!(ov, CachedColRef::Null | CachedColRef::Unknown) {
                        return ov;
                    }
                }
            }
            base.get(i).unwrap_or(CachedColRef::Unknown)
        })
    }

    /// Packs a slice of [`CachedCol`] values into a [`CachedRow`].
    pub(crate) fn from_cached_cols(cols: &[CachedCol]) -> Self {
        Self::pack(cols.len(), |i| cols[i].as_ref())
    }

    /// Remaps cached varlena columns by column name after an online DDL `'R'` frame.
    pub(crate) fn remap(&self, old_rel: &PgRelation, new_rel: &PgRelation) -> Self {
        Self::pack(new_rel.columns.len(), |ni| {
            let nc = &new_rel.columns[ni];
            if !pg_oid_is_toastable(nc.type_oid) {
                return CachedColRef::Unknown;
            }
            old_rel
                .columns
                .iter()
                .position(|oc| oc.name == nc.name && is_wire_compatible_remap(oc, nc))
                .and_then(|idx| self.get(idx))
                .unwrap_or(CachedColRef::Unknown)
        })
    }
}

#[cfg(test)]
impl CachedRow {
    #[inline]
    pub(crate) fn payload_bytes(&self) -> usize {
        self.buf.len().saturating_sub(header_bytes(usize::from(self.ncols)))
    }
}
