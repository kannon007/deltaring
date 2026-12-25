use std::sync::Arc;

/// Fixed 64 KB Copy-on-Write Arena page size for long keys (`> 15` bytes).
pub const ARENA_PAGE_BYTES: usize = 65_536;

pub(crate) const TAG_EMPTY: u8 = 0x00;
pub(crate) const TAG_NULL: u8 = 0x01;
pub(crate) const TAG_ARENA: u8 = 0x40;
pub(crate) const TAG_INLINE_BASE: u8 = 0x80;
pub(crate) const MAX_INLINE_KEY_LEN: usize = 15;
pub(crate) const OVERSIZED_CHUNK_FLAG: u32 = 0x8000_0000;

/// 16-byte fixed-size `Copy` entity key descriptor (German-style inline + CoW Arena).
///
/// - `0x00`: Empty / unoccupied slot (`Default`).
/// - `0x01`: SQL `NULL` key (strictly distinct from empty byte slice `b""`).
/// - `0x80..=0x8F`: Short key (`0..=15` bytes) stored inline in `&bytes[1..1 + len]`.
/// - `0x40`: Long key (`> 15` bytes): `bytes[1..4]` = 3B prefix, `bytes[4..8]` = `chunk_idx`
///   (MSB set => `oversized_blobs`), `bytes[8..12]` = `offset`, `bytes[12..16]` = `len`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct KeyEntry {
    pub(crate) bytes: [u8; 16],
}

impl Default for KeyEntry {
    #[inline]
    fn default() -> Self {
        Self { bytes: [0u8; 16] }
    }
}

impl KeyEntry {
    #[inline]
    pub const fn null_key() -> Self {
        let mut bytes = [0u8; 16];
        bytes[0] = TAG_NULL;
        Self { bytes }
    }

    #[inline]
    pub fn inline(raw: &[u8]) -> Self {
        debug_assert!(raw.len() <= MAX_INLINE_KEY_LEN);
        let mut bytes = [0u8; 16];
        bytes[0] = TAG_INLINE_BASE | (raw.len() as u8);
        bytes[1..1 + raw.len()].copy_from_slice(raw);
        Self { bytes }
    }

    #[inline]
    pub fn arena_ref(prefix: [u8; 3], chunk_idx: u32, offset: u32, len: u32) -> Self {
        let mut bytes = [0u8; 16];
        bytes[0] = TAG_ARENA;
        bytes[1..4].copy_from_slice(&prefix);
        bytes[4..8].copy_from_slice(&chunk_idx.to_le_bytes());
        bytes[8..12].copy_from_slice(&offset.to_le_bytes());
        bytes[12..16].copy_from_slice(&len.to_le_bytes());
        Self { bytes }
    }

    #[inline]
    pub const fn is_null_key(&self) -> bool {
        self.bytes[0] == TAG_NULL
    }

    #[inline]
    pub const fn is_arena(&self) -> bool {
        self.bytes[0] == TAG_ARENA
    }

    #[inline]
    pub const fn arena_len(&self) -> usize {
        u32::from_le_bytes([
            self.bytes[12],
            self.bytes[13],
            self.bytes[14],
            self.bytes[15],
        ]) as usize
    }

    /// Converts this 16-byte descriptor into its canonical little-endian `u128` bit pattern.
    #[inline(always)]
    pub const fn to_u128(self) -> u128 {
        u128::from_le_bytes(self.bytes)
    }

    /// Reconstructs a [`KeyEntry`] from its canonical little-endian `u128` bit pattern.
    #[inline(always)]
    pub const fn from_u128(v: u128) -> Self {
        Self { bytes: v.to_le_bytes() }
    }
}

/// Converts an Arrow `StringView`/`BinaryView` inline `u128` (`len <= 12`) directly into the
/// exact canonical `u128` bit pattern of [`KeyEntry::inline`] without decoding slices.
#[inline(always)]
pub(crate) const fn inline_arrow_view_to_key_u128(view: u128) -> u128 {
    (view >> 24) | (TAG_INLINE_BASE as u128) | (view & 0x0Fu128)
}

/// Decoded zero-copy view of an occupied entity key (distinguishing SQL `NULL` from `b""`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum EntityKeyRef<'a> {
    Null,
    Bytes(&'a [u8]),
}

/// Decodes a [`KeyEntry`] into a zero-copy [`EntityKeyRef`] backed by inline bytes,
/// `64 KB` CoW `arena_pages`, or `oversized_blobs`.
#[inline]
pub fn decode_key_entry<'a>(
    entry: &'a KeyEntry,
    arena_pages: &'a [Arc<[u8; ARENA_PAGE_BYTES]>],
    oversized_blobs: &'a [Arc<[u8]>],
) -> Option<EntityKeyRef<'a>> {
    let tag = entry.bytes[0];
    if tag == TAG_EMPTY {
        return None;
    }
    if tag == TAG_NULL {
        return Some(EntityKeyRef::Null);
    }
    if (tag & 0xF0) == TAG_INLINE_BASE {
        let len = (tag & 0x0F) as usize;
        return Some(EntityKeyRef::Bytes(&entry.bytes[1..1 + len]));
    }
    if tag == TAG_ARENA {
        let chunk_idx = u32::from_le_bytes([
            entry.bytes[4],
            entry.bytes[5],
            entry.bytes[6],
            entry.bytes[7],
        ]);
        let offset = u32::from_le_bytes([
            entry.bytes[8],
            entry.bytes[9],
            entry.bytes[10],
            entry.bytes[11],
        ]) as usize;
        let len = entry.arena_len();
        if (chunk_idx & OVERSIZED_CHUNK_FLAG) != 0 {
            let blob_idx = (chunk_idx & !OVERSIZED_CHUNK_FLAG) as usize;
            let blob = oversized_blobs.get(blob_idx)?;
            return blob.get(..len).map(EntityKeyRef::Bytes);
        }
        let page = arena_pages.get(chunk_idx as usize)?;
        return offset
            .checked_add(len)
            .and_then(|end| page.get(offset..end))
            .map(EntityKeyRef::Bytes);
    }
    None
}
