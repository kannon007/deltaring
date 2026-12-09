//! Pure Safe Rust binary `pgoutput` v1 logical replication decoder & deterministic test encoder.

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};

use deltaring_connector::dblog::WatermarkBound;
pub use crate::pg_wal::pg_types::{
    pg_col_to_arrow_field, pg_col_to_arrow_type, pg_oid_to_arrow_type, PG_OID_META_KEY,
};
use crate::pg_wal::wire::PgWalError;

/// Prefix recognized in `LogicalDecodingMessage` (`'M'`) frames for DBLog watermarks.
pub const DBLOG_WATERMARK_PREFIX: &str = "deltaring.dblog.wm";

/// Column descriptor carried in a `pgoutput` `'R'` (`Relation`) message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgColumn {
    pub flags: u8,
    pub name: String,
    pub type_oid: u32,
    pub atttypmod: i32,
}

/// Table schema metadata carried in a `pgoutput` `'R'` (`Relation`) message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgRelation {
    pub rel_id: u32,
    pub namespace: String,
    pub name: String,
    pub replica_identity: u8,
    pub columns: Vec<PgColumn>,
}

impl PgRelation {
    /// Builds a nullable Arrow [`SchemaRef`] matching this relation's columns.
    pub fn to_arrow_schema(&self) -> Result<SchemaRef, PgWalError> {
        let mut fields = Vec::with_capacity(self.columns.len());
        for col in &self.columns {
            fields.push(pg_col_to_arrow_field(&col.name, col.type_oid, col.atttypmod, true));
        }
        Ok(Arc::new(Schema::new(fields)))
    }
}

/// Single column value inside a `pgoutput` TupleData payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TupleField<'a> {
    Null,
    UnchangedToast,
    Text(&'a [u8]),
    Binary(&'a [u8]),
}

/// Old tuple variant emitted on `Update` (`'K'`/`'O'`) and `Delete` (`'K'`/`'O'`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OldTuple<'a> {
    Key(Vec<TupleField<'a>>),
    Full(Vec<TupleField<'a>>),
}

/// Decoded `pgoutput` v1 logical replication message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PgOutputMessage<'a> {
    Begin { final_lsn: u64, commit_ts_us: i64, xid: u32 },
    Commit { flags: u8, commit_lsn: u64, end_lsn: u64, commit_ts_us: i64 },
    Relation(PgRelation),
    Insert { rel_id: u32, tuple: Vec<TupleField<'a>> },
    Update { rel_id: u32, old_tuple: Option<OldTuple<'a>>, new_tuple: Vec<TupleField<'a>> },
    Delete { rel_id: u32, old_tuple: OldTuple<'a> },
    Truncate { options: u8, rel_ids: Vec<u32> },
    Origin { commit_lsn: u64, name: &'a str },
    Type { type_oid: u32, namespace: &'a str, name: &'a str },
    Message { flags: u8, lsn: u64, prefix: &'a str, content: &'a [u8] },
}

/// Parsed DBLog watermark payload with optional table scope (`"T:<table_id>:LOW|HIGH:<chunk_id>"`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct ScopedWatermark {
    pub table_id: Option<u32>,
    pub chunk_id: u64,
    pub bound: WatermarkBound,
}

/// Encodes a legacy single-table DBLog watermark payload (`"LOW:<chunk_id>"` / `"HIGH:<chunk_id>"`).
pub fn encode_dblog_watermark(chunk_id: u64, bound: WatermarkBound) -> Vec<u8> {
    match bound {
        WatermarkBound::Low => format!("LOW:{chunk_id}").into_bytes(),
        WatermarkBound::High => format!("HIGH:{chunk_id}").into_bytes(),
    }
}

/// Encodes a table-scoped DBLog watermark payload (`"T:<table_id>:LOW:<chunk_id>"` / `"T:<table_id>:HIGH:<chunk_id>"`).
pub fn encode_table_dblog_watermark(
    table_id: u32,
    chunk_id: u64,
    bound: WatermarkBound,
) -> Vec<u8> {
    match bound {
        WatermarkBound::Low => format!("T:{table_id}:LOW:{chunk_id}").into_bytes(),
        WatermarkBound::High => format!("T:{table_id}:HIGH:{chunk_id}").into_bytes(),
    }
}

/// Parses a `LogicalDecodingMessage` into a [`ScopedWatermark`] if `prefix == DBLOG_WATERMARK_PREFIX`.
///
/// Supports both table-scoped (`"T:<table_id>:LOW|HIGH:<chunk_id>"`) and legacy single-table
/// (`"LOW|HIGH:<chunk_id>"`) payloads.
pub fn parse_dblog_watermark_scoped(
    prefix: &str,
    content: &[u8],
) -> Result<Option<ScopedWatermark>, PgWalError> {
    if prefix != DBLOG_WATERMARK_PREFIX {
        return Ok(None);
    }
    let text = std::str::from_utf8(content).map_err(PgWalError::InvalidUtf8)?;
    let (table_id, body) = if let Some(after_t) = text.strip_prefix("T:") {
        let Some((tid_str, rest)) = after_t.split_once(':') else {
            return Err(PgWalError::Protocol(format!("invalid scoped DBLog watermark '{text}'")));
        };
        let tid = tid_str.parse::<u32>().map_err(|_| {
            PgWalError::Protocol(format!("invalid table_id in scoped watermark '{text}'"))
        })?;
        (Some(tid), rest)
    } else {
        (None, text)
    };
    let (bound, rest) = if let Some(r) = body.strip_prefix("LOW:") {
        (WatermarkBound::Low, r)
    } else if let Some(r) = body.strip_prefix("HIGH:") {
        (WatermarkBound::High, r)
    } else {
        return Err(PgWalError::Protocol(format!("invalid DBLog watermark payload '{text}'")));
    };
    let chunk_id = rest
        .parse::<u64>()
        .map_err(|_| PgWalError::Protocol(format!("invalid chunk_id in '{text}'")))?;
    Ok(Some(ScopedWatermark { table_id, chunk_id, bound }))
}

/// Parses a `LogicalDecodingMessage` into `(chunk_id, WatermarkBound)` if `prefix == DBLOG_WATERMARK_PREFIX`.
pub fn parse_dblog_watermark(
    prefix: &str,
    content: &[u8],
) -> Result<Option<(u64, WatermarkBound)>, PgWalError> {
    Ok(parse_dblog_watermark_scoped(prefix, content)?.map(|wm| (wm.chunk_id, wm.bound)))
}

struct ByteCursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> ByteCursor<'a> {
    #[inline] fn new(buf: &'a [u8]) -> Self { Self { buf, pos: 0 } }
    #[inline] fn remaining(&self) -> usize { self.buf.len().saturating_sub(self.pos) }
    #[inline] fn take(&mut self, n: usize) -> Result<&'a [u8], PgWalError> {
        let rem = self.remaining();
        if rem < n { return Err(PgWalError::Truncated { needed: n, remaining: rem }); }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }
    #[inline] fn u8(&mut self) -> Result<u8, PgWalError> { Ok(self.take(1)?[0]) }
    #[inline] fn u16_be(&mut self) -> Result<u16, PgWalError> { let b = self.take(2)?; Ok(u16::from_be_bytes([b[0], b[1]])) }
    #[inline] fn u32_be(&mut self) -> Result<u32, PgWalError> { let b = self.take(4)?; Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]])) }
    #[inline] fn i32_be(&mut self) -> Result<i32, PgWalError> { let b = self.take(4)?; Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]])) }
    #[inline] fn u64_be(&mut self) -> Result<u64, PgWalError> {
        let b = self.take(8)?;
        Ok(u64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]))
    }
    #[inline] fn i64_be(&mut self) -> Result<i64, PgWalError> {
        let b = self.take(8)?;
        Ok(i64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]))
    }
    fn cstr(&mut self) -> Result<&'a str, PgWalError> {
        let tail = &self.buf[self.pos..];
        let Some(nul) = tail.iter().position(|&b| b == 0) else {
            return Err(PgWalError::Protocol("unterminated C-string in pgoutput".into()));
        };
        let bytes = &tail[..nul];
        self.pos += nul + 1;
        std::str::from_utf8(bytes).map_err(PgWalError::InvalidUtf8)
    }
    fn tuple_data(&mut self) -> Result<Vec<TupleField<'a>>, PgWalError> {
        let ncols = self.u16_be()? as usize;
        if ncols > self.remaining() {
            return Err(PgWalError::Truncated { needed: ncols, remaining: self.remaining() });
        }
        let mut out = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            match self.u8()? {
                b'n' => out.push(TupleField::Null),
                b'u' => out.push(TupleField::UnchangedToast),
                b't' => { let n = self.u32_be()? as usize; out.push(TupleField::Text(self.take(n)?)); }
                b'b' => { let n = self.u32_be()? as usize; out.push(TupleField::Binary(self.take(n)?)); }
                other => return Err(PgWalError::UnexpectedTag { context: "TupleData", tag: other }),
            }
        }
        Ok(out)
    }
}

/// Decodes a single `pgoutput` v1 binary payload.
pub fn decode_pgoutput(payload: &[u8]) -> Result<PgOutputMessage<'_>, PgWalError> {
    let mut cur = ByteCursor::new(payload);
    let msg = match cur.u8()? {
        b'B' => PgOutputMessage::Begin { final_lsn: cur.u64_be()?, commit_ts_us: cur.i64_be()?, xid: cur.u32_be()? },
        b'C' => PgOutputMessage::Commit {
            flags: cur.u8()?, commit_lsn: cur.u64_be()?, end_lsn: cur.u64_be()?, commit_ts_us: cur.i64_be()?,
        },
        b'R' => {
            let (rel_id, namespace, name, replica_identity) = (cur.u32_be()?, cur.cstr()?.to_string(), cur.cstr()?.to_string(), cur.u8()?);
            let ncols = cur.u16_be()? as usize;
            let min_bytes = ncols.saturating_mul(10);
            if min_bytes > cur.remaining() {
                return Err(PgWalError::Truncated { needed: min_bytes, remaining: cur.remaining() });
            }
            let mut columns = Vec::with_capacity(ncols);
            for _ in 0..ncols {
                columns.push(PgColumn { flags: cur.u8()?, name: cur.cstr()?.to_string(), type_oid: cur.u32_be()?, atttypmod: cur.i32_be()? });
            }
            PgOutputMessage::Relation(PgRelation { rel_id, namespace, name, replica_identity, columns })
        }
        b'I' => {
            let (rel_id, tag) = (cur.u32_be()?, cur.u8()?);
            if tag != b'N' { return Err(PgWalError::UnexpectedTag { context: "Insert", tag }); }
            PgOutputMessage::Insert { rel_id, tuple: cur.tuple_data()? }
        }
        b'U' => {
            let rel_id = cur.u32_be()?;
            let (old_tuple, new_tuple) = match cur.u8()? {
                b'K' => {
                    let old = OldTuple::Key(cur.tuple_data()?);
                    let t = cur.u8()?;
                    if t != b'N' { return Err(PgWalError::UnexpectedTag { context: "Update(N)", tag: t }); }
                    (Some(old), cur.tuple_data()?)
                }
                b'O' => {
                    let old = OldTuple::Full(cur.tuple_data()?);
                    let t = cur.u8()?;
                    if t != b'N' { return Err(PgWalError::UnexpectedTag { context: "Update(N)", tag: t }); }
                    (Some(old), cur.tuple_data()?)
                }
                b'N' => (None, cur.tuple_data()?),
                other => return Err(PgWalError::UnexpectedTag { context: "Update", tag: other }),
            };
            PgOutputMessage::Update { rel_id, old_tuple, new_tuple }
        }
        b'D' => {
            let rel_id = cur.u32_be()?;
            let old_tuple = match cur.u8()? {
                b'K' => OldTuple::Key(cur.tuple_data()?),
                b'O' => OldTuple::Full(cur.tuple_data()?),
                other => return Err(PgWalError::UnexpectedTag { context: "Delete", tag: other }),
            };
            PgOutputMessage::Delete { rel_id, old_tuple }
        }
        b'T' => {
            let num_rels = cur.u32_be()? as usize;
            let options = cur.u8()?;
            let needed = num_rels.checked_mul(4);
            if needed.is_none_or(|n| n > cur.remaining()) {
                return Err(PgWalError::Truncated {
                    needed: needed.unwrap_or(usize::MAX),
                    remaining: cur.remaining(),
                });
            }
            let mut rel_ids = Vec::with_capacity(num_rels);
            for _ in 0..num_rels {
                rel_ids.push(cur.u32_be()?);
            }
            PgOutputMessage::Truncate { options, rel_ids }
        }
        b'O' => PgOutputMessage::Origin { commit_lsn: cur.u64_be()?, name: cur.cstr()? },
        b'Y' => PgOutputMessage::Type {
            type_oid: cur.u32_be()?,
            namespace: cur.cstr()?,
            name: cur.cstr()?,
        },
        b'M' => {
            let (flags, lsn, prefix) = (cur.u8()?, cur.u64_be()?, cur.cstr()?);
            let len = cur.u32_be()? as usize;
            PgOutputMessage::Message { flags, lsn, prefix, content: cur.take(len)? }
        }
        other => return Err(PgWalError::UnexpectedTag { context: "pgoutput", tag: other }),
    };
    if cur.pos != cur.buf.len() {
        return Err(PgWalError::Protocol(format!("trailing {} bytes in pgoutput payload", cur.buf.len() - cur.pos)));
    }
    Ok(msg)
}

fn push_cstr(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(s.as_bytes());
    out.push(0);
}

fn push_tuple(out: &mut Vec<u8>, fields: &[TupleField<'_>]) {
    out.extend_from_slice(&(fields.len() as u16).to_be_bytes());
    for f in fields {
        match f {
            TupleField::Null => out.push(b'n'),
            TupleField::UnchangedToast => out.push(b'u'),
            TupleField::Text(b) => { out.push(b't'); out.extend_from_slice(&(b.len() as u32).to_be_bytes()); out.extend_from_slice(b); }
            TupleField::Binary(b) => { out.push(b'b'); out.extend_from_slice(&(b.len() as u32).to_be_bytes()); out.extend_from_slice(b); }
        }
    }
}

/// Encodes a `PgOutputMessage` into its exact PostgreSQL `pgoutput` v1 binary wire format.
pub fn encode_pgoutput(msg: &PgOutputMessage<'_>) -> Vec<u8> {
    let mut out = Vec::new();
    match msg {
        PgOutputMessage::Begin { final_lsn, commit_ts_us, xid } => {
            out.push(b'B');
            out.extend_from_slice(&final_lsn.to_be_bytes());
            out.extend_from_slice(&commit_ts_us.to_be_bytes());
            out.extend_from_slice(&xid.to_be_bytes());
        }
        PgOutputMessage::Commit { flags, commit_lsn, end_lsn, commit_ts_us } => {
            out.push(b'C');
            out.push(*flags);
            out.extend_from_slice(&commit_lsn.to_be_bytes());
            out.extend_from_slice(&end_lsn.to_be_bytes());
            out.extend_from_slice(&commit_ts_us.to_be_bytes());
        }
        PgOutputMessage::Relation(rel) => {
            out.push(b'R');
            out.extend_from_slice(&rel.rel_id.to_be_bytes());
            push_cstr(&mut out, &rel.namespace);
            push_cstr(&mut out, &rel.name);
            out.push(rel.replica_identity);
            out.extend_from_slice(&(rel.columns.len() as u16).to_be_bytes());
            for c in &rel.columns {
                out.push(c.flags);
                push_cstr(&mut out, &c.name);
                out.extend_from_slice(&c.type_oid.to_be_bytes());
                out.extend_from_slice(&c.atttypmod.to_be_bytes());
            }
        }
        PgOutputMessage::Insert { rel_id, tuple } => {
            out.push(b'I');
            out.extend_from_slice(&rel_id.to_be_bytes());
            out.push(b'N');
            push_tuple(&mut out, tuple);
        }
        PgOutputMessage::Update { rel_id, old_tuple, new_tuple } => {
            out.push(b'U');
            out.extend_from_slice(&rel_id.to_be_bytes());
            if let Some(old) = old_tuple {
                match old {
                    OldTuple::Key(k) => { out.push(b'K'); push_tuple(&mut out, k); }
                    OldTuple::Full(f) => { out.push(b'O'); push_tuple(&mut out, f); }
                }
            }
            out.push(b'N');
            push_tuple(&mut out, new_tuple);
        }
        PgOutputMessage::Delete { rel_id, old_tuple } => {
            out.push(b'D');
            out.extend_from_slice(&rel_id.to_be_bytes());
            match old_tuple {
                OldTuple::Key(k) => { out.push(b'K'); push_tuple(&mut out, k); }
                OldTuple::Full(f) => { out.push(b'O'); push_tuple(&mut out, f); }
            }
        }
        PgOutputMessage::Truncate { options, rel_ids } => {
            out.push(b'T');
            out.extend_from_slice(&(rel_ids.len() as u32).to_be_bytes());
            out.push(*options);
            for rid in rel_ids {
                out.extend_from_slice(&rid.to_be_bytes());
            }
        }
        PgOutputMessage::Origin { commit_lsn, name } => {
            out.push(b'O');
            out.extend_from_slice(&commit_lsn.to_be_bytes());
            push_cstr(&mut out, name);
        }
        PgOutputMessage::Type { type_oid, namespace, name } => {
            out.push(b'Y');
            out.extend_from_slice(&type_oid.to_be_bytes());
            push_cstr(&mut out, namespace);
            push_cstr(&mut out, name);
        }
        PgOutputMessage::Message { flags, lsn, prefix, content } => {
            out.push(b'M');
            out.push(*flags);
            out.extend_from_slice(&lsn.to_be_bytes());
            push_cstr(&mut out, prefix);
            out.extend_from_slice(&(content.len() as u32).to_be_bytes());
            out.extend_from_slice(content);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pgoutput_v1_roundtrip_all_message_types() {
        let rel = PgRelation {
            rel_id: 16384, namespace: "public".into(), name: "ticks".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "price".into(), type_oid: 701, atttypmod: -1 },
                PgColumn { flags: 0, name: "sym".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "raw".into(), type_oid: 17, atttypmod: -1 },
            ],
        };
        let wm_payload = encode_dblog_watermark(7, WatermarkBound::High);
        let msgs = vec![
            PgOutputMessage::Relation(rel),
            PgOutputMessage::Begin { final_lsn: 0x100, commit_ts_us: 42, xid: 99 },
            PgOutputMessage::Insert {
                rel_id: 16384,
                tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"12.5"), TupleField::Text(b"AAPL"), TupleField::Binary(&[0xde, 0xad])],
            },
            PgOutputMessage::Update {
                rel_id: 16384,
                old_tuple: Some(OldTuple::Key(vec![TupleField::Text(b"1"), TupleField::Null, TupleField::Null, TupleField::Null])),
                new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"13.5"), TupleField::UnchangedToast, TupleField::Null],
            },
            PgOutputMessage::Delete {
                rel_id: 16384,
                old_tuple: OldTuple::Key(vec![TupleField::Text(b"1"), TupleField::Null, TupleField::Null, TupleField::Null]),
            },
            PgOutputMessage::Truncate { options: 3, rel_ids: vec![16384, 16385] },
            PgOutputMessage::Origin { commit_lsn: 0x120, name: "origin_a" },
            PgOutputMessage::Type { type_oid: 25000, namespace: "public", name: "mood" },
            PgOutputMessage::Message { flags: 1, lsn: 0x150, prefix: DBLOG_WATERMARK_PREFIX, content: &wm_payload },
            PgOutputMessage::Commit { flags: 0, commit_lsn: 0x100, end_lsn: 0x180, commit_ts_us: 42 },
        ];
        for msg in msgs {
            assert_eq!(decode_pgoutput(&encode_pgoutput(&msg)).unwrap(), msg);
        }
        assert_eq!(parse_dblog_watermark(DBLOG_WATERMARK_PREFIX, &wm_payload).unwrap(), Some((7, WatermarkBound::High)));
        // OOM length bomb guard on Truncate ('T' + 0xFFFF_FFFF rels + options 0)
        let bomb = [b'T', 0xFF, 0xFF, 0xFF, 0xFF, 0x00];
        assert!(matches!(decode_pgoutput(&bomb), Err(PgWalError::Truncated { .. })));
    }
}
