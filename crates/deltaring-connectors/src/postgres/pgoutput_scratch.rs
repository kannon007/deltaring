//! Zero-Allocation Reusable `pgoutput` DML Tuple Scratch Decoder (`postgres::pgoutput_scratch`).

#![forbid(unsafe_code)]

use super::pgoutput::{decode_pgoutput_v2, PgOutputMessage, TupleField};
use super::wire::PgWalError;

/// Lifetime-free span descriptor for zero-allocation reusable tuple decoding.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum RawTupleField {
    Null,
    UnchangedToast,
    Text(u32, u32),
    Binary(u32, u32),
}

impl RawTupleField {
    #[inline]
    pub(crate) fn resolve<'a>(self, payload: &'a [u8]) -> TupleField<'a> {
        match self {
            Self::Null => TupleField::Null,
            Self::UnchangedToast => TupleField::UnchangedToast,
            Self::Text(s, e) => TupleField::Text(&payload[s as usize..e as usize]),
            Self::Binary(s, e) => TupleField::Binary(&payload[s as usize..e as usize]),
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum OldTupleKind { Key, Full }

/// Reusable zero-lifetime tuple field scratch eliminating per-DML heap allocations.
#[derive(Default)]
pub(crate) struct PgOutputScratch {
    pub(crate) new_tuple: Vec<RawTupleField>,
    pub(crate) old_tuple: Vec<RawTupleField>,
}

/// Decoded `pgoutput` message whose DML tuples live in [`PgOutputScratch`] spans.
pub(crate) enum PgOutputDecoded<'a> {
    Other(PgOutputMessage<'a>),
    Insert { rel_id: u32 },
    Update { rel_id: u32, old_kind: Option<OldTupleKind> },
    Delete { rel_id: u32, old_kind: OldTupleKind },
}

struct ScratchCursor<'a> { buf: &'a [u8], pos: usize }

impl<'a> ScratchCursor<'a> {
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

    fn tuple_spans_into(&mut self, out: &mut Vec<RawTupleField>) -> Result<(), PgWalError> {
        let ncols = self.u16_be()? as usize;
        if ncols > self.remaining() {
            return Err(PgWalError::Truncated { needed: ncols, remaining: self.remaining() });
        }
        out.clear();
        out.reserve(ncols);
        for _ in 0..ncols {
            match self.u8()? {
                b'n' => out.push(RawTupleField::Null),
                b'u' => out.push(RawTupleField::UnchangedToast),
                b't' | b'b' => {
                    let is_txt = self.buf[self.pos - 1] == b't';
                    let n = self.u32_be()? as usize;
                    let start = self.pos;
                    let _ = self.take(n)?;
                    let (s, e) = (
                        u32::try_from(start).map_err(|_| PgWalError::Protocol("pgoutput payload > 4GiB".into()))?,
                        u32::try_from(self.pos).map_err(|_| PgWalError::Protocol("pgoutput payload > 4GiB".into()))?,
                    );
                    out.push(if is_txt { RawTupleField::Text(s, e) } else { RawTupleField::Binary(s, e) });
                }
                other => return Err(PgWalError::UnexpectedTag { context: "TupleData", tag: other }),
            }
        }
        Ok(())
    }
}

/// Decodes a `pgoutput` v1/v2 payload reusing `scratch` for DML tuples (zero heap allocs on Insert/Update/Delete).
pub(crate) fn decode_pgoutput_v2_scratch<'a>(
    payload: &'a [u8],
    in_stream: bool,
    scratch: &mut PgOutputScratch,
) -> Result<(Option<u32>, PgOutputDecoded<'a>), PgWalError> {
    let mut cur = ScratchCursor { buf: payload, pos: 0 };
    let tag = cur.u8()?;
    if !matches!(tag, b'I' | b'U' | b'D') {
        let (subxid, msg) = decode_pgoutput_v2(payload, in_stream)?;
        return Ok((subxid, PgOutputDecoded::Other(msg)));
    }
    let subxid = if in_stream { Some(cur.u32_be()?) } else { None };
    let rel_id = cur.u32_be()?;
    let decoded = match tag {
        b'I' => {
            let t = cur.u8()?;
            if t != b'N' { return Err(PgWalError::UnexpectedTag { context: "Insert", tag: t }); }
            cur.tuple_spans_into(&mut scratch.new_tuple)?;
            PgOutputDecoded::Insert { rel_id }
        }
        b'U' => {
            let old_kind = match cur.u8()? {
                b'K' => { cur.tuple_spans_into(&mut scratch.old_tuple)?; let t = cur.u8()?; if t != b'N' { return Err(PgWalError::UnexpectedTag { context: "Update(N)", tag: t }); } Some(OldTupleKind::Key) }
                b'O' => { cur.tuple_spans_into(&mut scratch.old_tuple)?; let t = cur.u8()?; if t != b'N' { return Err(PgWalError::UnexpectedTag { context: "Update(N)", tag: t }); } Some(OldTupleKind::Full) }
                b'N' => None,
                other => return Err(PgWalError::UnexpectedTag { context: "Update", tag: other }),
            };
            cur.tuple_spans_into(&mut scratch.new_tuple)?;
            PgOutputDecoded::Update { rel_id, old_kind }
        }
        b'D' => {
            let old_kind = match cur.u8()? {
                b'K' => OldTupleKind::Key,
                b'O' => OldTupleKind::Full,
                other => return Err(PgWalError::UnexpectedTag { context: "Delete", tag: other }),
            };
            cur.tuple_spans_into(&mut scratch.old_tuple)?;
            PgOutputDecoded::Delete { rel_id, old_kind }
        }
        _ => unreachable!(),
    };
    if cur.pos != cur.buf.len() {
        return Err(PgWalError::Protocol(format!("trailing {} bytes in pgoutput payload", cur.buf.len() - cur.pos)));
    }
    Ok((subxid, decoded))
}

#[inline]
pub(crate) fn with_resolved_fields<'a, R>(
    payload: &'a [u8],
    spans: &[RawTupleField],
    f: impl FnOnce(&[TupleField<'a>]) -> R,
) -> R {
    if spans.len() <= 64 {
        let mut buf = [TupleField::Null; 64];
        for (dst, &sp) in buf.iter_mut().zip(spans.iter()) { *dst = sp.resolve(payload); }
        f(&buf[..spans.len()])
    } else {
        let v: Vec<TupleField<'a>> = spans.iter().map(|&sp| sp.resolve(payload)).collect();
        f(&v)
    }
}
