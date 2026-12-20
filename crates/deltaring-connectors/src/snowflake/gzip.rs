//! Pure Safe-Rust Bounded RFC 1952 (GZIP) + RFC 1951 (DEFLATE) Decompressor (`snowflake::gzip`).
//!
//! Snowflake SQL REST API v2 returns result partitions `>= 1` gzip-compressed (`Content-Encoding: gzip`)
//! regardless of `Accept-Encoding: identity`. This module decodes single- and multi-member gzip
//! streams with zero `unsafe`, zero C dependencies, and strict `max_bytes` gzip-bomb enforcement.

#![forbid(unsafe_code)]

use deltaring_connector::ConnectorError;

const FAST_BITS: u8 = 9;
const FAST_SIZE: usize = 1 << FAST_BITS;
const MAX_HUFF_BITS: usize = 15;

const LEN_BASE: [usize; 29] = [
    3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131,
    163, 195, 227, 258,
];
const LEN_EXTRA: [u8; 29] = [
    0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0,
];
const DIST_BASE: [usize; 30] = [
    1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537,
    2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577,
];
const DIST_EXTRA: [u8; 30] = [
    0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13,
    13,
];
const CL_ORDER: [usize; 19] = [16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15];

/// Returns `true` if a `Content-Encoding` header value specifies `gzip` or `x-gzip`.
pub(crate) fn is_gzip_content_encoding(header_val: Option<&str>) -> bool {
    header_val.is_some_and(|ce| {
        ce.split(',').any(|tok| {
            let t = tok.trim();
            t.eq_ignore_ascii_case("gzip") || t.eq_ignore_ascii_case("x-gzip")
        })
    })
}

/// Decompresses an RFC 1952 gzip stream (including concatenated members) while strictly enforcing
/// `output.len() <= max_bytes` before writing to prevent gzip-bomb OOM.
pub(crate) fn decompress_gzip_bounded(input: &[u8], max_bytes: usize) -> Result<Vec<u8>, ConnectorError> {
    if input.is_empty() {
        return Err(ConnectorError::Protocol("empty Snowflake gzip response body".into()));
    }
    let init_cap = input.len().saturating_mul(2).min(max_bytes).min(1024 * 1024);
    let mut out = Vec::with_capacity(init_cap);
    let mut pos = 0usize;
    while pos < input.len() {
        let member_hdr_start = pos;
        if pos + 18 > input.len() {
            return Err(ConnectorError::Protocol("truncated Snowflake gzip member header".into()));
        }
        if input[pos] != 0x1f || input[pos + 1] != 0x8b {
            return Err(ConnectorError::Protocol("invalid Snowflake gzip magic header".into()));
        }
        if input[pos + 2] != 8 {
            return Err(ConnectorError::Protocol(format!("unsupported gzip compression method {}", input[pos + 2])));
        }
        let flg = input[pos + 3];
        if flg & 0xE0 != 0 {
            return Err(ConnectorError::Protocol("invalid reserved gzip header flag bits".into()));
        }
        pos += 10;
        if flg & 0x04 != 0 {
            if pos + 2 > input.len() {
                return Err(ConnectorError::Protocol("truncated gzip FEXTRA length".into()));
            }
            let xlen = u16::from_le_bytes([input[pos], input[pos + 1]]) as usize;
            pos = pos.checked_add(2 + xlen).filter(|&e| e <= input.len())
                .ok_or_else(|| ConnectorError::Protocol("truncated gzip FEXTRA payload".into()))?;
        }
        if flg & 0x08 != 0 { pos = skip_nul_string(input, pos, "FNAME")?; }
        if flg & 0x10 != 0 { pos = skip_nul_string(input, pos, "FCOMMENT")?; }
        if flg & 0x02 != 0 {
            if pos + 2 > input.len() {
                return Err(ConnectorError::Protocol("truncated gzip FHCRC".into()));
            }
            let want = u16::from_le_bytes([input[pos], input[pos + 1]]);
            let got = (crc32fast::hash(&input[member_hdr_start..pos]) & 0xFFFF) as u16;
            if got != want {
                return Err(ConnectorError::Protocol("gzip header CRC16 mismatch".into()));
            }
            pos += 2;
        }
        let member_out_start = out.len();
        let consumed = inflate_deflate(&input[pos..], &mut out, member_out_start, max_bytes)?;
        pos += consumed;
        if pos + 8 > input.len() {
            return Err(ConnectorError::Protocol("truncated Snowflake gzip trailer".into()));
        }
        let want_crc = u32::from_le_bytes([input[pos], input[pos + 1], input[pos + 2], input[pos + 3]]);
        let want_isize = u32::from_le_bytes([input[pos + 4], input[pos + 5], input[pos + 6], input[pos + 7]]);
        pos += 8;
        let member_bytes = &out[member_out_start..];
        if crc32fast::hash(member_bytes) != want_crc {
            return Err(ConnectorError::Protocol("Snowflake gzip CRC32 checksum mismatch".into()));
        }
        if (member_bytes.len() as u32) != want_isize {
            return Err(ConnectorError::Protocol("Snowflake gzip ISIZE length mismatch".into()));
        }
    }
    Ok(out)
}

fn skip_nul_string(input: &[u8], start: usize, field: &str) -> Result<usize, ConnectorError> {
    let rel = input[start..].iter().position(|&b| b == 0)
        .ok_or_else(|| ConnectorError::Protocol(format!("unterminated gzip {field}")))?;
    Ok(start + rel + 1)
}

struct BitReader<'a> {
    data: &'a [u8],
    pos: usize,
    buf: u64,
    bits: u8,
}

impl<'a> BitReader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0, buf: 0, bits: 0 }
    }

    #[inline]
    fn refill(&mut self) {
        while self.bits <= 56 && self.pos < self.data.len() {
            self.buf |= u64::from(self.data[self.pos]) << self.bits;
            self.pos += 1;
            self.bits += 8;
        }
    }

    #[inline]
    fn read_bits(&mut self, n: u8) -> Result<u32, ConnectorError> {
        if n == 0 { return Ok(0); }
        if self.bits < n {
            self.refill();
            if self.bits < n {
                return Err(ConnectorError::Protocol("truncated Snowflake gzip/deflate stream".into()));
            }
        }
        let val = (self.buf & ((1u64 << n) - 1)) as u32;
        self.buf >>= n;
        self.bits -= n;
        Ok(val)
    }

    fn align_byte(&mut self) {
        let discard = self.bits & 7;
        self.buf >>= discard;
        self.bits -= discard;
        self.pos -= (self.bits / 8) as usize;
        self.buf = 0;
        self.bits = 0;
    }

    fn read_exact_slice(&mut self, n: usize) -> Result<&'a [u8], ConnectorError> {
        let end = self.pos.checked_add(n).filter(|&e| e <= self.data.len())
            .ok_or_else(|| ConnectorError::Protocol("truncated deflate stored block".into()))?;
        let slice = &self.data[self.pos..end];
        self.pos = end;
        Ok(slice)
    }
}

struct HuffTable {
    fast: [(u16, u8); FAST_SIZE],
    counts: [u16; MAX_HUFF_BITS + 1],
    symbols: Vec<u16>,
    max_len: u8,
}

impl HuffTable {
    fn build(lengths: &[u8], allow_empty: bool) -> Result<Self, ConnectorError> {
        let mut counts = [0u16; MAX_HUFF_BITS + 1];
        let mut max_len = 0u8;
        for &len in lengths {
            if usize::from(len) > MAX_HUFF_BITS {
                return Err(ConnectorError::Protocol("invalid Huffman code length in deflate stream".into()));
            }
            if len != 0 {
                counts[usize::from(len)] += 1;
                if len > max_len { max_len = len; }
            }
        }
        if max_len == 0 {
            if allow_empty {
                return Ok(Self { fast: [(0, 0); FAST_SIZE], counts, symbols: Vec::new(), max_len: 0 });
            }
            return Err(ConnectorError::Protocol("empty Huffman tree in deflate stream".into()));
        }
        let mut left: i32 = 1;
        for &cnt in &counts[1..=usize::from(max_len)] {
            left = (left << 1) - i32::from(cnt);
            if left < 0 {
                return Err(ConnectorError::Protocol("oversubscribed Huffman tree in deflate stream".into()));
            }
        }
        if left > 0 && !(max_len == 1 && counts[1] == 1) {
            return Err(ConnectorError::Protocol("incomplete Huffman tree in deflate stream".into()));
        }
        let mut offsets = [0usize; MAX_HUFF_BITS + 1];
        let mut total = 0usize;
        for bits in 1..=usize::from(max_len) {
            offsets[bits] = total;
            total += usize::from(counts[bits]);
        }
        let mut symbols = vec![0u16; total];
        let mut next_off = offsets;
        for (sym, &len) in lengths.iter().enumerate() {
            if len != 0 {
                symbols[next_off[usize::from(len)]] = sym as u16;
                next_off[usize::from(len)] += 1;
            }
        }
        let mut fast = [(0u16, 0u8); FAST_SIZE];
        let mut code = 0u32;
        for bits in 1..=usize::from(max_len) {
            code <<= 1;
            let cnt = usize::from(counts[bits]);
            if bits <= usize::from(FAST_BITS) {
                let base_idx = offsets[bits];
                let step = 1usize << bits;
                for i in 0..cnt {
                    let rev = ((code + i as u32) as u16).reverse_bits() >> (16 - bits);
                    let sym = symbols[base_idx + i];
                    let mut idx = usize::from(rev);
                    while idx < FAST_SIZE {
                        fast[idx] = (sym, bits as u8);
                        idx += step;
                    }
                }
            }
            code += cnt as u32;
        }
        Ok(Self { fast, counts, symbols, max_len })
    }

    #[inline]
    fn decode(&self, br: &mut BitReader<'_>) -> Result<u16, ConnectorError> {
        if self.max_len == 0 {
            return Err(ConnectorError::Protocol("deflate referenced empty Huffman table".into()));
        }
        if br.bits < FAST_BITS { br.refill(); }
        let (sym, len) = self.fast[(br.buf as usize) & (FAST_SIZE - 1)];
        if len != 0 && br.bits >= len {
            br.buf >>= len;
            br.bits -= len;
            return Ok(sym);
        }
        let (mut code, mut first, mut index) = (0i32, 0i32, 0usize);
        for bits in 1..=usize::from(self.max_len) {
            code |= br.read_bits(1)? as i32;
            let count = i32::from(self.counts[bits]);
            if code - count < first {
                return Ok(self.symbols[index + (code - first) as usize]);
            }
            index += count as usize;
            first = (first + count) << 1;
            code <<= 1;
        }
        Err(ConnectorError::Protocol("invalid Huffman symbol in deflate stream".into()))
    }
}

fn fixed_huff_tables() -> Result<(HuffTable, HuffTable), ConnectorError> {
    let mut ll = [8u8; 288];
    ll[144..256].fill(9);
    ll[256..280].fill(7);
    let dist = [5u8; 32];
    Ok((HuffTable::build(&ll, false)?, HuffTable::build(&dist, false)?))
}

fn read_dynamic_huff_tables(br: &mut BitReader<'_>) -> Result<(HuffTable, HuffTable), ConnectorError> {
    let hlit = br.read_bits(5)? as usize + 257;
    let hdist = br.read_bits(5)? as usize + 1;
    let hclen = br.read_bits(4)? as usize + 4;
    if hlit > 286 || hdist > 32 {
        return Err(ConnectorError::Protocol("invalid dynamic Huffman table lengths".into()));
    }
    let mut cl_lens = [0u8; 19];
    for &idx in &CL_ORDER[..hclen] {
        cl_lens[idx] = br.read_bits(3)? as u8;
    }
    let cl_tbl = HuffTable::build(&cl_lens, false)?;
    let total = hlit + hdist;
    let mut lens = vec![0u8; total];
    let mut i = 0usize;
    while i < total {
        let sym = cl_tbl.decode(br)?;
        match sym {
            0..=15 => { lens[i] = sym as u8; i += 1; }
            16 => {
                if i == 0 { return Err(ConnectorError::Protocol("deflate repeat code 16 with no prior length".into())); }
                let rep = br.read_bits(2)? as usize + 3;
                if i + rep > total { return Err(ConnectorError::Protocol("deflate code-length repeat overflow".into())); }
                let prev = lens[i - 1];
                lens[i..i + rep].fill(prev);
                i += rep;
            }
            17 | 18 => {
                let rep = if sym == 17 { br.read_bits(3)? as usize + 3 } else { br.read_bits(7)? as usize + 11 };
                if i + rep > total { return Err(ConnectorError::Protocol("deflate zero-length repeat overflow".into())); }
                i += rep;
            }
            _ => return Err(ConnectorError::Protocol("invalid code-length symbol in deflate stream".into())),
        }
    }
    if lens[256] == 0 {
        return Err(ConnectorError::Protocol("dynamic deflate table missing EOB symbol 256".into()));
    }
    Ok((HuffTable::build(&lens[..hlit], false)?, HuffTable::build(&lens[hlit..], true)?))
}

fn inflate_deflate(
    input: &[u8], out: &mut Vec<u8>, member_start: usize, max_bytes: usize,
) -> Result<usize, ConnectorError> {
    let mut br = BitReader::new(input);
    loop {
        let bfinal = br.read_bits(1)?;
        let btype = br.read_bits(2)?;
        match btype {
            0 => {
                br.align_byte();
                let hdr = br.read_exact_slice(4)?;
                let len = u16::from_le_bytes([hdr[0], hdr[1]]);
                let nlen = u16::from_le_bytes([hdr[2], hdr[3]]);
                if len != !nlen {
                    return Err(ConnectorError::Protocol("deflate stored block LEN/NLEN mismatch".into()));
                }
                let n = usize::from(len);
                if out.len().saturating_add(n) > max_bytes {
                    return Err(ConnectorError::Transport(format!("Snowflake gzip response exceeds {max_bytes}B cap")));
                }
                out.extend_from_slice(br.read_exact_slice(n)?);
            }
            1 | 2 => {
                let (ll_tbl, d_tbl) = if btype == 1 { fixed_huff_tables()? } else { read_dynamic_huff_tables(&mut br)? };
                loop {
                    let sym = ll_tbl.decode(&mut br)?;
                    if sym < 256 {
                        if out.len() >= max_bytes {
                            return Err(ConnectorError::Transport(format!("Snowflake gzip response exceeds {max_bytes}B cap")));
                        }
                        out.push(sym as u8);
                    } else if sym == 256 {
                        break;
                    } else if sym <= 285 {
                        let li = usize::from(sym - 257);
                        let length = LEN_BASE[li] + br.read_bits(LEN_EXTRA[li])? as usize;
                        let dsym = d_tbl.decode(&mut br)?;
                        if dsym >= 30 {
                            return Err(ConnectorError::Protocol("invalid deflate distance symbol".into()));
                        }
                        let di = usize::from(dsym);
                        let dist = DIST_BASE[di] + br.read_bits(DIST_EXTRA[di])? as usize;
                        if dist == 0 || dist > out.len() - member_start {
                            return Err(ConnectorError::Protocol("deflate back-reference exceeds output window".into()));
                        }
                        if out.len().saturating_add(length) > max_bytes {
                            return Err(ConnectorError::Transport(format!("Snowflake gzip response exceeds {max_bytes}B cap")));
                        }
                        if dist >= length {
                            let start = out.len() - dist;
                            out.extend_from_within(start..start + length);
                        } else {
                            for _ in 0..length {
                                let b = out[out.len() - dist];
                                out.push(b);
                            }
                        }
                    } else {
                        return Err(ConnectorError::Protocol("invalid deflate literal/length symbol".into()));
                    }
                }
            }
            _ => return Err(ConnectorError::Protocol("reserved deflate block type 3".into())),
        }
        if bfinal == 1 { break; }
    }
    br.align_byte();
    Ok(br.pos)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wrap_gzip_member(deflate_body: &[u8], raw_payload: &[u8], flg: u8, extra_hdr: &[u8]) -> Vec<u8> {
        let mut out = vec![0x1f, 0x8b, 8, flg, 0, 0, 0, 0, 0, 255];
        out.extend_from_slice(extra_hdr);
        if flg & 0x02 != 0 {
            let hcrc = (crc32fast::hash(&out) & 0xFFFF) as u16;
            out.extend_from_slice(&hcrc.to_le_bytes());
        }
        out.extend_from_slice(deflate_body);
        out.extend_from_slice(&crc32fast::hash(raw_payload).to_le_bytes());
        out.extend_from_slice(&(raw_payload.len() as u32).to_le_bytes());
        out
    }

    fn gzip_stored(payload: &[u8]) -> Vec<u8> {
        let mut def = Vec::new();
        let chunks: Vec<&[u8]> = if payload.is_empty() { vec![&[]] } else { payload.chunks(65535).collect() };
        for (i, ch) in chunks.iter().enumerate() {
            def.push(if i + 1 == chunks.len() { 1 } else { 0 });
            let len = ch.len() as u16;
            def.extend_from_slice(&len.to_le_bytes());
            def.extend_from_slice(&(!len).to_le_bytes());
            def.extend_from_slice(ch);
        }
        wrap_gzip_member(&def, payload, 0, &[])
    }

    fn push_bits(out: &mut Vec<u8>, buf: &mut u64, bits: &mut u8, val: u32, n: u8) {
        *buf |= u64::from(val) << *bits;
        *bits += n;
        while *bits >= 8 {
            out.push((*buf & 0xFF) as u8);
            *buf >>= 8;
            *bits -= 8;
        }
    }

    /// Generates a genuine fixed-Huffman gzip bomb encoding `total_len` copies of `b'A'`
    /// via `(len=258, dist=1)` LZ77 RLE back-references (~1.6 bytes per 258 output bytes).
    fn gzip_fixed_rle_bomb(total_len: usize) -> Vec<u8> {
        assert!(total_len >= 2);
        let (mut def, mut buf, mut bits) = (Vec::new(), 0u64, 0u8);
        // BFINAL=1, BTYPE=01 (fixed Huffman)
        push_bits(&mut def, &mut buf, &mut bits, 1, 1);
        push_bits(&mut def, &mut buf, &mut bits, 1, 2);
        // Literal 'A' (65): fixed 8-bit code = 0x30 + 65 = 0x71 (MSB-first -> bit-reversed 8 bits)
        let lit_a = ((0x30u16 + u16::from(b'A')).reverse_bits() >> 8) as u32;
        push_bits(&mut def, &mut buf, &mut bits, lit_a, 8);
        let mut rem = total_len - 1;
        // Sym 285 (len=258): fixed 8-bit code = 0b11000101 (197 -> reversed over 8 bits); dist 0 (dist=1): 5-bit 00000
        let sym285 = (0b1100_0101u16.reverse_bits() >> 8) as u32;
        while rem >= 258 {
            push_bits(&mut def, &mut buf, &mut bits, sym285, 8);
            push_bits(&mut def, &mut buf, &mut bits, 0, 5);
            rem -= 258;
        }
        while rem > 0 {
            push_bits(&mut def, &mut buf, &mut bits, lit_a, 8);
            rem -= 1;
        }
        // EOB sym 256: fixed 7-bit code = 0b0000000
        push_bits(&mut def, &mut buf, &mut bits, 0, 7);
        if bits > 0 { def.push((buf & 0xFF) as u8); }
        let mut h = crc32fast::Hasher::new();
        let blk = [b'A'; 4096];
        let mut left = total_len;
        while left > 0 {
            let take = left.min(blk.len());
            h.update(&blk[..take]);
            left -= take;
        }
        let mut gz = vec![0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 255];
        gz.extend_from_slice(&def);
        gz.extend_from_slice(&h.finalize().to_le_bytes());
        gz.extend_from_slice(&(total_len as u32).to_le_bytes());
        gz
    }

    #[test]
    fn gzip_decodes_stored_fixed_rle_multi_member_headers_and_rejects_bombs_and_corrupt_crc() {
        assert!(is_gzip_content_encoding(Some("gzip")));
        assert!(is_gzip_content_encoding(Some("br, X-GZIP")));
        assert!(!is_gzip_content_encoding(Some("identity")));
        assert!(!is_gzip_content_encoding(None));

        // 1. Stored block + optional FEXTRA/FNAME/FCOMMENT/FHCRC + concatenated member
        let m1_raw = br#"{"data":[["1","alice"]]}"#;
        let mut extra = vec![2, 0, b'X', b'Y']; // FEXTRA len=2
        extra.extend_from_slice(b"part1.json\0"); // FNAME
        extra.extend_from_slice(b"snowflake\0"); // FCOMMENT
        let mut def1 = vec![1u8];
        let l1 = m1_raw.len() as u16;
        def1.extend_from_slice(&l1.to_le_bytes());
        def1.extend_from_slice(&(!l1).to_le_bytes());
        def1.extend_from_slice(m1_raw);
        let mut multi = wrap_gzip_member(&def1, m1_raw, 0x04 | 0x08 | 0x10 | 0x02, &extra);
        multi.extend_from_slice(&gzip_stored(b"\n"));
        assert_eq!(decompress_gzip_bounded(&multi, 4096).unwrap(), b"{\"data\":[[\"1\",\"alice\"]]}\n");

        // 2. Fixed Huffman + overlapping LZ77 RLE + strict max_bytes bomb guard
        let bomb = gzip_fixed_rle_bomb(100_000);
        assert!(bomb.len() < 1024, "bomb must compress tightly, got {}B", bomb.len());
        let ok = decompress_gzip_bounded(&bomb, 100_000).unwrap();
        assert_eq!(ok.len(), 100_000);
        assert!(ok.iter().all(|&b| b == b'A'));
        let err = decompress_gzip_bounded(&bomb, 99_999).unwrap_err();
        assert!(err.to_string().contains("exceeds 99999B cap"), "expected cap error: {err}");

        // 3. Corrupt CRC32, corrupt ISIZE, reserved FLG, and truncated stream rejected
        let mut bad = gzip_stored(b"hello snowflake");
        let last = bad.len() - 6;
        bad[last] ^= 0xFF;
        assert!(decompress_gzip_bounded(&bad, 4096).unwrap_err().to_string().contains("CRC32"));

        let mut bad_isize = gzip_stored(b"hello snowflake");
        let tail = bad_isize.len() - 1;
        bad_isize[tail] ^= 0x01;
        assert!(decompress_gzip_bounded(&bad_isize, 4096).unwrap_err().to_string().contains("ISIZE"));

        let mut bad_flg = gzip_stored(b"hi");
        bad_flg[3] |= 0x20;
        assert!(decompress_gzip_bounded(&bad_flg, 4096).is_err());
        assert!(decompress_gzip_bounded(&gzip_stored(b"hi")[..12], 4096).is_err());

        // 4. Genuine dynamic-Huffman (BTYPE=10) RFC 1952 gzip payload produced by .NET GZipStream
        let dyn_gz = hex::decode(
            "1F8B08000000000004004D8CC97283301044FF65CE88021C92C02DFBBEC7CE82380C4260052111219B60\
             97FF3DB22FC9A55F4DD7EB5943891621CD320883103C402918770C233F0E1CD7141A0A298525850DE4DE\
             D68B5C5FE8C26592F849FCDF1AFEAC89EB191A2D1D037FF7DC6916EBDE991905A4E0512876C928E46E97\
             7BA0B4E59042392A6C0523F34555B5A848AFF450496C38E9D058618556A45E898E185E1BDEF7DBBBC351\
             6A2C49104693BD78FFE0302158B09257F55C7C35B255BAFB36BD5D2C879F71458E8E4F4ECFCE2F2EAFAE\
             6F6EEFEE1F1E9F9E5F5EA7B3B7F78F4FD8FC025E2B4EE216010000"
        ).expect("hex decode");
        // Verify BTYPE == 2 (dynamic Huffman): bits 1..=2 of byte 10
        assert_eq!((dyn_gz[10] >> 1) & 0b11, 2);
        let decoded = decompress_gzip_bounded(&dyn_gz, 4096).expect("decode dynamic-huffman gzip");
        let expected = br#"{"data":[["101","alice","12.50","{\"k\":\"v\"}"],["102","bob","99.95","{\"k\":\"w\"}"],["103","carol","0.01","{\"tags\":[\"a\",\"b\",\"c\"]}"]],"note":"dynamic-huffman-snowflake-partition-gzip-regression-payload-0123456789-abcdefghijklmnopqrstuvwxyz-ABCDEFGHIJKLMNOPQRSTUVWXYZ"}"#;
        assert_eq!(decoded.as_slice(), expected.as_slice());
    }
}
