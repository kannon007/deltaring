//! Bounded RFC 1952 (GZIP) Decompressor (`snowflake::gzip`) backed by pure-Rust `flate2` (`miniz_oxide`).
//!
//! Snowflake SQL REST API v2 returns result partitions `>= 1` gzip-compressed (`Content-Encoding: gzip`)
//! regardless of `Accept-Encoding: identity`. This module decodes single- and multi-member gzip
//! streams with zero `unsafe`, zero C dependencies, and strict `max_bytes` gzip-bomb enforcement.

#![forbid(unsafe_code)]

use std::io::Read;

use deltaring_connector::ConnectorError;
use flate2::read::MultiGzDecoder;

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
/// `output.len() <= max_bytes` via `Read::take` to prevent gzip-bomb OOM.
pub(crate) fn decompress_gzip_bounded(input: &[u8], max_bytes: usize) -> Result<Vec<u8>, ConnectorError> {
    if input.is_empty() {
        return Err(ConnectorError::Protocol("empty Snowflake gzip response body".into()));
    }
    let init_cap = input.len().saturating_mul(2).min(max_bytes).min(1024 * 1024);
    let mut out = Vec::with_capacity(init_cap);
    let cap = (max_bytes as u64).saturating_add(1);
    MultiGzDecoder::new(input)
        .take(cap)
        .read_to_end(&mut out)
        .map_err(|e| ConnectorError::Protocol(format!("invalid Snowflake gzip stream: {e}")))?;
    if out.len() > max_bytes {
        return Err(ConnectorError::Transport(format!("Snowflake gzip response exceeds {max_bytes}B cap")));
    }
    Ok(out)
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
        assert!(decompress_gzip_bounded(&bad, 4096).unwrap_err().to_string().contains("checksum"));

        let mut bad_isize = gzip_stored(b"hello snowflake");
        let tail = bad_isize.len() - 1;
        bad_isize[tail] ^= 0x01;
        assert!(decompress_gzip_bounded(&bad_isize, 4096).unwrap_err().to_string().contains("checksum"));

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
