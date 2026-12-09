//! Pure Safe Rust RFC 3174 SHA-1, FIPS 180-4 SHA-256 (`caching_sha2_password`),
//! and MySQL Length-Encoded Packet Codecs (`mysql::auth_codec`).

use super::wire::{MysqlError, MysqlQueryColumn};

/// Pure Safe Rust RFC 3174 SHA-1 (`20`-byte digest).
pub(crate) fn sha1_digest(data: &[u8]) -> [u8; 20] {
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = Vec::with_capacity(data.len() + 72);
    msg.extend_from_slice(data);
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    let (mut h0, mut h1, mut h2, mut h3, mut h4) = (
        0x6745_2301u32,
        0xEFCD_AB89u32,
        0x98BA_DCFEu32,
        0x1032_5476u32,
        0xC3D2_E1F0u32,
    );
    let mut w = [0u32; 80];
    for chunk in msg.chunks_exact(64) {
        for (slot, word) in w.iter_mut().take(16).zip(chunk.chunks_exact(4)) {
            *slot = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDCu32),
                _ => (b ^ c ^ d, 0xCA62_C1D6u32),
            };
            let temp = a.rotate_left(5).wrapping_add(f).wrapping_add(e).wrapping_add(k).wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }
    let mut out = [0u8; 20];
    out[0..4].copy_from_slice(&h0.to_be_bytes());
    out[4..8].copy_from_slice(&h1.to_be_bytes());
    out[8..12].copy_from_slice(&h2.to_be_bytes());
    out[12..16].copy_from_slice(&h3.to_be_bytes());
    out[16..20].copy_from_slice(&h4.to_be_bytes());
    out
}

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

/// Pure Safe Rust FIPS 180-4 SHA-256 (`32`-byte digest) for MySQL 8.0 `caching_sha2_password`.
pub(crate) fn sha256_digest(data: &[u8]) -> [u8; 32] {
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = Vec::with_capacity(data.len() + 72);
    msg.extend_from_slice(data);
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
        0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    ];
    let mut w = [0u32; 64];
    for chunk in msg.chunks_exact(64) {
        for (slot, word) in w.iter_mut().take(16).zip(chunk.chunks_exact(4)) {
            *slot = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16].wrapping_add(s0).wrapping_add(w[i - 7]).wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh.wrapping_add(s1).wrapping_add(ch).wrapping_add(SHA256_K[i]).wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        for (dst, add) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
            *dst = dst.wrapping_add(add);
        }
    }
    let mut out = [0u8; 32];
    for (i, &word) in h.iter().enumerate() {
        out[i * 4..(i + 1) * 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

pub(crate) fn mysql_native_scramble(credential: &str, seed20: &[u8]) -> Vec<u8> {
    if credential.is_empty() {
        return Vec::new();
    }
    let stage1 = sha1_digest(credential.as_bytes());
    let stage2 = sha1_digest(&stage1);
    let mut combined = Vec::with_capacity(seed20.len() + 20);
    combined.extend_from_slice(&seed20[..seed20.len().min(20)]);
    combined.extend_from_slice(&stage2);
    let stage3 = sha1_digest(&combined);
    stage1.iter().zip(stage3.iter()).map(|(a, b)| a ^ b).collect()
}

/// MySQL 8.0 `caching_sha2_password` fast-auth scramble:
/// `XOR(SHA256(pwd), SHA256(SHA256(SHA256(pwd)) || seed20))`.
pub(crate) fn caching_sha2_scramble(credential: &str, seed20: &[u8]) -> Vec<u8> {
    if credential.is_empty() {
        return Vec::new();
    }
    let d1 = sha256_digest(credential.as_bytes());
    let d2 = sha256_digest(&d1);
    let mut combined = Vec::with_capacity(32 + 20);
    combined.extend_from_slice(&d2);
    combined.extend_from_slice(&seed20[..seed20.len().min(20)]);
    let d3 = sha256_digest(&combined);
    d1.iter().zip(d3.iter()).map(|(a, b)| a ^ b).collect()
}

pub(crate) fn read_lenenc_int(buf: &[u8], off: &mut usize) -> Result<Option<u64>, MysqlError> {
    let Some(&first) = buf.get(*off) else {
        return Err(MysqlError::Protocol("truncated lenenc int".into()));
    };
    *off += 1;
    match first {
        0..=250 => Ok(Some(u64::from(first))),
        0xFB => Ok(None),
        0xFC => {
            if *off + 2 > buf.len() { return Err(MysqlError::Protocol("truncated lenenc u16".into())); }
            let v = u16::from_le_bytes([buf[*off], buf[*off + 1]]);
            *off += 2;
            Ok(Some(u64::from(v)))
        }
        0xFD => {
            if *off + 3 > buf.len() { return Err(MysqlError::Protocol("truncated lenenc u24".into())); }
            let v = u32::from(buf[*off]) | (u32::from(buf[*off + 1]) << 8) | (u32::from(buf[*off + 2]) << 16);
            *off += 3;
            Ok(Some(u64::from(v)))
        }
        0xFE => {
            if *off + 8 > buf.len() { return Err(MysqlError::Protocol("truncated lenenc u64".into())); }
            let mut b = [0u8; 8];
            b.copy_from_slice(&buf[*off..*off + 8]);
            *off += 8;
            Ok(Some(u64::from_le_bytes(b)))
        }
        0xFF => Err(MysqlError::Protocol("invalid 0xFF lenenc int".into())),
    }
}

pub(crate) fn read_lenenc_bytes<'a>(buf: &'a [u8], off: &mut usize) -> Result<Option<&'a [u8]>, MysqlError> {
    let Some(len_u64) = read_lenenc_int(buf, off)? else {
        return Ok(None);
    };
    let len = usize::try_from(len_u64).map_err(|_| MysqlError::Protocol("lenenc overflow".into()))?;
    let end = off.checked_add(len).ok_or_else(|| MysqlError::Protocol("lenenc end overflow".into()))?;
    if end > buf.len() {
        return Err(MysqlError::Protocol("truncated lenenc bytes".into()));
    }
    let slice = &buf[*off..end];
    *off = end;
    Ok(Some(slice))
}

pub(crate) fn parse_err_packet(pkt: &[u8]) -> MysqlError {
    if pkt.len() < 3 {
        return MysqlError::Protocol("truncated ERR packet".into());
    }
    let code = u16::from_le_bytes([pkt[1], pkt[2]]);
    let (sqlstate, msg_bytes) = if pkt.len() >= 9 && pkt[3] == b'#' {
        (String::from_utf8_lossy(&pkt[4..9]).into_owned(), &pkt[9..])
    } else {
        ("HY000".to_string(), &pkt[3..])
    };
    MysqlError::Server {
        code,
        sqlstate,
        message: String::from_utf8_lossy(msg_bytes).into_owned(),
    }
}

pub(crate) fn parse_column_def41(pkt: &[u8]) -> Result<MysqlQueryColumn, MysqlError> {
    let mut off = 0usize;
    for _ in 0..4 {
        let _ = read_lenenc_bytes(pkt, &mut off)?;
    }
    let name_bytes = read_lenenc_bytes(pkt, &mut off)?.unwrap_or(b"");
    let name = String::from_utf8_lossy(name_bytes).into_owned();
    let _ = read_lenenc_bytes(pkt, &mut off)?;
    let fixed_len = read_lenenc_int(pkt, &mut off)?.unwrap_or(0) as usize;
    if fixed_len < 12 || off + fixed_len > pkt.len() {
        return Err(MysqlError::Protocol("truncated ColumnDefinition41 fixed fields".into()));
    }
    let col_type = pkt[off + 6];
    let flags = u16::from_le_bytes([pkt[off + 7], pkt[off + 8]]);
    Ok(MysqlQueryColumn { name, col_type, flags })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha1_and_sha256_vectors_and_scrambles() {
        assert_eq!(
            sha1_digest(b"abc"),
            [0xa9, 0x99, 0x3e, 0x36, 0x47, 0x06, 0x81, 0x6a, 0xba, 0x3e, 0x25, 0x71, 0x78, 0x50, 0xc2, 0x6c, 0x9c, 0xd0, 0xd8, 0x9d]
        );
        assert_eq!(
            sha256_digest(b"abc"),
            [
                0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae, 0x22, 0x23,
                0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61, 0xf2, 0x00, 0x15, 0xad
            ]
        );
        assert!(mysql_native_scramble("", &[1u8; 20]).is_empty());
        assert_eq!(mysql_native_scramble("test_cred", &[7u8; 20]).len(), 20);
        assert_eq!(caching_sha2_scramble("test_cred", &[7u8; 20]).len(), 32);
    }
}
