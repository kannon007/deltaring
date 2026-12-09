//! Pure Safe Rust Zero-Dependency RSA-OAEP-SHA1 Public-Key Encryptor for MySQL 8.0
//! `caching_sha2_password` Full-Auth Exchange (`mysql::rsa_oaep`).
//!
//! Zero OpenSSL / `rustls` / `unsafe`: parses X.509 `SubjectPublicKeyInfo` PEM (`2048`-`4096` bit RSA)
//! and encrypts `XOR(credential || 0x00, repeated_seed20)` under RFC 8017 RSAES-OAEP-SHA1 so stock
//! MySQL 8.0 servers authenticate over TCP without cleartext password transmission.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};

use super::auth_codec::{sha1_digest, sha256_digest};
use super::wire::MysqlError;

fn decode_base64(input: &str) -> Result<Vec<u8>, MysqlError> {
    let mut out = Vec::with_capacity(input.len() * 3 / 4);
    let mut acc = 0u32;
    let mut bits = 0u8;
    for b in input.bytes() {
        if b.is_ascii_whitespace() || b == b'=' {
            continue;
        }
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return Err(MysqlError::Protocol("invalid base64 in MySQL RSA PEM".into())),
        };
        acc = (acc << 6) | u32::from(val);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((acc >> bits) & 0xFF) as u8);
        }
    }
    Ok(out)
}

fn read_der_tlv<'a>(buf: &'a [u8], off: &mut usize, expected_tag: u8) -> Result<&'a [u8], MysqlError> {
    let tag = *buf.get(*off).ok_or_else(|| MysqlError::Protocol("truncated ASN.1 tag".into()))?;
    if tag != expected_tag {
        return Err(MysqlError::Protocol(format!("expected ASN.1 tag 0x{expected_tag:02x}, got 0x{tag:02x}")));
    }
    *off += 1;
    let b0 = *buf.get(*off).ok_or_else(|| MysqlError::Protocol("truncated ASN.1 len".into()))?;
    *off += 1;
    let len = if (b0 & 0x80) == 0 {
        usize::from(b0)
    } else {
        let n = usize::from(b0 & 0x7F);
        if n == 0 || n > 4 || *off + n > buf.len() {
            return Err(MysqlError::Protocol("invalid ASN.1 length".into()));
        }
        let mut l = 0usize;
        for &b in &buf[*off..*off + n] {
            l = (l << 8) | usize::from(b);
        }
        *off += n;
        l
    };
    if *off + len > buf.len() {
        return Err(MysqlError::Protocol("truncated ASN.1 payload".into()));
    }
    let slice = &buf[*off..*off + len];
    *off += len;
    Ok(slice)
}

fn parse_rsa_pem_public_key(pem: &[u8]) -> Result<(Vec<u8>, Vec<u8>), MysqlError> {
    let text = std::str::from_utf8(pem)
        .map_err(|_| MysqlError::Protocol("non-UTF8 MySQL RSA public key PEM".into()))?
        .trim_end_matches('\0');
    let mut b64 = String::new();
    for line in text.lines() {
        let t = line.trim();
        if !t.starts_with("-----") {
            b64.push_str(t);
        }
    }
    let der = decode_base64(&b64)?;
    let mut off = 0usize;
    let spki = read_der_tlv(&der, &mut off, 0x30)?;
    let rsapub_der = if spki.first() == Some(&0x30) {
        let mut s_off = 0usize;
        let _alg = read_der_tlv(spki, &mut s_off, 0x30)?;
        let bit_str = read_der_tlv(spki, &mut s_off, 0x03)?;
        if bit_str.first() != Some(&0x00) {
            return Err(MysqlError::Protocol("invalid BIT STRING unused bits in RSA key".into()));
        }
        let mut b_off = 1usize;
        read_der_tlv(bit_str, &mut b_off, 0x30)?
    } else {
        spki
    };
    let mut r_off = 0usize;
    let mut n = read_der_tlv(rsapub_der, &mut r_off, 0x02)?;
    let mut e = read_der_tlv(rsapub_der, &mut r_off, 0x02)?;
    while n.first() == Some(&0) && n.len() > 1 {
        n = &n[1..];
    }
    while e.first() == Some(&0) && e.len() > 1 {
        e = &e[1..];
    }
    if n.len() < 128 || n.len() > 512 || e.is_empty() {
        return Err(MysqlError::Protocol(format!("unsupported RSA modulus size {}B", n.len())));
    }
    Ok((n.to_vec(), e.to_vec()))
}

fn mgf1_sha1(seed: &[u8], out_len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(out_len + 20);
    let mut counter = 0u32;
    while out.len() < out_len {
        let mut input = Vec::with_capacity(seed.len() + 4);
        input.extend_from_slice(seed);
        input.extend_from_slice(&counter.to_be_bytes());
        out.extend_from_slice(&sha1_digest(&input));
        counter += 1;
    }
    out.truncate(out_len);
    out
}

/// Big-endian arbitrary-precision `a * b mod m` via bitwise shift-and-add (`k <= 512` bytes).
fn be_mod_mul(a: &[u8], b: &[u8], m: &[u8]) -> Vec<u8> {
    let k = m.len();
    let mut res = vec![0u8; k];
    for &byte in a {
        for bit in (0..8).rev() {
            // res = (res * 2) mod m
            let mut carry = 0u16;
            for r in res.iter_mut().rev() {
                let d = (u16::from(*r) << 1) | carry;
                *r = (d & 0xFF) as u8;
                carry = d >> 8;
            }
            if carry != 0 || res.as_slice() >= m {
                let mut borrow = 0i16;
                for (r, &mb) in res.iter_mut().rev().zip(m.iter().rev()) {
                    let diff = i16::from(*r) - i16::from(mb) - borrow;
                    if diff < 0 {
                        *r = (diff + 256) as u8;
                        borrow = 1;
                    } else {
                        *r = diff as u8;
                        borrow = 0;
                    }
                }
            }
            if ((byte >> bit) & 1) != 0 {
                let mut c2 = 0u16;
                for (i, r) in res.iter_mut().rev().enumerate() {
                    let bb = if i < b.len() { b[b.len() - 1 - i] } else { 0 };
                    let s = u16::from(*r) + u16::from(bb) + c2;
                    *r = (s & 0xFF) as u8;
                    c2 = s >> 8;
                }
                if c2 != 0 || res.as_slice() >= m {
                    let mut borrow = 0i16;
                    for (r, &mb) in res.iter_mut().rev().zip(m.iter().rev()) {
                        let diff = i16::from(*r) - i16::from(mb) - borrow;
                        if diff < 0 {
                            *r = (diff + 256) as u8;
                            borrow = 1;
                        } else {
                            *r = diff as u8;
                            borrow = 0;
                        }
                    }
                }
            }
        }
    }
    res
}

fn be_mod_pow(base: &[u8], exp: &[u8], modulus: &[u8]) -> Vec<u8> {
    let mut result = vec![0u8; modulus.len()];
    result[modulus.len() - 1] = 1;
    for &eb in exp {
        for bit in (0..8).rev() {
            result = be_mod_mul(&result, &result, modulus);
            if ((eb >> bit) & 1) != 0 {
                result = be_mod_mul(&result, base, modulus);
            }
        }
    }
    result
}

/// Encrypts `credential || 0x00` XORed with `seed` using MySQL 8.0's RSA public key (OAEP-SHA1).
pub(crate) fn encrypt_caching_sha2_rsa(
    credential: &str,
    seed: &[u8],
    pem_public_key: &[u8],
) -> Result<Vec<u8>, MysqlError> {
    if seed.is_empty() {
        return Err(MysqlError::Protocol("empty auth scramble seed for RSA exchange".into()));
    }
    let (modulus, exponent) = parse_rsa_pem_public_key(pem_public_key)?;
    let k = modulus.len();
    let mut plain = Vec::with_capacity(credential.len() + 1);
    plain.extend_from_slice(credential.as_bytes());
    plain.push(0);
    for (i, b) in plain.iter_mut().enumerate() {
        *b ^= seed[i % seed.len()];
    }
    if plain.len() > k.saturating_sub(42) {
        return Err(MysqlError::Protocol("MySQL credential too long for RSA-OAEP block".into()));
    }

    // OAEP-SHA1: EM = 0x00 || maskedSeed(20) || maskedDB(k - 21)
    let l_hash = sha1_digest(b"");
    let db_len = k - 21;
    let mut db = Vec::with_capacity(db_len);
    db.extend_from_slice(&l_hash);
    db.resize(db_len - 1 - plain.len(), 0u8);
    db.push(0x01);
    db.extend_from_slice(&plain);

    // Derive 20-byte OAEP seed from OS-seeded `RandomState` + server nonce
    let mut entropy = Vec::with_capacity(48);
    for _ in 0..3 {
        let mut h = RandomState::new().build_hasher();
        h.write(seed);
        entropy.extend_from_slice(&h.finish().to_le_bytes());
    }
    let oaep_seed = &sha256_digest(&entropy)[..20];
    let db_mask = mgf1_sha1(oaep_seed, db_len);
    for (d, m) in db.iter_mut().zip(db_mask.iter()) {
        *d ^= *m;
    }
    let seed_mask = mgf1_sha1(&db, 20);
    let mut em = Vec::with_capacity(k);
    em.push(0x00);
    for (s, m) in oaep_seed.iter().zip(seed_mask.iter()) {
        em.push(*s ^ *m);
    }
    em.extend_from_slice(&db);

    Ok(be_mod_pow(&em, &exponent, &modulus))
}
