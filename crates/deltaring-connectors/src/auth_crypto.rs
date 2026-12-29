//! Hardware-Accelerated Safe-Rust Auth Hash, MAC, KDF, Base64, CRC & Murmur2 Primitives (`auth_crypto`).
//!
//! Backed by audited RustCrypto (`sha2`, `sha1`, `md-5`, `hmac`, `pbkdf2`, `subtle`, `rand_core`)
//! and hardware SIMD CRCs (`crc32c` SSE4.2, `crc32fast` PCLMULQDQ), `#![forbid(unsafe_code)]`.
//! Zero full-payload `Vec` copies in digest routines.

use base64::engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig, STANDARD};
use base64::engine::DecodePaddingMode;
use base64::Engine;
use hmac::{Hmac, Mac};
use md5::Md5;
use rand_core::{OsRng, RngCore};
use sha1::Sha1;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

const STANDARD_INDIFFERENT_PAD: GeneralPurpose = GeneralPurpose::new(
    &base64::alphabet::STANDARD,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// Hardware-accelerated Castagnoli CRC32C (`0x82F6_3B78`, SSE4.2 / ARM CRC) used by Kafka `RecordBatch v2`.
#[inline]
pub fn crc32c(data: &[u8]) -> u32 {
    crc32c::crc32c(data)
}

/// Hardware-accelerated IEEE 802.3 CRC32 (`0xEDB8_8320`, PCLMULQDQ) used by MySQL/MariaDB Binlog v4.
#[inline]
pub fn crc32_ieee(data: &[u8]) -> u32 {
    crc32fast::hash(data)
}

/// Pure Safe-Rust Apache Kafka `Utils.murmur2` compatible partition hash (`seed = 0x9747b28c`).
pub fn kafka_murmur2(data: &[u8]) -> u32 {
    const SEED: u32 = 0x9747_b28c;
    const M: u32 = 0x5bd1_e995;
    const R: u32 = 24;
    let len = data.len();
    let mut h = SEED ^ (len as u32);
    let (chunks, rem) = data.as_chunks::<4>();
    for ch in chunks {
        let mut k = u32::from_le_bytes(*ch);
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h = h.wrapping_mul(M);
        h ^= k;
    }
    match rem.len() {
        3 => {
            h ^= u32::from(rem[2]) << 16;
            h ^= u32::from(rem[1]) << 8;
            h ^= u32::from(rem[0]);
            h = h.wrapping_mul(M);
        }
        2 => {
            h ^= u32::from(rem[1]) << 8;
            h ^= u32::from(rem[0]);
            h = h.wrapping_mul(M);
        }
        1 => {
            h ^= u32::from(rem[0]);
            h = h.wrapping_mul(M);
        }
        _ => {}
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^= h >> 15;
    h
}

/// RFC 1321 MD5 (`16`-byte digest) for PostgreSQL `AuthenticationMD5Password`.
#[inline]
pub fn md5_digest(data: &[u8]) -> [u8; 16] {
    Md5::digest(data).into()
}

/// RFC 3174 SHA-1 (`20`-byte digest).
#[inline]
pub fn sha1_digest(data: &[u8]) -> [u8; 20] {
    Sha1::digest(data).into()
}

/// FIPS 180-4 SHA-256 (`32`-byte digest, zero full-payload `Vec` copy).
#[inline]
pub fn sha256_digest(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

/// RFC 2104 HMAC-SHA-256 (`32`-byte MAC).
#[inline]
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC-SHA-256 accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().into()
}

/// RFC 2898 PBKDF2-HMAC-SHA-256 (`32`-byte derived key).
#[inline]
pub fn pbkdf2_hmac_sha256(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    let mut out = [0u8; 32];
    pbkdf2::pbkdf2_hmac::<Sha256>(password, salt, iterations, &mut out);
    out
}

/// Constant-time byte-slice equality check (prevents timing leaks on MAC verification).
#[inline]
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    bool::from(a.ct_eq(b))
}

/// Lowercase hexadecimal encoding helper.
#[inline]
pub fn hex_lower(bytes: &[u8]) -> String {
    hex::encode(bytes)
}

/// RFC 4648 standard Base64 encoder (with `=` padding).
#[inline]
pub fn base64_encode(input: &[u8]) -> String {
    STANDARD.encode(input)
}

fn decode_base64_ws(input: &str, engine: &GeneralPurpose) -> Result<Vec<u8>, &'static str> {
    if input.bytes().any(|b| b.is_ascii_whitespace()) {
        let compact: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
        engine.decode(&compact).map_err(|_| "invalid base64 character")
    } else {
        engine.decode(input.as_bytes()).map_err(|_| "invalid base64 character")
    }
}

/// RFC 4648 standard Base64 decoder (ignores ASCII whitespace, accepts padded or unpadded input).
pub fn base64_decode(input: &str) -> Result<Vec<u8>, &'static str> {
    decode_base64_ws(input, &STANDARD_INDIFFERENT_PAD)
}

/// RFC 4648 standard Base64 decoder (ignores ASCII whitespace, enforces strict canonical `=` padding).
pub fn base64_decode_strict(input: &str) -> Result<Vec<u8>, &'static str> {
    decode_base64_ws(input, &STANDARD)
}

/// Generates a 32-character printable Base64 SCRAM client nonce (24 OS CSPRNG bytes, zero `,`).
pub fn generate_scram_nonce() -> String {
    let mut bytes = [0u8; 24];
    OsRng.fill_bytes(&mut bytes);
    base64_encode(&bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc_crypto_crc_and_murmur2_vectors() {
        assert_eq!(hex_lower(&md5_digest(b"")), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(hex_lower(&md5_digest(b"abc")), "900150983cd24fb0d6963f7d28e17f72");
        assert_eq!(
            hex_lower(&sha1_digest(b"abc")),
            "a9993e364706816aba3e25717850c26c9cd0d89d"
        );
        assert_eq!(
            hex_lower(&sha256_digest(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        // RFC 4231 test case 2
        assert_eq!(
            hex_lower(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        // RFC 6070-style PBKDF2-HMAC-SHA-256 vector
        assert_eq!(
            hex_lower(&pbkdf2_hmac_sha256(b"password", b"salt", 2)),
            "ae4d0c95af6b46d32d0adff928f06dd02a303f8ef3c251dfd6e2d85a95474c43"
        );
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32_ieee(b"123456789"), 0xCBF4_3926);
        // Apache Kafka UtilsTest.java Murmur2 vectors
        assert_eq!(kafka_murmur2(b"21") as i32, -973_932_308);
        assert_eq!(kafka_murmur2(b"foobar") as i32, -790_332_482);
        assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
        assert_eq!(base64_decode("Zm9vYmFy").unwrap(), b"foobar");
        assert_eq!(base64_decode("Zm9v\nYmFy").unwrap(), b"foobar");
        assert_eq!(base64_decode_strict("Zm9v\nYmFy").unwrap(), b"foobar");
        assert!(base64_decode_strict("Zm9vYmF").is_err());
        assert!(base64_decode_strict("Zm9=YmFy").is_err());
        assert!(ct_eq(b"same", b"same"));
        assert!(!ct_eq(b"same", b"diff"));
        let n1 = generate_scram_nonce();
        let n2 = generate_scram_nonce();
        assert_eq!(n1.len(), 32);
        assert_ne!(n1, n2);
        assert!(!n1.contains(','));
    }
}
