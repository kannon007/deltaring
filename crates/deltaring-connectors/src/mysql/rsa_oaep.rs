//! Audited RSA-OAEP-SHA1 Public-Key Encryptor for MySQL 8.0 `caching_sha2_password` Full-Auth
//! Exchange (`mysql::rsa_oaep`), backed by `rsa 0.9` + `rand_core::OsRng`.

use rand_core::OsRng;
use rsa::pkcs1::DecodeRsaPublicKey;
use rsa::pkcs8::DecodePublicKey;
use rsa::{Oaep, RsaPublicKey};
use sha1::Sha1;

use super::wire::MysqlError;

/// Encrypts `credential || 0x00` XORed with `seed` using MySQL 8.0's RSA public key (OAEP-SHA1).
pub(crate) fn encrypt_caching_sha2_rsa(
    credential: &str,
    seed: &[u8],
    pem_public_key: &[u8],
) -> Result<Vec<u8>, MysqlError> {
    if seed.is_empty() {
        return Err(MysqlError::Protocol("empty auth scramble seed for RSA exchange".into()));
    }
    let text = std::str::from_utf8(pem_public_key)
        .map_err(|_| MysqlError::Protocol("non-UTF8 MySQL RSA public key PEM".into()))?
        .trim_end_matches('\0')
        .trim();
    let pub_key = RsaPublicKey::from_public_key_pem(text)
        .or_else(|_| RsaPublicKey::from_pkcs1_pem(text))
        .map_err(|e| MysqlError::Protocol(format!("invalid MySQL RSA public key PEM: {e}")))?;

    let mut plain = Vec::with_capacity(credential.len() + 1);
    plain.extend_from_slice(credential.as_bytes());
    plain.push(0);
    for (i, b) in plain.iter_mut().enumerate() {
        *b ^= seed[i % seed.len()];
    }

    let mut rng = OsRng;
    pub_key
        .encrypt(&mut rng, Oaep::new::<Sha1>(), &plain)
        .map_err(|e| MysqlError::Protocol(format!("MySQL RSA-OAEP-SHA1 encrypt failed: {e}")))
}
