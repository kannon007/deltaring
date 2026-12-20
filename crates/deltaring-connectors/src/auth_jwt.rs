//! Shared Pure Safe-Rust RS256 JWT Signing, Snowflake SPKI Fingerprinting & OAuth2 Token Cache
//! (`deltaring-connectors::auth_jwt`).
//!
//! Built directly on locked workspace `rsa` (`0.9` with `sha2`), `sha2`, `base64` (`URL_SAFE_NO_PAD`),
//! and pooled `SyncHttpClient` — strictly `#![forbid(unsafe_code)]`, zero `tokio`, zero OpenSSL.

#![forbid(unsafe_code)]

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use deltaring_connector::ConnectorError;
use rsa::pkcs1::DecodeRsaPrivateKey;
use rsa::pkcs1v15::SigningKey;
use rsa::pkcs8::{DecodePrivateKey, EncodePublicKey};
use rsa::signature::{SignatureEncoding, Signer};
use rsa::{RsaPrivateKey, RsaPublicKey};
use sha2::Sha256;

use crate::auth_crypto::{base64_encode, sha256_digest};
use crate::http_sync::{uri_encode_component, HttpAuth, HttpMethod, SyncHttpClient};

/// Default pre-expiry refresh skew for [`CachedBearerToken`] (`60s`).
pub const DEFAULT_TOKEN_REFRESH_SKEW: Duration = Duration::from_secs(60);

/// Returns current Unix epoch seconds (`0` if system clock precedes 1970-01-01).
pub fn unix_epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Encodes bytes using RFC 4648 URL-safe Base64 without `=` padding (JWS / JWT standard).
#[inline]
pub fn base64url_encode(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

/// Decodes RFC 4648 URL-safe Base64 (without padding).
pub fn base64url_decode(encoded: &str) -> Result<Vec<u8>, ConnectorError> {
    URL_SAFE_NO_PAD
        .decode(encoded.trim())
        .map_err(|e| ConnectorError::InvalidInput(format!("invalid base64url encoding: {e}")))
}

/// Loads an RSA private key from either PKCS#8 (`BEGIN PRIVATE KEY`) or PKCS#1 (`BEGIN RSA PRIVATE KEY`) PEM.
pub fn load_rsa_private_key_pem(pem: &str) -> Result<RsaPrivateKey, ConnectorError> {
    let trimmed = pem.trim();
    if trimmed.is_empty() {
        return Err(ConnectorError::InvalidInput("RSA private key PEM is empty".into()));
    }
    RsaPrivateKey::from_pkcs8_pem(trimmed)
        .or_else(|e8| {
            RsaPrivateKey::from_pkcs1_pem(trimmed).map_err(|e1| {
                ConnectorError::InvalidInput(format!(
                    "failed to parse RSA private key PEM (PKCS#8: {e8}; PKCS#1: {e1})"
                ))
            })
        })
}

/// Reads PEM key material from inline text or filesystem path (inline takes precedence when non-empty).
pub fn read_pem_from_path_or_inline(
    path: Option<&Path>,
    inline: Option<&str>,
    ctx: &str,
) -> Result<String, ConnectorError> {
    if let Some(raw) = inline.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(raw.to_string());
    }
    let Some(p) = path.filter(|p| !p.as_os_str().is_empty()) else {
        return Err(ConnectorError::InvalidInput(format!(
            "{ctx} requires private key PEM path or inline PEM"
        )));
    };
    std::fs::read_to_string(p).map_err(|e| {
        ConnectorError::InvalidInput(format!("{ctx}: failed to read PEM '{}': {e}", p.display()))
    })
}

/// Signs a JWS compact-serialization RS256 JWT (`base64url(header).base64url(claims).base64url(sig)`).
pub fn sign_rs256_jwt(header_json: &str, claims_json: &str, pem: &str) -> Result<String, ConnectorError> {
    let priv_key = load_rsa_private_key_pem(pem)?;
    let signing_key = SigningKey::<Sha256>::new(priv_key);
    let signing_input = format!(
        "{}.{}",
        base64url_encode(header_json.as_bytes()),
        base64url_encode(claims_json.as_bytes())
    );
    let signature = signing_key.sign(signing_input.as_bytes());
    let sig_b64 = base64url_encode(signature.to_bytes().as_ref());
    Ok(format!("{signing_input}.{sig_b64}"))
}

/// Computes the canonical Snowflake Key-Pair JWT public-key fingerprint:
/// `SHA256:<standard-base64(SHA-256(SubjectPublicKeyInfo DER))>`.
pub fn rsa_public_key_sha256_fp(pem: &str) -> Result<String, ConnectorError> {
    let priv_key = load_rsa_private_key_pem(pem)?;
    let pub_key = RsaPublicKey::from(&priv_key);
    let spki_der = pub_key
        .to_public_key_der()
        .map_err(|e| ConnectorError::InvalidInput(format!("failed to encode RSA SPKI DER: {e}")))?;
    let digest = sha256_digest(spki_der.as_bytes());
    Ok(format!("SHA256:{}", base64_encode(&digest)))
}

#[derive(Clone, Debug)]
struct CachedTokenEntry {
    token: String,
    expires_at: Instant,
}

/// Thread-safe cloneable OAuth2 / JWT bearer token cache with configurable pre-expiry skew
/// (default `60s`) and explicit `invalidate()` for `401 Unauthorized` refresh retries.
#[derive(Clone, Debug)]
pub struct CachedBearerToken {
    inner: Arc<Mutex<Option<CachedTokenEntry>>>,
    skew: Duration,
}

impl Default for CachedBearerToken {
    fn default() -> Self {
        Self::new()
    }
}

impl CachedBearerToken {
    pub fn new() -> Self {
        Self::with_skew(DEFAULT_TOKEN_REFRESH_SKEW)
    }

    pub fn with_skew(skew: Duration) -> Self {
        Self {
            inner: Arc::new(Mutex::new(None)),
            skew,
        }
    }

    /// Returns a valid cached token if remaining lifetime exceeds `skew`, otherwise invokes
    /// `fetch()` to mint a fresh `(access_token, ttl)` pair and caches it atomically.
    pub fn get_or_refresh<F>(&self, fetch: F) -> Result<String, ConnectorError>
    where
        F: FnOnce() -> Result<(String, Duration), ConnectorError>,
    {
        let now = Instant::now();
        {
            let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ref entry) = *guard {
                if now.checked_add(self.skew).is_some_and(|t| t < entry.expires_at) {
                    return Ok(entry.token.clone());
                }
            }
        }
        let (token, ttl) = fetch()?;
        if token.trim().is_empty() {
            return Err(ConnectorError::Transport("OAuth2 token endpoint returned empty access_token".into()));
        }
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        *guard = Some(CachedTokenEntry {
            token: token.clone(),
            expires_at: Instant::now() + ttl,
        });
        Ok(token)
    }

    /// Clears any cached token (e.g. after receiving HTTP `401 Unauthorized`).
    pub fn invalidate(&self) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        *guard = None;
    }
}

/// Exchanges a signed RS256 Service-Account JWT assertion for a Google OAuth2 Bearer token
/// via RFC 7523 (`urn:ietf:params:oauth:grant-type:jwt-bearer`).
pub fn exchange_google_jwt_for_token(
    http: &SyncHttpClient,
    token_uri: &str,
    client_email: &str,
    private_key_pem: &str,
    scope: &str,
    private_key_id: Option<&str>,
) -> Result<(String, Duration), ConnectorError> {
    let now = unix_epoch_secs();
    let exp = now + 3600;
    let header = match private_key_id.filter(|k| !k.trim().is_empty()) {
        Some(kid) => serde_json::json!({ "alg": "RS256", "typ": "JWT", "kid": kid }),
        None => serde_json::json!({ "alg": "RS256", "typ": "JWT" }),
    };
    let claims = serde_json::json!({
        "iss": client_email,
        "scope": scope,
        "aud": token_uri,
        "iat": now,
        "exp": exp,
    });
    let assertion = sign_rs256_jwt(&header.to_string(), &claims.to_string(), private_key_pem)?;
    let form = format!(
        "grant_type={}&assertion={}",
        uri_encode_component("urn:ietf:params:oauth:grant-type:jwt-bearer"),
        uri_encode_component(&assertion)
    );
    let resp = http
        .send(
            HttpMethod::Post,
            token_uri,
            &HttpAuth::None,
            &[("Content-Type", "application/x-www-form-urlencoded")],
            form.as_bytes(),
        )
        .map_err(|e| ConnectorError::Transport(format!("OAuth2 JWT exchange failed: {e}")))?;
    if !(200..300).contains(&resp.status) {
        return Err(ConnectorError::Transport(format!(
            "OAuth2 JWT token endpoint returned HTTP {}: {}",
            resp.status,
            resp.body_lossy()
        )));
    }
    let val: serde_json::Value = serde_json::from_slice(&resp.body)
        .map_err(|e| ConnectorError::Transport(format!("OAuth2 token JSON parse error: {e}")))?;
    let access_token = val
        .get("access_token")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ConnectorError::Transport("OAuth2 response missing 'access_token'".into()))?
        .to_string();
    let expires_in = val.get("expires_in").and_then(|v| v.as_u64()).unwrap_or(3600);
    Ok((access_token, Duration::from_secs(expires_in)))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rand_core::OsRng;
    use rsa::pkcs1::EncodeRsaPrivateKey;
    use rsa::pkcs1v15::{Signature, VerifyingKey};
    use rsa::pkcs8::EncodePrivateKey;
    use rsa::signature::Verifier;

    use super::*;

    #[test]
    fn rs256_jwt_signs_and_verifies_pkcs8_and_pkcs1_and_matches_spki_fingerprint() {
        let priv_key = RsaPrivateKey::new(&mut OsRng, 1024).expect("ephemeral RSA keygen");
        let pkcs8_pem = priv_key
            .to_pkcs8_pem(rsa::pkcs8::LineEnding::LF)
            .expect("encode pkcs8")
            .to_string();
        let pkcs1_pem = priv_key
            .to_pkcs1_pem(rsa::pkcs1::LineEnding::LF)
            .expect("encode pkcs1")
            .to_string();

        let header = r#"{"alg":"RS256","typ":"JWT"}"#;
        let claims = r#"{"iss":"svc@proj.iam","sub":"svc","iat":1700000000,"exp":1700003600}"#;

        let jwt8 = sign_rs256_jwt(header, claims, &pkcs8_pem).expect("sign pkcs8");
        let jwt1 = sign_rs256_jwt(header, claims, &pkcs1_pem).expect("sign pkcs1");
        assert_eq!(jwt8, jwt1, "PKCS#8 and PKCS#1 PEMs for same key must produce identical RS256 JWT");

        let parts: Vec<&str> = jwt8.split('.').collect();
        assert_eq!(parts.len(), 3);
        let signing_input = format!("{}.{}", parts[0], parts[1]);
        let sig_bytes = base64url_decode(parts[2]).expect("decode sig");
        let sig = Signature::try_from(sig_bytes.as_slice()).expect("valid signature length");
        let vk = VerifyingKey::<Sha256>::new(RsaPublicKey::from(&priv_key));
        vk.verify(signing_input.as_bytes(), &sig).expect("RS256 signature must verify");

        let fp8 = rsa_public_key_sha256_fp(&pkcs8_pem).expect("fp pkcs8");
        let fp1 = rsa_public_key_sha256_fp(&pkcs1_pem).expect("fp pkcs1");
        assert!(fp8.starts_with("SHA256:"));
        assert_eq!(fp8, fp1);
    }

    #[test]
    fn cached_bearer_token_caches_refreshes_on_skew_and_invalidates() {
        let cache = CachedBearerToken::with_skew(Duration::from_secs(60));
        let calls = AtomicUsize::new(0);

        let t1 = cache
            .get_or_refresh(|| {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                Ok((format!("tok-{n}"), Duration::from_secs(300)))
            })
            .expect("first fetch");
        let t2 = cache
            .get_or_refresh(|| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(("should-not-run".into(), Duration::from_secs(300)))
            })
            .expect("cached hit");
        assert_eq!(t1, "tok-1");
        assert_eq!(t2, "tok-1");
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        cache.invalidate();
        let t3 = cache
            .get_or_refresh(|| {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                Ok((format!("tok-{n}"), Duration::from_secs(30))) // within 60s skew -> next call refreshes
            })
            .expect("post-invalidate fetch");
        assert_eq!(t3, "tok-2");
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        let t4 = cache
            .get_or_refresh(|| {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                Ok((format!("tok-{n}"), Duration::from_secs(300)))
            })
            .expect("skew refresh fetch");
        assert_eq!(t4, "tok-3");
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }
}
