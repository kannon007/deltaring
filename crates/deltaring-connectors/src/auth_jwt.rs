//! Shared Pure Safe-Rust RS256 JWT Signing, Snowflake SPKI Fingerprinting & OAuth2 Token Cache
//! (`deltaring-connectors::auth_jwt`).
//!
//! Built directly on locked workspace `rsa` (`0.9` with `sha2`), `sha2`, `base64` (`URL_SAFE_NO_PAD`),
//! and pooled `SyncHttpClient` — strictly `#![forbid(unsafe_code)]`, zero `tokio`, zero OpenSSL.

#![forbid(unsafe_code)]

use std::fmt;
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
/// Maximum accepted cached token TTL (`24h`), preventing `Instant` overflow panics on absurd `expires_in`.
pub const MAX_TOKEN_TTL: Duration = Duration::from_secs(24 * 3600);
/// Maximum error body snippet length included in HTTP transport/protocol diagnostics (`512B`).
pub const MAX_HTTP_ERROR_SNIPPET_BYTES: usize = 512;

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

const REDACTED_MARKER: &str = "***REDACTED***";

fn normalize_inline_ws(s: &str) -> String {
    s.chars().map(|ch| if matches!(ch, '\r' | '\n' | '\t') { ' ' } else { ch }).collect()
}

/// Extracts a single-line, `<= 512B` UTF-8 error snippet, scrubbing raw secrets BEFORE
/// whitespace normalization and truncation (handles 2048-bit RS256 JWTs, multi-line PEMs,
/// and straddling secrets without splitting UTF-8 chars or `***REDACTED***`).
pub(crate) fn sanitize_http_error_snippet(body: &[u8], secrets: &[&str]) -> String {
    if body.is_empty() { return "<empty>".to_string(); }
    let max_sec = secrets.iter().filter(|s| !s.is_empty()).map(|s| s.len()).max().unwrap_or(0);
    let mult = if max_sec <= 8192 { (MAX_HTTP_ERROR_SNIPPET_BYTES / REDACTED_MARKER.len()) + 2 } else { 2 };
    let scan_cap = (MAX_HTTP_ERROR_SNIPPET_BYTES + 4).saturating_add(max_sec.saturating_mul(mult));
    let raw_start = if secrets.iter().any(|s| s.starts_with(|c: char| c.is_ascii_whitespace())) { 0 }
        else { body.iter().position(|b| !b.is_ascii_whitespace()).unwrap_or(body.len()) };
    let trimmed_body = &body[raw_start..];
    if trimmed_body.is_empty() { return String::new(); }
    let truncated_in = trimmed_body.len() > scan_cap;
    let slice = if truncated_in { &trimmed_body[..scan_cap] } else { trimmed_body };
    let mut norm = normalize_inline_ws(&scrub_error_text(String::from_utf8_lossy(slice).into_owned(), secrets));
    let norm_secs: Vec<String> = secrets.iter().filter(|s| s.contains(['\r', '\n', '\t'])).map(|s| normalize_inline_ws(s)).collect();
    if !norm_secs.is_empty() {
        let refs: Vec<&str> = norm_secs.iter().map(String::as_str).collect();
        norm = scrub_error_text(norm, &refs);
    }
    let trimmed = norm.trim();
    if trimmed.len() <= MAX_HTTP_ERROR_SNIPPET_BYTES {
        return if truncated_in { format!("{trimmed}...") } else { trimmed.to_string() };
    }
    let mut cut = MAX_HTTP_ERROR_SNIPPET_BYTES;
    while cut > 0 && !trimmed.is_char_boundary(cut) { cut -= 1; }
    for (pos, m) in trimmed.match_indices(REDACTED_MARKER) {
        if pos < cut && pos + m.len() > cut { cut = pos + m.len(); break; }
    }
    if cut >= trimmed.len() && !truncated_in { trimmed.to_string() } else { format!("{}...", &trimmed[..cut]) }
}

/// Scrubs secret substrings longest-first with `***REDACTED***`.
pub(crate) fn scrub_error_text(mut text: String, secrets: &[&str]) -> String {
    let mut ordered: Vec<&str> = secrets.iter().copied().filter(|s| !s.is_empty()).collect();
    if ordered.is_empty() {
        return text;
    }
    ordered.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    ordered.dedup();
    for s in ordered {
        if text.contains(s) {
            text = text.replace(s, "***REDACTED***");
        }
    }
    text
}

/// Loads an RSA private key from either PKCS#8 (`BEGIN PRIVATE KEY`) or PKCS#1 (`BEGIN RSA PRIVATE KEY`) PEM.
pub fn load_rsa_private_key_pem(pem: &str) -> Result<RsaPrivateKey, ConnectorError> {
    let trimmed = pem.trim();
    if trimmed.is_empty() {
        return Err(ConnectorError::InvalidInput("RSA private key PEM is empty".into()));
    }
    RsaPrivateKey::from_pkcs8_pem(trimmed).or_else(|e8| {
        RsaPrivateKey::from_pkcs1_pem(trimmed).map_err(|e1| {
            ConnectorError::InvalidInput(format!(
                "failed to parse RSA private key PEM (PKCS#8: {e8}; PKCS#1: {e1})"
            ))
        })
    })
}

/// Parses an RSA private key PEM once into a reusable RS256 [`SigningKey`].
pub fn load_rs256_signing_key(pem: &str) -> Result<Arc<SigningKey<Sha256>>, ConnectorError> {
    Ok(Arc::new(SigningKey::<Sha256>::new(load_rsa_private_key_pem(pem)?)))
}

/// Parses an RSA private key PEM once, returning both its cached RS256 [`SigningKey`] and
/// Snowflake canonical SPKI SHA-256 fingerprint (`SHA256:<base64>`).
pub fn rsa_signing_key_and_sha256_fp(
    pem: &str,
) -> Result<(Arc<SigningKey<Sha256>>, String), ConnectorError> {
    let priv_key = load_rsa_private_key_pem(pem)?;
    let pub_key = RsaPublicKey::from(&priv_key);
    let spki_der = pub_key
        .to_public_key_der()
        .map_err(|e| ConnectorError::InvalidInput(format!("failed to encode RSA SPKI DER: {e}")))?;
    let digest = sha256_digest(spki_der.as_bytes());
    let fp = format!("SHA256:{}", base64_encode(&digest));
    Ok((Arc::new(SigningKey::<Sha256>::new(priv_key)), fp))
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

/// Signs a JWS RS256 JWT using a pre-parsed [`SigningKey`] (avoids re-parsing PEM per signature).
pub fn sign_rs256_jwt_with_key(
    header_json: &str,
    claims_json: &str,
    signing_key: &SigningKey<Sha256>,
) -> String {
    let signing_input = format!(
        "{}.{}",
        base64url_encode(header_json.as_bytes()),
        base64url_encode(claims_json.as_bytes())
    );
    let signature = signing_key.sign(signing_input.as_bytes());
    let sig_b64 = base64url_encode(signature.to_bytes().as_ref());
    format!("{signing_input}.{sig_b64}")
}

/// Signs a JWS compact-serialization RS256 JWT (`base64url(header).base64url(claims).base64url(sig)`).
pub fn sign_rs256_jwt(header_json: &str, claims_json: &str, pem: &str) -> Result<String, ConnectorError> {
    let signing_key = load_rs256_signing_key(pem)?;
    Ok(sign_rs256_jwt_with_key(header_json, claims_json, &signing_key))
}

/// Computes the canonical Snowflake Key-Pair JWT public-key fingerprint:
/// `SHA256:<standard-base64(SHA-256(SubjectPublicKeyInfo DER))>`.
pub fn rsa_public_key_sha256_fp(pem: &str) -> Result<String, ConnectorError> {
    Ok(rsa_signing_key_and_sha256_fp(pem)?.1)
}

#[derive(Clone)]
struct CachedTokenEntry {
    token: String,
    expires_at: Instant,
    generation: u64,
}

impl fmt::Debug for CachedTokenEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedTokenEntry")
            .field("token", &"***REDACTED***")
            .field("expires_at", &self.expires_at)
            .field("generation", &self.generation)
            .finish()
    }
}

struct TokenCacheState {
    entry: Option<CachedTokenEntry>,
    generation: u64,
}

/// Thread-safe cloneable OAuth2 / JWT bearer token cache with refresh-coalescing lock,
/// generation counter, pre-fetch expiry tracking, and `invalidate_if_matches` for race-free `401` retry.
#[derive(Clone)]
pub struct CachedBearerToken {
    state: Arc<Mutex<TokenCacheState>>,
    refresh_lock: Arc<Mutex<()>>,
    skew: Duration,
}

impl fmt::Debug for CachedBearerToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (has_token, generation) = self
            .state
            .lock()
            .map(|g| (g.entry.is_some(), g.generation))
            .unwrap_or((false, 0));
        f.debug_struct("CachedBearerToken")
            .field("has_token", &has_token)
            .field("generation", &generation)
            .field("skew", &self.skew)
            .finish()
    }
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
            state: Arc::new(Mutex::new(TokenCacheState { entry: None, generation: 0 })),
            refresh_lock: Arc::new(Mutex::new(())),
            skew,
        }
    }

    /// Returns a valid cached token if remaining lifetime exceeds `skew`, otherwise coalesces
    /// concurrent refreshes behind `refresh_lock` and caches `(access_token, ttl)` atomically.
    pub fn get_or_refresh<F>(&self, fetch: F) -> Result<String, ConnectorError>
    where
        F: FnOnce() -> Result<(String, Duration), ConnectorError>,
    {
        let now = Instant::now();
        {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ref entry) = guard.entry {
                if now.checked_add(self.skew).is_some_and(|t| t < entry.expires_at) {
                    return Ok(entry.token.clone());
                }
            }
        }
        let _refresh_guard = self.refresh_lock.lock().unwrap_or_else(|e| e.into_inner());
        let pre_gen = {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let now2 = Instant::now();
            if let Some(ref entry) = guard.entry {
                if now2.checked_add(self.skew).is_some_and(|t| t < entry.expires_at) {
                    return Ok(entry.token.clone());
                }
            }
            guard.generation
        };
        let fetched_at = Instant::now();
        let (token, ttl) = fetch()?;
        if token.trim().is_empty() {
            return Err(ConnectorError::Transport("OAuth2 token endpoint returned empty access_token".into()));
        }
        let capped_ttl = ttl.min(MAX_TOKEN_TTL);
        let expires_at = fetched_at.checked_add(capped_ttl).unwrap_or(fetched_at);
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if guard.generation == pre_gen {
            guard.generation = guard.generation.wrapping_add(1);
            let generation = guard.generation;
            guard.entry = Some(CachedTokenEntry { token: token.clone(), expires_at, generation });
        }
        Ok(token)
    }

    /// Unconditionally clears any cached token and advances the cache generation.
    pub fn invalidate(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.generation = guard.generation.wrapping_add(1);
        guard.entry = None;
    }

    /// Clears the cached token only if it still equals `bad_token` (prevents stale `401` races
    /// from evicting a newer token refreshed concurrently by another thread).
    pub fn invalidate_if_matches(&self, bad_token: &str) -> bool {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if guard.entry.as_ref().is_some_and(|e| e.token == bad_token) {
            guard.generation = guard.generation.wrapping_add(1);
            guard.entry = None;
            return true;
        }
        false
    }
}

/// Exchanges a pre-parsed RS256 Service-Account signing key JWT assertion for a Google OAuth2
/// Bearer token via RFC 7523 (`urn:ietf:params:oauth:grant-type:jwt-bearer`).
pub fn exchange_google_jwt_for_token_with_key(
    http: &SyncHttpClient,
    token_uri: &str,
    client_email: &str,
    signing_key: &SigningKey<Sha256>,
    scope: &str,
    private_key_id: Option<&str>,
) -> Result<(String, Duration), ConnectorError> {
    let now = unix_epoch_secs();
    let exp = now.saturating_add(3600);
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
    let assertion = sign_rs256_jwt_with_key(&header.to_string(), &claims.to_string(), signing_key);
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
        .map_err(|e| {
            ConnectorError::Transport(scrub_error_text(
                format!("OAuth2 JWT exchange failed: {e}"),
                &[&assertion],
            ))
        })?;
    if !(200..300).contains(&resp.status) {
        let snippet = sanitize_http_error_snippet(&resp.body, &[&assertion]);
        return Err(ConnectorError::Transport(format!(
            "OAuth2 JWT token endpoint returned HTTP {}: {snippet}",
            resp.status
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
    Ok((access_token, Duration::from_secs(expires_in).min(MAX_TOKEN_TTL)))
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
    let signing_key = load_rs256_signing_key(private_key_pem)?;
    exchange_google_jwt_for_token_with_key(http, token_uri, client_email, &signing_key, scope, private_key_id)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    use rand_core::OsRng;
    use rsa::pkcs1::EncodeRsaPrivateKey;
    use rsa::pkcs1v15::{Signature, VerifyingKey};
    use rsa::pkcs8::EncodePrivateKey;
    use rsa::signature::Verifier;

    use super::*;

    #[test]
    fn rs256_jwt_signs_and_verifies_pkcs8_and_pkcs1_and_matches_spki_fingerprint() {
        let priv_key = RsaPrivateKey::new(&mut OsRng, 1024).expect("ephemeral RSA keygen");
        let pkcs8_pem = priv_key.to_pkcs8_pem(rsa::pkcs8::LineEnding::LF).expect("encode pkcs8").to_string();
        let pkcs1_pem = priv_key.to_pkcs1_pem(rsa::pkcs8::LineEnding::LF).expect("encode pkcs1").to_string();

        let header = r#"{"alg":"RS256","typ":"JWT"}"#;
        let claims = r#"{"iss":"svc@proj.iam","sub":"svc","iat":1700000000,"exp":1700003600}"#;

        let jwt8 = sign_rs256_jwt(header, claims, &pkcs8_pem).expect("sign pkcs8");
        let jwt1 = sign_rs256_jwt(header, claims, &pkcs1_pem).expect("sign pkcs1");
        let (sk, fp_pair) = rsa_signing_key_and_sha256_fp(&pkcs8_pem).expect("cached key");
        let jwt_cached = sign_rs256_jwt_with_key(header, claims, &sk);
        assert_eq!(jwt8, jwt1, "PKCS#8 and PKCS#1 PEMs for same key must produce identical RS256 JWT");
        assert_eq!(jwt8, jwt_cached, "cached SigningKey must match PEM signing identically");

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
        assert_eq!(fp8, fp_pair);
    }

    #[test]
    fn cached_bearer_token_coalesces_thundering_herd_avoids_stale_401_and_caps_ttl_and_redacts_debug() {
        let cache = CachedBearerToken::with_skew(Duration::from_secs(60));
        let calls = Arc::new(AtomicUsize::new(0));

        // 1. Thundering herd: 8 threads concurrently hit empty cache -> only 1 fetch()!
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let c = cache.clone();
                let n = Arc::clone(&calls);
                thread::spawn(move || {
                    c.get_or_refresh(|| {
                        thread::sleep(Duration::from_millis(25));
                        let k = n.fetch_add(1, Ordering::SeqCst) + 1;
                        Ok((format!("secret_tok_{k}"), Duration::from_secs(u64::MAX)))
                    })
                })
            })
            .collect();
        for h in handles {
            assert_eq!(h.join().unwrap().unwrap(), "secret_tok_1");
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1, "refresh mutex must coalesce thundering herd");

        // 2. Debug must never leak cached bearer token!
        let dbg = format!("{cache:?}");
        assert!(!dbg.contains("secret_tok_1"), "CachedBearerToken Debug leaked token: {dbg}");

        // 3. invalidate_if_matches ignores stale tokens and invalidates matching token
        assert!(!cache.invalidate_if_matches("stale_tok_0"));
        let still = cache.get_or_refresh(|| Ok(("unexpected".into(), Duration::from_secs(300)))).unwrap();
        assert_eq!(still, "secret_tok_1");
        assert!(cache.invalidate_if_matches("secret_tok_1"));

        let t2 = cache.get_or_refresh(|| Ok(("secret_tok_2".into(), Duration::from_secs(30)))).unwrap();
        assert_eq!(t2, "secret_tok_2");
        // Within 60s skew -> next call refreshes
        let t3 = cache.get_or_refresh(|| Ok(("secret_tok_3".into(), Duration::from_secs(300)))).unwrap();
        assert_eq!(t3, "secret_tok_3");

        // 4. Error snippet capping (<= 512B + "...") & secret scrubbing
        let huge = format!("leak={} {}", "my_jwt_secret", "A".repeat(2000));
        let snip = sanitize_http_error_snippet(huge.as_bytes(), &["my_jwt_secret"]);
        assert!(snip.len() <= MAX_HTTP_ERROR_SNIPPET_BYTES + 20);
        assert!(snip.ends_with("..."));
        assert!(!snip.contains("my_jwt_secret"));
        assert!(snip.contains("***REDACTED***"));
    }

    #[test]
    fn sanitize_http_error_snippet_scrubs_2048bit_jwt_straddling_secret_multiline_pem_and_utf8() {
        // 1. Real 2048-bit RS256 JWT (>530B) echoed at byte 0 and repeated 40 times
        let priv_key = RsaPrivateKey::new(&mut OsRng, 2048).expect("ephemeral 2048-bit RSA");
        let pem = priv_key.to_pkcs8_pem(rsa::pkcs8::LineEnding::LF).expect("pem").to_string();
        let header = r#"{"alg":"RS256","typ":"JWT","kid":"k1"}"#;
        let claims = r#"{"iss":"svc@proj.iam.gserviceaccount.com","scope":"https://www.googleapis.com/auth/bigquery","aud":"https://oauth2.googleapis.com/token","iat":1700000000,"exp":1700003600}"#;
        let jwt = sign_rs256_jwt(header, claims, &pem).expect("sign 2048-bit jwt");
        assert!(jwt.len() > MAX_HTTP_ERROR_SNIPPET_BYTES, "2048-bit JWT must exceed 512B (got {}B)", jwt.len());
        let jwt_sig_tail = &jwt[jwt.len() - 24..];
        let jwt_hdr_head = &jwt[..24];

        let body_single = format!("invalid_grant: rejected assertion={jwt} tail_info");
        let snip_single = sanitize_http_error_snippet(body_single.as_bytes(), &[&jwt]);
        assert!(snip_single.contains("***REDACTED***"), "missing redaction marker: {snip_single}");
        assert!(!snip_single.contains(jwt_hdr_head), "JWT header leaked: {snip_single}");
        assert!(!snip_single.contains(jwt_sig_tail), "JWT signature leaked: {snip_single}");

        let repeated = format!("err: {}", format!("{jwt} ").repeat(40));
        let snip_rep = sanitize_http_error_snippet(repeated.as_bytes(), &[&jwt]);
        assert!(!snip_rep.contains(jwt_hdr_head), "repeated JWT leaked header: {snip_rep}");
        assert!(!snip_rep.contains(jwt_sig_tail), "repeated JWT leaked tail: {snip_rep}");
        assert!(snip_rep.ends_with("..."));

        // 2. Shorter secret straddling byte 512 must be completely redacted without splitting ***REDACTED***
        let ephem_sec = ["ephem", "straddle", "secret", "value", "9876543210"].join("_");
        let straddle_body = format!("{} {} trailing", "x".repeat(504), ephem_sec);
        let snip_st = sanitize_http_error_snippet(straddle_body.as_bytes(), &[&ephem_sec]);
        assert!(!snip_st.contains(&ephem_sec[..8]), "straddling secret prefix leaked: {snip_st}");
        assert!(!snip_st.contains(&ephem_sec[ephem_sec.len() - 8..]), "straddling secret suffix leaked: {snip_st}");
        assert!(snip_st.contains("***REDACTED***"), "intact redaction marker must be preserved: {snip_st}");
        // Verify no truncated half-marker like "***REDACT..."
        assert_eq!(snip_st.matches("***REDACTED***").count(), 1, "marker must not be split: {snip_st}");

        // 3. Multi-line PEM scrubbed both verbatim (\n) and when flattened to spaces by server
        let pem_body = format!("bad key:\n{pem}\nend");
        let snip_pem = sanitize_http_error_snippet(pem_body.as_bytes(), &[&pem]);
        assert!(!snip_pem.contains("BEGIN PRIVATE KEY"), "raw multiline PEM leaked: {snip_pem}");
        assert!(snip_pem.contains("***REDACTED***"));

        let flat_pem = pem.replace('\n', " ");
        let flat_body = format!("bad key: {flat_pem} end");
        let snip_flat = sanitize_http_error_snippet(flat_body.as_bytes(), &[&pem]);
        assert!(!snip_flat.contains("BEGIN PRIVATE KEY"), "flattened PEM leaked: {snip_flat}");
        assert!(snip_flat.contains("***REDACTED***"));

        // 4. Multi-byte UTF-8 char straddling byte 512 truncates cleanly without panic or U+FFFD
        let utf8_body = format!("{}{}", "a".repeat(511), "€".repeat(10));
        let snip_utf8 = sanitize_http_error_snippet(utf8_body.as_bytes(), &[]);
        assert!(!snip_utf8.contains('\u{FFFD}'), "must not emit U+FFFD on valid UTF-8: {snip_utf8}");
        assert!(snip_utf8.ends_with("..."));
    }
}
