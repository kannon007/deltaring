//! Shared Pure Safe-Rust RFC 5802 / RFC 7677 `SCRAM-SHA-256` Client State Machine (`scram`).
//!
//! Reused verbatim by Kafka `SASL/SCRAM-SHA-256` (`P2.1`) and PostgreSQL `AuthenticationSASL`
//! (`P2.3`, both `PgQueryClient` and `PgReplicationClient`). Zero C crypto crates.

use crate::auth_crypto::{
    base64_decode, base64_encode, ct_eq, generate_scram_nonce, hmac_sha256, pbkdf2_hmac_sha256,
    sha256_digest,
};

const MIN_SCRAM_ITERATIONS: u32 = 4096;
const MAX_SCRAM_ITERATIONS: u32 = 1_000_000;

/// Escapes `=` (`=3D`) and `,` (`=2C`) per RFC 5802 §5.1.
fn escape_scram_username(username: &str) -> Result<String, String> {
    if username.bytes().any(|b| b == 0) {
        return Err("SCRAM username must not contain NUL bytes".into());
    }
    let mut out = String::with_capacity(username.len());
    for ch in username.chars() {
        match ch {
            '=' => out.push_str("=3D"),
            ',' => out.push_str("=2C"),
            c => out.push(c),
        }
    }
    Ok(out)
}

/// Pure Safe-Rust `SCRAM-SHA-256` (RFC 7677) client authenticator without channel binding (`n,,`).
pub struct ScramSha256Client {
    password: String,
    client_nonce: String,
    client_first_bare: String,
    expected_server_sig: Option<[u8; 32]>,
    verified: bool,
}

impl std::fmt::Debug for ScramSha256Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScramSha256Client")
            .field("password", &"[REDACTED]")
            .field("client_nonce", &self.client_nonce)
            .field("client_first_bare", &self.client_first_bare)
            .field("expected_server_sig", &self.expected_server_sig.as_ref().map(|_| "[REDACTED]"))
            .field("verified", &self.verified)
            .finish()
    }
}

impl ScramSha256Client {
    /// Creates a new `SCRAM-SHA-256` client with a fresh OS-seeded random nonce.
    pub fn new(username: &str, password: &str) -> Result<Self, String> {
        Self::with_nonce(username, password, generate_scram_nonce())
    }

    /// Creates a `SCRAM-SHA-256` client with an explicit nonce (for deterministic RFC test vectors).
    pub fn with_nonce(username: &str, password: &str, client_nonce: String) -> Result<Self, String> {
        if client_nonce.is_empty() || client_nonce.contains(',') || client_nonce.bytes().any(|b| !(0x21..=0x7e).contains(&b)) {
            return Err("invalid SCRAM client nonce".into());
        }
        let escaped_user = escape_scram_username(username)?;
        let client_first_bare = format!("n={escaped_user},r={client_nonce}");
        Ok(Self {
            password: password.to_string(),
            client_nonce,
            client_first_bare,
            expected_server_sig: None,
            verified: false,
        })
    }

    /// Step 1: Returns `client-first-message` (`"n,,n=<user>,r=<nonce>"`).
    pub fn client_first_message(&self) -> String {
        format!("n,,{}", self.client_first_bare)
    }

    /// Step 2: Validates `server-first-message` (`r=...,s=...,i=...`) and returns `client-final-message`.
    pub fn process_server_first(&mut self, server_first: &str) -> Result<String, String> {
        let (mut combined_nonce, mut salt_b64, mut iterations) = (None, None, None);
        for part in server_first.split(',') {
            if let Some(v) = part.strip_prefix("r=") {
                combined_nonce = Some(v);
            } else if let Some(v) = part.strip_prefix("s=") {
                salt_b64 = Some(v);
            } else if let Some(v) = part.strip_prefix("i=") {
                let it = v.parse::<u32>().map_err(|_| format!("invalid SCRAM iteration count '{v}'"))?;
                iterations = Some(it);
            }
        }
        let combined_nonce = combined_nonce.ok_or_else(|| "missing 'r=' nonce in SCRAM server-first".to_string())?;
        if !combined_nonce.starts_with(&self.client_nonce) || combined_nonce.len() <= self.client_nonce.len() {
            return Err("SCRAM server nonce does not extend client nonce".into());
        }
        let salt_b64 = salt_b64.ok_or_else(|| "missing 's=' salt in SCRAM server-first".to_string())?;
        let salt = base64_decode(salt_b64).map_err(|e| format!("invalid SCRAM salt base64: {e}"))?;
        let iter = iterations.ok_or_else(|| "missing 'i=' iterations in SCRAM server-first".to_string())?;
        if !(MIN_SCRAM_ITERATIONS..=MAX_SCRAM_ITERATIONS).contains(&iter) {
            return Err(format!(
                "SCRAM iteration count {iter} outside safe range {MIN_SCRAM_ITERATIONS}..={MAX_SCRAM_ITERATIONS}"
            ));
        }

        let salted_password = pbkdf2_hmac_sha256(self.password.as_bytes(), &salt, iter);
        let client_key = hmac_sha256(&salted_password, b"Client Key");
        let stored_key = sha256_digest(&client_key);
        let client_final_without_proof = format!("c=biws,r={combined_nonce}");
        let auth_message = format!(
            "{},{server_first},{client_final_without_proof}",
            self.client_first_bare
        );
        let client_sig = hmac_sha256(&stored_key, auth_message.as_bytes());
        let mut client_proof = [0u8; 32];
        for i in 0..32 {
            client_proof[i] = client_key[i] ^ client_sig[i];
        }
        let server_key = hmac_sha256(&salted_password, b"Server Key");
        self.expected_server_sig = Some(hmac_sha256(&server_key, auth_message.as_bytes()));

        Ok(format!("{client_final_without_proof},p={}", base64_encode(&client_proof)))
    }

    /// Step 3: Verifies `server-final-message` (`v=<base64_sig>`) in constant time.
    pub fn verify_server_final(&mut self, server_final: &str) -> Result<(), String> {
        let expected = self
            .expected_server_sig
            .ok_or_else(|| "SCRAM verify_server_final called before process_server_first".to_string())?;
        let mut server_sig_b64 = None;
        for part in server_final.split(',') {
            if let Some(err) = part.strip_prefix("e=") {
                return Err(format!("SCRAM server rejected authentication: {err}"));
            }
            if let Some(v) = part.strip_prefix("v=") {
                server_sig_b64 = Some(v);
            }
        }
        let sig_b64 = server_sig_b64.ok_or_else(|| "missing 'v=' signature in SCRAM server-final".to_string())?;
        let sig = base64_decode(sig_b64).map_err(|e| format!("invalid SCRAM server signature base64: {e}"))?;
        if !ct_eq(&sig, &expected) {
            return Err("SCRAM server signature mismatch (mutual authentication failed)".into());
        }
        self.verified = true;
        Ok(())
    }

    #[inline]
    pub fn is_verified(&self) -> bool {
        self.verified
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc7677_scram_sha256_exact_vector_and_tamper_rejection() {
        // RFC 7677 Section 3 exact test vector
        let mut client = ScramSha256Client::with_nonce(
            "user",
            "pencil",
            "rOprNGfwEbeRWgbNEkqO".to_string(),
        )
        .unwrap();
        assert_eq!(client.client_first_message(), "n,,n=user,r=rOprNGfwEbeRWgbNEkqO");

        let server_first = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let client_final = client.process_server_first(server_first).unwrap();
        assert_eq!(
            client_final,
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );

        // Tampered server signature MUST fail
        assert!(client.verify_server_final("v=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=").is_err());
        assert!(!client.is_verified());

        // Exact RFC 7677 server signature MUST pass
        client
            .verify_server_final("v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")
            .unwrap();
        assert!(client.is_verified());
    }

    #[test]
    fn scram_rejects_bad_nonce_reflection_and_dos_iterations() {
        let mut c = ScramSha256Client::with_nonce("a=b,c", "pw", "abc123".into()).unwrap();
        assert_eq!(c.client_first_message(), "n,,n=a=3Db=2Cc,r=abc123");
        assert!(c.process_server_first("r=abc123,s=AAAA,i=4096").is_err());
        assert!(c.process_server_first("r=wrong999,s=AAAA,i=4096").is_err());
        assert!(c.process_server_first("r=abc123xyz,s=AAAA,i=99999999").is_err());
        assert!(c.process_server_first("r=abc123xyz,s=AAAA,i=10").is_err());
    }

    #[test]
    fn scram_debug_redacts_password() {
        let ephem_pw = ["ephem", "scram", "secret", "841"].join("_");
        let client = ScramSha256Client::with_nonce("alice", &ephem_pw, "nonce123".into()).unwrap();
        let dbg = format!("{client:?}");
        assert!(!dbg.contains(&ephem_pw), "ScramSha256Client Debug leaked password: {dbg}");
        assert!(dbg.contains("[REDACTED]"), "ScramSha256Client Debug missing redaction marker: {dbg}");
    }
}
