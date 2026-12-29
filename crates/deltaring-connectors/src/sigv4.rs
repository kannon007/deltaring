//! Shared Pure Safe-Rust AWS Signature Version 4 Request Signer (`deltaring-connectors::sigv4`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `tokio`, zero `aws-sigv4` / smithy bloat.
//! Shared across `lakehouse` (S3, Glue, S3 Tables) and `search` (AWS OpenSearch / AOSS).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use crate::auth_crypto::{hex_lower, hmac_sha256, sha256_digest};

/// Output of pure Safe-Rust AWS Signature Version 4 signing (exposed for deterministic tests).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SigV4Headers {
    pub payload_hash: String,
    pub canonical_headers: String,
    pub signed_headers: String,
    pub authorization: String,
}

#[allow(clippy::too_many_arguments)]
fn sign_aws_v4_with_payload_hash(
    method: &str,
    encoded_uri_path: &str,
    canonical_query: &str,
    host_header: &str,
    extra_headers: &[(&str, &str)],
    payload_hash: String,
    amz_date: &str,
    date_stamp: &str,
    region: &str,
    service: &str,
    access_key: &str,
    secret_key: &str,
    session_token: Option<&str>,
) -> SigV4Headers {
    let mut canon_map: BTreeMap<String, String> = BTreeMap::new();
    canon_map.insert("host".into(), host_header.trim().to_string());
    canon_map.insert("x-amz-content-sha256".into(), payload_hash.clone());
    canon_map.insert("x-amz-date".into(), amz_date.to_string());
    if let Some(tok) = session_token.map(str::trim).filter(|t| !t.is_empty()) {
        canon_map.insert("x-amz-security-token".into(), tok.to_string());
    }
    for (k, v) in extra_headers {
        let lk = k.trim().to_ascii_lowercase();
        if !matches!(
            lk.as_str(),
            "authorization" | "host" | "x-amz-date" | "x-amz-content-sha256" | "x-amz-security-token"
        ) {
            canon_map.insert(lk, v.trim().to_string());
        }
    }

    let mut canonical_headers = String::new();
    let mut signed_names = Vec::with_capacity(canon_map.len());
    for (k, v) in &canon_map {
        canonical_headers.push_str(k);
        canonical_headers.push(':');
        canonical_headers.push_str(v);
        canonical_headers.push('\n');
        signed_names.push(k.as_str());
    }
    let signed_headers = signed_names.join(";");
    let canonical_request = format!(
        "{method}\n{encoded_uri_path}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let scope = format!("{date_stamp}/{region}/{service}/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex_lower(&sha256_digest(canonical_request.as_bytes()))
    );

    let mut k_secret = Vec::with_capacity(4 + secret_key.len());
    k_secret.extend_from_slice(b"AWS4");
    k_secret.extend_from_slice(secret_key.as_bytes());
    let k_date = hmac_sha256(&k_secret, date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex_lower(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_headers}, Signature={signature}"
    );
    SigV4Headers { payload_hash, canonical_headers, signed_headers, authorization }
}

/// General AWS Signature Version 4 request signer supporting any AWS service (`s3`, `glue`,
/// `s3tables`, `execute-api`, `es`, `aoss`, etc.) and optional STS `session_token`.
#[allow(clippy::too_many_arguments)]
pub fn sign_aws_v4(
    method: &str,
    encoded_uri_path: &str,
    canonical_query: &str,
    host_header: &str,
    extra_headers: &[(&str, &str)],
    body: &[u8],
    amz_date: &str,
    date_stamp: &str,
    region: &str,
    service: &str,
    access_key: &str,
    secret_key: &str,
    session_token: Option<&str>,
) -> SigV4Headers {
    sign_aws_v4_with_payload_hash(
        method, encoded_uri_path, canonical_query, host_header, extra_headers,
        hex_lower(&sha256_digest(body)), amz_date, date_stamp, region, service,
        access_key, secret_key, session_token,
    )
}

/// Computes AWS Signature Version 4 headers with `x-amz-content-sha256: UNSIGNED-PAYLOAD`.
/// Strictly skips full-buffer SHA-256 over large uploads on authenticated `https://` links.
#[cfg(feature = "lakehouse")]
#[allow(clippy::too_many_arguments)]
pub fn sign_aws_v4_unsigned_payload(
    method: &str,
    encoded_uri_path: &str,
    canonical_query: &str,
    host_header: &str,
    extra_headers: &[(&str, &str)],
    amz_date: &str,
    date_stamp: &str,
    region: &str,
    service: &str,
    access_key: &str,
    secret_key: &str,
    session_token: Option<&str>,
) -> SigV4Headers {
    sign_aws_v4_with_payload_hash(
        method, encoded_uri_path, canonical_query, host_header, extra_headers,
        "UNSIGNED-PAYLOAD".into(), amz_date, date_stamp, region, service,
        access_key, secret_key, session_token,
    )
}
