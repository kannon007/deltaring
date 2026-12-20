//! AWS SigV4 Canonical Query & Request Signing Helpers (`search::sigv4`).

#![forbid(unsafe_code)]

use deltaring_core::civil_from_days;

pub(super) fn canonical_query_string(raw_query: &str) -> String {
    if raw_query.is_empty() {
        return String::new();
    }
    let mut pairs: Vec<(String, String)> = raw_query
        .split('&')
        .filter(|s| !s.is_empty())
        .map(|p| {
            p.split_once('=').map_or_else(
                || (sigv4_encode_component_once(p), String::new()),
                |(k, v)| (sigv4_encode_component_once(k), sigv4_encode_component_once(v)),
            )
        })
        .collect();
    pairs.sort();
    pairs
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn sigv4_encode_component_once(s: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let (b, mut out, mut i) = (s.as_bytes(), String::with_capacity(s.len()), 0usize);
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let (Some(hi), Some(lo)) = (hex_nibble(b[i + 1]), hex_nibble(b[i + 2])) {
                let byte = (hi << 4) | lo;
                if is_unreserved(byte) {
                    out.push(byte as char);
                } else {
                    out.push('%');
                    out.push(HEX[(byte >> 4) as usize] as char);
                    out.push(HEX[(byte & 0xF) as usize] as char);
                }
                i += 3;
                continue;
            }
        }
        let byte = b[i];
        if is_unreserved(byte) {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 0xF) as usize] as char);
        }
        i += 1;
    }
    out
}

#[inline]
fn is_unreserved(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~')
}

#[inline]
fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

pub(super) fn format_amz_date(unix_secs: i64) -> (String, String) {
    let (days, rem) = (unix_secs.div_euclid(86_400), unix_secs.rem_euclid(86_400) as u32);
    let (y, m, d) = civil_from_days(days);
    let ds = format!("{y:04}{m:02}{d:02}");
    (format!("{ds}T{:02}{:02}{:02}Z", rem / 3600, (rem % 3600) / 60, rem % 60), ds)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn sign_search_sigv4(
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
) -> (String, String) {
    #[cfg(feature = "lakehouse")]
    {
        let sig = crate::lakehouse::s3_sigv4::sign_aws_v4(
            method, encoded_uri_path, canonical_query, host_header, extra_headers,
            body, amz_date, date_stamp, region, service, access_key, secret_key, session_token,
        );
        (sig.payload_hash, sig.authorization)
    }
    #[cfg(not(feature = "lakehouse"))]
    {
        use std::collections::BTreeMap;
        use crate::auth_crypto::{hex_lower, hmac_sha256, sha256_digest};
        let payload_hash = hex_lower(&sha256_digest(body));
        let mut canon = BTreeMap::from([
            ("host".to_string(), host_header.trim().to_string()),
            ("x-amz-content-sha256".to_string(), payload_hash.clone()),
            ("x-amz-date".to_string(), amz_date.to_string()),
        ]);
        if let Some(tok) = session_token.map(str::trim).filter(|t| !t.is_empty()) {
            canon.insert("x-amz-security-token".into(), tok.into());
        }
        for &(k, v) in extra_headers {
            let lk = k.trim().to_ascii_lowercase();
            if !matches!(
                lk.as_str(),
                "authorization" | "host" | "x-amz-date" | "x-amz-content-sha256" | "x-amz-security-token"
            ) {
                canon.insert(lk, v.trim().into());
            }
        }
        let (mut ch, mut sn) = (String::new(), Vec::with_capacity(canon.len()));
        for (k, v) in &canon {
            ch.push_str(k);
            ch.push(':');
            ch.push_str(v);
            ch.push('\n');
            sn.push(k.as_str());
        }
        let sh = sn.join(";");
        let creq = format!("{method}\n{encoded_uri_path}\n{canonical_query}\n{ch}\n{sh}\n{payload_hash}");
        let scope = format!("{date_stamp}/{region}/{service}/aws4_request");
        let sts = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}", hex_lower(&sha256_digest(creq.as_bytes())));
        let k_sec = [b"AWS4".as_slice(), secret_key.as_bytes()].concat();
        let k_sign = hmac_sha256(
            &hmac_sha256(
                &hmac_sha256(&hmac_sha256(&k_sec, date_stamp.as_bytes()), region.as_bytes()),
                service.as_bytes(),
            ),
            b"aws4_request",
        );
        let sig = hex_lower(&hmac_sha256(&k_sign, sts.as_bytes()));
        (payload_hash, format!("AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={sh}, Signature={sig}"))
    }
}

#[cfg(test)]
mod tests {
    use super::canonical_query_string;

    #[test]
    fn canonical_query_string_does_not_double_encode_percent_escapes() {
        assert_eq!(
            canonical_query_string("z=a%20b&a=c%2fd&b=hello world&u=%41~._-&bad=%ZZ"),
            "a=c%2Fd&b=hello%20world&bad=%25ZZ&u=A~._-&z=a%20b"
        );
    }
}
