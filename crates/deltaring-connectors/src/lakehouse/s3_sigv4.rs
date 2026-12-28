//! AWS SigV4 Request Signing, Cloud Addressing Helpers & S3 XML Parsing (`lakehouse::s3_sigv4`).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::net::IpAddr;

use deltaring_connector::{S3AddressingStyle, S3CasHeaderMode};

use crate::auth_crypto::{hex_lower, hmac_sha256, sha256_digest};
use crate::http_sync::uri_encode_component;
use crate::lakehouse::storage::ObjectMetaInfo;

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

/// Computes AWS Signature Version 4 headers specifically for Amazon S3 (`service = "s3"`).
#[allow(clippy::too_many_arguments)]
pub fn sign_s3_v4(
    method: &str, encoded_uri_path: &str, canonical_query: &str, host_header: &str,
    extra_headers: &[(&str, &str)], body: &[u8], amz_date: &str, date_stamp: &str,
    region: &str, access_key: &str, secret_key: &str, session_token: Option<&str>,
) -> SigV4Headers {
    sign_aws_v4(
        method, encoded_uri_path, canonical_query, host_header, extra_headers, body,
        amz_date, date_stamp, region, "s3", access_key, secret_key, session_token,
    )
}

/// Computes AWS S3 SigV4 headers with `x-amz-content-sha256: UNSIGNED-PAYLOAD` (TLS-only).
/// Strictly skips full-buffer SHA-256 over large Parquet uploads on authenticated `https://` links.
#[allow(clippy::too_many_arguments)]
pub fn sign_s3_v4_unsigned_payload(
    method: &str, encoded_uri_path: &str, canonical_query: &str, host_header: &str,
    extra_headers: &[(&str, &str)], amz_date: &str, date_stamp: &str,
    region: &str, access_key: &str, secret_key: &str, session_token: Option<&str>,
) -> SigV4Headers {
    sign_aws_v4_with_payload_hash(
        method, encoded_uri_path, canonical_query, host_header, extra_headers,
        "UNSIGNED-PAYLOAD".into(), amz_date, date_stamp, region, "s3",
        access_key, secret_key, session_token,
    )
}

/// Resolves `S3AddressingStyle::Auto` into concrete `VirtualHosted` vs `Path` based on host.
///
/// Uses `VirtualHosted` for `*.amazonaws.com(.cn)`, `*.aliyuncs.com`, `*.myqcloud.com`;
/// uses `Path` for IP literals, `localhost`, Cloudflare R2, MinIO, SeaweedFS, and custom hosts.
pub fn resolve_s3_addressing_style(style: S3AddressingStyle, host: &str) -> S3AddressingStyle {
    match style {
        S3AddressingStyle::Path => S3AddressingStyle::Path,
        S3AddressingStyle::VirtualHosted => S3AddressingStyle::VirtualHosted,
        S3AddressingStyle::Auto => {
            let h = host.trim().trim_start_matches('[').trim_end_matches(']').to_ascii_lowercase();
            if h.is_empty() || h == "localhost" || h.parse::<IpAddr>().is_ok() {
                return S3AddressingStyle::Path;
            }
            if h.ends_with(".amazonaws.com")
                || h == "amazonaws.com"
                || h.ends_with(".amazonaws.com.cn")
                || h.ends_with(".aliyuncs.com")
                || h.ends_with(".myqcloud.com")
            {
                S3AddressingStyle::VirtualHosted
            } else {
                S3AddressingStyle::Path
            }
        }
    }
}

/// Resolves `S3CasHeaderMode::Auto` into `OssForbidOverwrite` for Aliyun OSS (`*.aliyuncs.com`),
/// or standard `IfNoneMatch` for AWS S3, Tencent COS, R2, MinIO, and SeaweedFS.
pub fn resolve_s3_cas_header_mode(mode: S3CasHeaderMode, host: &str) -> S3CasHeaderMode {
    match mode {
        S3CasHeaderMode::IfNoneMatch => S3CasHeaderMode::IfNoneMatch,
        S3CasHeaderMode::OssForbidOverwrite => S3CasHeaderMode::OssForbidOverwrite,
        S3CasHeaderMode::Auto => {
            if host.trim().to_ascii_lowercase().ends_with(".aliyuncs.com") {
                S3CasHeaderMode::OssForbidOverwrite
            } else {
                S3CasHeaderMode::IfNoneMatch
            }
        }
    }
}

/// Returns the `(header_name, header_value)` pair for conditional `put_if_absent` CAS writes.
pub fn cas_header_pair(mode: S3CasHeaderMode) -> (&'static str, &'static str) {
    match mode {
        S3CasHeaderMode::OssForbidOverwrite => ("x-oss-forbid-overwrite", "true"),
        S3CasHeaderMode::IfNoneMatch | S3CasHeaderMode::Auto => ("If-None-Match", "*"),
    }
}

/// Detects AWS/OSS/MinIO expired STS security-token responses eligible for single credential refresh.
pub(crate) fn is_expired_token_response(status: u16, body: &[u8]) -> bool {
    if !matches!(status, 400 | 403) {
        return false;
    }
    let head = &body[..body.len().min(65_536)];
    let text = String::from_utf8_lossy(head);
    text.contains("ExpiredToken")
        || text.contains("TokenRefreshRequired")
        || text.contains("InvalidToken")
        || text.contains("SecurityToken.Expired")
}

/// Encodes and lexicographically sorts query parameters into AWS SigV4 canonical query form.
pub(crate) fn canonical_query_string(query_params: &[(&str, &str)]) -> String {
    let mut sorted_q: Vec<(String, String)> = query_params
        .iter()
        .map(|(k, v)| (uri_encode_component(k), uri_encode_component(v)))
        .collect();
    sorted_q.sort();
    sorted_q.into_iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("&")
}

pub(crate) fn format_amz_date(unix_secs: i64) -> (String, String) {
    let days = unix_secs.div_euclid(86_400);
    let rem = unix_secs.rem_euclid(86_400) as u32;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    let y = yoe as i64 + era * 400 + i64::from(m <= 2);
    let (hh, mm, ss) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let ds = format!("{y:04}{m:02}{d:02}");
    let full = format!("{ds}T{hh:02}{mm:02}{ss:02}Z");
    (full, ds)
}

pub(crate) fn xml_unescape(s: &str) -> String {
    if !s.contains('&') {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        let after = &rest[amp + 1..];
        let mut decoded = None;
        if let Some(semi) = after.find(';') {
            if semi <= 12 {
                let ent = &after[..semi];
                decoded = match ent {
                    "lt" => Some('<'),
                    "gt" => Some('>'),
                    "quot" => Some('"'),
                    "apos" => Some('\''),
                    "amp" => Some('&'),
                    _ if ent.starts_with("#x") || ent.starts_with("#X") => {
                        u32::from_str_radix(&ent[2..], 16).ok().and_then(char::from_u32)
                    }
                    _ if ent.starts_with('#') => {
                        ent[1..].parse::<u32>().ok().and_then(char::from_u32)
                    }
                    _ => None,
                };
                if let Some(ch) = decoded {
                    out.push(ch);
                    rest = &after[semi + 1..];
                    continue;
                }
            }
        }
        if decoded.is_none() {
            out.push('&');
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

pub(crate) fn extract_xml_tag<'a>(xml: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)?;
    Some(&xml[start..start + end])
}

fn days_in_month(y: i64, m: u32) -> u32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

pub(crate) fn parse_iso8601_ms(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if !s.is_ascii() { return None; }
    let b = s.as_bytes();
    if s.len() < 19
        || b.get(4) != Some(&b'-')
        || b.get(7) != Some(&b'-')
        || !matches!(b.get(10), Some(b'T' | b't' | b' '))
        || b.get(13) != Some(&b':')
        || b.get(16) != Some(&b':')
    {
        return None;
    }
    let y: i64 = s.get(0..4)?.parse().ok()?;
    let m: u32 = s.get(5..7)?.parse().ok()?;
    let d: u32 = s.get(8..10)?.parse().ok()?;
    let hh: i64 = s.get(11..13)?.parse().ok()?;
    let mm: i64 = s.get(14..16)?.parse().ok()?;
    let ss: i64 = s.get(17..19)?.parse().ok()?;
    if !(1..=12).contains(&m) || d == 0 || d > days_in_month(y, m) || hh >= 24 || mm >= 60 || ss > 60 {
        return None;
    }
    let mut rest = &s[19..];
    let mut ms: i64 = 0;
    if let Some(after_dot) = rest.strip_prefix('.') {
        let digits_len = after_dot.bytes().take_while(u8::is_ascii_digit).count();
        if digits_len == 0 {
            return None;
        }
        let frac = &after_dot[..digits_len];
        let mut mul = 100i64;
        for ch in frac.bytes().take(3) {
            ms += i64::from(ch - b'0') * mul;
            mul /= 10;
        }
        rest = &after_dot[digits_len..];
    }
    let tz_offset_secs: i64 = if rest.is_empty() || rest == "Z" || rest == "z" {
        0
    } else {
        let sign = rest.as_bytes().first().and_then(|&c| match c {
            b'+' => Some(1i64),
            b'-' => Some(-1i64),
            _ => None,
        })?;
        let off = &rest[1..];
        if !off.is_ascii() { return None; }
        let (tz_h_str, tz_m_str) = if off.len() == 5 && off.as_bytes()[2] == b':' {
            (&off[0..2], &off[3..5])
        } else if off.len() == 4 {
            (&off[0..2], &off[2..4])
        } else {
            return None;
        };
        let tz_h: i64 = tz_h_str.parse().ok()?;
        let tz_m: i64 = tz_m_str.parse().ok()?;
        if tz_h > 23 || tz_m > 59 {
            return None;
        }
        sign * (tz_h * 3600 + tz_m * 60)
    };
    let y_adj = y - i64::from(m <= 2);
    let era = y_adj.div_euclid(400);
    let yoe = y_adj.rem_euclid(400) as u64;
    let mp = if m > 2 { m - 3 } else { m + 9 } as u64;
    let doy = (153 * mp + 2) / 5 + u64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe as i64 - 719_468;
    let utc_secs = days * 86_400 + hh * 3600 + mm * 60 + ss - tz_offset_secs;
    utc_secs.checked_mul(1000)?.checked_add(ms)
}

pub(crate) fn parse_list_objects_v2_xml(xml: &str) -> (Vec<ObjectMetaInfo>, Option<String>) {
    let mut items = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find("<Contents>") {
        let after = &rest[start + 10..];
        let Some(end) = after.find("</Contents>") else { break };
        let chunk = &after[..end];
        if let Some(key) = extract_xml_tag(chunk, "Key") {
            let size = extract_xml_tag(chunk, "Size").and_then(|s| s.trim().parse().ok()).unwrap_or(0);
            let mtime = extract_xml_tag(chunk, "LastModified").and_then(parse_iso8601_ms);
            items.push(ObjectMetaInfo {
                key: xml_unescape(key),
                size,
                last_modified_ms: mtime,
            });
        }
        rest = &after[end + 11..];
    }
    let truncated = extract_xml_tag(xml, "IsTruncated")
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"));
    let next_token = if truncated {
        extract_xml_tag(xml, "NextContinuationToken").map(xml_unescape)
    } else {
        None
    };
    (items, next_token)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sigv4_includes_lowercase_if_none_match_and_general_service() {
        let sig = sign_s3_v4(
            "PUT",
            "/bucket/metadata/v2.metadata.json",
            "",
            "127.0.0.1:8333",
            &[("If-None-Match", "*")],
            b"{\"v\":2}",
            "20261213T073000Z",
            "20261213",
            "us-east-1",
            "AKIAEXAMPLE",
            "SECRETKEY123",
            None,
        );
        assert_eq!(sig.signed_headers, "host;if-none-match;x-amz-content-sha256;x-amz-date");
        assert!(sig.canonical_headers.contains("if-none-match:*\n"));
        assert!(sig.authorization.contains("/us-east-1/s3/aws4_request"));

        let glue = sign_aws_v4(
            "GET",
            "/iceberg/v1/config",
            "warehouse=123456789012",
            "glue.us-east-1.amazonaws.com",
            &[("Accept", "application/json")],
            b"",
            "20261220T080000Z",
            "20261220",
            "us-east-1",
            "glue",
            "ASIAEXAMPLE",
            "SECRETKEY123",
            Some("TOK_SESSION"),
        );
        assert_eq!(
            glue.signed_headers,
            "accept;host;x-amz-content-sha256;x-amz-date;x-amz-security-token"
        );
        assert!(glue.authorization.contains("/us-east-1/glue/aws4_request"));
    }

    #[test]
    fn list_objects_v2_xml_parses_keys_sizes_and_pagination() {
        let xml = "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>tok1</NextContinuationToken>\
            <Contents><Key>wh/data/a&amp;b.parquet</Key><Size>4096</Size><LastModified>2026-01-15T12:00:00.000Z</LastModified></Contents></ListBucketResult>";
        let (items, next) = parse_list_objects_v2_xml(xml);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].key, "wh/data/a&b.parquet");
        assert_eq!(items[0].size, 4096);
        assert!(items[0].last_modified_ms.is_some());
        assert_eq!(next.as_deref(), Some("tok1"));
    }

    #[test]
    fn xml_unescape_handles_amp_last_and_numeric_entities() {
        assert_eq!(xml_unescape("&amp;lt;tag&amp;gt;"), "&lt;tag&gt;");
        assert_eq!(xml_unescape("a&amp;b&lt;c&gt;&quot;d&quot;&apos;e&apos;"), "a&b<c>\"d\"'e'");
        assert_eq!(xml_unescape("&#65;&#x42;&#X43;"), "ABC");
        assert_eq!(xml_unescape("&#38;lt;"), "&lt;");
        assert_eq!(xml_unescape("&amp;#65;"), "&#65;");
        assert_eq!(xml_unescape("literal & unknown &foo;"), "literal & unknown &foo;");
    }

    #[test]
    fn parse_iso8601_ms_handles_tz_offsets_fractional_and_rejects_bad() {
        let utc = parse_iso8601_ms("2026-01-15T12:00:00Z").unwrap();
        assert_eq!(parse_iso8601_ms("2026-01-15T20:00:00+08:00"), Some(utc));
        assert_eq!(parse_iso8601_ms("2026-01-15T07:00:00-05:00"), Some(utc));
        assert_eq!(parse_iso8601_ms("2026-01-15T20:00:00+0800"), Some(utc));
        assert_eq!(parse_iso8601_ms("2026-01-15T12:00:00.25Z"), Some(utc + 250));
        assert_eq!(parse_iso8601_ms("2026-02-30T12:00:00Z"), None);
        assert_eq!(parse_iso8601_ms("2026-01-15T12:00:00+25:00"), None);
        assert_eq!(parse_iso8601_ms("2026-01-15T12:00:00Zextra"), None);
        assert_eq!(parse_iso8601_ms("not-a-timestamp"), None);
        // Multi-byte UTF-8 timezone strings must return None without char-boundary panics
        assert_eq!(parse_iso8601_ms("2026-01-01T00:00:00+a\u{00e9}a"), None);
        assert_eq!(parse_iso8601_ms("2026-01-01T00:00:00+\u{00e9}:00"), None);
        assert_eq!(parse_iso8601_ms("2026-01-01T00:00:00+00:\u{00e9}"), None);
        assert_eq!(parse_iso8601_ms("2026-01-01T00:00:00-\u{00e9}a:b"), None);
    }

    #[test]
    fn sigv4_unsigned_payload_signs_literal_unsigned_payload_header_and_canonical_hash() {
        let u = sign_s3_v4_unsigned_payload(
            "PUT",
            "/bucket/data/part.parquet",
            "",
            "bucket.s3.us-east-1.amazonaws.com",
            &[],
            "20261225T060000Z",
            "20261225",
            "us-east-1",
            "AKIAEXAMPLE",
            "SECRETKEY123",
            None,
        );
        assert_eq!(u.payload_hash, "UNSIGNED-PAYLOAD");
        assert!(u.canonical_headers.contains("x-amz-content-sha256:UNSIGNED-PAYLOAD\n"));
        assert_eq!(u.signed_headers, "host;x-amz-content-sha256;x-amz-date");
        assert!(u.authorization.starts_with("AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20261225/us-east-1/s3/aws4_request"));

        let h = sign_s3_v4(
            "PUT",
            "/bucket/data/part.parquet",
            "",
            "bucket.s3.us-east-1.amazonaws.com",
            &[],
            b"parquet-bytes",
            "20261225T060000Z",
            "20261225",
            "us-east-1",
            "AKIAEXAMPLE",
            "SECRETKEY123",
            None,
        );
        assert_ne!(u.payload_hash, h.payload_hash);
        assert_ne!(u.authorization, h.authorization);
    }

    #[test]
    fn expired_token_scan_is_bounded_to_64kib() {
        let mut body = vec![b'x'; 70_000];
        body.extend_from_slice(b"ExpiredToken");
        assert!(!is_expired_token_response(403, &body));
        let mut early = b"<Error><Code>ExpiredToken</Code></Error>".to_vec();
        early.resize(70_000, b'y');
        assert!(is_expired_token_response(403, &early));
    }
}
