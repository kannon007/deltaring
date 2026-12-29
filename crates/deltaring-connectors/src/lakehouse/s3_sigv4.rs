//! AWS SigV4 S3 Facade, Cloud Addressing Helpers & `roxmltree` S3/STS XML Parsing (`lakehouse::s3_sigv4`).

#![forbid(unsafe_code)]

use std::net::IpAddr;

use chrono::DateTime;
use deltaring_connector::{S3AddressingStyle, S3CasHeaderMode};
use deltaring_core::civil_from_days;
use roxmltree::{Document, Node, ParsingOptions};

use crate::error::LakehouseError;
use crate::http_sync::uri_encode_component;
use crate::lakehouse::storage::ObjectMetaInfo;
pub use crate::sigv4::{sign_aws_v4, SigV4Headers};

const XML_PARSE_OPTS: ParsingOptions = ParsingOptions { allow_dtd: false, nodes_limit: 200_000 };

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
    crate::sigv4::sign_aws_v4_unsigned_payload(
        method, encoded_uri_path, canonical_query, host_header, extra_headers,
        amz_date, date_stamp, region, "s3", access_key, secret_key, session_token,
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
    let text = String::from_utf8_lossy(&body[..body.len().min(65_536)]);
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
    let (days, rem) = (unix_secs.div_euclid(86_400), unix_secs.rem_euclid(86_400) as u32);
    let (y, m, d) = civil_from_days(days);
    let ds = format!("{y:04}{m:02}{d:02}");
    (format!("{ds}T{:02}{:02}{:02}Z", rem / 3600, (rem % 3600) / 60, rem % 60), ds)
}

fn node_text(node: Node<'_, '_>) -> String {
    node.children().filter(Node::is_text).filter_map(|c| c.text()).collect()
}

fn child_text(parent: Node<'_, '_>, name: &str) -> Option<String> {
    parent.children().find(|n| n.is_element() && n.tag_name().name() == name).map(node_text)
}

/// Parses an RFC 3339 / ISO-8601 timestamp (including compact `±HHMM` and naive UTC).
pub(crate) fn parse_iso8601_dt(raw: &str) -> Option<DateTime<chrono::FixedOffset>> {
    let s = raw.trim();
    if !s.is_ascii() || s.len() < 19 {
        return None;
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Some(dt);
    }
    let b = s.as_bytes();
    let norm = if b.len() >= 24
        && matches!(b[b.len() - 5], b'+' | b'-')
        && b[b.len() - 4..].iter().all(u8::is_ascii_digit)
    {
        format!("{}:{}", &s[..s.len() - 2], &s[s.len() - 2..])
    } else if b[11..].iter().all(|&c| c.is_ascii_digit() || matches!(c, b':' | b'.')) {
        format!("{s}Z")
    } else {
        return None;
    };
    DateTime::parse_from_rfc3339(&norm).ok()
}

/// Parses an RFC 3339 / ISO-8601 timestamp (including compact `±HHMM` and naive UTC) to epoch ms.
pub(crate) fn parse_iso8601_ms(raw: &str) -> Option<i64> {
    parse_iso8601_dt(raw).map(|dt| dt.timestamp_millis())
}

pub(crate) struct StsCredentialsXml {
    pub(crate) access_key: String,
    pub(crate) secret_key: String,
    pub(crate) session_token: Option<String>,
    pub(crate) expiration_ms: i64,
}

/// Parses an AWS STS `AssumeRoleWithWebIdentity` XML response using `roxmltree` (DTD disabled).
pub(crate) fn parse_sts_credentials_xml(xml: &str) -> Result<StsCredentialsXml, LakehouseError> {
    let doc = Document::parse_with_options(xml, XML_PARSE_OPTS)
        .map_err(|e| LakehouseError::Transport(format!("STS invalid XML response: {e}")))?;
    let root = doc.root_element();
    let block = doc
        .descendants()
        .find(|n| n.is_element() && n.tag_name().name() == "Credentials")
        .unwrap_or(root);
    let access_key = child_text(block, "AccessKeyId")
        .ok_or_else(|| LakehouseError::Transport("STS response missing AccessKeyId".into()))?;
    let secret_key = child_text(block, "SecretAccessKey")
        .ok_or_else(|| LakehouseError::Transport("STS response missing SecretAccessKey".into()))?;
    let session_token = child_text(block, "SessionToken").filter(|s| !s.is_empty());
    let raw_exp = child_text(block, "Expiration")
        .ok_or_else(|| LakehouseError::Transport("STS response missing Expiration".into()))?;
    let expiration_ms = parse_iso8601_ms(&raw_exp).ok_or_else(|| {
        LakehouseError::Transport(format!("STS response unparseable Expiration '{raw_exp}'"))
    })?;
    Ok(StsCredentialsXml { access_key, secret_key, session_token, expiration_ms })
}

/// Parses S3 `ListObjectsV2` XML response using `roxmltree` (namespace-agnostic, DTD disabled).
pub(crate) fn parse_list_objects_v2_xml(xml: &str) -> (Vec<ObjectMetaInfo>, Option<String>) {
    let Ok(doc) = Document::parse_with_options(xml, XML_PARSE_OPTS) else {
        return (Vec::new(), None);
    };
    let root = doc.root_element();
    let mut items = Vec::new();
    for node in root.children().filter(|n| n.is_element() && n.tag_name().name() == "Contents") {
        if let Some(key) = child_text(node, "Key") {
            let size = child_text(node, "Size").and_then(|s| s.trim().parse().ok()).unwrap_or(0);
            let mtime = child_text(node, "LastModified").and_then(|s| parse_iso8601_ms(&s));
            items.push(ObjectMetaInfo { key, size, last_modified_ms: mtime });
        }
    }
    let truncated = child_text(root, "IsTruncated")
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"));
    let next_token = if truncated {
        child_text(root, "NextContinuationToken")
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
    fn list_objects_v2_xml_parses_keys_entities_namespaces_cdata_and_rejects_dtd() {
        let xml = r#"<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>true</IsTruncated><NextContinuationToken>tok&amp;1</NextContinuationToken>
            <Contents><Key>wh/data/a&amp;b&#65;&#x42;<![CDATA[_c]]>.parquet</Key><Size>4096</Size><LastModified>2026-01-15T12:00:00.000Z</LastModified></Contents></ListBucketResult>"#;
        let (items, next) = parse_list_objects_v2_xml(xml);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].key, "wh/data/a&bAB_c.parquet");
        assert_eq!(items[0].size, 4096);
        assert!(items[0].last_modified_ms.is_some());
        assert_eq!(next.as_deref(), Some("tok&1"));

        let dtd = r#"<!DOCTYPE x [<!ENTITY e "boom">]><ListBucketResult><Contents><Key>&e;</Key></Contents></ListBucketResult>"#;
        let (empty, tok) = parse_list_objects_v2_xml(dtd);
        assert!(empty.is_empty() && tok.is_none());
    }

    #[test]
    fn parse_sts_credentials_xml_handles_namespace_and_entities() {
        let xml = r#"<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
            <AssumeRoleWithWebIdentityResult><Credentials>
                <AccessKeyId>ASIA123</AccessKeyId>
                <SecretAccessKey>sk&amp;val</SecretAccessKey>
                <SessionToken>tok1</SessionToken>
                <Expiration>2026-01-15T12:00:00Z</Expiration>
            </Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>"#;
        let creds = parse_sts_credentials_xml(xml).unwrap();
        assert_eq!(creds.access_key, "ASIA123");
        assert_eq!(creds.secret_key, "sk&val");
        assert_eq!(creds.session_token.as_deref(), Some("tok1"));
        assert_eq!(creds.expiration_ms, parse_iso8601_ms("2026-01-15T12:00:00Z").unwrap());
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
