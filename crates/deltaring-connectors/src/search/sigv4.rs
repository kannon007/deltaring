//! AWS SigV4 Canonical Query & Request Signing Helpers (`search::sigv4`).

#![forbid(unsafe_code)]

use deltaring_core::civil_from_days;
use percent_encoding::{percent_decode_str, percent_encode, AsciiSet, NON_ALPHANUMERIC};

const AWS_UNRESERVED: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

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
    let decoded: Vec<u8> = percent_decode_str(s).collect();
    percent_encode(&decoded, AWS_UNRESERVED).to_string()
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
    let sig = crate::sigv4::sign_aws_v4(
        method, encoded_uri_path, canonical_query, host_header, extra_headers,
        body, amz_date, date_stamp, region, service, access_key, secret_key, session_token,
    );
    (sig.payload_hash, sig.authorization)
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
