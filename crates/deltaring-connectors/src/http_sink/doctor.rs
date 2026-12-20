//! Live Doctor Preflight Probes for Generic HTTP / Webhook Bulk Sinks (`http_sink::doctor`).
//!
//! Validates URL/TLS configuration, probes `health_url` (or `url`) via `HEAD` (falling back to
//! `OPTIONS` on `405 Method Not Allowed`), verifies auth headers and TLS handshakes, and scrubs
//! all credentials and custom header values from every reported check.

#![forbid(unsafe_code)]

use std::time::Duration;

use deltaring_connector::{
    build_ureq_agent, DoctorCheck, HttpSinkAuthMode, HttpSinkBodyFormat, HttpSinkConfig,
    HttpSinkMethod,
};

use crate::http_sync::{parse_http_url, read_ureq_response, HttpMethod, HttpResponse};

use super::codec::sign_hmac_sha256_header;
use super::{body_snippet, build_sync_http_client, sanitize_url_for_log, ResolvedHttpMeta};

const DOCTOR_MAX_RESPONSE_BYTES: usize = 64 * 1024;

pub fn check_http_sink(
    cfg: &HttpSinkConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let meta = match ResolvedHttpMeta::from_config(cfg) {
        Ok(m) => m,
        Err(e) => {
            checks.push(DoctorCheck::fail(
                "sink.http.config",
                scrub(e.to_string()),
                Some("Verify sink.http url, health_url, auth_mode credentials, headers, and TLS settings.".into()),
            ));
            return;
        }
    };
    let clean = |s: String| scrub(meta.scrub(s));

    let client = match build_sync_http_client(cfg) {
        Ok(c) => c,
        Err(e) => {
            checks.push(DoctorCheck::fail(
                "sink.http.config",
                clean(e.to_string()),
                Some("Verify sink.http TLS CA/mTLS certificate paths and timeout configuration.".into()),
            ));
            return;
        }
    };

    let probe_url = cfg
        .health_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| cfg.url.trim());
    let safe_probe_url = clean(sanitize_url_for_log(probe_url));
    let safe_ingest_url = clean(sanitize_url_for_log(&cfg.url));

    checks.push(DoctorCheck::pass(
        "sink.http.config",
        clean(format!(
            "valid {} {} (format={}, auth={}, workers={})",
            method_label(cfg.method),
            safe_ingest_url,
            format_label(cfg.body_format),
            auth_label(cfg.auth_mode),
            cfg.parallel_workers,
        )),
    ));

    // Attach auth + custom headers (skipping Content-Type for empty-body HEAD/OPTIONS probes).
    let hmac_sig = meta
        .hmac_secret
        .as_deref()
        .map(|sec| sign_hmac_sha256_header(sec, b""));
    let mut hdrs: Vec<(&str, &str)> = Vec::with_capacity(meta.base_headers.len() + 1);
    for (k, v) in &meta.base_headers {
        if !k.eq_ignore_ascii_case("content-type") {
            hdrs.push((k.as_str(), v.as_str()));
        }
    }
    if let (Some(ref h), Some(ref sig)) = (&meta.hmac_header, &hmac_sig) {
        hdrs.push((h.as_str(), sig.as_str()));
    }

    let head_res = client.send(HttpMethod::Head, probe_url, &meta.auth, &hdrs, b"");
    let (used_method, final_res) = match head_res {
        Ok(resp) if resp.status == 405 => (
            "OPTIONS (HEAD 405 fallback)",
            send_options_probe(cfg, probe_url, &meta, &hdrs),
        ),
        other => ("HEAD", other.map_err(|e| e.to_string())),
    };

    match final_res {
        Ok(resp) if (200..300).contains(&resp.status) => {
            checks.push(DoctorCheck::pass(
                "sink.http.endpoint",
                clean(format!(
                    "{used_method} {safe_probe_url} -> HTTP {} (TLS & auth verified)",
                    resp.status
                )),
            ));
        }
        Ok(resp) if matches!(resp.status, 401 | 403) => {
            checks.push(DoctorCheck::fail(
                "sink.http.endpoint",
                clean(format!(
                    "{used_method} {safe_probe_url} authentication/authorization rejected (HTTP {}): {}",
                    resp.status,
                    body_snippet(&resp.body)
                )),
                Some("Verify sink.http auth_mode credentials, API key, HMAC secret, or custom auth headers.".into()),
            ));
        }
        Ok(resp) if resp.status == 405 => {
            checks.push(DoctorCheck::warn(
                "sink.http.endpoint",
                clean(format!(
                    "endpoint {safe_probe_url} reachable over HTTP/TLS, but HEAD and OPTIONS both returned HTTP 405"
                )),
                Some("Configure sink.http.health_url pointing to a HEAD/OPTIONS-compatible health endpoint.".into()),
            ));
        }
        Ok(resp) => {
            checks.push(DoctorCheck::fail(
                "sink.http.endpoint",
                clean(format!(
                    "{used_method} {safe_probe_url} returned HTTP {}: {}",
                    resp.status,
                    body_snippet(&resp.body)
                )),
                Some("Verify sink.http url/health_url path and upstream service health.".into()),
            ));
        }
        Err(e) => {
            checks.push(DoctorCheck::fail(
                "sink.http.endpoint",
                clean(format!("{used_method} {safe_probe_url} failed: {e}")),
                Some("Verify network connectivity, DNS resolution, endpoint URL, and TLS CA/mTLS certificates.".into()),
            ));
        }
    }

    match meta.idempotency_header.as_deref() {
        Some(h) => checks.push(DoctorCheck::pass(
            "sink.http.idempotency",
            format!("idempotent replay enabled via header '{h}'"),
        )),
        None if cfg.require_exact_once => checks.push(DoctorCheck::fail(
            "sink.http.idempotency",
            "require_exact_once=true but idempotency_header is unset (delivery is at_least_once)",
            Some("Set sink.http.idempotency_header (for example 'Idempotency-Key').".into()),
        )),
        None => checks.push(DoctorCheck::warn(
            "sink.http.idempotency",
            "idempotency_header is unset; delivery guarantee is at_least_once",
            Some("Set sink.http.idempotency_header (for example 'Idempotency-Key') for idempotent replay.".into()),
        )),
    }
}

fn send_options_probe(
    cfg: &HttpSinkConfig,
    probe_url: &str,
    meta: &ResolvedHttpMeta,
    headers: &[(&str, &str)],
) -> Result<HttpResponse, String> {
    let parsed = parse_http_url(probe_url).map_err(|e| e.to_string())?;
    let normalized = format!(
        "{}://{}{}",
        parsed.scheme.as_str(),
        parsed.host_header,
        parsed.path_and_query
    );
    if let Some(ref tls) = cfg.tls {
        tls.validate_for_http_url("sink.http", &normalized)
            .map_err(|e| e.to_string())?;
    }
    let agent = build_ureq_agent(
        cfg.tls.as_ref(),
        Duration::from_millis(cfg.connect_timeout_ms),
        Duration::from_millis(cfg.io_timeout_ms),
        None,
    )
    .map_err(|e| e.to_string())?;

    let has_auth = headers
        .iter()
        .any(|(k, _)| k.eq_ignore_ascii_case("authorization"));
    let auth_hdr = if has_auth {
        None
    } else {
        meta.auth.to_header_value()
    };

    let mut req = agent.options(&normalized);
    if let Some(ref av) = auth_hdr {
        req = req.header("Authorization", av.as_str());
    }
    for &(k, v) in headers {
        req = req.header(k, v);
    }
    let resp = req.call().map_err(|e| e.to_string())?;
    read_ureq_response(resp, false, DOCTOR_MAX_RESPONSE_BYTES).map_err(|e| e.to_string())
}

fn method_label(m: HttpSinkMethod) -> &'static str {
    match m {
        HttpSinkMethod::Post => "POST",
        HttpSinkMethod::Put => "PUT",
    }
}

fn format_label(f: HttpSinkBodyFormat) -> &'static str {
    match f {
        HttpSinkBodyFormat::JsonArray => "json_array",
        HttpSinkBodyFormat::Ndjson => "ndjson",
        HttpSinkBodyFormat::CdcJson => "cdc_json",
    }
}

fn auth_label(a: HttpSinkAuthMode) -> &'static str {
    match a {
        HttpSinkAuthMode::None => "none",
        HttpSinkAuthMode::Basic => "basic",
        HttpSinkAuthMode::Bearer => "bearer",
        HttpSinkAuthMode::ApiKey => "api_key",
        HttpSinkAuthMode::HmacSha256 => "hmac_sha256",
    }
}
