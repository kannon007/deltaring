//! URL Sanitization & Auth/Query Secret Scrubbing for Schema Registry (`formats::sr_scrub`).

use deltaring_connector::{SchemaRegistryAuthMode, SchemaRegistryConfig};

use crate::auth_crypto::base64_encode;
use crate::auth_jwt::{sanitize_http_error_snippet, scrub_error_text};
use crate::http_sync::{parse_http_url, HttpAuth};

/// Strips userinfo (`user:pass@`), query string (`?token=...`), and fragment from a URL for safe logs/errors.
pub(super) fn sanitize_sr_url(raw: &str) -> String {
    match parse_http_url(raw) {
        Ok(p) => {
            let host_clean = p
                .host_header
                .rsplit_once('@')
                .map_or(p.host_header.as_str(), |(_, h)| h);
            let path_only = p
                .path_and_query
                .split_once('?')
                .map_or(p.path_and_query.as_str(), |(path, _)| path);
            let trimmed_path = path_only.trim_end_matches('/');
            format!("{}://{}{}", p.scheme.as_str(), host_clean, trimmed_path)
        }
        Err(_) => "<invalid-url>".to_string(),
    }
}

/// Collects auth secrets (password, Basic base64, Bearer token) and URL userinfo/query secrets.
pub(super) fn collect_sr_secrets(urls: &[String], auth: &HttpAuth) -> Vec<String> {
    let mut secrets = Vec::new();
    match auth {
        HttpAuth::None => {}
        HttpAuth::Basic { user, password } => {
            if !password.is_empty() {
                secrets.push(password.clone());
                if !user.is_empty() {
                    secrets.push(format!("{user}:{password}"));
                }
                secrets.push(base64_encode(format!("{user}:{password}").as_bytes()));
            }
        }
        HttpAuth::Bearer(tok) => {
            if !tok.is_empty() {
                secrets.push(tok.clone());
                let trimmed = tok.trim();
                if !trimmed.is_empty() && trimmed != tok {
                    secrets.push(trimmed.to_string());
                }
            }
        }
    }
    for u in urls {
        push_url_secrets(u, &mut secrets);
    }
    secrets.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    secrets.dedup();
    secrets
}

/// Collects secrets directly from [`SchemaRegistryConfig`] before a client is constructed.
pub(super) fn collect_sr_secrets_from_config(cfg: &SchemaRegistryConfig) -> Vec<String> {
    let auth = match cfg.auth_mode {
        SchemaRegistryAuthMode::None => HttpAuth::None,
        SchemaRegistryAuthMode::Basic => HttpAuth::Basic {
            user: cfg.user.clone().unwrap_or_default(),
            password: cfg
                .password
                .as_ref()
                .map_or_else(String::new, |p| p.as_str().to_string()),
        },
        SchemaRegistryAuthMode::Bearer => HttpAuth::Bearer(
            cfg.token
                .as_ref()
                .map_or_else(String::new, |t| t.as_str().to_string()),
        ),
    };
    collect_sr_secrets(&cfg.urls, &auth)
}

pub(super) fn scrub_sr_text(text: String, secrets: &[String]) -> String {
    if secrets.is_empty() {
        return text;
    }
    let refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
    scrub_error_text(text, &refs)
}

pub(super) fn scrub_sr_body_snippet(body: &[u8], secrets: &[String]) -> String {
    let refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
    sanitize_http_error_snippet(body, &refs)
}

fn push_url_secrets(raw: &str, secrets: &mut Vec<String>) {
    let t = raw.trim();
    if t.is_empty() {
        return;
    }
    let after_scheme = t.split_once("://").map_or(t, |(_, r)| r);
    let authority = after_scheme.split(['/', '?', '#']).next().unwrap_or("");
    let has_userinfo = authority.contains('@');
    let query = t
        .split_once('?')
        .map(|(_, q)| q.split_once('#').map_or(q, |(qq, _)| qq));
    if has_userinfo || query.is_some() {
        secrets.push(t.to_string());
    }
    if let Some((userinfo, _)) = authority.rsplit_once('@') {
        if !userinfo.is_empty() {
            secrets.push(format!("{userinfo}@"));
            secrets.push(userinfo.to_string());
            secrets.push(base64_encode(userinfo.as_bytes()));
            if let Some((_, pw)) = userinfo.split_once(':') {
                if !pw.is_empty() {
                    secrets.push(pw.to_string());
                }
            }
        }
    }
    if let Some(q) = query {
        if !q.is_empty() {
            secrets.push(format!("?{q}"));
            for pair in q.split('&') {
                if let Some((k, v)) = pair.split_once('=') {
                    if !v.is_empty() {
                        secrets.push(pair.to_string());
                        let kl = k.to_ascii_lowercase();
                        let looks_secret = kl.contains("token")
                            || kl.contains("key")
                            || kl.contains("secret")
                            || kl.contains("pass")
                            || kl.contains("auth")
                            || kl.contains("sig")
                            || kl.contains("pwd")
                            || kl.contains("cred");
                        if looks_secret || v.len() >= 4 {
                            secrets.push(v.to_string());
                        }
                    }
                }
            }
        }
    }
}
