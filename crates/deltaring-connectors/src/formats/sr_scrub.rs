//! URL Sanitization & Auth/Query Secret Scrubbing for Schema Registry (`formats::sr_scrub`).

use deltaring_connector::{SchemaRegistryAuthMode, SchemaRegistryConfig};

use crate::auth_crypto::base64_encode;
use crate::auth_jwt::{sanitize_http_error_snippet, scrub_error_text};
use crate::http_sync::{collect_url_secrets, HttpAuth};

/// Strips userinfo (`user:pass@`), query string (`?token=...`), and fragment from a URL for safe logs/errors.
pub(super) fn sanitize_sr_url(raw: &str) -> String {
    let t = raw.trim();
    let cand = if t.contains("://") { t.to_string() } else { format!("http://{t}") };
    let Ok(parsed) = url::Url::parse(&cand) else { return "<invalid-url>".to_string() };
    if !matches!(parsed.scheme(), "http" | "https") {
        return "<invalid-url>".to_string();
    }
    let Some(host) = parsed.host_str().filter(|h| !h.is_empty()) else {
        return "<invalid-url>".to_string();
    };
    let port_sfx = parsed.port().map_or_else(String::new, |p| format!(":{p}"));
    format!("{}://{host}{port_sfx}{}", parsed.scheme(), parsed.path().trim_end_matches('/'))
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
        collect_url_secrets(u, &mut secrets);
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

