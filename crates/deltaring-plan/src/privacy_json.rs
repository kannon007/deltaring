//! Zero-DOM RFC 8259 JSON path byte-span masker for Commercial C2 (`deltaring-plan`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, bounded recursion
//! (`MAX_JSON_DEPTH = 64`). Reuses [`crate::stdlib_sync::json_scanner::scan_json_object_with`]
//! to validate through EOF, locate matched byte spans, and splice masked values in ONE copy.

#![forbid(unsafe_code)]

use std::borrow::Cow;

use crate::privacy_crypto::DomainHmacKey;
use crate::privacy_eval::apply_scalar_mask_str_with_hk;
use crate::privacy_mask::MaskRuleKind;
use crate::stdlib_sync::json_scanner::scan_json_object_with;

struct MatchedSpan<'a> {
    start: usize,
    end: usize,
    is_string: bool,
    is_null: bool,
    decoded: Cow<'a, str>,
    rule_idx: usize,
}

/// Validates `raw` as an RFC 8259 JSON object and masks every matched dot-separated path in place.
pub(crate) fn mask_json_object_in_place(
    raw: &str,
    paths: &[Vec<&str>],
    kinds: &[&MaskRuleKind],
    hoisted_keys: &[Option<DomainHmacKey>],
    key: &[u8],
    default_domain: &str,
) -> Result<Option<String>, ()> {
    let max_depth = paths.iter().map(Vec::len).max().unwrap_or(0);
    let mut path_stack: Vec<Cow<'_, str>> = Vec::with_capacity(max_depth);
    let mut matched: Vec<usize> = Vec::with_capacity(paths.len());
    let mut spans: Vec<MatchedSpan<'_>> = Vec::new();

    scan_json_object_with(
        raw,
        paths,
        max_depth,
        &mut path_stack,
        &mut matched,
        &mut |hits, start, end, is_string, is_null, decoded| {
            if let Some(&rule_idx) = hits.first() {
                spans.push(MatchedSpan { start, end, is_string, is_null, decoded, rule_idx });
            }
        },
    )?;
    if spans.is_empty() {
        return Ok(None);
    }

    let mut out = String::with_capacity(raw.len() + 64);
    let mut cursor = 0usize;
    for sp in spans {
        if sp.start < cursor || sp.end > raw.len() {
            continue;
        }
        out.push_str(&raw[cursor..sp.start]);
        if sp.is_null {
            out.push_str("null");
        } else {
            let hk = hoisted_keys.get(sp.rule_idx).and_then(|o| o.as_ref());
            emit_masked_json_token(&mut out, &sp, kinds[sp.rule_idx], hk, key, default_domain);
        }
        cursor = sp.end;
    }
    out.push_str(&raw[cursor..]);
    Ok(Some(out))
}

fn emit_masked_json_token(
    out: &mut String,
    sp: &MatchedSpan<'_>,
    kind: &MaskRuleKind,
    hk: Option<&DomainHmacKey>,
    key: &[u8],
    default_domain: &str,
) {
    match kind {
        MaskRuleKind::RedactNull => out.push_str("null"),
        MaskRuleKind::NumericPerturb { max_pct, domain } if !sp.is_string => {
            let owned_hk;
            let key_ref = match hk {
                Some(h) => h,
                None => {
                    owned_hk = DomainHmacKey::new(key, domain.as_deref().unwrap_or(default_domain));
                    &owned_hk
                }
            };
            if let Ok(iv) = sp.decoded.parse::<i64>() {
                out.push_str(&key_ref.perturb_i64(iv, *max_pct).to_string());
            } else if let Some(p) = sp
                .decoded
                .parse::<f64>()
                .ok()
                .and_then(|fv| key_ref.perturb_f64(fv, *max_pct))
            {
                out.push_str(&p.to_string());
            } else {
                out.push_str("null");
            }
        }
        _ => match apply_scalar_mask_str_with_hk(&sp.decoded, kind, hk, key, default_domain) {
            Some(s) => {
                out.push_str(&serde_json::to_string(&s).expect("str json serialization is infallible"));
            }
            None => out.push_str("null"),
        },
    }
}
