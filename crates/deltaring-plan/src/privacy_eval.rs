//! Per-Column & Scalar Masking Evaluators for Commercial C2 (`deltaring-plan`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::builder::StringViewBuilder;
use arrow_array::{
    new_null_array, Array, ArrayRef, Decimal128Array, Float64Array, Int32Array, Int64Array,
    LargeStringArray, StringArray, StringViewArray,
};
use arrow_schema::DataType;
use deltaring_core::{CoreError, DeltaBatch, DlqErrorCode, LazyDlqBuilder};

use crate::privacy_crypto::{
    format_hmac_token, hmac_token_i64, mask_bank_card, mask_email, mask_id_card,
    mask_keep_prefix_suffix, mask_phone, perturb_decimal128, perturb_f64, perturb_i64,
};
use crate::privacy_json::mask_json_object_in_place;
use crate::privacy_mask::MaskRuleKind;

/// Applies a non-JSON scalar [`MaskRuleKind`] to a string value, returning `None` for `RedactNull`.
pub(crate) fn apply_scalar_mask_str(
    val: &str,
    kind: &MaskRuleKind,
    key: &[u8],
    default_domain: &str,
) -> Option<String> {
    match kind {
        MaskRuleKind::HmacToken { domain, prefix, hex_len } => {
            let dom = domain.as_deref().unwrap_or(default_domain);
            let pfx = prefix.as_deref().unwrap_or("tok_");
            Some(format_hmac_token(key, dom, val.as_bytes(), pfx, hex_len.unwrap_or(32)))
        }
        MaskRuleKind::HmacInt64 { domain } => {
            let dom = domain.as_deref().unwrap_or(default_domain);
            Some(hmac_token_i64(key, dom, val.as_bytes()).to_string())
        }
        MaskRuleKind::Phone => Some(mask_phone(val)),
        MaskRuleKind::IdCard => Some(mask_id_card(val)),
        MaskRuleKind::BankCard => Some(mask_bank_card(val)),
        MaskRuleKind::Email { hash_local, domain } => {
            let dom = domain.as_deref().unwrap_or(default_domain);
            Some(mask_email(val, key, dom, *hash_local))
        }
        MaskRuleKind::KeepPrefixSuffix { prefix, suffix, mask_char } => {
            Some(mask_keep_prefix_suffix(val, *prefix, *suffix, *mask_char))
        }
        MaskRuleKind::Constant { value } => Some(value.clone()),
        MaskRuleKind::RedactNull => None,
        MaskRuleKind::NumericPerturb { max_pct, domain } => {
            let dom = domain.as_deref().unwrap_or(default_domain);
            val.parse::<f64>()
                .ok()
                .and_then(|v| perturb_f64(v, *max_pct, key, dom))
                .map(|p| p.to_string())
        }
        MaskRuleKind::JsonPaths { .. } => None,
    }
}

fn str_value_at(arr: &ArrayRef, r: usize) -> Option<&str> {
    if arr.is_null(r) {
        return None;
    }
    if let Some(a) = arr.as_any().downcast_ref::<StringViewArray>() { return Some(a.value(r)); }
    if let Some(a) = arr.as_any().downcast_ref::<StringArray>() { return Some(a.value(r)); }
    if let Some(a) = arr.as_any().downcast_ref::<LargeStringArray>() { return Some(a.value(r)); }
    None
}

fn scalar_fallback_string(col: &ArrayRef, r: usize) -> String {
    if let Some(a) = col.as_any().downcast_ref::<Int64Array>() { return a.value(r).to_string(); }
    if let Some(a) = col.as_any().downcast_ref::<Int32Array>() { return a.value(r).to_string(); }
    if let Some(a) = col.as_any().downcast_ref::<Float64Array>() { return a.value(r).to_string(); }
    if let Some(a) = col.as_any().downcast_ref::<Decimal128Array>() { return a.value(r).to_string(); }
    format!("<masked:{:?}:{r}>", col.data_type())
}

/// Returns a type-preserving fail-closed default rule for undeclared columns (`MaskDefault`).
pub(crate) fn fail_closed_default_rule(dt: &DataType) -> MaskRuleKind {
    match dt {
        DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8 => MaskRuleKind::HmacToken {
            domain: None,
            prefix: None,
            hex_len: None,
        },
        DataType::Int64 | DataType::Int32 => MaskRuleKind::HmacInt64 { domain: None },
        _ => MaskRuleKind::RedactNull,
    }
}

/// Evaluates `kind` across `col`, routing malformed JSON or non-finite floats to `1-bit dlq_mask`.
pub(crate) fn mask_column_with_rule(
    col: &ArrayRef,
    kind: &MaskRuleKind,
    key: &[u8],
    default_domain: &str,
    batch: &DeltaBatch,
    dlq: &mut LazyDlqBuilder,
) -> Result<(ArrayRef, DataType), CoreError> {
    let rows = col.len();
    if matches!(kind, MaskRuleKind::RedactNull) {
        return Ok((new_null_array(col.data_type(), rows), col.data_type().clone()));
    }
    if let MaskRuleKind::HmacInt64 { domain } = kind {
        let dom = domain.as_deref().unwrap_or(default_domain);
        if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
            let vals: Vec<Option<i64>> = (0..rows)
                .map(|r| (!a.is_null(r)).then(|| hmac_token_i64(key, dom, &a.value(r).to_le_bytes())))
                .collect();
            return Ok((Arc::new(Int64Array::from(vals)), DataType::Int64));
        }
        if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
            let vals: Vec<Option<i32>> = (0..rows)
                .map(|r| {
                    (!a.is_null(r)).then(|| {
                        (hmac_token_i64(key, dom, &i64::from(a.value(r)).to_le_bytes()) & 0x7FFF_FFFF) as i32
                    })
                })
                .collect();
            return Ok((Arc::new(Int32Array::from(vals)), DataType::Int32));
        }
    }
    if let MaskRuleKind::NumericPerturb { max_pct, domain } = kind {
        let dom = domain.as_deref().unwrap_or(default_domain);
        if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if a.is_null(r) || !batch.is_row_valid(r) {
                    out.push(None);
                } else if let Some(v) = perturb_f64(a.value(r), *max_pct, key, dom) {
                    out.push(Some(v));
                } else {
                    dlq.mark_dirty(r, DlqErrorCode::NonFiniteFloat);
                    out.push(None);
                }
            }
            return Ok((Arc::new(Float64Array::from(out)), DataType::Float64));
        }
        if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
            let vals: Vec<Option<i64>> = (0..rows)
                .map(|r| (!a.is_null(r)).then(|| perturb_i64(a.value(r), *max_pct, key, dom)))
                .collect();
            return Ok((Arc::new(Int64Array::from(vals)), DataType::Int64));
        }
        if let Some(a) = col.as_any().downcast_ref::<Decimal128Array>() {
            let (p, s) = (a.precision(), a.scale());
            let vals: Vec<Option<i128>> = (0..rows)
                .map(|r| (!a.is_null(r)).then(|| perturb_decimal128(a.value(r), *max_pct, key, dom)))
                .collect();
            let arr = Decimal128Array::from(vals)
                .with_precision_and_scale(p, s)
                .map_err(CoreError::Arrow)?;
            return Ok((Arc::new(arr), DataType::Decimal128(p, s)));
        }
    }

    let mut b = StringViewBuilder::with_capacity(rows);
    if let MaskRuleKind::JsonPaths { paths } = kind {
        let split_paths: Vec<Vec<&str>> = paths.iter().map(|p| p.path.split('.').collect()).collect();
        let kinds: Vec<&MaskRuleKind> = paths.iter().map(|p| p.kind.as_ref()).collect();
        for r in 0..rows {
            if col.is_null(r) || !batch.is_row_valid(r) {
                b.append_null();
                continue;
            }
            let Some(raw) = str_value_at(col, r) else {
                dlq.mark_dirty(r, DlqErrorCode::MalformedPayload);
                b.append_null();
                continue;
            };
            match mask_json_object_in_place(raw, &split_paths, &kinds, key, default_domain) {
                Ok(Some(masked)) => b.append_value(masked),
                Ok(None) => b.append_value(raw),
                Err(()) => {
                    dlq.mark_dirty(r, DlqErrorCode::MalformedPayload);
                    b.append_null();
                }
            }
        }
        return Ok((Arc::new(b.finish()), DataType::Utf8View));
    }

    for r in 0..rows {
        if col.is_null(r) || !batch.is_row_valid(r) {
            b.append_null();
            continue;
        }
        let owned_fallback;
        let text: &str = if let Some(s) = str_value_at(col, r) {
            s
        } else {
            owned_fallback = scalar_fallback_string(col, r);
            &owned_fallback
        };
        match apply_scalar_mask_str(text, kind, key, default_domain) {
            Some(masked) => b.append_value(masked),
            None => b.append_null(),
        }
    }
    Ok((Arc::new(b.finish()), DataType::Utf8View))
}
