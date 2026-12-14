//! Per-Column & Scalar Masking Evaluators for Commercial C2 (`deltaring-plan`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.
//! Hoists [`DomainHmacKey`] midstates, Arrow column downcasts, and stack `[u8; 68]` hex buffers
//! outside per-row loops to eliminate redundant key hashing and per-row heap allocations.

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
    mask_keep_prefix_suffix, mask_phone, perturb_f64, DomainHmacKey, STACK_TOKEN_BUF_LEN,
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

enum StrCol<'a> {
    View(&'a StringViewArray),
    Utf8(&'a StringArray),
    Large(&'a LargeStringArray),
    Other(&'a ArrayRef),
}

impl<'a> StrCol<'a> {
    #[inline]
    fn from_array(col: &'a ArrayRef) -> Self {
        if let Some(a) = col.as_any().downcast_ref::<StringViewArray>() {
            Self::View(a)
        } else if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
            Self::Utf8(a)
        } else if let Some(a) = col.as_any().downcast_ref::<LargeStringArray>() {
            Self::Large(a)
        } else {
            Self::Other(col)
        }
    }

    #[inline]
    fn is_null(&self, r: usize) -> bool {
        match self {
            Self::View(a) => a.is_null(r),
            Self::Utf8(a) => a.is_null(r),
            Self::Large(a) => a.is_null(r),
            Self::Other(a) => a.is_null(r),
        }
    }

    #[inline]
    fn str_at(&self, r: usize) -> Option<&'a str> {
        match self {
            Self::View(a) => Some(a.value(r)),
            Self::Utf8(a) => Some(a.value(r)),
            Self::Large(a) => Some(a.value(r)),
            Self::Other(_) => None,
        }
    }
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

fn eval_hmac_token_col(
    col: &ArrayRef,
    str_col: &StrCol<'_>,
    rows: usize,
    hk: &DomainHmacKey,
    pfx: &str,
    chars: usize,
    batch: &DeltaBatch,
) -> ArrayRef {
    let mut b = StringViewBuilder::with_capacity(rows);
    let mut stack_buf = [0u8; STACK_TOKEN_BUF_LEN];
    let fits_stack = pfx.len().saturating_add(chars) <= STACK_TOKEN_BUF_LEN;
    let mut scratch = if fits_stack { String::new() } else { String::with_capacity(pfx.len() + chars) };
    let no_dlq = batch.dlq_mask.is_none();

    if fits_stack && no_dlq {
        if let StrCol::View(a) = *str_col {
            if a.null_count() == 0 {
                for r in 0..rows {
                    let tok = hk
                        .format_token_into(a.value(r).as_bytes(), pfx, chars, &mut stack_buf)
                        .expect("fits stack");
                    b.append_value(tok);
                }
                return Arc::new(b.finish());
            }
        }
    }

    for r in 0..rows {
        if str_col.is_null(r) || (!no_dlq && !batch.is_row_valid(r)) {
            b.append_null();
            continue;
        }
        let owned_fallback;
        let text: &str = match str_col.str_at(r) {
            Some(s) => s,
            None => {
                owned_fallback = scalar_fallback_string(col, r);
                &owned_fallback
            }
        };
        if fits_stack {
            let tok = hk
                .format_token_into(text.as_bytes(), pfx, chars, &mut stack_buf)
                .expect("fits stack");
            b.append_value(tok);
        } else {
            hk.format_token_into_string(text.as_bytes(), pfx, chars, &mut scratch);
            b.append_value(&scratch);
        }
    }
    Arc::new(b.finish())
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
        let hk = DomainHmacKey::new(key, domain.as_deref().unwrap_or(default_domain));
        if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
            let arr = if a.null_count() == 0 {
                Int64Array::from_iter_values(a.values().iter().map(|v| hk.token_i64(&v.to_le_bytes())))
            } else {
                Int64Array::from_iter((0..rows).map(|r| {
                    (!a.is_null(r)).then(|| hk.token_i64(&a.value(r).to_le_bytes()))
                }))
            };
            return Ok((Arc::new(arr), DataType::Int64));
        }
        if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
            let arr = if a.null_count() == 0 {
                Int32Array::from_iter_values(a.values().iter().map(|v| {
                    (hk.token_i64(&i64::from(*v).to_le_bytes()) & 0x7FFF_FFFF) as i32
                }))
            } else {
                Int32Array::from_iter((0..rows).map(|r| {
                    (!a.is_null(r)).then(|| {
                        (hk.token_i64(&i64::from(a.value(r)).to_le_bytes()) & 0x7FFF_FFFF) as i32
                    })
                }))
            };
            return Ok((Arc::new(arr), DataType::Int32));
        }
    }
    if let MaskRuleKind::NumericPerturb { max_pct, domain } = kind {
        let hk = DomainHmacKey::new(key, domain.as_deref().unwrap_or(default_domain));
        if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if a.is_null(r) || !batch.is_row_valid(r) {
                    out.push(None);
                } else if let Some(v) = hk.perturb_f64(a.value(r), *max_pct) {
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
                .map(|r| (!a.is_null(r)).then(|| hk.perturb_i64(a.value(r), *max_pct)))
                .collect();
            return Ok((Arc::new(Int64Array::from(vals)), DataType::Int64));
        }
        if let Some(a) = col.as_any().downcast_ref::<Decimal128Array>() {
            let (p, s) = (a.precision(), a.scale());
            let vals: Vec<Option<i128>> = (0..rows)
                .map(|r| (!a.is_null(r)).then(|| hk.perturb_decimal128(a.value(r), *max_pct)))
                .collect();
            let arr = Decimal128Array::from(vals)
                .with_precision_and_scale(p, s)
                .map_err(CoreError::Arrow)?;
            return Ok((Arc::new(arr), DataType::Decimal128(p, s)));
        }
    }

    let str_col = StrCol::from_array(col);
    if let MaskRuleKind::HmacToken { domain, prefix, hex_len } = kind {
        let hk = DomainHmacKey::new(key, domain.as_deref().unwrap_or(default_domain));
        let pfx = prefix.as_deref().unwrap_or("tok_");
        let chars = hex_len.unwrap_or(32).clamp(8, 64);
        return Ok((eval_hmac_token_col(col, &str_col, rows, &hk, pfx, chars, batch), DataType::Utf8View));
    }

    let mut b = StringViewBuilder::with_capacity(rows);
    if let MaskRuleKind::JsonPaths { paths } = kind {
        let split_paths: Vec<Vec<&str>> = paths.iter().map(|p| p.path.split('.').collect()).collect();
        let kinds: Vec<&MaskRuleKind> = paths.iter().map(|p| p.kind.as_ref()).collect();
        for r in 0..rows {
            if str_col.is_null(r) || !batch.is_row_valid(r) {
                b.append_null();
                continue;
            }
            let Some(raw) = str_col.str_at(r) else {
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

    let hoisted_hk = match kind {
        MaskRuleKind::HmacInt64 { domain }
        | MaskRuleKind::NumericPerturb { domain, .. } => {
            Some(DomainHmacKey::new(key, domain.as_deref().unwrap_or(default_domain)))
        }
        MaskRuleKind::Email { hash_local: true, domain } => {
            Some(DomainHmacKey::new(key, domain.as_deref().unwrap_or(default_domain)))
        }
        _ => None,
    };
    let mut email_scratch = String::new();

    for r in 0..rows {
        if str_col.is_null(r) || !batch.is_row_valid(r) {
            b.append_null();
            continue;
        }
        let owned_fallback;
        let text: &str = match str_col.str_at(r) {
            Some(s) => s,
            None => {
                owned_fallback = scalar_fallback_string(col, r);
                &owned_fallback
            }
        };
        match kind {
            MaskRuleKind::Constant { value } => b.append_value(value.as_str()),
            MaskRuleKind::Email { hash_local: true, .. } => {
                hoisted_hk
                    .as_ref()
                    .expect("hoisted email key")
                    .mask_email_into(text, true, &mut email_scratch);
                b.append_value(&email_scratch);
            }
            MaskRuleKind::HmacInt64 { .. } => {
                let tok = hoisted_hk
                    .as_ref()
                    .expect("hoisted i64 key")
                    .token_i64(text.as_bytes());
                b.append_value(tok.to_string());
            }
            MaskRuleKind::NumericPerturb { max_pct, .. } => {
                let hk = hoisted_hk.as_ref().expect("hoisted perturb key");
                match text.parse::<f64>().ok().and_then(|v| hk.perturb_f64(v, *max_pct)) {
                    Some(p) => b.append_value(p.to_string()),
                    None => b.append_null(),
                }
            }
            _ => match apply_scalar_mask_str(text, kind, key, default_domain) {
                Some(masked) => b.append_value(masked),
                None => b.append_null(),
            },
        }
    }
    Ok((Arc::new(b.finish()), DataType::Utf8View))
}
