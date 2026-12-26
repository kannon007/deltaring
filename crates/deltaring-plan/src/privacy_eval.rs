//! Per-Column & Scalar Masking Evaluators for Commercial C2 (`deltaring-plan`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.
//! Hoists [`DomainHmacKey`] midstates, Arrow column downcasts, and stack `[u8; 68]` hex buffers
//! outside per-row loops to eliminate redundant key hashing and per-row heap allocations.

#![forbid(unsafe_code)]

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::builder::StringViewBuilder;
use arrow_array::{
    new_null_array, Array, ArrayRef, Decimal128Array, Float64Array, Int32Array, Int64Array,
    LargeStringArray, StringArray, StringViewArray,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;
use deltaring_core::{CoreError, DeltaBatch, DlqErrorCode, LazyDlqBuilder, LogicalNullMask};

use crate::privacy_crypto::{
    format_hmac_token, hmac_token_i64, mask_bank_card, mask_email, mask_id_card,
    mask_keep_prefix_suffix, mask_phone, perturb_f64, DomainHmacKey, STACK_TOKEN_BUF_LEN,
};
use crate::privacy_json::mask_json_object_in_place;
use crate::privacy_mask::MaskRuleKind;

/// Applies a non-JSON scalar [`MaskRuleKind`] using an optional hoisted [`DomainHmacKey`].
pub(crate) fn apply_scalar_mask_str_with_hk(
    val: &str,
    kind: &MaskRuleKind,
    hk: Option<&DomainHmacKey>,
    key: &[u8],
    default_domain: &str,
) -> Option<String> {
    match kind {
        MaskRuleKind::HmacToken { domain, prefix, hex_len } => {
            let pfx = prefix.as_deref().unwrap_or("tok_");
            let chars = hex_len.unwrap_or(32);
            if let Some(h) = hk {
                Some(h.format_token(val.as_bytes(), pfx, chars))
            } else {
                Some(format_hmac_token(key, domain.as_deref().unwrap_or(default_domain), val.as_bytes(), pfx, chars))
            }
        }
        MaskRuleKind::HmacInt64 { domain } => {
            let tok = hk.map_or_else(
                || hmac_token_i64(key, domain.as_deref().unwrap_or(default_domain), val.as_bytes()),
                |h| h.token_i64(val.as_bytes()),
            );
            Some(tok.to_string())
        }
        MaskRuleKind::Phone => Some(mask_phone(val)),
        MaskRuleKind::IdCard => Some(mask_id_card(val)),
        MaskRuleKind::BankCard => Some(mask_bank_card(val)),
        MaskRuleKind::Email { hash_local, domain } => {
            if *hash_local {
                if let Some(h) = hk {
                    let mut out = String::with_capacity(val.len() + 16);
                    h.mask_email_into(val, true, &mut out);
                    return Some(out);
                }
            }
            Some(mask_email(val, key, domain.as_deref().unwrap_or(default_domain), *hash_local))
        }
        MaskRuleKind::KeepPrefixSuffix { prefix, suffix, mask_char } => {
            Some(mask_keep_prefix_suffix(val, *prefix, *suffix, *mask_char))
        }
        MaskRuleKind::Constant { value } => Some(value.clone()),
        MaskRuleKind::RedactNull | MaskRuleKind::JsonPaths { .. } => None,
        MaskRuleKind::NumericPerturb { max_pct, domain } => val.parse::<f64>().ok().and_then(|v| {
            hk.map_or_else(
                || perturb_f64(v, *max_pct, key, domain.as_deref().unwrap_or(default_domain)),
                |h| h.perturb_f64(v, *max_pct),
            )
        }).map(|p| p.to_string()),
    }
}

fn hoist_domain_key(kind: &MaskRuleKind, key: &[u8], default_domain: &str) -> Option<DomainHmacKey> {
    let dom = match kind {
        MaskRuleKind::HmacToken { domain, .. }
        | MaskRuleKind::HmacInt64 { domain }
        | MaskRuleKind::NumericPerturb { domain, .. }
        | MaskRuleKind::Email { hash_local: true, domain } => domain.as_deref().unwrap_or(default_domain),
        _ => return None,
    };
    Some(DomainHmacKey::new(key, dom))
}

enum StrCol<'a> { View(&'a StringViewArray), Utf8(&'a StringArray), Large(&'a LargeStringArray), Other(LogicalNullMask<'a>) }

impl<'a> StrCol<'a> {
    #[inline]
    fn from_array(col: &'a ArrayRef) -> Self {
        if let Some(a) = col.as_any().downcast_ref::<StringViewArray>() { Self::View(a) }
        else if let Some(a) = col.as_any().downcast_ref::<StringArray>() { Self::Utf8(a) }
        else if let Some(a) = col.as_any().downcast_ref::<LargeStringArray>() { Self::Large(a) }
        else { Self::Other(LogicalNullMask::from_array(col.as_ref())) }
    }

    #[inline]
    fn is_null(&self, r: usize) -> bool {
        match self { Self::View(a) => a.is_null(r), Self::Utf8(a) => a.is_null(r), Self::Large(a) => a.is_null(r), Self::Other(m) => m.is_null(r) }
    }

    #[inline]
    fn str_at(&self, r: usize) -> Option<&'a str> {
        match self { Self::View(a) => Some(a.value(r)), Self::Utf8(a) => Some(a.value(r)), Self::Large(a) => Some(a.value(r)), Self::Other(_) => None }
    }
}

fn build_fallback_formatter<'a>(
    col_name: &str,
    str_col: &StrCol<'a>,
    col: &'a ArrayRef,
) -> Result<Option<ArrayFormatter<'a>>, CoreError> {
    if !matches!(str_col, StrCol::Other(_)) || matches!(str_col, StrCol::Other(LogicalNullMask::AlwaysNull)) {
        return Ok(None);
    }
    let fmt = ArrayFormatter::try_new(col.as_ref(), &FormatOptions::default()).map_err(|_| CoreError::TypeMismatch {
        column: col_name.to_string(),
        expected: "formattable Arrow scalar",
        actual: format!("{:?}", col.data_type()),
    })?;
    Ok(Some(fmt))
}

#[inline]
fn format_fallback_into(fmt: &ArrayFormatter<'_>, r: usize, buf: &mut String) -> Result<(), CoreError> {
    buf.clear();
    write!(buf, "{}", fmt.value(r)).map_err(|e| CoreError::StateStore(format!("format cell: {e}")))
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
    col_name: &str,
    col: &ArrayRef,
    str_col: &StrCol<'_>,
    hk: &DomainHmacKey,
    pfx: &str,
    chars: usize,
    batch: &DeltaBatch,
) -> Result<ArrayRef, CoreError> {
    let rows = col.len();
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
                return Ok(Arc::new(b.finish()));
            }
        }
    }

    let fallback_fmt = build_fallback_formatter(col_name, str_col, col)?;
    let mut fallback_buf = String::new();
    for r in 0..rows {
        if str_col.is_null(r) || (!no_dlq && !batch.is_row_valid(r)) {
            b.append_null();
            continue;
        }
        let text: &str = match str_col.str_at(r) {
            Some(s) => s,
            None => {
                format_fallback_into(fallback_fmt.as_ref().expect("fallback fmt"), r, &mut fallback_buf)?;
                &fallback_buf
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
    Ok(Arc::new(b.finish()))
}

/// Evaluates `kind` across `col`, routing malformed JSON or non-finite floats to `1-bit dlq_mask`.
pub(crate) fn mask_column_with_rule(
    col_name: &str,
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
            let arr = if batch.dlq_mask.is_none() && a.null_count() == 0 {
                Int64Array::from_iter_values(a.values().iter().map(|v| hk.token_i64(&v.to_le_bytes())))
            } else {
                Int64Array::from_iter((0..rows).map(|r| {
                    (!a.is_null(r) && batch.is_row_valid(r)).then(|| hk.token_i64(&a.value(r).to_le_bytes()))
                }))
            };
            return Ok((Arc::new(arr), DataType::Int64));
        }
        if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
            let arr = if batch.dlq_mask.is_none() && a.null_count() == 0 {
                Int64Array::from_iter_values(a.values().iter().map(|v| {
                    hk.token_i64(&i64::from(*v).to_le_bytes())
                }))
            } else {
                Int64Array::from_iter((0..rows).map(|r| {
                    (!a.is_null(r) && batch.is_row_valid(r)).then(|| hk.token_i64(&i64::from(a.value(r)).to_le_bytes()))
                }))
            };
            return Ok((Arc::new(arr), DataType::Int64));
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
            let arr = if batch.dlq_mask.is_none() && a.null_count() == 0 {
                Int64Array::from_iter_values(a.values().iter().map(|v| hk.perturb_i64(*v, *max_pct)))
            } else {
                Int64Array::from_iter((0..rows).map(|r| {
                    (!a.is_null(r) && batch.is_row_valid(r)).then(|| hk.perturb_i64(a.value(r), *max_pct))
                }))
            };
            return Ok((Arc::new(arr), DataType::Int64));
        }
        if let Some(a) = col.as_any().downcast_ref::<Decimal128Array>() {
            let (p, s) = (a.precision(), a.scale());
            let mut vals: Vec<Option<i128>> = Vec::with_capacity(rows);
            for r in 0..rows {
                if a.is_null(r) || !batch.is_row_valid(r) {
                    vals.push(None);
                } else if let Some(v) = hk.perturb_decimal128_precision(a.value(r), p, *max_pct) {
                    vals.push(Some(v));
                } else {
                    dlq.mark_dirty(r, DlqErrorCode::CastOrNumericOverflow);
                    vals.push(None);
                }
            }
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
        return Ok((
            eval_hmac_token_col(col_name, col, &str_col, &hk, pfx, chars, batch)?,
            DataType::Utf8View,
        ));
    }

    let mut b = StringViewBuilder::with_capacity(rows);
    if let MaskRuleKind::JsonPaths { paths } = kind {
        let split_paths: Vec<Vec<&str>> = paths.iter().map(|p| p.path.split('.').collect()).collect();
        let kinds: Vec<&MaskRuleKind> = paths.iter().map(|p| p.kind.as_ref()).collect();
        let hoisted_keys: Vec<Option<DomainHmacKey>> =
            kinds.iter().map(|k| hoist_domain_key(k, key, default_domain)).collect();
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
            match mask_json_object_in_place(raw, &split_paths, &kinds, &hoisted_keys, key, default_domain) {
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

    let hoisted_hk = hoist_domain_key(kind, key, default_domain);
    let fallback_fmt = build_fallback_formatter(col_name, &str_col, col)?;
    let mut fallback_buf = String::new();
    let mut email_scratch = String::new();

    for r in 0..rows {
        if str_col.is_null(r) || !batch.is_row_valid(r) {
            b.append_null();
            continue;
        }
        let text: &str = match str_col.str_at(r) {
            Some(s) => s,
            None => {
                format_fallback_into(fallback_fmt.as_ref().expect("fallback fmt"), r, &mut fallback_buf)?;
                &fallback_buf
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
                match text.parse::<f64>() {
                    Ok(v) => match hk.perturb_f64(v, *max_pct) {
                        Some(p) => b.append_value(p.to_string()),
                        None => {
                            dlq.mark_dirty(r, DlqErrorCode::NonFiniteFloat);
                            b.append_null();
                        }
                    },
                    Err(_) => {
                        dlq.mark_dirty(r, DlqErrorCode::ParseError);
                        b.append_null();
                    }
                }
            }
            _ => match apply_scalar_mask_str_with_hk(text, kind, hoisted_hk.as_ref(), key, default_domain) {
                Some(masked) => b.append_value(masked),
                None => b.append_null(),
            },
        }
    }
    Ok((Arc::new(b.finish()), DataType::Utf8View))
}

#[cfg(test)]
mod tests {
    use arrow_schema::{Field, Schema};
    use deltaring_core::FrameEnvelope;

    use super::*;

    #[test]
    fn r3e_p1_1_hmac_int64_and_numeric_perturb_i64_skip_dlq_rows_with_null() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k64", DataType::Int64, false),
            Field::new("k32", DataType::Int32, false),
            Field::new("amt", DataType::Int64, false),
        ]));
        let rb = arrow_array::RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![100i64, 200])),
                Arc::new(Int32Array::from(vec![10i32, 20])),
                Arc::new(Int64Array::from(vec![1000i64, 2000])),
            ],
        )
        .unwrap();
        let mut pre_dlq = LazyDlqBuilder::new(2);
        pre_dlq.mark_dirty(1, DlqErrorCode::CastOrNumericOverflow);
        let (mask, entries) = pre_dlq.finish();
        let mut batch = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 2),
            rb.clone(),
            mask,
            None,
        )
        .unwrap();
        batch.dlq_entries = entries;

        let key = b"ephem_r3_priv_eval_test_key_0123";
        let mut dlq = LazyDlqBuilder::new(2);

        let (h64, dt64) = mask_column_with_rule(
            "k64",
            rb.column(0),
            &MaskRuleKind::HmacInt64 { domain: None },
            key,
            "pii",
            &batch,
            &mut dlq,
        )
        .unwrap();
        assert_eq!(dt64, DataType::Int64);
        let h64a = h64.as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(!h64a.is_null(0));
        assert!(h64a.is_null(1), "HmacInt64(Int64) MUST emit NULL for already-DLQ'd row");

        let (h32, dt32) = mask_column_with_rule(
            "k32",
            rb.column(1),
            &MaskRuleKind::HmacInt64 { domain: None },
            key,
            "pii",
            &batch,
            &mut dlq,
        )
        .unwrap();
        assert_eq!(dt32, DataType::Int64);
        let h32a = h32.as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(!h32a.is_null(0));
        assert!(h32a.is_null(1), "HmacInt64(Int32) MUST emit NULL for already-DLQ'd row");

        let (p64, dtp) = mask_column_with_rule(
            "amt",
            rb.column(2),
            &MaskRuleKind::NumericPerturb { max_pct: 0.1, domain: None },
            key,
            "pii",
            &batch,
            &mut dlq,
        )
        .unwrap();
        assert_eq!(dtp, DataType::Int64);
        let p64a = p64.as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(!p64a.is_null(0));
        assert!(p64a.is_null(1), "NumericPerturb(Int64) MUST emit NULL for already-DLQ'd row");

        // Verify clean fast-path produces exact identical row-0 token/perturbation.
        let clean_batch =
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 2), rb.clone(), None, None)
                .unwrap();
        let (clean_h64, _) = mask_column_with_rule(
            "k64",
            rb.column(0),
            &MaskRuleKind::HmacInt64 { domain: None },
            key,
            "pii",
            &clean_batch,
            &mut dlq,
        )
        .unwrap();
        assert_eq!(
            clean_h64.as_any().downcast_ref::<Int64Array>().unwrap().value(0),
            h64a.value(0)
        );
    }
}
