//! Avro Binary Wire Encoding Helpers (`formats::avro_encode`).

use std::borrow::Cow;

use arrow_array::{self as aa, Array};
use arrow_schema::{DataType, TimeUnit};
use deltaring_connector::ConnectorError;
use serde_json::Value;

use super::avro_wire::{
    inv, mm, write_len, write_zz, AvroAtom, AvroType, MAX_AVRO_DECIMAL_FIXED_BYTES,
};
use super::columnar::write_arrow_cell_text;
use super::scalar_parse as sp;

pub(super) fn encode_be_dec(
    val: i128,
    precision: u8,
    fixed: Option<usize>,
    out: &mut Vec<u8>,
) -> Result<(), ConnectorError> {
    if precision == 0 || precision > 38 || val.unsigned_abs() >= 10u128.pow(u32::from(precision)) {
        return Err(inv(format!("decimal value {val} exceeds Avro precision({precision})")));
    }
    let (raw, sign) = (val.to_be_bytes(), if val < 0 { 0xFFu8 } else { 0x00u8 });
    if let Some(n) = fixed {
        if n == 0 || n > MAX_AVRO_DECIMAL_FIXED_BYTES {
            return Err(inv(format!(
                "Avro decimal fixed size {n} exceeds allowed range 1..={MAX_AVRO_DECIMAL_FIXED_BYTES}"
            )));
        }
        if n >= 16 {
            out.resize(out.len() + n - 16, sign);
            out.extend_from_slice(&raw);
        } else {
            let c = 16 - n;
            if raw[..c].iter().any(|&b| b != sign) || ((raw[c] & 0x80 != 0) != (sign == 0xFF)) {
                return Err(inv(format!("decimal {val} overflows fixed({n})")));
            }
            out.extend_from_slice(&raw[c..]);
        }
    } else {
        let mut st = 0;
        while st + 1 < 16 && raw[st] == sign && ((raw[st + 1] & 0x80 != 0) == (sign == 0xFF)) {
            st += 1;
        }
        write_len(out, &raw[st..]);
    }
    Ok(())
}

fn rescale_decimal128(
    val: i128,
    src_s: i8,
    dst_p: u8,
    dst_s: i8,
    field: &str,
) -> Result<i128, ConnectorError> {
    if dst_p == 0 || dst_p > 38 {
        return Err(inv(format!("invalid Avro decimal precision {dst_p} for field '{field}'")));
    }
    let scaled = if dst_s == src_s {
        val
    } else if dst_s > src_s {
        let diff = (i32::from(dst_s) - i32::from(src_s)) as u32;
        let factor = 10i128
            .checked_pow(diff)
            .ok_or_else(|| inv(format!("decimal scale overflow for Avro field '{field}'")))?;
        val.checked_mul(factor)
            .ok_or_else(|| inv(format!("decimal rescale overflow for Avro field '{field}'")))?
    } else {
        let diff = (i32::from(src_s) - i32::from(dst_s)) as u32;
        if diff > 38 {
            if val == 0 {
                0
            } else {
                return Err(inv(format!("decimal scale truncation for Avro field '{field}'")));
            }
        } else {
            let factor = 10i128.pow(diff);
            if val % factor != 0 {
                return Err(inv(format!(
                    "decimal scale mismatch ({src_s} -> {dst_s}) would truncate Avro field '{field}'"
                )));
            }
            val / factor
        }
    };
    if scaled.unsigned_abs() >= 10u128.pow(u32::from(dst_p)) {
        return Err(inv(format!(
            "decimal value overflows Avro decimal({dst_p},{dst_s}) for field '{field}'"
        )));
    }
    Ok(scaled)
}

fn write_atom(out: &mut Vec<u8>, atom: AvroAtom<'_>, ty: &AvroType, n: &str) -> Result<(), ConnectorError> {
    match (atom, ty) {
        (AvroAtom::Null, _) => {}
        (AvroAtom::Bool(v), _) => out.push(u8::from(v)),
        (AvroAtom::I32(v), _) => write_zz(out, i64::from(v)),
        (AvroAtom::I64(v), _) => write_zz(out, v),
        (AvroAtom::F32(v), _) => out.extend_from_slice(&v.to_le_bytes()),
        (AvroAtom::F64(v), _) => out.extend_from_slice(&v.to_le_bytes()),
        (AvroAtom::Bytes(b), AvroType::Fixed(sz)) => {
            if b.len() != *sz {
                return Err(mm(n));
            }
            out.extend_from_slice(&b);
        }
        (AvroAtom::Bytes(b), _) => write_len(out, &b),
        (AvroAtom::Str(s), AvroType::Enum(syms)) => {
            write_zz(out, syms.iter().position(|x| x == s).ok_or_else(|| mm(n))? as i64);
        }
        (AvroAtom::Str(s), _) => write_len(out, s.as_bytes()),
        (AvroAtom::Date(d), _) => write_zz(out, i64::from(d)),
        (AvroAtom::TimeUs(u), AvroType::Time(ms)) => {
            if !(0..86_400_000_000).contains(&u) {
                return Err(mm(n));
            }
            write_zz(out, if *ms { u / 1_000 } else { u });
        }
        (AvroAtom::Ts(v, _), _) => write_zz(out, v),
        (AvroAtom::Dec(v, p, _), AvroType::Decimal { fixed, .. }) => encode_be_dec(v, p, *fixed, out)?,
        _ => return Err(mm(n)),
    }
    Ok(())
}

pub(super) fn encode_arrow(
    out: &mut Vec<u8>,
    a: &dyn Array,
    r: usize,
    ty: &AvroType,
    n: &str,
) -> Result<(), ConnectorError> {
    if let AvroType::Nullable { null_idx, val_idx, inner } = ty {
        if a.is_null(r) {
            write_zz(out, i64::from(*null_idx));
            return Ok(());
        }
        write_zz(out, i64::from(*val_idx));
        return encode_arrow(out, a, r, inner, n);
    }
    if matches!(ty, AvroType::Null) {
        return Ok(());
    }
    if let AvroType::Union(br) = ty {
        if a.is_null(r) {
            if let Some(idx) = br.iter().position(|t| matches!(t.as_ref(), AvroType::Null)) {
                write_zz(out, idx as i64);
                return Ok(());
            }
            return Err(inv(format!("null value for non-nullable Avro union field '{n}'")));
        }
    }
    if a.is_null(r) {
        return Err(inv(format!("null value for non-nullable Avro field '{n}'")));
    }
    let e = || mm(n);
    let r_i32 = || {
        a.as_any()
            .downcast_ref::<aa::Int32Array>()
            .map(|x| x.value(r))
            .or_else(|| a.as_any().downcast_ref::<aa::Int16Array>().map(|x| i32::from(x.value(r))))
            .or_else(|| a.as_any().downcast_ref::<aa::Int8Array>().map(|x| i32::from(x.value(r))))
    };
    let r_str = || {
        a.as_any()
            .downcast_ref::<aa::StringViewArray>()
            .map(|x| x.value(r))
            .or_else(|| a.as_any().downcast_ref::<aa::StringArray>().map(|x| x.value(r)))
            .or_else(|| a.as_any().downcast_ref::<aa::LargeStringArray>().map(|x| x.value(r)))
    };
    let r_bin = || {
        a.as_any()
            .downcast_ref::<aa::BinaryViewArray>()
            .map(|x| x.value(r))
            .or_else(|| a.as_any().downcast_ref::<aa::BinaryArray>().map(|x| x.value(r)))
            .or_else(|| a.as_any().downcast_ref::<aa::LargeBinaryArray>().map(|x| x.value(r)))
    };
    let atom = match ty {
        AvroType::Boolean => AvroAtom::Bool(a.as_any().downcast_ref::<aa::BooleanArray>().ok_or_else(e)?.value(r)),
        AvroType::Int => AvroAtom::I32(r_i32().ok_or_else(e)?),
        AvroType::Long => AvroAtom::I64(
            a.as_any()
                .downcast_ref::<aa::Int64Array>()
                .map(|x| x.value(r))
                .or_else(|| r_i32().map(i64::from))
                .ok_or_else(e)?,
        ),
        AvroType::Float => AvroAtom::F32(a.as_any().downcast_ref::<aa::Float32Array>().ok_or_else(e)?.value(r)),
        AvroType::Double => AvroAtom::F64(
            a.as_any()
                .downcast_ref::<aa::Float64Array>()
                .map(|x| x.value(r))
                .or_else(|| a.as_any().downcast_ref::<aa::Float32Array>().map(|x| f64::from(x.value(r))))
                .ok_or_else(e)?,
        ),
        AvroType::Bytes | AvroType::Fixed(_) => AvroAtom::Bytes(Cow::Borrowed(r_bin().ok_or_else(e)?)),
        AvroType::String => {
            if let Some(s) = r_str() {
                write_len(out, s.as_bytes());
            } else {
                let mut tmp = String::new();
                write_arrow_cell_text(&mut tmp, a, r)?;
                write_len(out, tmp.as_bytes());
            }
            return Ok(());
        }
        AvroType::Uuid | AvroType::Enum(_) => AvroAtom::Str(r_str().ok_or_else(e)?),
        AvroType::Date => AvroAtom::Date(a.as_any().downcast_ref::<aa::Date32Array>().ok_or_else(e)?.value(r)),
        AvroType::Time(_) => {
            AvroAtom::TimeUs(a.as_any().downcast_ref::<aa::Time64MicrosecondArray>().ok_or_else(e)?.value(r))
        }
        AvroType::Timestamp(u) => AvroAtom::Ts(
            match u {
                TimeUnit::Millisecond => a
                    .as_any()
                    .downcast_ref::<aa::TimestampMillisecondArray>()
                    .map(|x| x.value(r))
                    .or_else(|| {
                        a.as_any()
                            .downcast_ref::<aa::TimestampMicrosecondArray>()
                            .map(|x| x.value(r).div_euclid(1_000))
                    }),
                _ => a
                    .as_any()
                    .downcast_ref::<aa::TimestampMicrosecondArray>()
                    .map(|x| x.value(r))
                    .or_else(|| {
                        a.as_any()
                            .downcast_ref::<aa::TimestampMillisecondArray>()
                            .and_then(|x| x.value(r).checked_mul(1_000))
                    }),
            }
            .ok_or_else(e)?,
            *u,
        ),
        AvroType::Decimal { p, s, .. } => {
            let dec_arr = a.as_any().downcast_ref::<aa::Decimal128Array>().ok_or_else(e)?;
            let DataType::Decimal128(_, src_s) = a.data_type() else {
                return Err(e());
            };
            let scaled = rescale_decimal128(dec_arr.value(r), *src_s, *p, *s, n)?;
            AvroAtom::Dec(scaled, *p, *s)
        }
        _ => {
            return encode_json(
                out,
                &serde_json::from_str::<Value>(r_str().ok_or_else(e)?)
                    .map_err(|er| inv(format!("invalid JSON for Avro '{n}': {er}")))?,
                ty,
                n,
            );
        }
    };
    write_atom(out, atom, ty, n)
}

fn encode_json(out: &mut Vec<u8>, v: &Value, ty: &AvroType, n: &str) -> Result<(), ConnectorError> {
    let e = || mm(n);
    let atom = match ty {
        AvroType::Nullable { null_idx, val_idx, inner } => {
            return if v.is_null() {
                write_zz(out, i64::from(*null_idx));
                Ok(())
            } else {
                write_zz(out, i64::from(*val_idx));
                encode_json(out, v, inner, n)
            };
        }
        AvroType::Null => AvroAtom::Null,
        AvroType::Boolean => AvroAtom::Bool(v.as_bool().ok_or_else(e)?),
        AvroType::Int => AvroAtom::I32(i32::try_from(v.as_i64().ok_or_else(e)?).map_err(|_| e())?),
        AvroType::Long => AvroAtom::I64(v.as_i64().ok_or_else(e)?),
        AvroType::Float => {
            let f = v.as_f64().ok_or_else(e)? as f32;
            if !f.is_finite() {
                return Err(inv(format!("float overflow for Avro field '{n}'")));
            }
            AvroAtom::F32(f)
        }
        AvroType::Double => AvroAtom::F64(v.as_f64().ok_or_else(e)?),
        AvroType::String | AvroType::Uuid | AvroType::Enum(_) => AvroAtom::Str(v.as_str().ok_or_else(e)?),
        AvroType::Bytes | AvroType::Fixed(_) => {
            AvroAtom::Bytes(Cow::Owned(sp::parse_binary_text(v.as_str().ok_or_else(e)?).ok_or_else(e)?))
        }
        AvroType::Date => AvroAtom::Date(
            v.as_i64()
                .and_then(|x| i32::try_from(x).ok())
                .or_else(|| v.as_str().and_then(sp::parse_date32))
                .ok_or_else(e)?,
        ),
        AvroType::Time(ms) => AvroAtom::TimeUs(
            v.as_i64()
                .and_then(|x| {
                    if *ms {
                        (0..86_400_000).contains(&x).then(|| x * 1_000)
                    } else {
                        (0..86_400_000_000).contains(&x).then_some(x)
                    }
                })
                .or_else(|| v.as_str().and_then(sp::parse_time64_us))
                .ok_or_else(e)?,
        ),
        AvroType::Timestamp(u) => AvroAtom::Ts(
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| sp::parse_timestamp(s, *u)))
                .ok_or_else(e)?,
            *u,
        ),
        AvroType::Decimal { p, s, .. } => {
            let t = v
                .as_str()
                .map(str::to_string)
                .or_else(|| v.as_f64().map(|f| f.to_string()))
                .ok_or_else(e)?;
            AvroAtom::Dec(sp::parse_decimal128(&t, *p, *s).ok_or_else(e)?, *p, *s)
        }
        AvroType::Array(el) => {
            let it = v.as_array().ok_or_else(e)?;
            if !it.is_empty() {
                write_zz(out, it.len() as i64);
                for x in it {
                    encode_json(out, x, el, n)?;
                }
            }
            write_zz(out, 0);
            return Ok(());
        }
        AvroType::Map(vt) => {
            let o = v.as_object().ok_or_else(e)?;
            if !o.is_empty() {
                write_zz(out, o.len() as i64);
                for (k, val) in o {
                    write_len(out, k.as_bytes());
                    encode_json(out, val, vt, k)?;
                }
            }
            write_zz(out, 0);
            return Ok(());
        }
        AvroType::Record(fs) => {
            let o = v.as_object().ok_or_else(e)?;
            for (fnm, ft) in fs {
                encode_json(out, o.get(fnm).unwrap_or(&Value::Null), ft, fnm)?;
            }
            return Ok(());
        }
        AvroType::Union(br) => {
            for (idx, t) in br.iter().enumerate() {
                let mut pr = Vec::new();
                if (v.is_null() && matches!(t.as_ref(), AvroType::Null))
                    || (!v.is_null() && !matches!(t.as_ref(), AvroType::Null) && encode_json(&mut pr, v, t, n).is_ok())
                {
                    write_zz(out, idx as i64);
                    out.extend_from_slice(&pr);
                    return Ok(());
                }
            }
            return Err(e());
        }
    };
    write_atom(out, atom, ty, n)
}
