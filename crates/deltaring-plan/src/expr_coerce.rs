//! Widened common supertype inference and DLQ-safe branch coercion for `CASE` / `COALESCE`.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.
//! Computes the lossless widened supertype across all non-`Null` branches (preventing silent
//! narrowing/truncation) and records `CastOrNumericOverflow` / `NonFiniteFloat` per branch in
//! [`FaultSet`] whenever casting a non-null value yields `NULL` or a non-finite float.

use std::sync::Arc;

use arrow_array::types::Float16Type;
use arrow_array::{
    new_null_array, Array, ArrayRef, ArrowPrimitiveType, FixedSizeListArray, Float16Array,
    Float32Array, Float64Array, LargeListArray, ListArray, StructArray,
};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType, Field, FieldRef, Fields, TimeUnit};
use deltaring_core::{DeltaBatch, DlqErrorCode, LogicalNullMask};

use crate::error::PlanError;
use crate::expr_eval::FaultSet;

const MAX_DEC_PREC: u8 = 38;

fn normalize_single_dt(dt: &DataType) -> DataType {
    match dt { DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View, other => other.clone() }
}

fn signed_bits(dt: &DataType) -> Option<u8> {
    match dt { DataType::Int8 => Some(8), DataType::Int16 => Some(16), DataType::Int32 => Some(32), DataType::Int64 => Some(64), _ => None }
}

fn unsigned_bits(dt: &DataType) -> Option<u8> {
    match dt { DataType::UInt8 => Some(8), DataType::UInt16 => Some(16), DataType::UInt32 => Some(32), DataType::UInt64 => Some(64), _ => None }
}

fn float_bits(dt: &DataType) -> Option<u8> {
    match dt { DataType::Float16 => Some(16), DataType::Float32 => Some(32), DataType::Float64 => Some(64), _ => None }
}

fn int_dec_precision(dt: &DataType) -> Option<u8> {
    match dt {
        DataType::Int8 | DataType::UInt8 => Some(3),
        DataType::Int16 | DataType::UInt16 => Some(5),
        DataType::Int32 | DataType::UInt32 => Some(10),
        DataType::Int64 => Some(19),
        DataType::UInt64 => Some(20),
        _ => None,
    }
}

fn is_str_dt(dt: &DataType) -> bool { matches!(dt, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) }
fn is_bin_dt(dt: &DataType) -> bool { matches!(dt, DataType::Binary | DataType::LargeBinary | DataType::BinaryView) }

fn widen_decimal(p1: u8, s1: i8, p2: u8, s2: i8) -> DataType {
    let s = s1.max(s2);
    let int_digits = (i32::from(p1) - i32::from(s1)).max(i32::from(p2) - i32::from(s2));
    let p = (int_digits + i32::from(s)).clamp(i32::from(s).max(1), i32::from(MAX_DEC_PREC)) as u8;
    DataType::Decimal128(p, s)
}

fn time_unit_rank(u: &TimeUnit) -> u8 {
    match u { TimeUnit::Second => 0, TimeUnit::Millisecond => 1, TimeUnit::Microsecond => 2, TimeUnit::Nanosecond => 3 }
}

fn widen_field(fa: &Field, fb: &Field) -> FieldRef {
    let same_dt = fa.data_type() == fb.data_type();
    let dt = if same_dt {
        fa.data_type().clone()
    } else {
        widen_two_types(fa.data_type(), fb.data_type())
    };
    let nullable = fa.is_nullable()
        || fb.is_nullable()
        || !same_dt
        || *fa.data_type() == DataType::Null
        || *fb.data_type() == DataType::Null;
    Arc::new(Field::new(fa.name(), dt, nullable))
}

fn widen_struct_fields(fs1: &Fields, fs2: &Fields) -> Option<Fields> {
    if fs1.len() == fs2.len() && fs1.iter().zip(fs2.iter()).all(|(x, y)| x.name() == y.name()) {
        return Some(fs1.iter().zip(fs2.iter()).map(|(x, y)| widen_field(x, y)).collect());
    }
    if fs1.iter().all(|f1| fs2.iter().any(|f2| f2.name() == f1.name())) {
        return Some(
            fs1.iter()
                .map(|f1| {
                    let f2 = fs2.iter().find(|f2| f2.name() == f1.name()).expect("checked above");
                    widen_field(f1, f2)
                })
                .collect(),
        );
    }
    if fs2.len() >= fs1.len() {
        return Some(fs1.iter().zip(fs2.iter()).map(|(x, y)| widen_field(x, y)).collect());
    }
    None
}

/// Computes the widened common supertype of two Arrow data types.
pub(crate) fn widen_two_types(a: &DataType, b: &DataType) -> DataType {
    if a == b { return normalize_single_dt(a); }
    if *a == DataType::Null { return normalize_single_dt(b); }
    if *b == DataType::Null { return normalize_single_dt(a); }
    if is_str_dt(a) && is_str_dt(b) { return DataType::Utf8View; }
    if is_bin_dt(a) && is_bin_dt(b) { return DataType::BinaryView; }
    if let (Some(sa), Some(sb)) = (signed_bits(a), signed_bits(b)) {
        return match sa.max(sb) { 8 => DataType::Int8, 16 => DataType::Int16, 32 => DataType::Int32, _ => DataType::Int64 };
    }
    if let (Some(ua), Some(ub)) = (unsigned_bits(a), unsigned_bits(b)) {
        return match ua.max(ub) { 8 => DataType::UInt8, 16 => DataType::UInt16, 32 => DataType::UInt32, _ => DataType::UInt64 };
    }
    if let Some((sb, ub)) = signed_bits(a).zip(unsigned_bits(b)).or_else(|| signed_bits(b).zip(unsigned_bits(a))) {
        if ub >= 64 { return DataType::Decimal128(20, 0); }
        return match sb.max(ub.saturating_mul(2)) { 16 => DataType::Int16, 32 => DataType::Int32, _ => DataType::Int64 };
    }
    if let (Some(fa), Some(fb)) = (float_bits(a), float_bits(b)) {
        return match fa.max(fb) { 16 => DataType::Float16, 32 => DataType::Float32, _ => DataType::Float64 };
    }
    if (float_bits(a).is_some() && (int_dec_precision(b).is_some() || matches!(b, DataType::Decimal128(_, _))))
        || (float_bits(b).is_some() && (int_dec_precision(a).is_some() || matches!(a, DataType::Decimal128(_, _))))
    {
        return DataType::Float64;
    }
    match (a, b) {
        (DataType::Decimal128(p1, s1), DataType::Decimal128(p2, s2)) => widen_decimal(*p1, *s1, *p2, *s2),
        (DataType::Decimal128(p, s), other) | (other, DataType::Decimal128(p, s))
            if int_dec_precision(other).is_some() =>
        {
            widen_decimal(*p, *s, int_dec_precision(other).expect("int prec"), 0)
        }
        (DataType::Date32, DataType::Date64) | (DataType::Date64, DataType::Date32) => DataType::Date64,
        (DataType::Date32, DataType::Timestamp(u, tz))
        | (DataType::Timestamp(u, tz), DataType::Date32) => DataType::Timestamp(*u, tz.clone()),
        (DataType::Date64, DataType::Timestamp(u, tz))
        | (DataType::Timestamp(u, tz), DataType::Date64) => {
            let widened_u = if *u == TimeUnit::Second { TimeUnit::Millisecond } else { *u };
            DataType::Timestamp(widened_u, tz.clone())
        }
        (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2)) => {
            let u = if time_unit_rank(u1) >= time_unit_rank(u2) { *u1 } else { *u2 };
            DataType::Timestamp(u, tz1.clone().or_else(|| tz2.clone()))
        }
        (DataType::List(f1), DataType::List(f2)) => DataType::List(widen_field(f1, f2)),
        (DataType::LargeList(f1), DataType::LargeList(f2))
        | (DataType::List(f1), DataType::LargeList(f2))
        | (DataType::LargeList(f1), DataType::List(f2))
        | (DataType::FixedSizeList(f1, _), DataType::LargeList(f2))
        | (DataType::LargeList(f1), DataType::FixedSizeList(f2, _)) => {
            DataType::LargeList(widen_field(f1, f2))
        }
        (DataType::FixedSizeList(f1, n1), DataType::FixedSizeList(f2, n2)) if n1 == n2 => {
            DataType::FixedSizeList(widen_field(f1, f2), *n1)
        }
        (DataType::FixedSizeList(f1, _), DataType::FixedSizeList(f2, _))
        | (DataType::FixedSizeList(f1, _), DataType::List(f2))
        | (DataType::List(f1), DataType::FixedSizeList(f2, _)) => DataType::List(widen_field(f1, f2)),
        (DataType::Struct(fs1), DataType::Struct(fs2)) => {
            widen_struct_fields(fs1, fs2).map_or_else(|| normalize_single_dt(a), DataType::Struct)
        }
        _ => normalize_single_dt(a),
    }
}

/// Computes the widened common supertype across all non-`Null` branch types.
pub(crate) fn common_branch_supertype<'a>(types: impl IntoIterator<Item = &'a DataType>) -> DataType {
    let mut acc: Option<DataType> = None;
    for dt in types {
        if *dt == DataType::Null {
            continue;
        }
        acc = Some(match acc {
            None => normalize_single_dt(dt),
            Some(prev) => widen_two_types(&prev, dt),
        });
    }
    acc.unwrap_or(DataType::Null)
}

fn contains_float_dt(dt: &DataType) -> bool {
    match dt {
        DataType::Float16 | DataType::Float32 | DataType::Float64 => true,
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            contains_float_dt(f.data_type())
        }
        DataType::Struct(fs) => fs.iter().any(|f| contains_float_dt(f.data_type())),
        _ => false,
    }
}

fn list_slice_at(arr: &ArrayRef, idx: usize) -> Option<(&ArrayRef, usize, usize)> {
    if let Some(la) = arr.as_any().downcast_ref::<ListArray>() {
        let offs = la.value_offsets();
        return Some((la.values(), offs[idx] as usize, offs[idx + 1] as usize));
    }
    if let Some(la) = arr.as_any().downcast_ref::<LargeListArray>() {
        let offs = la.value_offsets();
        return Some((la.values(), offs[idx] as usize, offs[idx + 1] as usize));
    }
    if let Some(la) = arr.as_any().downcast_ref::<FixedSizeListArray>() {
        let start = la.value_offset_at(idx);
        return Some((la.values(), start, start + la.value_length() as usize));
    }
    None
}

fn is_non_finite_float_at(arr: &ArrayRef, r: usize) -> bool {
    if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
        return a.is_valid(r) && !a.value(r).is_finite();
    }
    if let Some(a) = arr.as_any().downcast_ref::<Float32Array>() {
        return a.is_valid(r) && !a.value(r).is_finite();
    }
    if let Some(a) = arr.as_any().downcast_ref::<Float16Array>() {
        return a.is_valid(r) && !a.value(r).is_finite();
    }
    false
}

fn has_non_finite_at(arr: &ArrayRef, idx: usize) -> bool {
    if arr.is_null(idx) { return false; }
    if is_non_finite_float_at(arr, idx) { return true; }
    if let Some((vals, s, e)) = list_slice_at(arr, idx) {
        return (s..e).any(|k| has_non_finite_at(vals, k));
    }
    if let Some(st) = arr.as_any().downcast_ref::<StructArray>() {
        return st.columns().iter().any(|c| has_non_finite_at(c, idx));
    }
    false
}

struct NullTree<'a> { mask: LogicalNullMask<'a>, kids: Vec<Self> }
impl<'a> NullTree<'a> {
    fn from_array(arr: &'a ArrayRef) -> Self {
        let mask = LogicalNullMask::from_array(arr.as_ref());
        let kids = if let Some(la) = arr.as_any().downcast_ref::<ListArray>() { vec![Self::from_array(la.values())] }
        else if let Some(la) = arr.as_any().downcast_ref::<LargeListArray>() { vec![Self::from_array(la.values())] }
        else if let Some(la) = arr.as_any().downcast_ref::<FixedSizeListArray>() { vec![Self::from_array(la.values())] }
        else if let Some(st) = arr.as_any().downcast_ref::<StructArray>() { st.columns().iter().map(Self::from_array).collect() }
        else { Vec::new() };
        Self { mask, kids }
    }
}

fn detect_cast_fault_at(
    orig: &ArrayRef, ot: &NullTree<'_>, oi: usize,
    casted: &ArrayRef, ct: &NullTree<'_>, ci: usize,
) -> Option<DlqErrorCode> {
    if ot.mask.is_null(oi) { return None; }
    if ct.mask.is_null(ci) {
        return Some(if is_non_finite_float_at(orig, oi) { DlqErrorCode::NonFiniteFloat } else { DlqErrorCode::CastOrNumericOverflow });
    }
    if let (Some((ov, os, oe)), Some((cv, cs, ce))) = (list_slice_at(orig, oi), list_slice_at(casted, ci)) {
        if oe.saturating_sub(os) == ce.saturating_sub(cs) {
            for k in 0..oe.saturating_sub(os) {
                if let Some(code) = detect_cast_fault_at(ov, &ot.kids[0], os + k, cv, &ct.kids[0], cs + k) { return Some(code); }
            }
        }
    } else if let (Some(ost), Some(cst)) = (orig.as_any().downcast_ref::<StructArray>(), casted.as_any().downcast_ref::<StructArray>()) {
        let same_order = ost.fields().len() == cst.fields().len()
            && ost.fields().iter().zip(cst.fields().iter()).all(|(a, b)| a.name() == b.name());
        if !same_order && cst.fields().iter().all(|f| ost.column_by_name(f.name()).is_some()) {
            for (c_idx, (f, cc)) in cst.fields().iter().zip(cst.columns().iter()).enumerate() {
                let o_idx = ost.fields().iter().position(|of| of.name() == f.name()).expect("checked above");
                if let Some(code) = detect_cast_fault_at(ost.column(o_idx), &ot.kids[o_idx], oi, cc, &ct.kids[c_idx], ci) { return Some(code); }
            }
        } else {
            for k in 0..ost.num_columns().min(cst.num_columns()) {
                if let Some(code) = detect_cast_fault_at(ost.column(k), &ot.kids[k], oi, cst.column(k), &ct.kids[k], ci) { return Some(code); }
            }
        }
    }
    None
}

fn scrub_non_finite_values(arr: ArrayRef) -> Result<ArrayRef, PlanError> {
    if !contains_float_dt(arr.data_type()) {
        return Ok(arr);
    }
    match arr.data_type().clone() {
        DataType::Float64 => {
            let f_arr = arr.as_any().downcast_ref::<Float64Array>().expect("f64");
            let clean: Float64Array = (0..f_arr.len())
                .map(|r| f_arr.is_valid(r).then(|| if f_arr.value(r).is_finite() { f_arr.value(r) } else { 0.0 }))
                .collect();
            Ok(Arc::new(clean))
        }
        DataType::Float32 => {
            let f_arr = arr.as_any().downcast_ref::<Float32Array>().expect("f32");
            let clean: Float32Array = (0..f_arr.len())
                .map(|r| f_arr.is_valid(r).then(|| if f_arr.value(r).is_finite() { f_arr.value(r) } else { 0.0 }))
                .collect();
            Ok(Arc::new(clean))
        }
        DataType::Float16 => {
            let f_arr = arr.as_any().downcast_ref::<Float16Array>().expect("f16");
            let zero = <Float16Type as ArrowPrimitiveType>::Native::default();
            let clean: Float16Array = (0..f_arr.len())
                .map(|r| f_arr.is_valid(r).then(|| if f_arr.value(r).is_finite() { f_arr.value(r) } else { zero }))
                .collect();
            Ok(Arc::new(clean))
        }
        DataType::List(f) => {
            let la = arr.as_any().downcast_ref::<ListArray>().expect("list");
            let clean = scrub_non_finite_values(Arc::clone(la.values()))?;
            Ok(Arc::new(
                ListArray::try_new(f, la.offsets().clone(), clean, la.nulls().cloned())
                    .map_err(|e| PlanError::ExprEval(e.to_string()))?,
            ))
        }
        DataType::LargeList(f) => {
            let la = arr.as_any().downcast_ref::<LargeListArray>().expect("llist");
            let clean = scrub_non_finite_values(Arc::clone(la.values()))?;
            Ok(Arc::new(
                LargeListArray::try_new(f, la.offsets().clone(), clean, la.nulls().cloned())
                    .map_err(|e| PlanError::ExprEval(e.to_string()))?,
            ))
        }
        DataType::FixedSizeList(f, n) => {
            let la = arr.as_any().downcast_ref::<FixedSizeListArray>().expect("flist");
            if la.is_empty() {
                return Ok(arr);
            }
            let start = la.value_offset_at(0);
            let sliced = la.values().slice(start, la.len() * (n as usize));
            let clean = scrub_non_finite_values(sliced)?;
            Ok(Arc::new(
                FixedSizeListArray::try_new_with_length(f, n, clean, la.nulls().cloned(), la.len())
                    .map_err(|e| PlanError::ExprEval(e.to_string()))?,
            ))
        }
        DataType::Struct(fields) => {
            let st = arr.as_any().downcast_ref::<StructArray>().expect("struct");
            let cols = st
                .columns()
                .iter()
                .map(|c| scrub_non_finite_values(Arc::clone(c)))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Arc::new(
                StructArray::try_new(fields, cols, st.nulls().cloned())
                    .map_err(|e| PlanError::ExprEval(e.to_string()))?,
            ))
        }
        _ => Ok(arr),
    }
}

fn sanitize_non_finite_floats(
    arr: ArrayRef,
    faults: &mut FaultSet,
    batch: &DeltaBatch,
) -> Result<ArrayRef, PlanError> {
    if !contains_float_dt(arr.data_type()) { return Ok(arr); }
    let mut dirty = false;
    for r in 0..arr.len() {
        if has_non_finite_at(&arr, r) {
            faults.record(batch, r, DlqErrorCode::NonFiniteFloat);
            dirty = true;
        }
    }
    if dirty { scrub_non_finite_values(arr) } else { Ok(arr) }
}

/// Coerces all `CASE`/`COALESCE` branch arrays to their widened common supertype, recording
/// per-branch `CastOrNumericOverflow` / `NonFiniteFloat` faults into `branch_faults`.
pub(crate) fn unify_branch_arrays(
    arrays: Vec<ArrayRef>,
    branch_faults: &mut [FaultSet],
    batch: &DeltaBatch,
) -> Result<Vec<ArrayRef>, PlanError> {
    debug_assert_eq!(arrays.len(), branch_faults.len());
    let eff_dt = common_branch_supertype(arrays.iter().map(|a| a.data_type()));
    if eff_dt == DataType::Null {
        return Ok(arrays);
    }
    let opts = CastOptions { safe: true, ..Default::default() };
    let mut out = Vec::with_capacity(arrays.len());
    for (a, faults) in arrays.into_iter().zip(branch_faults.iter_mut()) {
        let coerced = if a.data_type() == &DataType::Null {
            new_null_array(&eff_dt, a.len())
        } else if a.data_type() == &eff_dt {
            sanitize_non_finite_floats(a, faults, batch)?
        } else {
            let casted = cast_with_options(&a, &eff_dt, &opts)
                .map_err(|e| PlanError::ExprEval(format!("branch coercion to {eff_dt:?}: {e}")))?;
            let (ot, ct) = (NullTree::from_array(&a), NullTree::from_array(&casted));
            for r in 0..a.len() {
                if let Some(code) = detect_cast_fault_at(&a, &ot, r, &casted, &ct, r) {
                    faults.record(batch, r, code);
                }
            }
            sanitize_non_finite_floats(casted, faults, batch)?
        };
        out.push(coerced);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn common_branch_supertype_widens_mixed_numerics_and_decimals() {
        assert_eq!(common_branch_supertype(&[DataType::Int64, DataType::Float64]), DataType::Float64);
        assert_eq!(common_branch_supertype(&[DataType::Int32, DataType::Int64]), DataType::Int64);
        assert_eq!(common_branch_supertype(&[DataType::Int32, DataType::Float32]), DataType::Float64);
        assert_eq!(common_branch_supertype(&[DataType::UInt32, DataType::Int32]), DataType::Int64);
        assert_eq!(common_branch_supertype(&[DataType::UInt64, DataType::Int64]), DataType::Decimal128(20, 0));
        assert_eq!(
            common_branch_supertype(&[DataType::Decimal128(10, 2), DataType::Decimal128(12, 4)]),
            DataType::Decimal128(12, 4)
        );
        assert_eq!(
            common_branch_supertype(&[DataType::Int64, DataType::Decimal128(10, 2)]),
            DataType::Decimal128(21, 2)
        );
        assert_eq!(
            common_branch_supertype(&[DataType::Null, DataType::Decimal128(10, 2), DataType::Float64]),
            DataType::Float64
        );
        assert_eq!(common_branch_supertype(&[DataType::Utf8, DataType::Utf8View]), DataType::Utf8View);
    }

    #[test]
    fn common_branch_supertype_widens_nested_lists_structs_and_date64_timestamp() {
        let non_null_i64 = DataType::List(Arc::new(Field::new("item", DataType::Int64, false)));
        let nullable_i64 = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
        assert_eq!(common_branch_supertype(&[non_null_i64.clone(), nullable_i64.clone()]), nullable_i64);

        let list_i32 = DataType::List(Arc::new(Field::new("item", DataType::Int32, false)));
        assert_eq!(common_branch_supertype(&[list_i32.clone(), non_null_i64.clone()]), nullable_i64);

        let llist_i64 = DataType::LargeList(Arc::new(Field::new("item", DataType::Int64, true)));
        assert_eq!(common_branch_supertype(&[list_i32, llist_i64.clone()]), llist_i64);

        let fsl_i32 = DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Int32, false)), 2);
        let fsl_i64 = DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Int64, true)), 2);
        assert_eq!(common_branch_supertype(&[fsl_i32, fsl_i64.clone()]), fsl_i64);

        let st_a = DataType::Struct(vec![Arc::new(Field::new("x", DataType::Int32, false))].into());
        let st_b = DataType::Struct(vec![Arc::new(Field::new("x", DataType::Int64, true))].into());
        assert_eq!(common_branch_supertype(&[st_a, st_b.clone()]), st_b);

        assert_eq!(
            common_branch_supertype(&[DataType::Date64, DataType::Timestamp(TimeUnit::Second, None)]),
            DataType::Timestamp(TimeUnit::Millisecond, None)
        );
        let tz: Option<Arc<str>> = Some(Arc::from("UTC"));
        assert_eq!(
            common_branch_supertype(&[DataType::Timestamp(TimeUnit::Second, tz.clone()), DataType::Date64]),
            DataType::Timestamp(TimeUnit::Millisecond, tz.clone())
        );
        assert_eq!(
            common_branch_supertype(&[DataType::Date64, DataType::Timestamp(TimeUnit::Microsecond, tz.clone())]),
            DataType::Timestamp(TimeUnit::Microsecond, tz)
        );
    }

    fn dummy_batch(rows: usize) -> DeltaBatch {
        use arrow_array::{Int64Array, RecordBatch};
        use arrow_schema::Schema;
        use deltaring_core::FrameEnvelope;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let rb = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from_iter_values(0..rows as i64))],
        )
        .unwrap();
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, rows as u32), rb, None, None)
            .unwrap()
    }

    #[test]
    fn r3_p1_3_reordered_struct_widening_and_fault_detection() {
        use arrow_array::{Int32Array, Int64Array, StringArray};

        // (a) Valid NULL in reordered struct branch must NOT trigger false-positive DLQ!
        let f_s1: Fields = vec![
            Arc::new(Field::new("a", DataType::Int64, true)),
            Arc::new(Field::new("b", DataType::Utf8, true)),
        ]
        .into();
        let f_s2: Fields = vec![
            Arc::new(Field::new("b", DataType::Utf8, true)),
            Arc::new(Field::new("a", DataType::Int64, true)),
        ]
        .into();
        let s1: ArrayRef = Arc::new(StructArray::new(
            f_s1.clone(),
            vec![
                Arc::new(Int64Array::from(vec![Some(10), Some(20)])),
                Arc::new(StringArray::from(vec![Some("x"), None])),
            ],
            None,
        ));
        let s2: ArrayRef = Arc::new(StructArray::new(
            f_s2,
            vec![
                Arc::new(StringArray::from(vec![Some("ok"), Some("y")])),
                Arc::new(Int64Array::from(vec![None, Some(99)])),
            ],
            None,
        ));
        let batch = dummy_batch(2);
        let mut faults = vec![FaultSet::new(), FaultSet::new()];
        let unified = unify_branch_arrays(vec![s1, s2], &mut faults, &batch).unwrap();
        assert!(faults[0].is_empty());
        assert!(faults[1].is_empty(), "valid NULL in reordered struct field must NOT trigger DLQ");
        assert_eq!(unified[1].data_type(), &DataType::Struct(f_s1));
        let st2 = unified[1].as_any().downcast_ref::<StructArray>().unwrap();
        let st2_a = st2.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let st2_b = st2.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert!(st2_a.is_null(0));
        assert_eq!(st2_a.value(1), 99);
        assert_eq!(st2_b.value(0), "ok");
        assert_eq!(st2_b.value(1), "y");

        // (b) Reordered non-null structs with mixed types: widens Int32+Int64 -> Int64 (no narrowing)
        // and routes invalid string-to-int cast to 1-bit DLQ instead of batch-killing Err!
        let f_nn1: Fields = vec![
            Arc::new(Field::new("a", DataType::Int32, false)),
            Arc::new(Field::new("b", DataType::Int64, false)),
        ]
        .into();
        let f_nn2: Fields = vec![
            Arc::new(Field::new("b", DataType::Utf8, false)),
            Arc::new(Field::new("a", DataType::Int64, false)),
        ]
        .into();
        let big = 5_000_000_000_i64;
        let nn1: ArrayRef = Arc::new(StructArray::new(
            f_nn1,
            vec![
                Arc::new(Int32Array::from(vec![1i32, 2])),
                Arc::new(Int64Array::from(vec![10i64, 20])),
            ],
            None,
        ));
        let nn2: ArrayRef = Arc::new(StructArray::new(
            f_nn2,
            vec![
                Arc::new(StringArray::from(vec!["42", "not_an_int"])),
                Arc::new(Int64Array::from(vec![big, 7])),
            ],
            None,
        ));
        let mut faults_nn = vec![FaultSet::new(), FaultSet::new()];
        let unified_nn = unify_branch_arrays(vec![nn1, nn2], &mut faults_nn, &batch).unwrap();
        assert!(faults_nn[0].is_empty());
        assert!(!faults_nn[1].has_fault(0), "valid row 0 must not fault");
        assert_eq!(faults_nn[1].get(1), Some(DlqErrorCode::CastOrNumericOverflow));
        let u2 = unified_nn[1].as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(u2.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), big);
        assert_eq!(u2.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 42);
        assert!(u2.column(1).as_any().downcast_ref::<Int64Array>().unwrap().is_null(1));

        // Duplicate field names match arrow-cast's by-name path (first matching field in RHS).
        let dup1 = DataType::Struct(
            vec![
                Arc::new(Field::new("a", DataType::Int32, false)),
                Arc::new(Field::new("a", DataType::Int64, false)),
            ]
            .into(),
        );
        let dup2 = DataType::Struct(
            vec![
                Arc::new(Field::new("b", DataType::Int32, false)),
                Arc::new(Field::new("a", DataType::Int64, false)),
            ]
            .into(),
        );
        let expected_dup = DataType::Struct(
            vec![
                Arc::new(Field::new("a", DataType::Int64, true)),
                Arc::new(Field::new("a", DataType::Int64, false)),
            ]
            .into(),
        );
        assert_eq!(widen_two_types(&dup1, &dup2), expected_dup);
    }

    #[test]
    fn r4_p1_1_struct_widening_matches_arrow_cast_three_way_dispatch() {
        use arrow_array::{Int32Array, Int64Array, StringArray};
        use arrow_buffer::OffsetBuffer;

        let big = 5_000_000_000_i64;
        let batch = dummy_batch(3);

        // (a) Same field count, differing names -> positional fallback widens Int32+Int64 & nullability.
        let diff1_f: Fields = vec![
            Arc::new(Field::new("x", DataType::Int32, false)),
            Arc::new(Field::new("y", DataType::Int64, false)),
        ]
        .into();
        let diff2_f: Fields = vec![
            Arc::new(Field::new("a", DataType::Int64, true)),
            Arc::new(Field::new("b", DataType::Utf8, false)),
        ]
        .into();
        let diff1: ArrayRef = Arc::new(StructArray::new(
            diff1_f,
            vec![
                Arc::new(Int32Array::from(vec![1i32, 2, 3])),
                Arc::new(Int64Array::from(vec![10i64, 20, 30])),
            ],
            None,
        ));
        let diff2: ArrayRef = Arc::new(StructArray::new(
            diff2_f,
            vec![
                Arc::new(Int64Array::from(vec![Some(big), None, Some(7)])),
                Arc::new(StringArray::from(vec!["42", "99", "bad"])),
            ],
            None,
        ));
        let mut f_diff = vec![FaultSet::new(), FaultSet::new()];
        let u_diff = unify_branch_arrays(vec![diff1, diff2], &mut f_diff, &batch).unwrap();
        assert!(f_diff[0].is_empty());
        assert!(!f_diff[1].has_fault(0), "big i64 must widen without fault");
        assert!(!f_diff[1].has_fault(1), "valid NULL in RHS must NOT fault");
        assert_eq!(f_diff[1].get(2), Some(DlqErrorCode::CastOrNumericOverflow));
        let st_d = u_diff[1].as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(st_d.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), big);
        assert!(st_d.column(0).as_any().downcast_ref::<Int64Array>().unwrap().is_null(1));
        assert_eq!(st_d.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 42);
        assert!(st_d.column(1).as_any().downcast_ref::<Int64Array>().unwrap().is_null(2));

        // (b) Subset-name struct (fs1 names subset of wider fs2) -> by-name match.
        let sub1_f: Fields = vec![Arc::new(Field::new("a", DataType::Int32, false))].into();
        let sub2_f: Fields = vec![
            Arc::new(Field::new("b", DataType::Utf8, false)),
            Arc::new(Field::new("a", DataType::Int64, true)),
        ]
        .into();
        let sub1: ArrayRef = Arc::new(StructArray::new(
            sub1_f.clone(),
            vec![Arc::new(Int32Array::from(vec![1i32, 2, 3]))],
            None,
        ));
        let sub2: ArrayRef = Arc::new(StructArray::new(
            sub2_f,
            vec![
                Arc::new(StringArray::from(vec!["ignored", "also_ignored", "x"])),
                Arc::new(Int64Array::from(vec![Some(big), None, Some(11)])),
            ],
            None,
        ));
        let mut f_sub = vec![FaultSet::new(), FaultSet::new()];
        let u_sub = unify_branch_arrays(vec![Arc::clone(&sub1), sub2], &mut f_sub, &batch).unwrap();
        assert!(f_sub[0].is_empty() && f_sub[1].is_empty());
        let st_s = u_sub[1].as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(st_s.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), big);
        assert!(st_s.column(0).as_any().downcast_ref::<Int64Array>().unwrap().is_null(1));

        // Subset-name with unparseable string in matched field -> 1-bit DLQ (no batch-killing Err).
        let sub2_str_f: Fields = vec![
            Arc::new(Field::new("b", DataType::Int64, false)),
            Arc::new(Field::new("a", DataType::Utf8, false)),
        ]
        .into();
        let sub2_str: ArrayRef = Arc::new(StructArray::new(
            sub2_str_f,
            vec![
                Arc::new(Int64Array::from(vec![1i64, 2, 3])),
                Arc::new(StringArray::from(vec!["12", "bad", "34"])),
            ],
            None,
        ));
        let mut f_sub_str = vec![FaultSet::new(), FaultSet::new()];
        let u_sub_str = unify_branch_arrays(vec![sub1, sub2_str], &mut f_sub_str, &batch).unwrap();
        assert!(f_sub_str[0].is_empty());
        assert!(!f_sub_str[1].has_fault(0) && !f_sub_str[1].has_fault(2));
        assert_eq!(f_sub_str[1].get(1), Some(DlqErrorCode::CastOrNumericOverflow));
        assert!(u_sub_str[1].as_any().downcast_ref::<StructArray>().unwrap().column(0).is_null(1));

        // (c) Wider RHS with differing names -> positional fallback (fs2.len() >= fs1.len()).
        let wide1_f: Fields = vec![Arc::new(Field::new("x", DataType::Int32, false))].into();
        let wide2_f: Fields = vec![
            Arc::new(Field::new("p", DataType::Int64, true)),
            Arc::new(Field::new("q", DataType::Utf8, false)),
        ]
        .into();
        let wide1: ArrayRef = Arc::new(StructArray::new(
            wide1_f.clone(),
            vec![Arc::new(Int32Array::from(vec![1i32, 2, 3]))],
            None,
        ));
        let wide2: ArrayRef = Arc::new(StructArray::new(
            wide2_f,
            vec![
                Arc::new(Int64Array::from(vec![Some(big), None, Some(5)])),
                Arc::new(StringArray::from(vec!["extra", "extra2", "extra3"])),
            ],
            None,
        ));
        let mut f_wide = vec![FaultSet::new(), FaultSet::new()];
        let u_wide = unify_branch_arrays(vec![Arc::clone(&wide1), wide2], &mut f_wide, &batch).unwrap();
        assert!(f_wide[0].is_empty() && f_wide[1].is_empty());
        let st_w = u_wide[1].as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(st_w.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), big);
        assert!(st_w.column(0).as_any().downcast_ref::<Int64Array>().unwrap().is_null(1));

        // Wider RHS positional fallback with unparseable string in slot 0 -> 1-bit DLQ.
        let wide2_bad_f: Fields = vec![
            Arc::new(Field::new("p", DataType::Utf8, false)),
            Arc::new(Field::new("q", DataType::Int64, false)),
        ]
        .into();
        let wide2_bad: ArrayRef = Arc::new(StructArray::new(
            wide2_bad_f,
            vec![
                Arc::new(StringArray::from(vec!["7", "bad", "9"])),
                Arc::new(Int64Array::from(vec![1i64, 2, 3])),
            ],
            None,
        ));
        let mut f_wb = vec![FaultSet::new(), FaultSet::new()];
        let _ = unify_branch_arrays(vec![wide1, wide2_bad], &mut f_wb, &batch).unwrap();
        assert!(!f_wb[1].has_fault(0) && !f_wb[1].has_fault(2));
        assert_eq!(f_wb[1].get(1), Some(DlqErrorCode::CastOrNumericOverflow));

        // (d) Duplicate field names in LHS matched against RHS by name (first match), with big i64, NULL, & "bad".
        let dup_l_f: Fields = vec![
            Arc::new(Field::new("a", DataType::Int32, false)),
            Arc::new(Field::new("a", DataType::Int64, false)),
        ]
        .into();
        let dup_r_f: Fields = vec![
            Arc::new(Field::new("b", DataType::Int32, false)),
            Arc::new(Field::new("a", DataType::Int64, true)),
        ]
        .into();
        let dup_l: ArrayRef = Arc::new(StructArray::new(
            dup_l_f.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1i32, 2, 3])),
                Arc::new(Int64Array::from(vec![10i64, 20, 30])),
            ],
            None,
        ));
        let dup_r: ArrayRef = Arc::new(StructArray::new(
            dup_r_f,
            vec![
                Arc::new(Int32Array::from(vec![9i32, 8, 7])),
                Arc::new(Int64Array::from(vec![Some(big), None, Some(44)])),
            ],
            None,
        ));
        let mut f_dup = vec![FaultSet::new(), FaultSet::new()];
        let u_dup = unify_branch_arrays(vec![Arc::clone(&dup_l), dup_r], &mut f_dup, &batch).unwrap();
        assert!(f_dup[0].is_empty() && f_dup[1].is_empty());
        let st_dup = u_dup[1].as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(st_dup.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), big);
        assert!(st_dup.column(0).as_any().downcast_ref::<Int64Array>().unwrap().is_null(1));
        assert_eq!(st_dup.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), big);
        assert!(st_dup.column(1).as_any().downcast_ref::<Int64Array>().unwrap().is_null(1));

        let dup_r_str_f: Fields = vec![
            Arc::new(Field::new("b", DataType::Int32, false)),
            Arc::new(Field::new("a", DataType::Utf8, false)),
        ]
        .into();
        let dup_r_str: ArrayRef = Arc::new(StructArray::new(
            dup_r_str_f,
            vec![
                Arc::new(Int32Array::from(vec![1i32, 2, 3])),
                Arc::new(StringArray::from(vec!["55", "bad", "77"])),
            ],
            None,
        ));
        let mut f_dup_str = vec![FaultSet::new(), FaultSet::new()];
        let _ = unify_branch_arrays(vec![dup_l, dup_r_str], &mut f_dup_str, &batch).unwrap();
        assert!(!f_dup_str[1].has_fault(0) && !f_dup_str[1].has_fault(2));
        assert_eq!(f_dup_str[1].get(1), Some(DlqErrorCode::CastOrNumericOverflow));

        // (e) Nested inside List<Struct>: differing names widen losslessly without Err.
        let ns1_f: Fields = vec![Arc::new(Field::new("x", DataType::Int32, false))].into();
        let ns2_f: Fields = vec![Arc::new(Field::new("a", DataType::Int64, false))].into();
        let ns1 = Arc::new(StructArray::new(
            ns1_f.clone(),
            vec![Arc::new(Int32Array::from(vec![1i32, 2, 3]))],
            None,
        ));
        let ns2 = Arc::new(StructArray::new(
            ns2_f.clone(),
            vec![Arc::new(Int64Array::from(vec![big, 20, 30]))],
            None,
        ));
        let offsets = OffsetBuffer::new(vec![0i32, 1, 2, 3].into());
        let l1: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new("item", DataType::Struct(ns1_f), false)),
            offsets.clone(),
            ns1,
            None,
        ));
        let l2: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new("item", DataType::Struct(ns2_f), false)),
            offsets,
            ns2,
            None,
        ));
        let mut f_list = vec![FaultSet::new(), FaultSet::new()];
        let u_list = unify_branch_arrays(vec![l1, l2], &mut f_list, &batch).unwrap();
        assert!(f_list[0].is_empty() && f_list[1].is_empty());
        let la2 = u_list[1].as_any().downcast_ref::<ListArray>().unwrap();
        let inner = la2.values().as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(inner.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), big);

        // (f) Narrower RHS with missing name falls back to LHS (None branch in widen_struct_fields).
        let lhs_wide = DataType::Struct(
            vec![
                Arc::new(Field::new("a", DataType::Int32, false)),
                Arc::new(Field::new("b", DataType::Int32, false)),
            ]
            .into(),
        );
        let rhs_narrow = DataType::Struct(vec![Arc::new(Field::new("a", DataType::Int64, false))].into());
        assert_eq!(widen_two_types(&lhs_wide, &rhs_narrow), lhs_wide);
    }

    #[test]
    fn r3_p1_4_date64_date32_and_naive_timestamp_unify_with_utc_timestamp_without_default_features() {
        use arrow_array::{
            Date32Array, Date64Array, TimestampMillisecondArray, TimestampSecondArray,
        };

        let utc: Option<Arc<str>> = Some(Arc::from("UTC"));
        let batch = dummy_batch(2);

        // 1. Date64 + Timestamp(Second, Some("UTC")) -> Timestamp(Millisecond, Some("UTC"))
        let d64_ms = 1_700_000_000_789_i64;
        let ts_sec = 1_700_000_001_i64;
        let a_d64: ArrayRef = Arc::new(Date64Array::from(vec![Some(d64_ms), None]));
        let a_ts_utc: ArrayRef = Arc::new(
            TimestampSecondArray::from(vec![None, Some(ts_sec)]).with_timezone_opt(utc.clone()),
        );
        let mut faults = vec![FaultSet::new(), FaultSet::new()];
        let out = unify_branch_arrays(vec![a_d64, Arc::clone(&a_ts_utc)], &mut faults, &batch)
            .expect("Date64 + Timestamp(Second, UTC) must succeed even under --no-default-features");
        assert!(faults[0].is_empty() && faults[1].is_empty());
        assert_eq!(out[0].data_type(), &DataType::Timestamp(TimeUnit::Millisecond, utc.clone()));
        assert_eq!(out[1].data_type(), &DataType::Timestamp(TimeUnit::Millisecond, utc.clone()));
        let c0 = out[0].as_any().downcast_ref::<TimestampMillisecondArray>().unwrap();
        let c1 = out[1].as_any().downcast_ref::<TimestampMillisecondArray>().unwrap();
        assert_eq!(c0.value(0), d64_ms, "Date64 milliseconds must be preserved");
        assert_eq!(c1.value(1), ts_sec * 1_000);

        // 2. Date32 + Timestamp(Second, Some("UTC")) -> Timestamp(Second, Some("UTC"))
        let a_d32: ArrayRef = Arc::new(Date32Array::from(vec![Some(19_675), None]));
        let mut faults_d32 = vec![FaultSet::new(), FaultSet::new()];
        let out_d32 = unify_branch_arrays(vec![a_d32, Arc::clone(&a_ts_utc)], &mut faults_d32, &batch)
            .expect("Date32 + Timestamp(Second, UTC) must succeed");
        assert!(faults_d32[0].is_empty() && faults_d32[1].is_empty());
        assert_eq!(out_d32[0].data_type(), &DataType::Timestamp(TimeUnit::Second, utc.clone()));
        assert_eq!(
            out_d32[0].as_any().downcast_ref::<TimestampSecondArray>().unwrap().value(0),
            19_675_i64 * 86_400
        );

        // 3. Timestamp(Second, None) + Timestamp(Second, Some("UTC")) -> Timestamp(Second, Some("UTC"))
        let a_naive: ArrayRef = Arc::new(TimestampSecondArray::from(vec![Some(ts_sec), None]));
        let mut faults_naive = vec![FaultSet::new(), FaultSet::new()];
        let out_naive = unify_branch_arrays(vec![a_naive, a_ts_utc], &mut faults_naive, &batch)
            .expect("Timestamp(Second, None) + Timestamp(Second, UTC) must succeed");
        assert!(faults_naive[0].is_empty() && faults_naive[1].is_empty());
        assert_eq!(out_naive[0].data_type(), &DataType::Timestamp(TimeUnit::Second, utc));
        assert_eq!(
            out_naive[0].as_any().downcast_ref::<TimestampSecondArray>().unwrap().value(0),
            ts_sec
        );
    }

    #[test]
    fn r9_p1_3_scrub_non_finite_preserves_size_zero_fixed_size_list_length() {
        use arrow_buffer::OffsetBuffer;

        let batch = dummy_batch(3);
        let item_f64 = Arc::new(Field::new("item", DataType::Float64, false));

        // 1) Struct { z: FixedSizeList(Float64, 0) [non-null, len=3], v: Float64 } with NaN in row 0
        let z1 = FixedSizeListArray::try_new_with_length(
            Arc::clone(&item_f64),
            0,
            Arc::new(Float64Array::from(Vec::<f64>::new())),
            None,
            3,
        )
        .unwrap();
        let z2 = FixedSizeListArray::try_new_with_length(
            Arc::clone(&item_f64),
            0,
            Arc::new(Float64Array::from(Vec::<f64>::new())),
            None,
            3,
        )
        .unwrap();
        let fields: Fields = vec![
            Arc::new(Field::new("z", DataType::FixedSizeList(Arc::clone(&item_f64), 0), false)),
            Arc::new(Field::new("v", DataType::Float64, false)),
        ]
        .into();
        let s1: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            vec![Arc::new(z1) as ArrayRef, Arc::new(Float64Array::from(vec![f64::NAN, 2.5, 3.5]))],
            None,
        ));
        let s2: ArrayRef = Arc::new(StructArray::new(
            fields,
            vec![Arc::new(z2) as ArrayRef, Arc::new(Float64Array::from(vec![10.0, 20.0, 30.0]))],
            None,
        ));

        let mut faults = vec![FaultSet::new(), FaultSet::new()];
        let unified = unify_branch_arrays(vec![s1, s2], &mut faults, &batch)
            .expect("size==0 non-null FixedSizeList sibling of NaN must not crash batch");
        assert_eq!(faults[0].get(0), Some(DlqErrorCode::NonFiniteFloat));
        assert!(!faults[0].has_fault(1) && !faults[0].has_fault(2));
        assert!(faults[1].is_empty());

        let u0 = unified[0].as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(u0.len(), 3);
        let u0_z = u0.column(0).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        assert_eq!(u0_z.len(), 3, "size==0 FixedSizeList must preserve len == 3");
        assert_eq!(u0_z.null_count(), 0);
        let u0_v = u0.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(u0_v.values().as_ref(), &[0.0, 2.5, 3.5]);

        // 2) Struct { lz: List<FixedSizeList(Float64, 0)> [offsets 0,1,3,5], v: Float64 } with NaN
        let fsl_5 = FixedSizeListArray::try_new_with_length(
            Arc::clone(&item_f64),
            0,
            Arc::new(Float64Array::from(Vec::<f64>::new())),
            None,
            5,
        )
        .unwrap();
        let lz_item = Arc::new(Field::new("item", DataType::FixedSizeList(item_f64, 0), false));
        let lz1 = ListArray::try_new(
            Arc::clone(&lz_item),
            OffsetBuffer::new(vec![0i32, 1, 3, 5].into()),
            Arc::new(fsl_5.clone()),
            None,
        )
        .unwrap();
        let lz2 = ListArray::try_new(
            Arc::clone(&lz_item),
            OffsetBuffer::new(vec![0i32, 1, 3, 5].into()),
            Arc::new(fsl_5),
            None,
        )
        .unwrap();
        let lfields: Fields = vec![
            Arc::new(Field::new("lz", DataType::List(lz_item), false)),
            Arc::new(Field::new("v", DataType::Float64, false)),
        ]
        .into();
        let ls1: ArrayRef = Arc::new(StructArray::new(
            lfields.clone(),
            vec![Arc::new(lz1) as ArrayRef, Arc::new(Float64Array::from(vec![f64::INFINITY, 1.0, 2.0]))],
            None,
        ));
        let ls2: ArrayRef = Arc::new(StructArray::new(
            lfields,
            vec![Arc::new(lz2) as ArrayRef, Arc::new(Float64Array::from(vec![3.0, 4.0, 5.0]))],
            None,
        ));
        let mut lfaults = vec![FaultSet::new(), FaultSet::new()];
        let lunified = unify_branch_arrays(vec![ls1, ls2], &mut lfaults, &batch)
            .expect("List<FixedSizeList(Float64, 0)> sibling of Inf must preserve inner len");
        assert_eq!(lfaults[0].get(0), Some(DlqErrorCode::NonFiniteFloat));
        assert!(!lfaults[0].has_fault(1) && !lfaults[0].has_fault(2));
        let lu0 = lunified[0].as_any().downcast_ref::<StructArray>().unwrap();
        let lu0_lz = lu0.column(0).as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(lu0_lz.len(), 3);
        assert_eq!(lu0_lz.values().len(), 5);
    }
}
