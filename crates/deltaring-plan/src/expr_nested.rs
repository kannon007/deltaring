//! Nested `Struct`, `List`, `JSON` (`json_scanner`), `CASE WHEN`, and `COALESCE` evaluators.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.
//! - `StructField` performs zero-copy `Arc::clone` of child column, propagating outer nulls.
//! - `JsonGet` pre-splits JSON paths outside row loops and reuses `JsonExtractScratch` across
//!   rows via `extract_json_object_paths_into` (`MAX_JSON_DEPTH=64`).

use std::sync::Arc;

use arrow_array::builder::StringViewBuilder;
use arrow_array::{
    make_array, new_null_array, Array, ArrayRef, BooleanArray, Int64Array, LargeListArray,
    ListArray, NullArray, StructArray,
};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer, ScalarBuffer};
use arrow_schema::DataType;
use arrow_select::interleave::interleave;
use arrow_select::nullif::nullif;
use deltaring_core::{DeltaBatch, DlqErrorCode, LogicalNullMask};

use crate::error::PlanError;
use crate::expr::LiteralValue;
use crate::expr_coerce::unify_branch_arrays;
use crate::expr_eval::{EvalOut, FaultSet};
use crate::expr_funcs::ScalarFunc;
use crate::expr_val::{ColumnarValue, IntArg, StrArg};
use crate::stdlib_sync::json_scanner::{extract_json_object_paths_into, JsonExtractScratch};

pub(crate) fn eval_struct_field_named(
    mut st_eval: EvalOut, field_name: &str, batch: &DeltaBatch,
) -> Result<EvalOut, PlanError> {
    let arr = st_eval.val.into_array(batch.num_rows(), batch, &mut st_eval.faults)?;
    let st = arr.as_any().downcast_ref::<StructArray>().ok_or_else(|| {
        PlanError::ExprEval(format!("struct_field expects Struct, got {:?}", arr.data_type()))
    })?;
    let child = st
        .column_by_name(field_name)
        .ok_or_else(|| PlanError::ExprEval(format!("struct has no field '{field_name}'")))?;
    let out = if st.null_count() == 0 || child.data_type() == &DataType::Null {
        Arc::clone(child)
    } else if matches!(child.data_type(), DataType::RunEndEncoded(_, _) | DataType::Union(_, _)) {
        let mask = BooleanArray::new(!st.nulls().expect("st.null_count() > 0").inner(), None);
        nullif(child.as_ref(), &mask).map_err(|e| PlanError::ExprEval(e.to_string()))?
    } else {
        let merged = NullBuffer::union(st.nulls(), child.nulls());
        let data = child
            .to_data()
            .into_builder()
            .nulls(merged)
            .build()
            .map_err(|e| PlanError::ExprEval(e.to_string()))?;
        make_array(data)
    };
    Ok(EvalOut { val: ColumnarValue::Array(out), faults: st_eval.faults })
}

fn eval_list_contains(
    list_arr: &ArrayRef, needle_val: &ColumnarValue, rows: usize,
) -> Result<ArrayRef, PlanError> {
    let (values, offsets_32, offsets_64) = match list_arr.data_type() {
        DataType::List(_) => {
            let la = list_arr.as_any().downcast_ref::<ListArray>().expect("list");
            (la.values(), Some(la.value_offsets()), None)
        }
        DataType::LargeList(_) => {
            let la = list_arr.as_any().downcast_ref::<LargeListArray>().expect("llist");
            (la.values(), None, Some(la.value_offsets()))
        }
        other => return Err(PlanError::ExprEval(format!("list_contains expects List, got {other:?}"))),
    };

    let ndt = needle_val.data_type();
    let out_nulls = match needle_val {
        ColumnarValue::Scalar(LiteralValue::Null) => {
            return Ok(Arc::new(BooleanArray::from(vec![None; rows])));
        }
        ColumnarValue::Scalar(_) => list_arr.nulls().cloned(),
        ColumnarValue::Array(a) => {
            if matches!(
                a.data_type(),
                DataType::Null | DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _) | DataType::Union(_, _)
            ) {
                let m0 = LogicalNullMask::from_array(list_arr.as_ref());
                let m1 = LogicalNullMask::from_array(a.as_ref());
                let mut nb = arrow_buffer::NullBufferBuilder::new(rows);
                for r in 0..rows {
                    nb.append(m0.is_valid(r) && m1.is_valid(r));
                }
                nb.finish()
            } else {
                NullBuffer::union(list_arr.nulls(), a.nulls())
            }
        }
    };
    let has_nulls = out_nulls.as_ref().is_some_and(|n| n.null_count() > 0);
    let mut b = BooleanBufferBuilder::new(rows);

    let offset_range = |r: usize| match (offsets_32, offsets_64) {
        (Some(o), _) => (o[r] as usize, o[r + 1] as usize),
        (_, Some(o)) => (o[r] as usize, o[r + 1] as usize),
        _ => unreachable!(),
    };
    match (values.data_type(), &ndt) {
        (DataType::Int64, DataType::Int64) => {
            let (elem_arr, needle_arg) = (values.as_any().downcast_ref::<Int64Array>().expect("i64"), IntArg::from_val(needle_val));
            for r in 0..rows {
                if has_nulls && out_nulls.as_ref().expect("nulls").is_null(r) { b.append(false); continue; }
                let (s, e) = offset_range(r);
                let target = needle_arg.get(r).expect("valid needle");
                b.append((s..e).any(|i| elem_arr.is_valid(i) && elem_arr.value(i) == target));
            }
        }
        (DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8,
         DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8) => {
            let (elem_sv, needle_sv) = (StrArg::from_array(values), StrArg::from_val(needle_val));
            for r in 0..rows {
                if has_nulls && out_nulls.as_ref().expect("nulls").is_null(r) { b.append(false); continue; }
                let (s, e) = offset_range(r);
                let target = needle_sv.get(r).unwrap_or("");
                b.append((s..e).any(|i| elem_sv.get(i) == Some(target)));
            }
        }
        _ => for _ in 0..rows { b.append(false); },
    }
    Ok(Arc::new(BooleanArray::new(b.finish(), out_nulls)))
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn append_json_path<'a>(
    raw: &'a str, paths: &[Vec<&str>], max_depth: usize, r: usize, batch: &DeltaBatch,
    scratch: &mut JsonExtractScratch<'a>, b: &mut StringViewBuilder, faults: &mut FaultSet,
) {
    match extract_json_object_paths_into(raw, paths, max_depth, scratch) {
        Ok(()) => match scratch.results[0].as_deref() {
            Some(s) => b.append_value(s),
            None => b.append_null(),
        },
        Err(()) => {
            faults.record(batch, r, DlqErrorCode::MalformedPayload);
            b.append_null();
        }
    }
}

fn eval_json_get(
    args: &[ColumnarValue], rows: usize, batch: &DeltaBatch, faults: &mut FaultSet,
) -> Result<ArrayRef, PlanError> {
    let (json_sv, path_sv) = (StrArg::from_val(&args[0]), StrArg::from_val(&args[1]));
    let mut b = StringViewBuilder::with_capacity(rows);

    if let Some(const_opt) = path_sv.as_const() {
        let Some(path_str) = const_opt else {
            return Ok(Arc::new(arrow_array::StringViewArray::from(vec![None::<&str>; rows])));
        };
        let segs: Vec<&str> = path_str.trim_start_matches("$.").split('.').filter(|s| !s.is_empty()).collect();
        let max_depth = segs.len();
        let paths = [segs];
        let mut scratch = JsonExtractScratch::new(1, max_depth);
        for r in 0..rows {
            match json_sv.get(r) {
                Some(raw) => append_json_path(raw, &paths, max_depth, r, batch, &mut scratch, &mut b, faults),
                None => b.append_null(),
            }
        }
    } else {
        let mut scratch = JsonExtractScratch::new(1, 8);
        let mut seg_buf: Vec<&str> = Vec::with_capacity(8);
        for r in 0..rows {
            match (json_sv.get(r), path_sv.get(r)) {
                (Some(raw), Some(path_str)) => {
                    seg_buf.clear();
                    seg_buf.extend(path_str.trim_start_matches("$.").split('.').filter(|s| !s.is_empty()));
                    let max_depth = seg_buf.len();
                    let paths = [seg_buf.clone()];
                    append_json_path(raw, &paths, max_depth, r, batch, &mut scratch, &mut b, faults);
                }
                _ => b.append_null(),
            }
        }
    }
    Ok(Arc::new(b.finish()))
}

pub(crate) fn eval_nested_func(
    func: ScalarFunc, args: &[ColumnarValue], batch: &DeltaBatch, mut faults: FaultSet,
) -> Result<EvalOut, PlanError> {
    let rows = batch.num_rows();
    match func {
        ScalarFunc::StructField => {
            if args.len() != 2 {
                return Err(PlanError::ExprEval("struct_field expects (struct, field_name)".into()));
            }
            let sv1 = StrArg::from_val(&args[1]);
            let field_name = match sv1.as_const() {
                Some(Some(s)) => s,
                Some(None) => return Err(PlanError::ExprEval("struct_field requires non-null string field name".into())),
                None => {
                    if rows == 0 {
                        return Err(PlanError::ExprEval(
                            "struct_field requires a string literal field name on empty batches".into(),
                        ));
                    }
                    sv1.get(0).ok_or_else(|| PlanError::ExprEval("struct_field requires non-null string field name".into()))?
                }
            };
            eval_struct_field_named(EvalOut { val: args[0].clone(), faults }, field_name, batch)
        }
        ScalarFunc::ListLength => {
            if args.len() != 1 { return Err(PlanError::ExprEval("list_length expects 1 arg".into())); }
            let a0 = args[0].to_array(rows, batch, &mut faults)?;
            let mut out = Vec::with_capacity(rows);
            let nulls = a0.nulls().cloned();
            match a0.data_type() {
                DataType::List(_) => {
                    let la = a0.as_any().downcast_ref::<ListArray>().expect("list");
                    let offs = la.value_offsets();
                    for r in 0..rows { out.push(i64::from(offs[r + 1] - offs[r])); }
                }
                DataType::LargeList(_) => {
                    let la = a0.as_any().downcast_ref::<LargeListArray>().expect("large list");
                    let offs = la.value_offsets();
                    for r in 0..rows { out.push(offs[r + 1] - offs[r]); }
                }
                other => return Err(PlanError::ExprEval(format!("list_length expects List, got {other:?}"))),
            }
            Ok(EvalOut { val: ColumnarValue::Array(Arc::new(Int64Array::new(ScalarBuffer::from(out), nulls))), faults })
        }
        ScalarFunc::ListElement => {
            if args.len() != 2 { return Err(PlanError::ExprEval("list_element expects (list, 1_based_idx)".into())); }
            let a0 = args[0].to_array(rows, batch, &mut faults)?;
            let (elem_dt, values): (DataType, &ArrayRef) = match a0.data_type() {
                DataType::List(f) => (f.data_type().clone(), a0.as_any().downcast_ref::<ListArray>().expect("list").values()),
                DataType::LargeList(f) => (f.data_type().clone(), a0.as_any().downcast_ref::<LargeListArray>().expect("llist").values()),
                other => return Err(PlanError::ExprEval(format!("list_element expects List, got {other:?}"))),
            };
            let null_single = new_null_array(&elem_dt, 1);
            let mut indices: Vec<(usize, usize)> = Vec::with_capacity(rows);
            let la32 = a0.as_any().downcast_ref::<ListArray>();
            let la64 = a0.as_any().downcast_ref::<LargeListArray>();
            let idx_arg = IntArg::from_val(&args[1]);
            for r in 0..rows {
                let idx1 = idx_arg.get(r);
                if a0.is_null(r) || idx1.is_none_or(|i| i <= 0) {
                    indices.push((0, 0));
                    continue;
                }
                let zero_idx = (idx1.unwrap() - 1) as usize;
                let (start, end) = if let Some(la) = la32 {
                    let offs = la.value_offsets();
                    (offs[r] as usize, offs[r + 1] as usize)
                } else {
                    let offs = la64.expect("llist").value_offsets();
                    (offs[r] as usize, offs[r + 1] as usize)
                };
                indices.push(if zero_idx < end.saturating_sub(start) { (1, start + zero_idx) } else { (0, 0) });
            }
            let refs: [&dyn Array; 2] = [null_single.as_ref(), values.as_ref()];
            let out = interleave(&refs, &indices).map_err(|e| PlanError::ExprEval(e.to_string()))?;
            Ok(EvalOut { val: ColumnarValue::Array(out), faults })
        }
        ScalarFunc::ListContains => {
            if args.len() != 2 { return Err(PlanError::ExprEval("list_contains expects (list, needle)".into())); }
            let a0 = args[0].to_array(rows, batch, &mut faults)?;
            let out = eval_list_contains(&a0, &args[1], rows)?;
            Ok(EvalOut { val: ColumnarValue::Array(out), faults })
        }
        ScalarFunc::JsonGet => {
            if args.len() != 2 { return Err(PlanError::ExprEval("json_get expects (json_str, dot_path)".into())); }
            let out = eval_json_get(args, rows, batch, &mut faults)?;
            Ok(EvalOut { val: ColumnarValue::Array(out), faults })
        }
        _ => unreachable!(),
    }
}

pub(crate) fn eval_coalesce(items: Vec<EvalOut>, batch: &DeltaBatch) -> Result<EvalOut, PlanError> {
    if items.is_empty() {
        return Err(PlanError::ExprEval("COALESCE requires at least one argument".into()));
    }
    let rows = batch.num_rows();
    let mut item_faults = Vec::with_capacity(items.len());
    let mut arrays = Vec::with_capacity(items.len());
    for mut item in items {
        let arr = item.val.into_array(rows, batch, &mut item.faults)?;
        item_faults.push(item.faults);
        arrays.push(arr);
    }
    let unified = unify_branch_arrays(arrays, &mut item_faults, batch)?;
    let refs: Vec<&dyn Array> = unified.iter().map(Arc::as_ref).collect();
    let masks: Vec<LogicalNullMask<'_>> =
        unified.iter().map(|a| LogicalNullMask::from_array(a.as_ref())).collect();
    let mut faults = FaultSet::new();
    let mut indices = Vec::with_capacity(rows);
    let last_idx = unified.len() - 1;
    for r in 0..rows {
        let mut pick = last_idx;
        for i in 0..unified.len() {
            if let Some(code) = item_faults[i].get(r) {
                faults.insert_raw(r, code);
                pick = i;
                break;
            }
            if masks[i].is_valid(r) {
                pick = i;
                break;
            }
        }
        indices.push((pick, r));
    }
    let out = interleave(&refs, &indices).map_err(|e| PlanError::ExprEval(e.to_string()))?;
    Ok(EvalOut { val: ColumnarValue::Array(out), faults })
}

enum CondVal {
    Scalar(Option<bool>),
    Array(BooleanArray),
}

impl CondVal {
    #[inline]
    fn is_true(&self, r: usize) -> bool {
        match self {
            Self::Scalar(b) => *b == Some(true),
            Self::Array(a) => a.is_valid(r) && a.value(r),
        }
    }
}

pub(crate) fn eval_case(
    when_then: Vec<(EvalOut, EvalOut)>, else_out: Option<EvalOut>, batch: &DeltaBatch,
) -> Result<EvalOut, PlanError> {
    if when_then.is_empty() {
        return Err(PlanError::ExprEval("CASE requires at least one WHEN branch".into()));
    }
    let rows = batch.num_rows();
    let mut when_faults = Vec::with_capacity(when_then.len());
    let mut val_faults = Vec::with_capacity(when_then.len() + 1);
    let mut conds: Vec<CondVal> = Vec::with_capacity(when_then.len());
    let mut raw_vals: Vec<ArrayRef> = Vec::with_capacity(when_then.len() + 1);
    for (w, mut t) in when_then {
        let cond = match w.val {
            ColumnarValue::Scalar(LiteralValue::Boolean(b)) => CondVal::Scalar(Some(b)),
            ColumnarValue::Scalar(LiteralValue::Null) => CondVal::Scalar(None),
            ColumnarValue::Scalar(other) => return Err(PlanError::ExprEval(format!(
                "CASE WHEN must be Boolean, got {:?}", crate::expr_val::literal_data_type(&other)
            ))),
            ColumnarValue::Array(arr) if arr.data_type() == &DataType::Null => CondVal::Scalar(None),
            ColumnarValue::Array(arr) => CondVal::Array(
                arr.as_any().downcast_ref::<BooleanArray>().ok_or_else(|| {
                    PlanError::ExprEval(format!("CASE WHEN must be Boolean, got {:?}", arr.data_type()))
                })?.clone(),
            ),
        };
        let t_arr = t.val.into_array(rows, batch, &mut t.faults)?;
        when_faults.push(w.faults);
        val_faults.push(t.faults);
        conds.push(cond);
        raw_vals.push(t_arr);
    }
    let else_idx = raw_vals.len();
    match else_out {
        Some(mut e) => { raw_vals.push(e.val.into_array(rows, batch, &mut e.faults)?); val_faults.push(e.faults); }
        None => { raw_vals.push(Arc::new(NullArray::new(rows))); val_faults.push(FaultSet::new()); }
    }
    let unified = unify_branch_arrays(raw_vals, &mut val_faults, batch)?;
    let refs: Vec<&dyn Array> = unified.iter().map(Arc::as_ref).collect();
    let mut faults = FaultSet::new();
    let mut indices = Vec::with_capacity(rows);
    for r in 0..rows {
        let mut chosen = else_idx;
        let mut matched = false;
        for (i, c) in conds.iter().enumerate() {
            if let Some(code) = when_faults[i].get(r) {
                faults.insert_raw(r, code);
                chosen = i;
                matched = true;
                break;
            }
            if c.is_true(r) {
                if let Some(code) = val_faults[i].get(r) { faults.insert_raw(r, code); }
                chosen = i;
                matched = true;
                break;
            }
        }
        if !matched {
            if let Some(code) = val_faults[else_idx].get(r) { faults.insert_raw(r, code); }
        }
        indices.push((chosen, r));
    }
    let out = interleave(&refs, &indices).map_err(|e| PlanError::ExprEval(e.to_string()))?;
    Ok(EvalOut { val: ColumnarValue::Array(out), faults })
}
