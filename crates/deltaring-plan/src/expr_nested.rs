//! Nested `Struct`, `List`, `JSON` (`json_scanner`), `CASE WHEN`, and `COALESCE` evaluators.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.
//! - `StructField` performs zero-copy `Arc::clone` of child column, propagating outer nulls.
//! - `JsonGet` reuses `stdlib_sync::json_scanner::extract_json_object_paths` (`MAX_JSON_DEPTH=64`),
//!   routing malformed JSON strictly to `DlqErrorCode::MalformedPayload` on `1-bit dlq_mask`.

use std::sync::Arc;

use arrow_array::builder::StringViewBuilder;
use arrow_array::{
    make_array, new_null_array, Array, ArrayRef, BooleanArray, Int64Array, LargeListArray,
    ListArray, StructArray,
};
use arrow_buffer::NullBuffer;
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::DataType;
use arrow_select::interleave::interleave;
use deltaring_core::{DeltaBatch, DlqErrorCode};

use crate::error::PlanError;
use crate::expr_decimal::extract_str_opt;
use crate::expr_eval::{EvalOut, FaultSet};
use crate::expr_funcs::ScalarFunc;
use crate::stdlib_sync::json_scanner::extract_json_object_paths;

pub(crate) fn eval_struct_field_named(
    st_eval: EvalOut,
    field_name: &str,
) -> Result<EvalOut, PlanError> {
    let st = st_eval
        .array
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            PlanError::ExprEval(format!(
                "struct_field expects Struct, got {:?}",
                st_eval.array.data_type()
            ))
        })?;
    let child = st
        .column_by_name(field_name)
        .ok_or_else(|| PlanError::ExprEval(format!("struct has no field '{field_name}'")))?;
    let out = if st.null_count() == 0 {
        Arc::clone(child)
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
    Ok(EvalOut { array: out, faults: st_eval.faults })
}

pub(crate) fn eval_nested_func(
    func: ScalarFunc,
    args: &[ArrayRef],
    batch: &DeltaBatch,
    mut faults: FaultSet,
) -> Result<EvalOut, PlanError> {
    let rows = batch.num_rows();
    match func {
        ScalarFunc::StructField => {
            if args.len() != 2 {
                return Err(PlanError::ExprEval("struct_field expects (struct, field_name)".into()));
            }
            if args[1].is_empty() {
                return Err(PlanError::ExprEval(
                    "struct_field requires a string literal field name on empty batches".into(),
                ));
            }
            let field_name = extract_str_opt(&args[1], 0)
                .ok_or_else(|| PlanError::ExprEval("struct_field requires non-null string field name".into()))?;
            eval_struct_field_named(EvalOut { array: Arc::clone(&args[0]), faults }, field_name)
        }
        ScalarFunc::ListLength => {
            if args.len() != 1 {
                return Err(PlanError::ExprEval("list_length expects 1 arg".into()));
            }
            let out: Int64Array = match args[0].data_type() {
                DataType::List(_) => {
                    let la = args[0].as_any().downcast_ref::<ListArray>().expect("list");
                    (0..rows).map(|r| la.is_valid(r).then(|| la.value_length(r) as i64)).collect()
                }
                DataType::LargeList(_) => {
                    let la = args[0].as_any().downcast_ref::<LargeListArray>().expect("large list");
                    (0..rows).map(|r| la.is_valid(r).then(|| la.value_length(r))).collect()
                }
                other => return Err(PlanError::ExprEval(format!("list_length expects List, got {other:?}"))),
            };
            Ok(EvalOut { array: Arc::new(out), faults })
        }
        ScalarFunc::ListElement => {
            if args.len() != 2 {
                return Err(PlanError::ExprEval("list_element expects (list, 1_based_idx)".into()));
            }
            let (elem_dt, values): (DataType, &ArrayRef) = match args[0].data_type() {
                DataType::List(f) => {
                    let la = args[0].as_any().downcast_ref::<ListArray>().expect("list");
                    (f.data_type().clone(), la.values())
                }
                DataType::LargeList(f) => {
                    let la = args[0].as_any().downcast_ref::<LargeListArray>().expect("llist");
                    (f.data_type().clone(), la.values())
                }
                other => return Err(PlanError::ExprEval(format!("list_element expects List, got {other:?}"))),
            };
            let null_single = new_null_array(&elem_dt, 1);
            let mut indices: Vec<(usize, usize)> = Vec::with_capacity(rows);
            let la32 = args[0].as_any().downcast_ref::<ListArray>();
            let la64 = args[0].as_any().downcast_ref::<LargeListArray>();
            let idx_i64 = args[1].as_any().downcast_ref::<Int64Array>();
            let idx_i32 = args[1].as_any().downcast_ref::<arrow_array::Int32Array>();

            for r in 0..rows {
                let idx1 = if let Some(a) = idx_i64 {
                    a.is_valid(r).then(|| a.value(r))
                } else if let Some(a) = idx_i32 {
                    a.is_valid(r).then(|| i64::from(a.value(r)))
                } else {
                    None
                };
                if args[0].is_null(r) || idx1.is_none_or(|i| i <= 0) {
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
                if zero_idx < end.saturating_sub(start) {
                    indices.push((1, start + zero_idx));
                } else {
                    indices.push((0, 0));
                }
            }
            let refs: [&dyn Array; 2] = [null_single.as_ref(), values.as_ref()];
            let out = interleave(&refs, &indices).map_err(|e| PlanError::ExprEval(e.to_string()))?;
            Ok(EvalOut { array: out, faults })
        }
        ScalarFunc::ListContains => {
            if args.len() != 2 {
                return Err(PlanError::ExprEval("list_contains expects (list, needle)".into()));
            }
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if args[0].is_null(r) || args[1].is_null(r) {
                    out.push(None);
                    continue;
                }
                let sub = match args[0].data_type() {
                    DataType::List(_) => args[0].as_any().downcast_ref::<ListArray>().expect("list").value(r),
                    DataType::LargeList(_) => args[0].as_any().downcast_ref::<LargeListArray>().expect("llist").value(r),
                    other => return Err(PlanError::ExprEval(format!("list_contains expects List, got {other:?}"))),
                };
                let found = match (sub.data_type(), args[1].data_type()) {
                    (DataType::Int64, DataType::Int64) => {
                        let needle = args[1].as_any().downcast_ref::<Int64Array>().expect("i64").value(r);
                        let la = sub.as_any().downcast_ref::<Int64Array>().expect("i64");
                        (0..la.len()).any(|i| la.is_valid(i) && la.value(i) == needle)
                    }
                    (DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8, DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8) => {
                        let needle = extract_str_opt(&args[1], r).unwrap_or("");
                        (0..sub.len()).any(|i| extract_str_opt(&sub, i) == Some(needle))
                    }
                    _ => false,
                };
                out.push(Some(found));
            }
            Ok(EvalOut { array: Arc::new(BooleanArray::from(out)), faults })
        }
        ScalarFunc::JsonGet => {
            if args.len() != 2 {
                return Err(PlanError::ExprEval("json_get expects (json_str, dot_path)".into()));
            }
            let mut b = StringViewBuilder::with_capacity(rows);
            for r in 0..rows {
                match (extract_str_opt(&args[0], r), extract_str_opt(&args[1], r)) {
                    (Some(raw), Some(path_str)) => {
                        let segs: Vec<&str> = path_str.trim_start_matches("$.").split('.').filter(|s| !s.is_empty()).collect();
                        match extract_json_object_paths(raw, &[segs]) {
                            Ok(vals) => match vals.first().and_then(|v| v.as_deref()) {
                                Some(s) => b.append_value(s),
                                None => b.append_null(),
                            },
                            Err(()) => {
                                faults.record(batch, r, DlqErrorCode::MalformedPayload);
                                b.append_null();
                            }
                        }
                    }
                    _ => b.append_null(),
                }
            }
            Ok(EvalOut { array: Arc::new(b.finish()), faults })
        }
        _ => unreachable!(),
    }
}

fn unify_branch_arrays(arrays: Vec<ArrayRef>) -> Result<Vec<ArrayRef>, PlanError> {
    let target_dt = arrays
        .iter()
        .map(|a| a.data_type())
        .find(|dt| **dt != DataType::Null)
        .cloned()
        .unwrap_or(DataType::Null);
    if target_dt == DataType::Null {
        return Ok(arrays);
    }
    let eff_dt = match target_dt {
        DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View,
        other => other,
    };
    let opts = CastOptions { safe: true, ..Default::default() };
    arrays
        .into_iter()
        .map(|a| {
            if a.data_type() == &DataType::Null {
                Ok(new_null_array(&eff_dt, a.len()))
            } else if a.data_type() == &eff_dt {
                Ok(a)
            } else {
                cast_with_options(&a, &eff_dt, &opts)
                    .map_err(|e| PlanError::ExprEval(format!("branch coercion to {eff_dt:?}: {e}")))
            }
        })
        .collect()
}

pub(crate) fn eval_coalesce(items: Vec<EvalOut>, rows: usize) -> Result<EvalOut, PlanError> {
    if items.is_empty() {
        return Err(PlanError::ExprEval("COALESCE requires at least one argument".into()));
    }
    let mut item_faults = Vec::with_capacity(items.len());
    let mut arrays = Vec::with_capacity(items.len());
    for item in items {
        item_faults.push(item.faults);
        arrays.push(item.array);
    }
    let unified = unify_branch_arrays(arrays)?;
    let refs: Vec<&dyn Array> = unified.iter().map(Arc::as_ref).collect();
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
            if unified[i].is_valid(r) {
                pick = i;
                break;
            }
        }
        indices.push((pick, r));
    }
    let out = interleave(&refs, &indices).map_err(|e| PlanError::ExprEval(e.to_string()))?;
    Ok(EvalOut { array: out, faults })
}

pub(crate) fn eval_case(
    when_then: Vec<(EvalOut, EvalOut)>,
    else_out: Option<EvalOut>,
    rows: usize,
) -> Result<EvalOut, PlanError> {
    if when_then.is_empty() {
        return Err(PlanError::ExprEval("CASE requires at least one WHEN branch".into()));
    }
    let mut when_faults = Vec::with_capacity(when_then.len());
    let mut then_faults = Vec::with_capacity(when_then.len());
    let mut conds: Vec<BooleanArray> = Vec::with_capacity(when_then.len());
    let mut raw_vals: Vec<ArrayRef> = Vec::with_capacity(when_then.len() + 1);
    for (w, t) in when_then {
        let b = if w.array.data_type() == &DataType::Null {
            BooleanArray::from(vec![None; rows])
        } else {
            w.array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| PlanError::ExprEval(format!("CASE WHEN must be Boolean, got {:?}", w.array.data_type())))?
                .clone()
        };
        when_faults.push(w.faults);
        then_faults.push(t.faults);
        conds.push(b);
        raw_vals.push(t.array);
    }
    let else_idx = raw_vals.len();
    let else_faults = match else_out {
        Some(e) => {
            raw_vals.push(e.array);
            e.faults
        }
        None => {
            raw_vals.push(Arc::new(arrow_array::NullArray::new(rows)));
            FaultSet::new()
        }
    };
    let unified = unify_branch_arrays(raw_vals)?;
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
            if c.is_valid(r) && c.value(r) {
                if let Some(code) = then_faults[i].get(r) {
                    faults.insert_raw(r, code);
                }
                chosen = i;
                matched = true;
                break;
            }
        }
        if !matched {
            if let Some(code) = else_faults.get(r) {
                faults.insert_raw(r, code);
            }
        }
        indices.push((chosen, r));
    }
    let out = interleave(&refs, &indices).map_err(|e| PlanError::ExprEval(e.to_string()))?;
    Ok(EvalOut { array: out, faults })
}
