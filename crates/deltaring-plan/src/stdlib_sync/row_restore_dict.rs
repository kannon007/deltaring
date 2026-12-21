//! Dictionary and run-end-encoded column restoration helpers for `row_restore`.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::sync::Arc;

use arrow_array::types::{
    ArrowDictionaryKeyType, Int16Type, Int32Type, Int64Type, Int8Type, RunEndIndexType,
    UInt16Type, UInt32Type, UInt64Type, UInt8Type,
};
use arrow_array::{new_null_array, Array, ArrayRef, DictionaryArray, PrimitiveArray, RunArray};
use arrow_buffer::ArrowNativeType;
use arrow_cast::cast;
use arrow_schema::{ArrowError, DataType, Field};
use arrow_select::concat::concat;
use deltaring_core::CoreError;

use super::row_restore::{contains_dict, restore_decoded_column, type_err};

/// Unpacks `Dictionary` and `RunEndEncoded` wrappers strictly to their own source value type,
/// never passing an unvalidated foreign target `Struct` schema to `arrow_cast::cast`.
pub(super) fn unpack_encoded(mut col: ArrayRef) -> Result<ArrayRef, CoreError> {
    loop {
        match col.data_type() {
            DataType::Dictionary(_, src_v) => {
                let v_dt = src_v.as_ref().clone();
                col = cast(&col, &v_dt)?;
            }
            DataType::RunEndEncoded(_, src_v) => {
                let v_dt = src_v.data_type().clone();
                col = cast(&col, &v_dt)?;
            }
            _ => return Ok(col),
        }
    }
}

pub(super) fn restore_dictionary(
    col: ArrayRef,
    target_field: &Field,
    k_dt: &DataType,
    v_dt: &DataType,
) -> Result<ArrayRef, CoreError> {
    let target_dt = target_field.data_type();
    let move_nulls = !target_field.is_nullable();

    if matches!(col.data_type(), DataType::Null) {
        let nulled = new_null_array(target_dt, col.len());
        return if move_nulls && nulled.null_count() > 0 {
            move_dict_key_nulls(&nulled, k_dt, v_dt)
        } else {
            Ok(nulled)
        };
    }

    if let DataType::Dictionary(src_k, _) = col.data_type() {
        if col.data_type() == target_dt
            && !contains_dict(v_dt)
            && (!move_nulls || col.null_count() == 0)
        {
            return Ok(col);
        }
        let src_k = src_k.as_ref().clone();
        let (src_keys, src_values) = extract_dict_parts(&col, &src_k)?;
        let restored_values = if src_values.data_type() == v_dt && !contains_dict(v_dt) {
            src_values
        } else {
            let val_field = Field::new("value", v_dt.clone(), true);
            restore_decoded_column(src_values, &val_field)?
        };
        let target_keys = cast_int_indices(src_keys, &src_k, k_dt, "dictionary keys")?;
        return build_typed_dict_array(&target_keys, restored_values, k_dt, v_dt, move_nulls);
    }

    // Non-Dictionary source (e.g. `arrow-row` flattened `StructArray`): restore values first so
    // `restore_struct`'s `allow_positional_alias = false` validates names before packing.
    let val_field = Field::new("value", v_dt.clone(), true);
    let restored_val = restore_decoded_column(col, &val_field)?;
    let packed_dt = DataType::Dictionary(
        Box::new(k_dt.clone()),
        Box::new(restored_val.data_type().clone()),
    );
    let dict_col = cast(&restored_val, &packed_dt)?;
    if move_nulls && dict_col.null_count() > 0 {
        move_dict_key_nulls(&dict_col, k_dt, v_dt)
    } else {
        Ok(dict_col)
    }
}

pub(super) fn restore_run_end_encoded(
    col: ArrayRef,
    target_dt: &DataType,
    idx_field: &Arc<Field>,
    val_field: &Arc<Field>,
) -> Result<ArrayRef, CoreError> {
    if col.data_type() == target_dt && !contains_dict(target_dt) {
        return Ok(col);
    }
    if matches!(col.data_type(), DataType::Null) {
        return Ok(new_null_array(target_dt, col.len()));
    }
    if let DataType::RunEndEncoded(src_idx, _) = col.data_type() {
        let src_idx_dt = src_idx.data_type().clone();
        let (run_ends, values) = extract_ree_parts(&col, &src_idx_dt)?;
        let restored_values = restore_decoded_column(values, val_field)?;
        let target_ends =
            cast_int_indices(run_ends, &src_idx_dt, idx_field.data_type(), "run ends")?;
        return build_typed_ree(&target_ends, &restored_values, idx_field.data_type());
    }
    let restored_val = restore_decoded_column(col, val_field)?;
    Ok(cast(&restored_val, target_dt)?)
}

fn cast_int_indices(
    src: ArrayRef,
    src_dt: &DataType,
    target_dt: &DataType,
    label: &str,
) -> Result<ArrayRef, CoreError> {
    if src_dt == target_dt {
        return Ok(src);
    }
    let cast_arr = cast(&src, target_dt)?;
    if cast_arr.null_count() > src.null_count() {
        return Err(CoreError::Arrow(ArrowError::CastError(format!(
            "cannot convert {} {label} from {src_dt:?} to {target_dt:?}",
            cast_arr.null_count() - src.null_count()
        ))));
    }
    Ok(cast_arr)
}

fn extract_dict_parts(
    col: &ArrayRef,
    src_k: &DataType,
) -> Result<(ArrayRef, ArrayRef), CoreError> {
    match src_k {
        DataType::Int8 => extract_typed_dict::<Int8Type>(col),
        DataType::Int16 => extract_typed_dict::<Int16Type>(col),
        DataType::Int32 => extract_typed_dict::<Int32Type>(col),
        DataType::Int64 => extract_typed_dict::<Int64Type>(col),
        DataType::UInt8 => extract_typed_dict::<UInt8Type>(col),
        DataType::UInt16 => extract_typed_dict::<UInt16Type>(col),
        DataType::UInt32 => extract_typed_dict::<UInt32Type>(col),
        DataType::UInt64 => extract_typed_dict::<UInt64Type>(col),
        other => Err(type_err(&format!("unsupported Dictionary key type: {other:?}"))),
    }
}

fn extract_typed_dict<K: ArrowDictionaryKeyType>(
    col: &ArrayRef,
) -> Result<(ArrayRef, ArrayRef), CoreError> {
    let dict = col
        .as_any()
        .downcast_ref::<DictionaryArray<K>>()
        .ok_or_else(|| type_err("expected DictionaryArray matching key type"))?;
    Ok((Arc::new(dict.keys().clone()), Arc::clone(dict.values())))
}

fn move_dict_key_nulls(
    col: &ArrayRef,
    k_dt: &DataType,
    v_dt: &DataType,
) -> Result<ArrayRef, CoreError> {
    let (keys, values) = extract_dict_parts(col, k_dt)?;
    build_typed_dict_array(&keys, values, k_dt, v_dt, true)
}

fn build_typed_dict_array(
    keys_arr: &ArrayRef,
    values: ArrayRef,
    k_dt: &DataType,
    v_dt: &DataType,
    move_nulls: bool,
) -> Result<ArrayRef, CoreError> {
    match k_dt {
        DataType::Int8 => build_typed_dict::<Int8Type>(keys_arr, values, v_dt, move_nulls),
        DataType::Int16 => build_typed_dict::<Int16Type>(keys_arr, values, v_dt, move_nulls),
        DataType::Int32 => build_typed_dict::<Int32Type>(keys_arr, values, v_dt, move_nulls),
        DataType::Int64 => build_typed_dict::<Int64Type>(keys_arr, values, v_dt, move_nulls),
        DataType::UInt8 => build_typed_dict::<UInt8Type>(keys_arr, values, v_dt, move_nulls),
        DataType::UInt16 => build_typed_dict::<UInt16Type>(keys_arr, values, v_dt, move_nulls),
        DataType::UInt32 => build_typed_dict::<UInt32Type>(keys_arr, values, v_dt, move_nulls),
        DataType::UInt64 => build_typed_dict::<UInt64Type>(keys_arr, values, v_dt, move_nulls),
        other => Err(type_err(&format!("unsupported Dictionary key type: {other:?}"))),
    }
}

fn build_typed_dict<K: ArrowDictionaryKeyType>(
    keys_arr: &ArrayRef,
    values: ArrayRef,
    v_dt: &DataType,
    move_nulls: bool,
) -> Result<ArrayRef, CoreError> {
    let keys = keys_arr
        .as_any()
        .downcast_ref::<PrimitiveArray<K>>()
        .ok_or_else(|| type_err("expected PrimitiveArray matching dictionary key type"))?;
    if !move_nulls || keys.null_count() == 0 {
        return Ok(Arc::new(DictionaryArray::<K>::try_new(keys.clone(), values)?));
    }

    let existing_null = (values.null_count() > 0)
        .then(|| (0..values.len()).find(|&i| values.is_null(i)))
        .flatten();
    let (new_values, null_idx) = if let Some(idx) = existing_null {
        (values, idx)
    } else {
        let mut one_null = new_null_array(values.data_type(), 1);
        if contains_dict(v_dt) {
            one_null = restore_decoded_column(one_null, &Field::new("value", v_dt.clone(), true))?;
        }
        let idx = values.len();
        let extended = concat(&[values.as_ref(), one_null.as_ref()])?;
        (extended, idx)
    };
    let null_key = K::Native::from_usize(null_idx).ok_or_else(|| {
        CoreError::Arrow(ArrowError::CastError(format!(
            "dictionary value null index {null_idx} overflows key type {:?}",
            K::DATA_TYPE
        )))
    })?;
    let new_keys = PrimitiveArray::<K>::from_iter_values(
        (0..keys.len()).map(|i| if keys.is_null(i) { null_key } else { keys.value(i) }),
    );
    Ok(Arc::new(DictionaryArray::<K>::try_new(new_keys, new_values)?))
}

fn extract_ree_parts(
    col: &ArrayRef,
    src_idx: &DataType,
) -> Result<(ArrayRef, ArrayRef), CoreError> {
    match src_idx {
        DataType::Int16 => extract_typed_ree::<Int16Type>(col),
        DataType::Int32 => extract_typed_ree::<Int32Type>(col),
        DataType::Int64 => extract_typed_ree::<Int64Type>(col),
        other => Err(type_err(&format!(
            "unsupported RunEndEncoded index type: {other:?}"
        ))),
    }
}

fn extract_typed_ree<R: RunEndIndexType>(col: &ArrayRef) -> Result<(ArrayRef, ArrayRef), CoreError> {
    let run = col
        .as_any()
        .downcast_ref::<RunArray<R>>()
        .ok_or_else(|| type_err("expected RunArray matching index type"))?;
    let ends = PrimitiveArray::<R>::from_iter_values(run.run_ends().sliced_values());
    Ok((Arc::new(ends), run.values_slice()))
}

fn build_typed_ree(
    ends: &ArrayRef,
    values: &ArrayRef,
    target_idx: &DataType,
) -> Result<ArrayRef, CoreError> {
    match target_idx {
        DataType::Int16 => build_ree_inner::<Int16Type>(ends, values),
        DataType::Int32 => build_ree_inner::<Int32Type>(ends, values),
        DataType::Int64 => build_ree_inner::<Int64Type>(ends, values),
        other => Err(type_err(&format!(
            "unsupported RunEndEncoded index type: {other:?}"
        ))),
    }
}

fn build_ree_inner<R: RunEndIndexType>(
    ends: &ArrayRef,
    values: &ArrayRef,
) -> Result<ArrayRef, CoreError> {
    let re = ends
        .as_any()
        .downcast_ref::<PrimitiveArray<R>>()
        .ok_or_else(|| type_err("expected PrimitiveArray matching run-end index type"))?;
    Ok(Arc::new(RunArray::<R>::try_new(re, values.as_ref())?))
}
