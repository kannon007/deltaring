//! Restores `arrow-row` decoded columns back to exact target Arrow types and nullability invariants.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::sync::Arc;

use arrow_array::types::{
    ArrowDictionaryKeyType, Int16Type, Int32Type, Int64Type, Int8Type, UInt16Type, UInt32Type,
    UInt64Type, UInt8Type,
};
use arrow_array::{
    new_null_array, Array, ArrayRef, DictionaryArray, FixedSizeListArray, GenericListArray,
    GenericListViewArray, MapArray, OffsetSizeTrait, PrimitiveArray, StructArray,
};
use arrow_buffer::ArrowNativeType;
use arrow_cast::cast;
use arrow_schema::{ArrowError, DataType, Field, Fields};
use arrow_select::concat::concat;
use deltaring_core::CoreError;

/// Relaxes `nullable = false` on nested `Dictionary` child fields for `arrow-row` / `arrow-cast`
/// intermediate containers before key-level nulls are rewritten into dictionary value-null slots.
pub(crate) fn relax_dict_nullability(dt: &DataType) -> DataType {
    match dt {
        DataType::Dictionary(k, v) => {
            DataType::Dictionary(k.clone(), Box::new(relax_dict_nullability(v)))
        }
        DataType::Struct(fs) => {
            DataType::Struct(fs.iter().map(|f| Arc::new(relax_field(f))).collect())
        }
        DataType::List(f) => DataType::List(Arc::new(relax_field(f))),
        DataType::LargeList(f) => DataType::LargeList(Arc::new(relax_field(f))),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(Arc::new(relax_field(f)), *n),
        DataType::ListView(f) => DataType::ListView(Arc::new(relax_field(f))),
        DataType::LargeListView(f) => DataType::LargeListView(Arc::new(relax_field(f))),
        DataType::Map(f, ordered) => DataType::Map(Arc::new(relax_field(f)), *ordered),
        other => other.clone(),
    }
}

/// Restores a column decoded by `arrow-row` (or aligned across schema versions) to exact
/// `target_field` type and nullability, rewriting key-level nulls on non-nullable `Dictionary`
/// columns (including recursively inside `Struct`/`List`/`Map`) into dictionary value-null slots.
pub(crate) fn restore_decoded_column(
    col: ArrayRef,
    target_field: &Field,
) -> Result<ArrayRef, CoreError> {
    let target_dt = target_field.data_type();
    match target_dt {
        DataType::Dictionary(k_dt, v_dt) => {
            let nested_dict = contains_dict(v_dt);
            let cast_dt = if nested_dict {
                DataType::Dictionary(k_dt.clone(), Box::new(relax_dict_nullability(v_dt)))
            } else {
                target_dt.clone()
            };
            let dict_col = if col.data_type() == &cast_dt {
                col
            } else {
                cast(&col, &cast_dt)?
            };
            if nested_dict || (!target_field.is_nullable() && dict_col.null_count() > 0) {
                restore_dictionary_array(&dict_col, k_dt, v_dt, !target_field.is_nullable())
            } else {
                Ok(dict_col)
            }
        }
        DataType::Struct(target_fields) => restore_struct(col, target_dt, target_fields, false),
        DataType::List(item) => restore_generic_list::<i32>(col, target_dt, item),
        DataType::LargeList(item) => restore_generic_list::<i64>(col, target_dt, item),
        DataType::FixedSizeList(item, size) => restore_fixed_list(col, target_dt, item, *size),
        DataType::ListView(item) => restore_generic_list_view::<i32>(col, target_dt, item),
        DataType::LargeListView(item) => restore_generic_list_view::<i64>(col, target_dt, item),
        DataType::Map(entries, ordered) => restore_map(col, target_dt, entries, *ordered),
        _ => {
            if col.data_type() == target_dt {
                Ok(col)
            } else {
                Ok(cast(&col, target_dt)?)
            }
        }
    }
}

fn contains_dict(dt: &DataType) -> bool {
    match dt {
        DataType::Dictionary(_, _) => true,
        DataType::Struct(fs) => fs.iter().any(|f| contains_dict(f.data_type())),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => contains_dict(f.data_type()),
        _ => false,
    }
}

fn relax_field(field: &Field) -> Field {
    let dt = relax_dict_nullability(field.data_type());
    let nullable = field.is_nullable() || matches!(dt, DataType::Dictionary(_, _));
    field.clone().with_data_type(dt).with_nullable(nullable)
}

fn restore_struct(
    col: ArrayRef,
    target_dt: &DataType,
    target_fields: &Fields,
    allow_positional_alias: bool,
) -> Result<ArrayRef, CoreError> {
    if col.data_type() == target_dt && !contains_dict(target_dt) {
        return Ok(col);
    }
    let src = if col.as_any().is::<StructArray>() {
        col
    } else {
        cast(&col, &relax_dict_nullability(target_dt))?
    };
    let s = src
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| type_err("expected StructArray after cast"))?;
    if target_fields.is_empty() {
        return Ok(Arc::new(StructArray::new_empty_fields(
            s.len(),
            s.nulls().cloned(),
        )));
    }
    let src_fields = s.fields();
    let fields_match_order = src_fields.len() == target_fields.len()
        && src_fields
            .iter()
            .zip(target_fields.iter())
            .all(|(sf, tf)| sf.name() == tf.name());
    let children = if fields_match_order {
        s.columns()
            .iter()
            .zip(target_fields.iter())
            .map(|(child, cf)| restore_decoded_column(Arc::clone(child), cf))
            .collect::<Result<Vec<_>, _>>()?
    } else if target_fields
        .iter()
        .all(|tf| src_fields.iter().any(|sf| sf.name() == tf.name()))
    {
        target_fields
            .iter()
            .map(|tf| {
                let pos = src_fields
                    .iter()
                    .position(|sf| sf.name() == tf.name())
                    .expect("target field present in source struct");
                restore_decoded_column(Arc::clone(s.column(pos)), tf)
            })
            .collect::<Result<Vec<_>, _>>()?
    } else if allow_positional_alias && s.num_columns() == target_fields.len() {
        s.columns()
            .iter()
            .zip(target_fields.iter())
            .map(|(child, cf)| restore_decoded_column(Arc::clone(child), cf))
            .collect::<Result<Vec<_>, _>>()?
    } else {
        return Err(CoreError::Arrow(ArrowError::CastError(format!(
            "cannot restore Struct column with {} fields into {} target fields (unmatched field names)",
            s.num_columns(),
            target_fields.len()
        ))));
    };
    Ok(Arc::new(StructArray::try_new(
        target_fields.clone(),
        children,
        s.nulls().cloned(),
    )?))
}

fn restore_generic_list<O: OffsetSizeTrait>(
    col: ArrayRef,
    target_dt: &DataType,
    item: &Arc<Field>,
) -> Result<ArrayRef, CoreError> {
    if col.data_type() == target_dt && !contains_dict(target_dt) {
        return Ok(col);
    }
    let src = if col.as_any().is::<GenericListArray<O>>() {
        col
    } else {
        cast(&col, &relax_dict_nullability(target_dt))?
    };
    let list = src
        .as_any()
        .downcast_ref::<GenericListArray<O>>()
        .ok_or_else(|| type_err("expected GenericListArray after cast"))?;
    let values = restore_decoded_column(Arc::clone(list.values()), item)?;
    Ok(Arc::new(GenericListArray::<O>::try_new(
        Arc::clone(item),
        list.offsets().clone(),
        values,
        list.nulls().cloned(),
    )?))
}

fn restore_fixed_list(
    col: ArrayRef,
    target_dt: &DataType,
    item: &Arc<Field>,
    size: i32,
) -> Result<ArrayRef, CoreError> {
    if col.data_type() == target_dt && !contains_dict(target_dt) {
        return Ok(col);
    }
    let src = match col.data_type() {
        DataType::FixedSizeList(_, n) if *n == size => col,
        _ => cast(&col, &relax_dict_nullability(target_dt))?,
    };
    let list = src
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .ok_or_else(|| type_err("expected FixedSizeListArray after cast"))?;
    let values = restore_decoded_column(Arc::clone(list.values()), item)?;
    Ok(Arc::new(FixedSizeListArray::try_new_with_length(
        Arc::clone(item),
        size,
        values,
        list.nulls().cloned(),
        list.len(),
    )?))
}

fn restore_generic_list_view<O: OffsetSizeTrait>(
    col: ArrayRef,
    target_dt: &DataType,
    item: &Arc<Field>,
) -> Result<ArrayRef, CoreError> {
    if col.data_type() == target_dt && !contains_dict(target_dt) {
        return Ok(col);
    }
    let src = if col.as_any().is::<GenericListViewArray<O>>() {
        col
    } else {
        cast(&col, &relax_dict_nullability(target_dt))?
    };
    let list = src
        .as_any()
        .downcast_ref::<GenericListViewArray<O>>()
        .ok_or_else(|| type_err("expected GenericListViewArray after cast"))?;
    let values = restore_decoded_column(Arc::clone(list.values()), item)?;
    Ok(Arc::new(GenericListViewArray::<O>::try_new(
        Arc::clone(item),
        list.offsets().clone(),
        list.sizes().clone(),
        values,
        list.nulls().cloned(),
    )?))
}

fn restore_map(
    col: ArrayRef,
    target_dt: &DataType,
    entries_field: &Arc<Field>,
    ordered: bool,
) -> Result<ArrayRef, CoreError> {
    if col.data_type() == target_dt && !contains_dict(target_dt) {
        return Ok(col);
    }
    let src = if matches!(col.data_type(), DataType::Map(_, _)) {
        col
    } else {
        cast(&col, &relax_dict_nullability(target_dt))?
    };
    let m = src
        .as_any()
        .downcast_ref::<MapArray>()
        .ok_or_else(|| type_err("expected MapArray after cast"))?;
    let restored_entries = match entries_field.data_type() {
        DataType::Struct(entry_fields) => restore_struct(
            Arc::new(m.entries().clone()),
            entries_field.data_type(),
            entry_fields,
            true,
        )?,
        _ => restore_decoded_column(Arc::new(m.entries().clone()), entries_field)?,
    };
    let entries_struct = restored_entries
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| type_err("expected StructArray for Map entries"))?
        .clone();
    Ok(Arc::new(MapArray::try_new(
        Arc::clone(entries_field),
        m.offsets().clone(),
        entries_struct,
        m.nulls().cloned(),
        ordered,
    )?))
}

fn restore_dictionary_array(
    col: &ArrayRef,
    k_dt: &DataType,
    v_dt: &DataType,
    move_nulls_to_values: bool,
) -> Result<ArrayRef, CoreError> {
    match k_dt {
        DataType::Int8 => restore_typed_dict::<Int8Type>(col, v_dt, move_nulls_to_values),
        DataType::Int16 => restore_typed_dict::<Int16Type>(col, v_dt, move_nulls_to_values),
        DataType::Int32 => restore_typed_dict::<Int32Type>(col, v_dt, move_nulls_to_values),
        DataType::Int64 => restore_typed_dict::<Int64Type>(col, v_dt, move_nulls_to_values),
        DataType::UInt8 => restore_typed_dict::<UInt8Type>(col, v_dt, move_nulls_to_values),
        DataType::UInt16 => restore_typed_dict::<UInt16Type>(col, v_dt, move_nulls_to_values),
        DataType::UInt32 => restore_typed_dict::<UInt32Type>(col, v_dt, move_nulls_to_values),
        DataType::UInt64 => restore_typed_dict::<UInt64Type>(col, v_dt, move_nulls_to_values),
        other => Err(type_err(&format!("unsupported Dictionary key type: {other:?}"))),
    }
}

fn restore_typed_dict<K: ArrowDictionaryKeyType>(
    col: &ArrayRef,
    v_dt: &DataType,
    move_nulls_to_values: bool,
) -> Result<ArrayRef, CoreError> {
    let dict = col
        .as_any()
        .downcast_ref::<DictionaryArray<K>>()
        .ok_or_else(|| type_err("expected DictionaryArray matching key type"))?;
    let mut values = Arc::clone(dict.values());
    let mut values_changed = false;
    if values.data_type() != v_dt || contains_dict(v_dt) {
        let val_field = Field::new("value", v_dt.clone(), true);
        values = restore_decoded_column(values, &val_field)?;
        values_changed = true;
    }
    let keys = dict.keys();
    if !move_nulls_to_values || keys.null_count() == 0 {
        return if values_changed {
            Ok(Arc::new(DictionaryArray::<K>::try_new(keys.clone(), values)?))
        } else {
            Ok(Arc::clone(col))
        };
    }

    let existing_null = (values.null_count() > 0)
        .then(|| (0..values.len()).find(|&i| values.is_null(i)))
        .flatten();
    let (new_values, null_idx) = if let Some(idx) = existing_null {
        (values, idx)
    } else {
        let one_null = new_null_array(values.data_type(), 1);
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

fn type_err(msg: &str) -> CoreError {
    CoreError::Arrow(ArrowError::InvalidArgumentError(msg.to_string()))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::types::{Int32Type, Int8Type, UInt8Type};
    use arrow_array::{
        Array, ArrayRef, DictionaryArray, FixedSizeListArray, Int32Array, Int64Array, ListArray,
        RecordBatch, StringViewArray, StructArray,
    };
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use arrow_row::{RowConverter, SortField};
    use arrow_schema::{ArrowError, DataType, Field, Fields, Schema};
    use deltaring_core::CoreError;

    use super::{relax_dict_nullability, restore_decoded_column};

    #[test]
    fn non_nullable_dict_moves_key_nulls_to_value_null_slot_preserving_logical_nulls() {
        let decoded: ArrayRef = Arc::new(StringViewArray::from(vec![Some("k1"), None, Some("k2"), None]));
        let field = Field::new(
            "pk",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8View)),
            false,
        );
        let restored = restore_decoded_column(decoded, &field).unwrap();
        assert_eq!(restored.data_type(), field.data_type());
        assert_eq!(restored.null_count(), 0, "keys must have zero nulls for nullable=false");
        let ln = restored.logical_nulls().expect("logical nulls must reflect value-nulls");
        assert_eq!(
            (0..4).map(|i| ln.is_null(i)).collect::<Vec<_>>(),
            vec![false, true, false, true]
        );
        let dict = restored.as_any().downcast_ref::<DictionaryArray<Int32Type>>().unwrap();
        let vals = dict.values().as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(vals.value(dict.keys().value(0) as usize), "k1");
        assert_eq!(vals.value(dict.keys().value(2) as usize), "k2");
        assert!(vals.is_null(dict.keys().value(1) as usize));
        assert!(vals.is_null(dict.keys().value(3) as usize));

        // Must pass strict RecordBatch validation with nullable = false.
        let rb = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![restored]).unwrap();
        assert_eq!(rb.num_rows(), 4);
    }

    #[test]
    fn non_nullable_dict_all_nulls_and_small_key_types_work_and_overflow_returns_err() {
        let all_null: ArrayRef = Arc::new(StringViewArray::from(vec![None::<&str>, None]));
        let u8_field = Field::new(
            "d",
            DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Utf8View)),
            false,
        );
        let restored = restore_decoded_column(all_null, &u8_field).unwrap();
        assert_eq!(restored.null_count(), 0);
        assert_eq!(restored.logical_nulls().unwrap().null_count(), 2);
        let dict = restored.as_any().downcast_ref::<DictionaryArray<UInt8Type>>().unwrap();
        assert_eq!(dict.keys().values().as_ref(), &[0u8, 0u8]);

        // Int8 dict already holding 128 distinct non-null values (0..=127) + a key-null must return Err, not panic.
        let vals: Vec<String> = (0..128).map(|i| format!("v{i}")).collect();
        let full_dict = DictionaryArray::<Int8Type>::try_new(
            arrow_array::Int8Array::from(vec![Some(0), None]),
            Arc::new(StringViewArray::from(vals)),
        )
        .unwrap();
        let i8_field = Field::new("full", full_dict.data_type().clone(), false);
        assert!(restore_decoded_column(Arc::new(full_dict), &i8_field).is_err());
    }

    fn roundtrip_via_row_converter(arr: ArrayRef, target_field: &Field) -> ArrayRef {
        let enc = RowConverter::new(vec![SortField::new(target_field.data_type().clone())]).unwrap();
        let rows = enc.convert_columns(&[arr]).unwrap();
        let raw: Vec<Vec<u8>> = rows.iter().map(|r| r.as_ref().to_vec()).collect();
        let dec_conv = RowConverter::new(vec![SortField::new(relax_dict_nullability(
            target_field.data_type(),
        ))])
        .unwrap();
        let parser = dec_conv.parser();
        let parsed: Vec<_> = raw.iter().map(|b| parser.parse(b)).collect();
        let decoded = dec_conv.convert_rows(parsed).unwrap().pop().unwrap();
        restore_decoded_column(decoded, target_field).unwrap()
    }

    #[test]
    fn nested_struct_list_and_fixed_size_list_restore_dict_children_roundtrip() {
        let dict_dt = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8View));

        // Nullable Struct with non-nullable Dictionary child: row 1 is masked struct-level NULL.
        let src_dict_s = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 0]),
            Arc::new(StringViewArray::from(vec![Some("a")])),
        )
        .unwrap();
        let src_struct_fields = Fields::from(vec![
            Arc::new(Field::new("d", dict_dt.clone(), false)),
            Arc::new(Field::new("n", DataType::Int64, false)),
        ]);
        let src_struct = StructArray::try_new(
            src_struct_fields.clone(),
            vec![Arc::new(src_dict_s) as ArrayRef, Arc::new(Int64Array::from(vec![10, 20]))],
            Some(NullBuffer::from(vec![true, false])),
        )
        .unwrap();
        let target_struct_field = Field::new("s", DataType::Struct(src_struct_fields), true);
        let restored_s = roundtrip_via_row_converter(Arc::new(src_struct), &target_struct_field);
        let sa = restored_s.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(sa.column(0).data_type(), &dict_dt);
        assert_eq!(sa.column(0).null_count(), 0);
        assert!(sa.is_valid(0) && sa.is_null(1));
        RecordBatch::try_new(Arc::new(Schema::new(vec![target_struct_field])), vec![restored_s]).unwrap();

        // Nullable List with non-nullable Dictionary item (row 1 = NULL list)
        // AND List with nullable Dictionary item containing value-nulls!
        let src_dict_l_nn = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1]),
            Arc::new(StringViewArray::from(vec![Some("x"), Some("y")])),
        )
        .unwrap();
        let target_list_field = Field::new(
            "ls",
            DataType::List(Arc::new(Field::new("item", dict_dt.clone(), false))),
            true,
        );
        let src_list = ListArray::try_new(
            Arc::new(Field::new("item", dict_dt.clone(), false)),
            OffsetBuffer::new(vec![0, 2, 2].into()),
            Arc::new(src_dict_l_nn),
            Some(NullBuffer::from(vec![true, false])),
        )
        .unwrap();
        let restored_l = roundtrip_via_row_converter(Arc::new(src_list), &target_list_field);
        let la = restored_l.as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(la.values().data_type(), &dict_dt);
        assert_eq!(la.values().null_count(), 0);
        assert!(la.is_valid(0) && la.is_null(1));
        RecordBatch::try_new(Arc::new(Schema::new(vec![target_list_field])), vec![restored_l]).unwrap();

        let src_dict_l_null = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1, 2]),
            Arc::new(StringViewArray::from(vec![Some("x"), None, Some("y")])),
        )
        .unwrap();
        let target_list_nullable_item = Field::new(
            "ls_opt",
            DataType::List(Arc::new(Field::new("item", dict_dt.clone(), true))),
            false,
        );
        let src_list_opt = ListArray::try_new(
            Arc::new(Field::new("item", dict_dt.clone(), true)),
            OffsetBuffer::new(vec![0, 2, 3].into()),
            Arc::new(src_dict_l_null),
            None,
        )
        .unwrap();
        let restored_l_opt = roundtrip_via_row_converter(Arc::new(src_list_opt), &target_list_nullable_item);
        let la_opt = restored_l_opt.as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(la_opt.values().data_type(), &dict_dt);
        let lln = la_opt.values().logical_nulls().unwrap();
        assert_eq!((0..3).map(|i| lln.is_null(i)).collect::<Vec<_>>(), vec![false, true, false]);
        RecordBatch::try_new(Arc::new(Schema::new(vec![target_list_nullable_item])), vec![restored_l_opt]).unwrap();

        // Nullable FixedSizeList with non-nullable Dictionary item (row 1 = NULL list masks indices 2..4)!
        let src_dict_fsl = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1, 0, 1]),
            Arc::new(StringViewArray::from(vec![Some("p"), Some("q")])),
        )
        .unwrap();
        let target_fsl_field = Field::new(
            "fl",
            DataType::FixedSizeList(Arc::new(Field::new("item", dict_dt.clone(), false)), 2),
            true,
        );
        let src_fsl = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", dict_dt, false)),
            2,
            Arc::new(src_dict_fsl),
            Some(NullBuffer::from(vec![true, false])),
        )
        .unwrap();
        let restored_fsl = roundtrip_via_row_converter(Arc::new(src_fsl), &target_fsl_field);
        let fsl = restored_fsl.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        assert_eq!(fsl.values().null_count(), 0);
        assert!(fsl.is_valid(0) && fsl.is_null(1));
        RecordBatch::try_new(Arc::new(Schema::new(vec![target_fsl_field])), vec![restored_fsl]).unwrap();
    }

    #[test]
    fn struct_reorder_drop_map_alias_and_size_zero_fixed_size_list() {
        let dict_dt = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8View));

        // 1) Mixed-type Struct reorder: { a: Int64, b: Utf8View } -> { b: Utf8View, a: Int64 }
        let src_mixed_fields = Fields::from(vec![
            Arc::new(Field::new("a", DataType::Int64, false)),
            Arc::new(Field::new("b", DataType::Utf8View, false)),
        ]);
        let dst_mixed_fields = Fields::from(vec![
            Arc::new(Field::new("b", DataType::Utf8View, false)),
            Arc::new(Field::new("a", DataType::Int64, false)),
        ]);
        let src_mixed = StructArray::try_new(
            src_mixed_fields,
            vec![
                Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef,
                Arc::new(StringViewArray::from(vec!["hello", "world"])),
            ],
            None,
        )
        .unwrap();
        let restored_mixed = restore_decoded_column(
            Arc::new(src_mixed),
            &Field::new("s", DataType::Struct(dst_mixed_fields), false),
        )
        .unwrap();
        let sa_m = restored_mixed.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(
            sa_m.column(0).as_any().downcast_ref::<StringViewArray>().unwrap().value(0),
            "hello"
        );
        assert_eq!(
            sa_m.column(1).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(),
            &[10, 20]
        );

        // 2) Field drop + reorder with relaxed nullable Dictionary child -> non-nullable Dictionary child
        let src_drop_fields = Fields::from(vec![
            Arc::new(Field::new("drop_me", DataType::Utf8View, true)),
            Arc::new(Field::new("d", DataType::Utf8View, true)),
            Arc::new(Field::new("a", DataType::Int64, false)),
        ]);
        let dst_drop_fields = Fields::from(vec![
            Arc::new(Field::new("a", DataType::Int64, false)),
            Arc::new(Field::new("d", dict_dt.clone(), false)),
        ]);
        let src_drop = StructArray::try_new(
            src_drop_fields,
            vec![
                Arc::new(StringViewArray::from(vec![Some("x"), None])) as ArrayRef,
                Arc::new(StringViewArray::from(vec![Some("tag1"), None])),
                Arc::new(Int64Array::from(vec![7, 8])),
            ],
            Some(NullBuffer::from(vec![true, false])),
        )
        .unwrap();
        let restored_drop = restore_decoded_column(
            Arc::new(src_drop),
            &Field::new("sd", DataType::Struct(dst_drop_fields), true),
        )
        .unwrap();
        let sa_d = restored_drop.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(sa_d.num_columns(), 2);
        assert_eq!(sa_d.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 7);
        assert_eq!(sa_d.column(1).data_type(), &dict_dt);
        assert_eq!(sa_d.column(1).null_count(), 0);
        assert!(sa_d.is_valid(0) && sa_d.is_null(1));

        // 3) Map entry alias fallback (different entry field names, same arity 2)
        let src_entries = StructArray::try_new(
            Fields::from(vec![
                Arc::new(Field::new("key", DataType::Utf8View, false)),
                Arc::new(Field::new("value", DataType::Int64, true)),
            ]),
            vec![
                Arc::new(StringViewArray::from(vec!["k1"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(42)])),
            ],
            None,
        )
        .unwrap();
        let dst_map_entries = Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Arc::new(Field::new("k", DataType::Utf8View, false)),
                Arc::new(Field::new("v", DataType::Int64, true)),
            ])),
            false,
        ));
        let src_map = arrow_array::MapArray::try_new(
            Arc::new(Field::new("entries", src_entries.data_type().clone(), false)),
            OffsetBuffer::new(vec![0, 1].into()),
            src_entries,
            None,
            false,
        )
        .unwrap();
        let restored_map = restore_decoded_column(
            Arc::new(src_map),
            &Field::new("m", DataType::Map(dst_map_entries, false), false),
        )
        .unwrap();
        let ma = restored_map.as_any().downcast_ref::<arrow_array::MapArray>().unwrap();
        assert_eq!(ma.keys().as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "k1");
        assert_eq!(ma.values().as_any().downcast_ref::<Int64Array>().unwrap().value(0), 42);

        // 4) Unmatched field addition returns Err rather than silent partial zip
        let err_target = Field::new(
            "bad",
            DataType::Struct(Fields::from(vec![
                Arc::new(Field::new("a", DataType::Int64, false)),
                Arc::new(Field::new("b", DataType::Utf8View, false)),
                Arc::new(Field::new("missing", DataType::Int64, true)),
            ])),
            false,
        );
        assert!(restore_decoded_column(restored_mixed, &err_target).is_err());

        // 5) Degenerate size == 0 non-null FixedSizeList preserves list.len() == 3!
        let src_item = Arc::new(Field::new(
            "item",
            DataType::Struct(Fields::from(vec![
                Arc::new(Field::new("a", DataType::Int64, false)),
                Arc::new(Field::new("b", DataType::Int64, false)),
            ])),
            false,
        ));
        let dst_item = Arc::new(Field::new(
            "item",
            DataType::Struct(Fields::from(vec![
                Arc::new(Field::new("b", DataType::Int64, false)),
                Arc::new(Field::new("a", DataType::Int64, false)),
            ])),
            false,
        ));
        let src_zero_vals = StructArray::try_new(
            match src_item.data_type() {
                DataType::Struct(fs) => fs.clone(),
                _ => unreachable!(),
            },
            vec![
                Arc::new(Int64Array::from(Vec::<i64>::new())) as ArrayRef,
                Arc::new(Int64Array::from(Vec::<i64>::new())),
            ],
            None,
        )
        .unwrap();
        let fsl_zero = FixedSizeListArray::try_new_with_length(
            src_item,
            0,
            Arc::new(src_zero_vals),
            None,
            3,
        )
        .unwrap();
        assert_eq!(fsl_zero.len(), 3);
        let restored_zero = restore_decoded_column(
            Arc::new(fsl_zero),
            &Field::new("z", DataType::FixedSizeList(dst_item, 0), false),
        )
        .unwrap();
        assert_eq!(restored_zero.len(), 3, "size==0 non-null FixedSizeList must preserve len()");
    }

    #[test]
    fn same_arity_struct_drop_add_fails_closed_while_map_entry_alias_succeeds() {
        let src_ab = StructArray::try_new(
            Fields::from(vec![
                Arc::new(Field::new("a", DataType::Int64, false)),
                Arc::new(Field::new("b", DataType::Int64, false)),
            ]),
            vec![
                Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef,
                Arc::new(Int64Array::from(vec![999, 888])),
            ],
            None,
        )
        .unwrap();

        // 1) Drop `b`, add `c` (same arity 2 == 2): must fail closed, never copy b=999 into c!
        let target_ac = Field::new(
            "meta",
            DataType::Struct(Fields::from(vec![
                Arc::new(Field::new("a", DataType::Int64, false)),
                Arc::new(Field::new("c", DataType::Int64, false)),
            ])),
            false,
        );
        let err_ac = restore_decoded_column(Arc::new(src_ab.clone()), &target_ac)
            .expect_err("drop b + add c must fail closed");
        assert!(
            matches!(err_ac, CoreError::Arrow(ArrowError::CastError(_))),
            "expected CastError, got {err_ac:?}"
        );

        // 2) Drop `a`, add `c` (same arity 2 == 2): must fail closed, never shift a->b, b->c!
        let target_bc = Field::new(
            "meta",
            DataType::Struct(Fields::from(vec![
                Arc::new(Field::new("b", DataType::Int64, false)),
                Arc::new(Field::new("c", DataType::Int64, false)),
            ])),
            false,
        );
        let err_bc = restore_decoded_column(Arc::new(src_ab.clone()), &target_bc)
            .expect_err("drop a + add c must fail closed");
        assert!(
            matches!(err_bc, CoreError::Arrow(ArrowError::CastError(_))),
            "expected CastError, got {err_bc:?}"
        );

        // 3) Nested Struct inside Map value: Map entry alias {key,value}->{k,v} works,
        //    but nested Struct drop+add inside Map value STILL fails closed!
        let map_entries_src = StructArray::try_new(
            Fields::from(vec![
                Arc::new(Field::new("key", DataType::Utf8View, false)),
                Arc::new(Field::new("value", src_ab.data_type().clone(), false)),
            ]),
            vec![
                Arc::new(StringViewArray::from(vec!["k1", "k2"])) as ArrayRef,
                Arc::new(src_ab),
            ],
            None,
        )
        .unwrap();
        let src_map = arrow_array::MapArray::try_new(
            Arc::new(Field::new("entries", map_entries_src.data_type().clone(), false)),
            OffsetBuffer::new(vec![0, 2].into()),
            map_entries_src,
            None,
            false,
        )
        .unwrap();

        // 3a) Nested drop+add inside Map value -> MUST fail closed!
        let bad_map_target = Field::new(
            "m",
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        Arc::new(Field::new("k", DataType::Utf8View, false)),
                        Arc::new(Field::new("v", target_ac.data_type().clone(), false)),
                    ])),
                    false,
                )),
                false,
            ),
            false,
        );
        let err_nested = restore_decoded_column(Arc::new(src_map.clone()), &bad_map_target)
            .expect_err("nested Struct drop+add inside Map value must fail closed");
        assert!(
            matches!(err_nested, CoreError::Arrow(ArrowError::CastError(_))),
            "expected CastError, got {err_nested:?}"
        );

        // 3b) Map entry alias {key,value}->{k,v} + nested Struct reorder {a,b}->{b,a} -> succeeds!
        let ok_map_target = Field::new(
            "m",
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        Arc::new(Field::new("k", DataType::Utf8View, false)),
                        Arc::new(Field::new(
                            "v",
                            DataType::Struct(Fields::from(vec![
                                Arc::new(Field::new("b", DataType::Int64, false)),
                                Arc::new(Field::new("a", DataType::Int64, false)),
                            ])),
                            false,
                        )),
                    ])),
                    false,
                )),
                false,
            ),
            false,
        );
        let restored_map = restore_decoded_column(Arc::new(src_map), &ok_map_target).unwrap();
        let ma = restored_map.as_any().downcast_ref::<arrow_array::MapArray>().unwrap();
        let mv = ma.values().as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(mv.fields()[0].name(), "b");
        assert_eq!(mv.fields()[1].name(), "a");
        assert_eq!(mv.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[999, 888]);
        assert_eq!(mv.column(1).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[10, 20]);
    }
}
