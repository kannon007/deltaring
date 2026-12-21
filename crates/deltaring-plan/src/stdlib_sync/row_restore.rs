//! Restores `arrow-row` decoded columns back to exact target Arrow types and nullability invariants.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::sync::Arc;

use arrow_array::{
    new_null_array, Array, ArrayRef, FixedSizeListArray, GenericListArray, GenericListViewArray,
    MapArray, OffsetSizeTrait, StructArray,
};
use arrow_cast::cast;
use arrow_schema::{ArrowError, DataType, Field, Fields};
use deltaring_core::CoreError;

use super::row_restore_dict::{restore_dictionary, restore_run_end_encoded, unpack_encoded};

/// Relaxes `nullable = false` on nested `Dictionary` child fields for `arrow-row` / `arrow-cast`
/// intermediate containers before key-level nulls are rewritten into dictionary value-null slots.
pub(crate) fn relax_dict_nullability(dt: &DataType) -> DataType {
    match dt {
        DataType::Dictionary(k, v) => {
            DataType::Dictionary(k.clone(), Box::new(relax_dict_nullability(v)))
        }
        DataType::RunEndEncoded(r, v) => {
            DataType::RunEndEncoded(Arc::clone(r), Arc::new(relax_field(v)))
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
///
/// Never passes an unvalidated target `Struct` schema to `arrow_cast::cast`, preventing silent
/// positional cross-field aliasing during schema evolution.
pub(crate) fn restore_decoded_column(
    col: ArrayRef,
    target_field: &Field,
) -> Result<ArrayRef, CoreError> {
    let target_dt = target_field.data_type();
    match target_dt {
        DataType::Dictionary(k_dt, v_dt) => restore_dictionary(col, target_field, k_dt, v_dt),
        DataType::RunEndEncoded(idx_field, val_field) => {
            restore_run_end_encoded(col, target_dt, idx_field, val_field)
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

pub(super) fn contains_dict(dt: &DataType) -> bool {
    match dt {
        DataType::Dictionary(_, _) => true,
        DataType::RunEndEncoded(_, f) => contains_dict(f.data_type()),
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

fn list_source_item_field(dt: &DataType, allow_nullable: bool) -> Arc<Field> {
    match dt {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => {
            if allow_nullable && !f.is_nullable() {
                Arc::new(f.as_ref().clone().with_nullable(true))
            } else {
                Arc::clone(f)
            }
        }
        other => Arc::new(Field::new("item", other.clone(), true)),
    }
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
    let col = unpack_encoded(col)?;
    let src = if matches!(col.data_type(), DataType::Null) {
        let nulled = new_null_array(target_dt, col.len());
        if !contains_dict(target_dt) {
            return Ok(nulled);
        }
        nulled
    } else {
        col
    };
    if src.data_type() == target_dt && !contains_dict(target_dt) {
        return Ok(src);
    }
    let s = src.as_any().downcast_ref::<StructArray>().ok_or_else(|| {
        CoreError::Arrow(ArrowError::CastError(format!(
            "cannot restore {:?} column into Struct target {:?}",
            src.data_type(),
            target_dt
        )))
    })?;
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
    let col = unpack_encoded(col)?;
    if matches!(col.data_type(), DataType::Null) {
        return Ok(new_null_array(target_dt, col.len()));
    }
    let src = if col.as_any().is::<GenericListArray<O>>() {
        col
    } else {
        let src_item = list_source_item_field(col.data_type(), false);
        let container_dt = if O::IS_LARGE {
            DataType::LargeList(src_item)
        } else {
            DataType::List(src_item)
        };
        cast(&col, &container_dt)?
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
    let col = unpack_encoded(col)?;
    let src = if matches!(col.data_type(), DataType::Null) {
        let nulled = new_null_array(target_dt, col.len());
        if !contains_dict(target_dt) || col.is_empty() || size == 0 {
            return Ok(nulled);
        }
        nulled
    } else {
        match col.data_type() {
            DataType::FixedSizeList(_, n) if *n == size => col,
            _ => {
                let src_item = list_source_item_field(col.data_type(), true);
                cast(&col, &DataType::FixedSizeList(src_item, size))?
            }
        }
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
    let col = unpack_encoded(col)?;
    if matches!(col.data_type(), DataType::Null) {
        return Ok(new_null_array(target_dt, col.len()));
    }
    let src = if col.as_any().is::<GenericListViewArray<O>>() {
        col
    } else {
        let src_item = list_source_item_field(col.data_type(), false);
        let container_dt = if O::IS_LARGE {
            DataType::LargeListView(src_item)
        } else {
            DataType::ListView(src_item)
        };
        cast(&col, &container_dt)?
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
    let col = unpack_encoded(col)?;
    if matches!(col.data_type(), DataType::Null) {
        return Ok(new_null_array(target_dt, col.len()));
    }
    if col.data_type() == target_dt && !contains_dict(target_dt) {
        return Ok(col);
    }
    let m = col.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
        CoreError::Arrow(ArrowError::CastError(format!(
            "cannot restore {:?} column into Map target {:?}",
            col.data_type(),
            target_dt
        )))
    })?;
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

pub(super) fn type_err(msg: &str) -> CoreError {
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

    fn i64_struct_fields(names: &[&str]) -> Fields {
        Fields::from(
            names
                .iter()
                .map(|n| Arc::new(Field::new(*n, DataType::Int64, false)))
                .collect::<Vec<_>>(),
        )
    }

    fn mk_i64_struct(names: &[&str], cols: Vec<Vec<i64>>, nulls: Option<NullBuffer>) -> StructArray {
        let arrays: Vec<ArrayRef> = cols
            .into_iter()
            .map(|v| Arc::new(Int64Array::from(v)) as ArrayRef)
            .collect();
        StructArray::try_new(i64_struct_fields(names), arrays, nulls).unwrap()
    }

    fn assert_cast_err(res: Result<ArrayRef, CoreError>, ctx: &str) {
        let err = res.expect_err(ctx);
        assert!(
            matches!(err, CoreError::Arrow(ArrowError::CastError(_))),
            "{ctx}: expected CastError, got {err:?}"
        );
    }

    fn mk_pk_meta_batch(id: i64, meta_field: Field, meta_col: ArrayRef) -> deltaring_core::DeltaBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            meta_field,
        ]));
        let rb = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(vec![id])) as ArrayRef, meta_col],
        )
        .unwrap();
        deltaring_core::DeltaBatch::try_new(
            deltaring_core::FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 1),
            rb,
            None,
            None,
        )
        .unwrap()
    }

    #[test]
    fn dict_struct_drop_add_fails_closed_direct_flattened_and_row_codec_roundtrip() {
        use arrow_array::types::Int64Type;
        use deltaring_state::VNodeState;

        use crate::stdlib_sync::row_codec::{
            decode_emitted_rows, encode_full_rows, register_schema, EmittedRowBuf,
        };

        let ab = mk_i64_struct(&["a", "b"], vec![vec![10, 20], vec![999, 888]], None);
        let dict_ab = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), Some(1)]),
            Arc::new(ab.clone()),
        )
        .unwrap();
        let dict_ac_dt = DataType::Dictionary(
            Box::new(DataType::Int32),
            Box::new(DataType::Struct(i64_struct_fields(&["a", "c"]))),
        );
        let dict_bc_dt = DataType::Dictionary(
            Box::new(DataType::Int32),
            Box::new(DataType::Struct(i64_struct_fields(&["b", "c"]))),
        );

        // 1) Direct DictionaryArray<Int32, Struct {a,b}> -> Dictionary(Int32/Int64, Struct {a,c}/{b,c}) fails closed.
        assert_cast_err(
            restore_decoded_column(Arc::new(dict_ab.clone()), &Field::new("m", dict_ac_dt.clone(), true)),
            "direct Dictionary(Int32, {a,b}) -> Dictionary(Int32, {a,c})",
        );
        assert_cast_err(
            restore_decoded_column(Arc::new(dict_ab.clone()), &Field::new("m", dict_bc_dt, true)),
            "direct Dictionary(Int32, {a,b}) -> Dictionary(Int32, {b,c})",
        );
        let dict_i64_ac_dt = DataType::Dictionary(
            Box::new(DataType::Int64),
            Box::new(DataType::Struct(i64_struct_fields(&["a", "c"]))),
        );
        assert_cast_err(
            restore_decoded_column(Arc::new(dict_ab), &Field::new("m", dict_i64_ac_dt, false)),
            "direct Dictionary(Int32, {a,b}) -> Dictionary(Int64, {a,c})",
        );

        // 2) Flattened StructArray {a,b} -> Dictionary(Int32, Struct {a,c}) fails closed.
        assert_cast_err(
            restore_decoded_column(Arc::new(ab), &Field::new("m", dict_ac_dt.clone(), true)),
            "flattened Struct {a,b} -> Dictionary(Int32, {a,c})",
        );

        // 3) Positive: valid reorder + key widening + non-nullable key-null rewrite on DictionaryArray and flattened Struct.
        let dict_ab_with_null = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), None]),
            Arc::new(mk_i64_struct(&["a", "b"], vec![vec![10], vec![999]], None)),
        )
        .unwrap();
        let target_i64_ba = Field::new(
            "m",
            DataType::Dictionary(
                Box::new(DataType::Int64),
                Box::new(DataType::Struct(i64_struct_fields(&["b", "a"]))),
            ),
            false,
        );
        let restored_d = restore_decoded_column(Arc::new(dict_ab_with_null), &target_i64_ba).unwrap();
        assert_eq!(restored_d.null_count(), 0);
        let ln = restored_d.logical_nulls().unwrap();
        assert!(!ln.is_null(0) && ln.is_null(1));
        let d64 = restored_d.as_any().downcast_ref::<DictionaryArray<Int64Type>>().unwrap();
        let sv = d64.values().as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(sv.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 999);
        assert_eq!(sv.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 10);
        RecordBatch::try_new(Arc::new(Schema::new(vec![target_i64_ba])), vec![restored_d]).unwrap();

        let flat_with_null = mk_i64_struct(
            &["a", "b"],
            vec![vec![10, 0], vec![999, 0]],
            Some(NullBuffer::from(vec![true, false])),
        );
        let target_i32_ba = Field::new(
            "m",
            DataType::Dictionary(
                Box::new(DataType::Int32),
                Box::new(DataType::Struct(i64_struct_fields(&["b", "a"]))),
            ),
            false,
        );
        let restored_flat = restore_decoded_column(Arc::new(flat_with_null), &target_i32_ba).unwrap();
        assert_eq!(restored_flat.null_count(), 0);
        let fln = restored_flat.logical_nulls().unwrap();
        assert!(!fln.is_null(0) && fln.is_null(1));
        RecordBatch::try_new(Arc::new(Schema::new(vec![target_i32_ba.clone()])), vec![restored_flat]).unwrap();

        // 4) End-to-end row_codec::decode_emitted_rows: stored Wave 1 Struct {a:10, b:999}
        //    decoded against Dictionary(Int32, Struct {a,c}) MUST fail closed with CastError,
        //    while Dictionary(Int32, Struct {b,a}) succeeds with exact swapped values!
        let mut state = VNodeState::new(0);
        let wave1_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("meta", DataType::Struct(i64_struct_fields(&["a", "b"])), false),
        ]));
        let wave1_rb = RecordBatch::try_new(
            Arc::clone(&wave1_schema),
            vec![
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                Arc::new(mk_i64_struct(&["a", "b"], vec![vec![10], vec![999]], None)),
            ],
        )
        .unwrap();
        let sid0 = register_schema(&mut state, &wave1_schema).unwrap();
        let rows = encode_full_rows(&wave1_rb).unwrap();

        let mut emitted = EmittedRowBuf::with_capacity(sid0 + 1, 1);
        emitted.push(sid0, rows.row(0).as_ref());

        let bad_target_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("meta", dict_ac_dt, false),
        ]));
        let err = decode_emitted_rows(&state, &bad_target_schema, &emitted)
            .expect_err("row_codec decode into Dictionary(Int32, {a,c}) must fail closed");
        assert!(
            matches!(err, CoreError::Arrow(ArrowError::CastError(_))),
            "expected CastError, got {err:?}"
        );

        let ok_target_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("meta", target_i32_ba.data_type().clone(), false),
        ]));
        let decoded = decode_emitted_rows(&state, &ok_target_schema, &emitted).unwrap();
        let out_dict = decoded
            .column(1)
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .unwrap();
        let out_struct = out_dict.values().as_any().downcast_ref::<StructArray>().unwrap();
        let k0 = out_dict.keys().value(0) as usize;
        assert_eq!(out_struct.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(k0), 999);
        assert_eq!(out_struct.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(k0), 10);
    }

    #[test]
    fn dict_to_struct_and_dict_map_to_map_fail_closed_and_allow_valid_reorder() {
        let ab = mk_i64_struct(&["a", "b"], vec![vec![10, 20], vec![999, 888]], None);
        let dict_ab = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), None, Some(1)]),
            Arc::new(ab.clone()),
        )
        .unwrap();

        // 1) Dictionary(Int32, Struct {a,b}) -> Struct {a,c} fails closed.
        let ac_field = Field::new("s", DataType::Struct(i64_struct_fields(&["a", "c"])), true);
        assert_cast_err(
            restore_decoded_column(Arc::new(dict_ab.clone()), &ac_field),
            "Dictionary(Int32, Struct {a,b}) -> Struct {a,c}",
        );

        // 2) Dictionary(Int32, Struct {a,b}) -> Struct {b,a} succeeds and preserves nulls.
        let ba_field = Field::new("s", DataType::Struct(i64_struct_fields(&["b", "a"])), true);
        let unpacked = restore_decoded_column(Arc::new(dict_ab), &ba_field).unwrap();
        let sa = unpacked.as_any().downcast_ref::<StructArray>().unwrap();
        assert!(sa.is_valid(0) && sa.is_null(1) && sa.is_valid(2));
        assert_eq!(sa.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 999);
        assert_eq!(sa.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 10);
        assert_eq!(sa.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(2), 888);
        assert_eq!(sa.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(2), 20);

        // 3) Dictionary(Int32, Map<K, Struct {a,b}>) -> Map<K, Struct {a,c}> fails closed.
        let map_entries = StructArray::try_new(
            Fields::from(vec![
                Arc::new(Field::new("key", DataType::Utf8View, false)),
                Arc::new(Field::new("value", ab.data_type().clone(), false)),
            ]),
            vec![
                Arc::new(StringViewArray::from(vec!["k1", "k2"])) as ArrayRef,
                Arc::new(ab),
            ],
            None,
        )
        .unwrap();
        let src_map = arrow_array::MapArray::try_new(
            Arc::new(Field::new("entries", map_entries.data_type().clone(), false)),
            OffsetBuffer::new(vec![0, 2].into()),
            map_entries,
            None,
            false,
        )
        .unwrap();
        let dict_map = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0)]),
            Arc::new(src_map),
        )
        .unwrap();

        let map_target = |v_names: &[&str]| {
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        Arc::new(Field::new("k", DataType::Utf8View, false)),
                        Arc::new(Field::new("v", DataType::Struct(i64_struct_fields(v_names)), false)),
                    ])),
                    false,
                )),
                false,
            )
        };
        assert_cast_err(
            restore_decoded_column(Arc::new(dict_map.clone()), &Field::new("m", map_target(&["a", "c"]), true)),
            "Dictionary(Int32, Map<K, {a,b}>) -> Map<K, {a,c}>",
        );
        let dict_map_ac_dt = DataType::Dictionary(Box::new(DataType::Int32), Box::new(map_target(&["a", "c"])));
        assert_cast_err(
            restore_decoded_column(Arc::new(dict_map.clone()), &Field::new("m", dict_map_ac_dt, true)),
            "Dictionary(Int32, Map<K, {a,b}>) -> Dictionary(Int32, Map<K, {a,c}>)",
        );

        // 4) Dictionary(Int32, Map<K, Struct {a,b}>) -> Map<K, Struct {b,a}> succeeds!
        let ok_map = restore_decoded_column(Arc::new(dict_map), &Field::new("m", map_target(&["b", "a"]), true))
            .unwrap();
        let ma = ok_map.as_any().downcast_ref::<arrow_array::MapArray>().unwrap();
        let mv = ma.values().as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(mv.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[999, 888]);
        assert_eq!(mv.column(1).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[10, 20]);
    }

    #[test]
    fn cross_container_list_and_ree_struct_evolution_fails_closed_and_allows_valid_reorder() {
        use arrow_array::{LargeListArray, ListViewArray, NullArray, RunArray};
        use deltaring_ring::{EvalContext, OperatorCartridge};
        use deltaring_state::VNodeState;

        use crate::stdlib_sync::{PkDeduplicateUpsertCartridge, PkDeduplicateUpsertConfig};

        let ab = mk_i64_struct(&["a", "b"], vec![vec![10], vec![999]], None);
        let item_ab = Arc::new(Field::new("item", ab.data_type().clone(), false));
        let item_ac = Arc::new(Field::new("item", DataType::Struct(i64_struct_fields(&["a", "c"])), false));
        let item_ba = Arc::new(Field::new("item", DataType::Struct(i64_struct_fields(&["b", "a"])), false));

        let src_list: ArrayRef = Arc::new(
            ListArray::try_new(
                Arc::clone(&item_ab),
                OffsetBuffer::new(vec![0, 1].into()),
                Arc::new(ab.clone()),
                None,
            )
            .unwrap(),
        );
        let src_fsl: ArrayRef = Arc::new(
            FixedSizeListArray::try_new(Arc::clone(&item_ab), 1, Arc::new(ab.clone()), None).unwrap(),
        );

        // 1) All cross-container {a,b} -> {a,c} casts MUST fail closed with CastError.
        assert_cast_err(
            restore_decoded_column(Arc::clone(&src_list), &Field::new("l", DataType::LargeList(Arc::clone(&item_ac)), false)),
            "List<{a,b}> -> LargeList<{a,c}>",
        );
        assert_cast_err(
            restore_decoded_column(Arc::clone(&src_list), &Field::new("l", DataType::FixedSizeList(Arc::clone(&item_ac), 1), false)),
            "List<{a,b}> -> FixedSizeList<{a,c}, 1>",
        );
        assert_cast_err(
            restore_decoded_column(Arc::clone(&src_list), &Field::new("l", DataType::ListView(Arc::clone(&item_ac)), false)),
            "List<{a,b}> -> ListView<{a,c}>",
        );
        assert_cast_err(
            restore_decoded_column(Arc::clone(&src_list), &Field::new("l", DataType::LargeListView(Arc::clone(&item_ac)), false)),
            "List<{a,b}> -> LargeListView<{a,c}>",
        );
        assert_cast_err(
            restore_decoded_column(Arc::clone(&src_fsl), &Field::new("l", DataType::List(Arc::clone(&item_ac)), false)),
            "FixedSizeList<{a,b}, 1> -> List<{a,c}>",
        );
        assert_cast_err(
            restore_decoded_column(Arc::clone(&src_fsl), &Field::new("s", DataType::Struct(i64_struct_fields(&["a", "c"])), false)),
            "FixedSizeList<{a,b}, 1> -> Struct {a,c}",
        );
        assert_cast_err(
            restore_decoded_column(Arc::new(ab.clone()), &Field::new("l", DataType::List(Arc::clone(&item_ac)), false)),
            "scalar Struct {a,b} -> List<{a,c}>",
        );
        assert_cast_err(
            restore_decoded_column(Arc::new(ab.clone()), &Field::new("l", DataType::FixedSizeList(Arc::clone(&item_ac), 1), false)),
            "scalar Struct {a,b} -> FixedSizeList<{a,c}, 1>",
        );
        let dict_list: ArrayRef = Arc::new(
            DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0]), Arc::clone(&src_list)).unwrap(),
        );
        assert_cast_err(
            restore_decoded_column(dict_list, &Field::new("l", DataType::LargeList(Arc::clone(&item_ac)), false)),
            "Dictionary(Int32, List<{a,b}>) -> LargeList<{a,c}>",
        );

        // 2) Positive cross-container reorders {a,b} -> {b,a} succeed cleanly.
        let ll = restore_decoded_column(Arc::clone(&src_list), &Field::new("l", DataType::LargeList(Arc::clone(&item_ba)), false)).unwrap();
        let ll_vals = ll.as_any().downcast_ref::<LargeListArray>().unwrap().values().as_any().downcast_ref::<StructArray>().unwrap().clone();
        assert_eq!(ll_vals.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 999);
        assert_eq!(ll_vals.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 10);

        let fsl = restore_decoded_column(Arc::clone(&src_list), &Field::new("l", DataType::FixedSizeList(Arc::clone(&item_ba), 1), false)).unwrap();
        let fsl_vals = fsl.as_any().downcast_ref::<FixedSizeListArray>().unwrap().values().as_any().downcast_ref::<StructArray>().unwrap().clone();
        assert_eq!(fsl_vals.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 999);
        assert_eq!(fsl_vals.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 10);

        let lv = restore_decoded_column(Arc::clone(&src_list), &Field::new("l", DataType::ListView(Arc::clone(&item_ba)), false)).unwrap();
        let lv_vals = lv.as_any().downcast_ref::<ListViewArray>().unwrap().values().as_any().downcast_ref::<StructArray>().unwrap().clone();
        assert_eq!(lv_vals.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 999);
        assert_eq!(lv_vals.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 10);

        // 3) RunEndEncoded(Int32, Struct {a,b}) -> RunEndEncoded(Int32, Struct {a,c}) / Struct {a,c} fails closed.
        let src_ree: ArrayRef = Arc::new(RunArray::<Int32Type>::try_new(&Int32Array::from(vec![1]), &ab).unwrap());
        let ree_ac_dt = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Struct(i64_struct_fields(&["a", "c"])), true)),
        );
        assert_cast_err(
            restore_decoded_column(Arc::clone(&src_ree), &Field::new("r", ree_ac_dt, false)),
            "RunEndEncoded(Int32, {a,b}) -> RunEndEncoded(Int32, {a,c})",
        );
        assert_cast_err(
            restore_decoded_column(src_ree, &Field::new("s", DataType::Struct(i64_struct_fields(&["a", "c"])), true)),
            "RunEndEncoded(Int32, {a,b}) -> Struct {a,c}",
        );

        // 4) NullArray restores cleanly across Dictionary (non-nullable), Struct, Map, LargeList, FixedSizeList.
        let nulls: ArrayRef = Arc::new(NullArray::new(2));
        let dict_ac_nn = Field::new(
            "d",
            DataType::Dictionary(
                Box::new(DataType::Int32),
                Box::new(DataType::Struct(i64_struct_fields(&["a", "c"]))),
            ),
            false,
        );
        let null_dict = restore_decoded_column(Arc::clone(&nulls), &dict_ac_nn).unwrap();
        assert_eq!(null_dict.null_count(), 0);
        assert_eq!(null_dict.logical_nulls().unwrap().null_count(), 2);
        assert_eq!(
            restore_decoded_column(Arc::clone(&nulls), &Field::new("s", DataType::Struct(i64_struct_fields(&["a", "c"])), true))
                .unwrap()
                .null_count(),
            2
        );
        assert_eq!(
            restore_decoded_column(nulls, &Field::new("l", DataType::FixedSizeList(Arc::clone(&item_ac), 1), true))
                .unwrap()
                .null_count(),
            2
        );

        // 5) End-to-end PkDeduplicateUpsertCartridge: List<{a,b}> -> LargeList<{a,c}> and FixedSizeList<{a,c}, 1>.
        let cfg = PkDeduplicateUpsertConfig {
            key_columns: vec!["id".into()],
            value_columns: vec![],
            weight_column: None,
            order_by_column: None,
            order_desc: true,
            state_ttl: None,
        };
        let ac = mk_i64_struct(&["a", "c"], vec![vec![10], vec![42]], None);
        for (label, wave2_col) in [
            (
                "LargeList",
                Arc::new(
                    LargeListArray::try_new(
                        Arc::clone(&item_ac),
                        OffsetBuffer::new(vec![0i64, 1].into()),
                        Arc::new(ac.clone()),
                        None,
                    )
                    .unwrap(),
                ) as ArrayRef,
            ),
            (
                "FixedSizeList",
                Arc::new(FixedSizeListArray::try_new(Arc::clone(&item_ac), 1, Arc::new(ac), None).unwrap())
                    as ArrayRef,
            ),
        ] {
            let mut op = PkDeduplicateUpsertCartridge::new(cfg.clone()).unwrap();
            let mut state = VNodeState::new(0);
            let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
            let w1_field = Field::new("meta", src_list.data_type().clone(), false);
            op.process(&mut ctx, mk_pk_meta_batch(1, w1_field, Arc::clone(&src_list)), &mut state).unwrap();
            let w2_field = Field::new("meta", wave2_col.data_type().clone(), false);
            let err = op
                .process(&mut ctx, mk_pk_meta_batch(1, w2_field, wave2_col), &mut state)
                .expect_err(&format!("end-to-end List<{{a,b}}> -> {label}<{{a,c}}> must fail closed"));
            assert!(
                matches!(err, CoreError::Arrow(ArrowError::CastError(_))),
                "{label}: expected CastError, got {err:?}"
            );
        }

        // 6) End-to-end positive PkDeduplicateUpsertCartridge: List<{a:10, b:999}> -> LargeList<{b:55, a:20}>
        //    emits exact (-1, {b:999, a:10}) retraction + (+1, {b:55, a:20}) upsert!
        let mut op_ok = PkDeduplicateUpsertCartridge::new(cfg).unwrap();
        let mut state_ok = VNodeState::new(0);
        let mut ctx_ok = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
        op_ok
            .process(
                &mut ctx_ok,
                mk_pk_meta_batch(1, Field::new("meta", src_list.data_type().clone(), false), src_list),
                &mut state_ok,
            )
            .unwrap();
        let ba_w2 = mk_i64_struct(&["b", "a"], vec![vec![55], vec![20]], None);
        let ll_w2: ArrayRef = Arc::new(
            LargeListArray::try_new(
                Arc::clone(&item_ba),
                OffsetBuffer::new(vec![0i64, 1].into()),
                Arc::new(ba_w2),
                None,
            )
            .unwrap(),
        );
        let out = op_ok
            .process(
                &mut ctx_ok,
                mk_pk_meta_batch(1, Field::new("meta", ll_w2.data_type().clone(), false), ll_w2),
                &mut state_ok,
            )
            .unwrap();
        assert_eq!(out.num_rows(), 2);
        assert_eq!(out.z_weight(0), -1);
        assert_eq!(out.z_weight(1), 1);
        let out_ll = out.payload.column(1).as_any().downcast_ref::<LargeListArray>().unwrap();
        let out_s = out_ll.values().as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(out_s.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[999, 55]);
        assert_eq!(out_s.column(1).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[10, 20]);
    }
}
