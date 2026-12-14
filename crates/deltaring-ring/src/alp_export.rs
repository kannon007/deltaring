//! Deterministic Apache Parquet export with configurable floating-point encoding.
//!
//! Supports standard external-interop [`ParquetFloatEncoding::ByteStreamSplit`] (default),
//! [`ParquetFloatEncoding::Plain`], and `parquet 60.2`'s native [`ParquetFloatEncoding::Alp`]
//! (`Encoding::ALP`) on every `Float32` and `Float64` column (with dictionary encoding disabled
//! on float columns so the requested physical encoding is engaged), combined with deterministic
//! Zstd compression and `PARQUET:field_id` metadata preservation.

use arrow_array::RecordBatch;
use arrow_schema::DataType;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::{WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;
use deltaring_core::CoreError;

use crate::export::{estimate_parquet_capacity, unify_and_concat_batches};

/// Physical Parquet encoding applied to `Float32` and `Float64` columns.
///
/// Defaults to [`Self::ByteStreamSplit`] for broad external reader interoperability
/// (DuckDB, PyArrow, Spark, Trino, Iceberg) while preserving [`Self::Plain`] and
/// native [`Self::Alp`] (`Encoding::ALP`) modes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ParquetFloatEncoding {
    /// Standard Parquet `BYTE_STREAM_SPLIT` encoding (default for external interop).
    #[default]
    ByteStreamSplit,
    /// `PLAIN` floating-point encoding (wrapped by Zstd page compression).
    Plain,
    /// Native `parquet 60.2` `Encoding::ALP` (Adaptive Lossless floating-Point).
    Alp,
}

impl ParquetFloatEncoding {
    const fn parquet_encoding(self) -> Encoding {
        match self {
            Self::ByteStreamSplit => Encoding::BYTE_STREAM_SPLIT,
            Self::Plain => Encoding::PLAIN,
            Self::Alp => Encoding::ALP,
        }
    }

    const fn created_by(self) -> &'static str {
        match self {
            Self::ByteStreamSplit | Self::Plain => "DeltaRing-v0.1.0-Parquet-Deterministic",
            Self::Alp => "DeltaRing-v0.1.0-ALP-Deterministic",
        }
    }
}

/// Concatenates `batches` with cross-batch schema unification (preserving Arrow field metadata
/// such as `PARQUET:field_id`), writes deterministic DataPageV1 Zstd-compressed Parquet bytes using
/// `float_encoding` on all `Float32` / `Float64` columns, and returns both the serialized bytes
/// and [`ParquetMetaData`] directly from `ArrowWriter::close()` without re-parsing.
///
/// Setting `skip_arrow_metadata = true` omits the embedded `ARROW:schema` footer entry while still
/// writing native Parquet `SchemaElement.field_id` values so external Iceberg readers (PyIceberg,
/// PyArrow, DuckDB, Spark) see standard `string`/`binary` types instead of `Utf8View`/`BinaryView`.
pub fn export_batches_to_parquet_with_metadata(
    batches: &[RecordBatch],
    float_encoding: ParquetFloatEncoding,
    skip_arrow_metadata: bool,
) -> Result<Option<(Vec<u8>, ParquetMetaData)>, CoreError> {
    if batches.iter().all(|b| b.num_rows() == 0) {
        return Ok(None);
    }

    let (unified_schema, merged) = unify_and_concat_batches(batches)?;
    let mut builder = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_created_by(float_encoding.created_by().to_string());

    let encoding = float_encoding.parquet_encoding();
    for field in unified_schema.fields() {
        if matches!(field.data_type(), DataType::Float32 | DataType::Float64) {
            let col_path = ColumnPath::from(field.name().as_str());
            builder = builder
                .set_column_dictionary_enabled(col_path.clone(), false)
                .set_column_encoding(col_path, encoding);
        }
    }

    let options = ArrowWriterOptions::new()
        .with_properties(builder.build())
        .with_skip_arrow_metadata(skip_arrow_metadata);
    let mut buf = Vec::with_capacity(estimate_parquet_capacity(&merged));
    let mut writer = ArrowWriter::try_new_with_options(&mut buf, unified_schema, options)
        .map_err(|e| CoreError::Arrow(arrow_schema::ArrowError::ExternalError(Box::new(e))))?;
    writer
        .write(&merged)
        .map_err(|e| CoreError::Arrow(arrow_schema::ArrowError::ExternalError(Box::new(e))))?;
    let parquet_meta = writer
        .close()
        .map_err(|e| CoreError::Arrow(arrow_schema::ArrowError::ExternalError(Box::new(e))))?;
    Ok(Some((buf, parquet_meta)))
}

/// Concatenates `batches` with cross-batch schema unification (preserving Arrow field metadata
/// such as `PARQUET:field_id`) and writes deterministic Zstd-compressed Parquet bytes using
/// `float_encoding` on all `Float32` / `Float64` columns.
pub fn export_batches_to_parquet_with_encoding(
    batches: &[RecordBatch],
    float_encoding: ParquetFloatEncoding,
) -> Result<Vec<u8>, CoreError> {
    Ok(
        export_batches_to_parquet_with_metadata(batches, float_encoding, false)?
            .map_or_else(Vec::new, |(buf, _)| buf),
    )
}

/// Concatenates `batches` with cross-batch schema unification and writes deterministic
/// Zstd-compressed Parquet bytes using `Encoding::ALP` on all `Float32` / `Float64` columns.
pub fn export_batches_to_alp_parquet(batches: &[RecordBatch]) -> Result<Vec<u8>, CoreError> {
    export_batches_to_parquet_with_encoding(batches, ParquetFloatEncoding::Alp)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::{Array, Float32Array, Float64Array, Int64Array, StringViewArray};
    use arrow_schema::{Field, Schema};
    use bytes::Bytes;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
    use parquet::file::metadata::ParquetMetaDataReader;

    use super::*;

    #[test]
    fn alp_parquet_uses_encoding_alp_and_roundtrips_floats_bit_exact() {
        let schema_v1 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("sym", DataType::Utf8View, false),
            Field::new("price", DataType::Float64, false),
            Field::new("qty", DataType::Float32, false),
        ]));
        let schema_v2 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("sym", DataType::Utf8View, false),
            Field::new("price", DataType::Float64, false),
            Field::new("qty", DataType::Float32, false),
            Field::new("discount", DataType::Float64, true),
        ]));

        let prices_1 = vec![101.25_f64, 101.50, 99.99, -0.000125, 1_234_567.890123];
        let qtys_1 = vec![10.5_f32, 20.25, 30.0, 0.125, 42.75];
        let b1 = RecordBatch::try_new(
            schema_v1,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
                Arc::new(StringViewArray::from(vec!["AAPL", "MSFT", "NVDA", "GOOG", "AMZN"])),
                Arc::new(Float64Array::from(prices_1.clone())),
                Arc::new(Float32Array::from(qtys_1.clone())),
            ],
        )
        .expect("b1");

        let prices_2 = vec![205.75_f64, 0.0, -42.5];
        let qtys_2 = vec![5.0_f32, 1.5, 9.25];
        let discounts_2 = vec![Some(0.05_f64), None, Some(0.125)];
        let b2 = RecordBatch::try_new(
            schema_v2,
            vec![
                Arc::new(Int64Array::from(vec![6, 7, 8])),
                Arc::new(StringViewArray::from(vec!["META", "TSLA", "AMD"])),
                Arc::new(Float64Array::from(prices_2.clone())),
                Arc::new(Float32Array::from(qtys_2.clone())),
                Arc::new(Float64Array::from(discounts_2.clone())),
            ],
        )
        .expect("b2");

        let bytes = export_batches_to_alp_parquet(&[b1, b2]).expect("alp export");
        assert!(!bytes.is_empty());

        let meta = ParquetMetaDataReader::new()
            .parse_and_finish(&Bytes::copy_from_slice(&bytes))
            .expect("parse parquet metadata");
        assert!(meta.num_row_groups() >= 1);

        let rg = meta.row_group(0);
        for col_name in ["price", "qty", "discount"] {
            let chunk = rg
                .columns()
                .iter()
                .find(|c| c.column_descr().name() == col_name)
                .unwrap_or_else(|| panic!("missing column chunk '{col_name}'"));
            assert!(
                chunk.encodings().any(|e| e == Encoding::ALP),
                "expected Encoding::ALP on column '{col_name}', got encodings: {:?}",
                chunk.encodings().collect::<Vec<_>>()
            );
        }

        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
            .expect("reader builder")
            .build()
            .expect("reader");
        let read_batches: Vec<RecordBatch> = reader.map(|r| r.expect("batch")).collect();
        let total_rows: usize = read_batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 8);

        let mut got_prices = Vec::new();
        let mut got_qtys = Vec::new();
        let mut got_discounts = Vec::new();
        for b in &read_batches {
            let p = b.column_by_name("price").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
            let q = b.column_by_name("qty").unwrap().as_any().downcast_ref::<Float32Array>().unwrap();
            let d = b.column_by_name("discount").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
            for i in 0..b.num_rows() {
                got_prices.push(p.value(i));
                got_qtys.push(q.value(i));
                got_discounts.push(if d.is_null(i) { None } else { Some(d.value(i)) });
            }
        }

        let exp_prices: Vec<f64> = prices_1.into_iter().chain(prices_2).collect();
        let exp_qtys: Vec<f32> = qtys_1.into_iter().chain(qtys_2).collect();
        let exp_discounts: Vec<Option<f64>> = std::iter::repeat_n(None, 5).chain(discounts_2).collect();

        for (got, exp) in got_prices.iter().zip(exp_prices.iter()) {
            assert_eq!(got.to_bits(), exp.to_bits(), "bit-exact f64 mismatch");
        }
        for (got, exp) in got_qtys.iter().zip(exp_qtys.iter()) {
            assert_eq!(got.to_bits(), exp.to_bits(), "bit-exact f32 mismatch");
        }
        assert_eq!(got_discounts.len(), exp_discounts.len());
        for (got, exp) in got_discounts.iter().zip(exp_discounts.iter()) {
            assert_eq!(got.map(f64::to_bits), exp.map(f64::to_bits));
        }
    }

    #[test]
    fn alp_parquet_empty_input_returns_empty_vec() {
        let bytes = export_batches_to_alp_parquet(&[]).expect("empty");
        assert!(bytes.is_empty());
        let schema = Arc::new(Schema::new(vec![Field::new("price", DataType::Float64, false)]));
        let empty_batch = RecordBatch::new_empty(schema);
        assert!(export_batches_to_alp_parquet(&[empty_batch]).expect("zero-row").is_empty());
    }

    #[test]
    fn alp_parquet_roundtrips_nan_neg_zero_and_infinities() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("f64_col", DataType::Float64, false),
            Field::new("f32_col", DataType::Float32, false),
        ]));
        let f64_vals = vec![f64::NAN, -0.0_f64, 0.0_f64, f64::INFINITY, f64::NEG_INFINITY, 42.125];
        let f32_vals = vec![f32::NAN, -0.0_f32, 0.0_f32, f32::INFINITY, f32::NEG_INFINITY, -7.5];
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Float64Array::from(f64_vals.clone())),
                Arc::new(Float32Array::from(f32_vals.clone())),
            ],
        )
        .expect("special float batch");
        let bytes = export_batches_to_alp_parquet(&[batch]).expect("alp export");
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
            .expect("builder")
            .build()
            .expect("reader");
        let out: Vec<RecordBatch> = reader.map(|r| r.expect("batch")).collect();
        let got_f64 = out[0].column(0).as_any().downcast_ref::<Float64Array>().unwrap();
        let got_f32 = out[0].column(1).as_any().downcast_ref::<Float32Array>().unwrap();
        for (i, &exp) in f64_vals.iter().enumerate() {
            let g = got_f64.value(i);
            if exp.is_nan() { assert!(g.is_nan()); } else { assert_eq!(g.to_bits(), exp.to_bits()); }
        }
        for (i, &exp) in f32_vals.iter().enumerate() {
            let g = got_f32.value(i);
            if exp.is_nan() { assert!(g.is_nan()); } else { assert_eq!(g.to_bits(), exp.to_bits()); }
        }
    }

    fn field_with_id(name: &str, dt: DataType, nullable: bool, field_id: i32) -> Field {
        let mut meta = HashMap::new();
        meta.insert(PARQUET_FIELD_ID_META_KEY.to_string(), field_id.to_string());
        Field::new(name, dt, nullable).with_metadata(meta)
    }

    fn assert_opt_f64_bit_exact(got: Option<f64>, exp: Option<f64>, label: &str) {
        match (got, exp) {
            (None, None) => {}
            (Some(g), Some(e)) if e.is_nan() => {
                assert!(g.is_nan(), "{label}: expected NaN, got {g:?}");
            }
            (Some(g), Some(e)) => {
                assert_eq!(
                    g.to_bits(),
                    e.to_bits(),
                    "{label}: f64 bit mismatch got={g:?} (0x{:016x}) exp={e:?} (0x{:016x})",
                    g.to_bits(),
                    e.to_bits()
                );
            }
            other => panic!("{label}: nullability mismatch {other:?}"),
        }
    }

    fn assert_opt_f32_bit_exact(got: Option<f32>, exp: Option<f32>, label: &str) {
        match (got, exp) {
            (None, None) => {}
            (Some(g), Some(e)) if e.is_nan() => {
                assert!(g.is_nan(), "{label}: expected NaN, got {g:?}");
            }
            (Some(g), Some(e)) => {
                assert_eq!(
                    g.to_bits(),
                    e.to_bits(),
                    "{label}: f32 bit mismatch got={g:?} (0x{:08x}) exp={e:?} (0x{:08x})",
                    g.to_bits(),
                    e.to_bits()
                );
            }
            other => panic!("{label}: nullability mismatch {other:?}"),
        }
    }

    #[test]
    fn default_parquet_float_encoding_is_byte_stream_split() {
        assert_eq!(
            ParquetFloatEncoding::default(),
            ParquetFloatEncoding::ByteStreamSplit
        );
    }

    #[test]
    fn all_float_encodings_emit_expected_metadata_and_roundtrip_bit_exact() {
        let schema_v1 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("sym", DataType::Utf8View, false),
            Field::new("f64_dense", DataType::Float64, false),
            Field::new("f32_dense", DataType::Float32, false),
            Field::new("f64_nulls", DataType::Float64, true),
            Field::new("f32_nulls", DataType::Float32, true),
        ]));
        let schema_v2 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("sym", DataType::Utf8View, false),
            Field::new("f64_dense", DataType::Float64, false),
            Field::new("f32_dense", DataType::Float32, false),
            Field::new("f64_nulls", DataType::Float64, true),
            Field::new("f32_nulls", DataType::Float32, true),
            Field::new("f64_added", DataType::Float64, true),
        ]));

        let f64_dense_1 = vec![
            101.25_f64,
            -0.0_f64,
            0.0_f64,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ];
        let f32_dense_1 = vec![
            10.5_f32,
            -0.0_f32,
            0.0_f32,
            f32::NAN,
            f32::INFINITY,
            f32::NEG_INFINITY,
        ];
        let f64_nulls_1 = vec![
            Some(1_234_567.890_123_f64),
            None,
            Some(-0.0_f64),
            Some(0.0_f64),
            Some(f64::NAN),
            Some(f64::NEG_INFINITY),
        ];
        let f32_nulls_1 = vec![
            Some(-0.000_125_f32),
            None,
            Some(-0.0_f32),
            Some(0.0_f32),
            Some(f32::INFINITY),
            Some(f32::NAN),
        ];

        let b1 = RecordBatch::try_new(
            schema_v1,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])),
                Arc::new(StringViewArray::from(vec![
                    "AAPL", "MSFT", "NVDA", "GOOG", "AMZN", "META",
                ])),
                Arc::new(Float64Array::from(f64_dense_1.clone())),
                Arc::new(Float32Array::from(f32_dense_1.clone())),
                Arc::new(Float64Array::from(f64_nulls_1.clone())),
                Arc::new(Float32Array::from(f32_nulls_1.clone())),
            ],
        )
        .expect("b1");

        let f64_dense_2 = vec![-42.5_f64, 0.125_f64];
        let f32_dense_2 = vec![42.75_f32, -7.5_f32];
        let f64_nulls_2 = vec![Some(f64::INFINITY), None];
        let f32_nulls_2 = vec![None, Some(f32::NEG_INFINITY)];
        let f64_added_2 = vec![Some(-0.0_f64), Some(99.99_f64)];

        let b2 = RecordBatch::try_new(
            schema_v2,
            vec![
                Arc::new(Int64Array::from(vec![7, 8])),
                Arc::new(StringViewArray::from(vec!["TSLA", "AMD"])),
                Arc::new(Float64Array::from(f64_dense_2.clone())),
                Arc::new(Float32Array::from(f32_dense_2.clone())),
                Arc::new(Float64Array::from(f64_nulls_2.clone())),
                Arc::new(Float32Array::from(f32_nulls_2.clone())),
                Arc::new(Float64Array::from(f64_added_2.clone())),
            ],
        )
        .expect("b2");

        let exp_f64_dense: Vec<Option<f64>> = f64_dense_1
            .into_iter()
            .chain(f64_dense_2)
            .map(Some)
            .collect();
        let exp_f32_dense: Vec<Option<f32>> = f32_dense_1
            .into_iter()
            .chain(f32_dense_2)
            .map(Some)
            .collect();
        let exp_f64_nulls: Vec<Option<f64>> = f64_nulls_1.into_iter().chain(f64_nulls_2).collect();
        let exp_f32_nulls: Vec<Option<f32>> = f32_nulls_1.into_iter().chain(f32_nulls_2).collect();
        let exp_f64_added: Vec<Option<f64>> =
            std::iter::repeat_n(None, 6).chain(f64_added_2).collect();

        let cases = [
            (
                ParquetFloatEncoding::ByteStreamSplit,
                Encoding::BYTE_STREAM_SPLIT,
                "DeltaRing-v0.1.0-Parquet-Deterministic",
            ),
            (
                ParquetFloatEncoding::Plain,
                Encoding::PLAIN,
                "DeltaRing-v0.1.0-Parquet-Deterministic",
            ),
            (
                ParquetFloatEncoding::Alp,
                Encoding::ALP,
                "DeltaRing-v0.1.0-ALP-Deterministic",
            ),
        ];

        for (mode, expected_enc, expected_created_by) in cases {
            let bytes = export_batches_to_parquet_with_encoding(&[b1.clone(), b2.clone()], mode)
                .expect("export parquet");
            let bytes_repeat =
                export_batches_to_parquet_with_encoding(&[b1.clone(), b2.clone()], mode)
                    .expect("deterministic repeat export");
            assert_eq!(bytes, bytes_repeat, "non-deterministic bytes for {mode:?}");

            let meta = ParquetMetaDataReader::new()
                .parse_and_finish(&Bytes::copy_from_slice(&bytes))
                .expect("parse parquet metadata");
            assert_eq!(
                meta.file_metadata().created_by(),
                Some(expected_created_by),
                "created_by mismatch for {mode:?}"
            );
            assert!(meta.num_row_groups() >= 1);

            let rg = meta.row_group(0);
            for col_name in [
                "f64_dense",
                "f32_dense",
                "f64_nulls",
                "f32_nulls",
                "f64_added",
            ] {
                let chunk = rg
                    .columns()
                    .iter()
                    .find(|c| c.column_descr().name() == col_name)
                    .unwrap_or_else(|| panic!("missing column chunk '{col_name}'"));
                assert!(
                    matches!(chunk.compression(), Compression::ZSTD(_)),
                    "expected ZSTD compression on '{col_name}' for {mode:?}, got {:?}",
                    chunk.compression()
                );
                let encodings: Vec<Encoding> = chunk.encodings().collect();
                assert!(
                    encodings.contains(&expected_enc),
                    "expected {expected_enc:?} on '{col_name}' for {mode:?}, got {encodings:?}"
                );
                assert!(
                    !encodings.contains(&Encoding::PLAIN_DICTIONARY)
                        && !encodings.contains(&Encoding::RLE_DICTIONARY),
                    "dictionary encoding must be disabled on float column '{col_name}' for {mode:?}, got {encodings:?}"
                );
                if mode != ParquetFloatEncoding::Alp {
                    assert!(
                        !encodings.contains(&Encoding::ALP),
                        "unexpected Encoding::ALP on '{col_name}' for {mode:?}: {encodings:?}"
                    );
                }
                if mode != ParquetFloatEncoding::ByteStreamSplit {
                    assert!(
                        !encodings.contains(&Encoding::BYTE_STREAM_SPLIT),
                        "unexpected BYTE_STREAM_SPLIT on '{col_name}' for {mode:?}: {encodings:?}"
                    );
                }
            }

            let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
                .expect("reader builder")
                .build()
                .expect("reader");
            let read_batches: Vec<RecordBatch> = reader.map(|r| r.expect("batch")).collect();
            let total_rows: usize = read_batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(total_rows, 8);

            let mut got_f64_dense = Vec::new();
            let mut got_f32_dense = Vec::new();
            let mut got_f64_nulls = Vec::new();
            let mut got_f32_nulls = Vec::new();
            let mut got_f64_added = Vec::new();

            for b in &read_batches {
                let c_f64_d = b
                    .column_by_name("f64_dense")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                let c_f32_d = b
                    .column_by_name("f32_dense")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .unwrap();
                let c_f64_n = b
                    .column_by_name("f64_nulls")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                let c_f32_n = b
                    .column_by_name("f32_nulls")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .unwrap();
                let c_f64_a = b
                    .column_by_name("f64_added")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();

                for i in 0..b.num_rows() {
                    got_f64_dense.push((!c_f64_d.is_null(i)).then(|| c_f64_d.value(i)));
                    got_f32_dense.push((!c_f32_d.is_null(i)).then(|| c_f32_d.value(i)));
                    got_f64_nulls.push((!c_f64_n.is_null(i)).then(|| c_f64_n.value(i)));
                    got_f32_nulls.push((!c_f32_n.is_null(i)).then(|| c_f32_n.value(i)));
                    got_f64_added.push((!c_f64_a.is_null(i)).then(|| c_f64_a.value(i)));
                }
            }

            for i in 0..8 {
                assert_opt_f64_bit_exact(
                    got_f64_dense[i],
                    exp_f64_dense[i],
                    &format!("{mode:?} f64_dense[{i}]"),
                );
                assert_opt_f32_bit_exact(
                    got_f32_dense[i],
                    exp_f32_dense[i],
                    &format!("{mode:?} f32_dense[{i}]"),
                );
                assert_opt_f64_bit_exact(
                    got_f64_nulls[i],
                    exp_f64_nulls[i],
                    &format!("{mode:?} f64_nulls[{i}]"),
                );
                assert_opt_f32_bit_exact(
                    got_f32_nulls[i],
                    exp_f32_nulls[i],
                    &format!("{mode:?} f32_nulls[{i}]"),
                );
                assert_opt_f64_bit_exact(
                    got_f64_added[i],
                    exp_f64_added[i],
                    &format!("{mode:?} f64_added[{i}]"),
                );
            }
        }
    }

    #[test]
    fn all_float_encodings_empty_input_returns_empty_vec() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("f64", DataType::Float64, false),
            Field::new("f32", DataType::Float32, true),
        ]));
        let empty_batch = RecordBatch::new_empty(schema);
        for mode in [
            ParquetFloatEncoding::ByteStreamSplit,
            ParquetFloatEncoding::Plain,
            ParquetFloatEncoding::Alp,
        ] {
            assert!(
                export_batches_to_parquet_with_encoding(&[], mode)
                    .expect("empty slice")
                    .is_empty(),
                "expected empty bytes for {mode:?}"
            );
            assert!(
                export_batches_to_parquet_with_encoding(std::slice::from_ref(&empty_batch), mode)
                    .expect("zero-row batch")
                    .is_empty(),
                "expected empty bytes for zero-row batch in {mode:?}"
            );
        }
    }

    #[test]
    fn parquet_field_id_metadata_preserved_across_all_encodings() {
        let schema_v1 = Arc::new(Schema::new(vec![
            field_with_id("id", DataType::Int64, false, 1),
            field_with_id("sym", DataType::Utf8View, false, 2),
            field_with_id("price", DataType::Float64, false, 3),
            field_with_id("qty", DataType::Float32, true, 4),
        ]));
        let schema_v2 = Arc::new(Schema::new(vec![
            field_with_id("id", DataType::Int64, false, 1),
            field_with_id("sym", DataType::Utf8View, false, 2),
            field_with_id("price", DataType::Float64, false, 3),
            field_with_id("qty", DataType::Float32, true, 4),
            field_with_id("fee", DataType::Float64, false, 5),
        ]));

        let b1 = RecordBatch::try_new(
            schema_v1,
            vec![
                Arc::new(Int64Array::from(vec![10, 20])),
                Arc::new(StringViewArray::from(vec!["BTC", "ETH"])),
                Arc::new(Float64Array::from(vec![65_000.5_f64, -0.0_f64])),
                Arc::new(Float32Array::from(vec![Some(1.25_f32), None])),
            ],
        )
        .expect("b1");
        let b2 = RecordBatch::try_new(
            schema_v2,
            vec![
                Arc::new(Int64Array::from(vec![30])),
                Arc::new(StringViewArray::from(vec!["SOL"])),
                Arc::new(Float64Array::from(vec![180.75_f64])),
                Arc::new(Float32Array::from(vec![Some(4.5_f32)])),
                Arc::new(Float64Array::from(vec![0.001_f64])),
            ],
        )
        .expect("b2");

        let expected_ids = [("id", 1), ("sym", 2), ("price", 3), ("qty", 4), ("fee", 5)];

        for mode in [
            ParquetFloatEncoding::ByteStreamSplit,
            ParquetFloatEncoding::Plain,
            ParquetFloatEncoding::Alp,
        ] {
            let bytes = export_batches_to_parquet_with_encoding(&[b1.clone(), b2.clone()], mode)
                .expect("export with field_id");
            let meta = ParquetMetaDataReader::new()
                .parse_and_finish(&Bytes::copy_from_slice(&bytes))
                .expect("parse metadata");
            let pq_cols = meta.file_metadata().schema_descr().columns();
            assert_eq!(pq_cols.len(), expected_ids.len());
            for (col_descr, &(exp_name, exp_id)) in pq_cols.iter().zip(expected_ids.iter()) {
                assert_eq!(col_descr.name(), exp_name);
                let basic = col_descr.self_type().get_basic_info();
                assert!(
                    basic.has_id(),
                    "missing physical Parquet field_id on '{exp_name}' for {mode:?}"
                );
                assert_eq!(
                    basic.id(),
                    exp_id,
                    "physical Parquet field_id mismatch on '{exp_name}' for {mode:?}"
                );
            }

            let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
                .expect("reader builder");
            let read_schema = Arc::clone(builder.schema());
            for &(exp_name, exp_id) in &expected_ids {
                let field = read_schema.field_with_name(exp_name).expect("arrow field");
                assert_eq!(
                    field.metadata().get(PARQUET_FIELD_ID_META_KEY).map(String::as_str),
                    Some(exp_id.to_string().as_str()),
                    "Arrow PARQUET:field_id metadata lost on '{exp_name}' for {mode:?}"
                );
            }

            let batches: Vec<RecordBatch> = builder
                .build()
                .expect("reader")
                .map(|r| r.expect("batch"))
                .collect();
            let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(total_rows, 3);
        }
    }

    #[test]
    fn all_float_encodings_handle_all_null_float_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("f64_all_null", DataType::Float64, true),
            Field::new("f32_all_null", DataType::Float32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Float64Array::from(vec![None, None, None])),
                Arc::new(Float32Array::from(vec![None, None, None])),
            ],
        )
        .expect("all-null batch");

        for mode in [
            ParquetFloatEncoding::ByteStreamSplit,
            ParquetFloatEncoding::Plain,
            ParquetFloatEncoding::Alp,
        ] {
            let bytes =
                export_batches_to_parquet_with_encoding(std::slice::from_ref(&batch), mode)
                    .expect("export all-null");
            let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
                .expect("builder")
                .build()
                .expect("reader");
            let out: Vec<RecordBatch> = reader.map(|r| r.expect("batch")).collect();
            assert_eq!(out.len(), 1);
            assert_eq!(out[0].column(1).null_count(), 3);
            assert_eq!(out[0].column(2).null_count(), 3);
        }
    }

    #[test]
    fn export_with_metadata_and_skip_arrow_metadata_preserves_field_ids_for_iceberg() {
        let schema = Arc::new(Schema::new(vec![
            field_with_id("id", DataType::Int64, false, 1),
            field_with_id("sym", DataType::Utf8View, false, 2),
            field_with_id("price", DataType::Float64, true, 3),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![10, 20])),
                Arc::new(StringViewArray::from(vec!["AAPL", "NVDA_LONG_SYMBOL_TEXT"])),
                Arc::new(Float64Array::from(vec![Some(185.5), None])),
            ],
        )
        .expect("batch");

        let (bytes, meta) = export_batches_to_parquet_with_metadata(
            &[batch],
            ParquetFloatEncoding::ByteStreamSplit,
            true,
        )
        .expect("export")
        .expect("non-empty");
        assert!(!bytes.is_empty());
        assert_eq!(meta.num_row_groups(), 1);
        assert!(
            meta.file_metadata()
                .key_value_metadata()
                .is_none_or(|kvs| !kvs.iter().any(|kv| kv.key == "ARROW:schema")),
            "ARROW:schema should be omitted when skip_arrow_metadata=true"
        );
        for (idx, exp_id) in [(0, 1), (1, 2), (2, 3)] {
            let col = meta.row_group(0).column(idx);
            assert_eq!(col.column_descr().self_type().get_basic_info().id(), exp_id);
            assert!(col.compressed_size() > 0);
        }

        let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes)).expect("reader");
        let read_schema = Arc::clone(builder.schema());
        assert_eq!(read_schema.field_with_name("sym").unwrap().data_type(), &DataType::Utf8);
        assert_eq!(
            read_schema
                .field_with_name("sym")
                .unwrap()
                .metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .map(String::as_str),
            Some("2")
        );
    }
}
