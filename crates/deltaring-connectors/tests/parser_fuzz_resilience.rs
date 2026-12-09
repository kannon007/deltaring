//! Deterministic Fuzz & Dialect Resilience Tests for `deltaring-connectors`
//! (`pg_wal` wire + `pgoutput`, `avro_ocf` manifest list/file, and `SqlServerDialect` / `OracleDialect`).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::Schema;
use deltaring_connector::{DmlKind, LogicalType, RdbmsDialect, TableId, TableSpec};
use deltaring_connectors::lakehouse::{
    decode_manifest_file, decode_manifest_list, encode_manifest_file, encode_manifest_list,
    ManifestDataFile, ManifestEntryRecord, ManifestListEntry, PartitionFieldSummary,
};
use deltaring_connectors::pg_wal::{
    decode_copy_data, decode_pgoutput, decode_standby_status_update, encode_pgoutput,
    encode_xlog_data, parse_dblog_watermark_scoped, OldTuple, PgColumn, PgOutputMessage,
    PgRelation, TupleField, XLogData, DBLOG_WATERMARK_PREFIX,
};
use deltaring_connectors::{OracleDialect, SqlServerDialect};

struct XorShift64(u64);

impl XorShift64 {
    fn new(seed: u64) -> Self { Self(seed) }
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn next_usize(&mut self, max_excl: usize) -> usize {
        (self.next_u64() as usize) % max_excl.max(1)
    }
    fn random_bytes(&mut self, max_len: usize) -> Vec<u8> {
        let len = self.next_usize(max_len + 1);
        let mut out = vec![0u8; len];
        for b in &mut out {
            *b = (self.next_u64() & 0xFF) as u8;
        }
        out
    }
    fn mutate(&mut self, seed: &[u8]) -> Vec<u8> {
        let mut buf = seed.to_vec();
        let ops = 1 + self.next_usize(4);
        for _ in 0..ops {
            match self.next_usize(5) {
                0 if !buf.is_empty() => {
                    let idx = self.next_usize(buf.len());
                    buf[idx] ^= (1u8 << self.next_usize(8)) | (self.next_u64() as u8);
                }
                1 if !buf.is_empty() => {
                    let cut = self.next_usize(buf.len());
                    buf.truncate(cut);
                }
                2 => buf.extend_from_slice(&self.random_bytes(16)),
                3 if buf.len() >= 4 => {
                    let idx = self.next_usize(buf.len() - 3);
                    let bomb = if self.next_u64() & 1 == 0 { [0x7F, 0xFF, 0xFF, 0xFF] } else { [0xFF; 4] };
                    buf[idx..idx + 4].copy_from_slice(&bomb);
                }
                _ if !buf.is_empty() => {
                    let idx = self.next_usize(buf.len());
                    buf[idx] = 0;
                }
                _ => {}
            }
        }
        buf
    }
}

#[test]
fn fuzz_pg_wal_wire_and_pgoutput_never_panics_or_ooms() {
    let mut rng = XorShift64::new(0xDEAD_BEEF_CAFE_0001);
    let seeds = [
        encode_pgoutput(&PgOutputMessage::Begin { final_lsn: 100, commit_ts_us: 10, xid: 1 }),
        encode_pgoutput(&PgOutputMessage::Commit { flags: 0, commit_lsn: 100, end_lsn: 120, commit_ts_us: 10 }),
        encode_pgoutput(&PgOutputMessage::Relation(PgRelation {
            rel_id: 1,
            namespace: "public".into(),
            name: "t".into(),
            replica_identity: b'd',
            columns: vec![PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 }],
        })),
        encode_pgoutput(&PgOutputMessage::Insert { rel_id: 1, tuple: vec![TupleField::Text(b"42")] }),
        encode_pgoutput(&PgOutputMessage::Update {
            rel_id: 1,
            old_tuple: Some(OldTuple::Key(vec![TupleField::Text(b"1")])),
            new_tuple: vec![TupleField::UnchangedToast],
        }),
        encode_pgoutput(&PgOutputMessage::Delete { rel_id: 1, old_tuple: OldTuple::Full(vec![TupleField::Null]) }),
        encode_pgoutput(&PgOutputMessage::Truncate { options: 3, rel_ids: vec![1, 2] }),
        encode_pgoutput(&PgOutputMessage::Origin { commit_lsn: 200, name: "orig" }),
        encode_pgoutput(&PgOutputMessage::Type { type_oid: 25000, namespace: "public", name: "mood" }),
        encode_pgoutput(&PgOutputMessage::Message { flags: 1, lsn: 99, prefix: DBLOG_WATERMARK_PREFIX, content: b"LOW:0" }),
    ];

    for bomb in [[b'T', 0xFF, 0xFF, 0xFF, 0xFF, 0x00], [b'T', 0x7F, 0xFF, 0xFF, 0xFF, 0x01]] {
        assert!(decode_pgoutput(&bomb).is_err());
    }

    for i in 0..3_000 {
        let payload = if i % 2 == 0 { rng.mutate(&seeds[i % seeds.len()]) } else { rng.random_bytes(192) };
        let _ = decode_pgoutput(&payload);
        let wrapped = encode_xlog_data(&XLogData {
            wal_start: i as u64,
            wal_end: i as u64 + 10,
            server_ts_us: 100,
            payload: &payload,
        });
        let _ = decode_copy_data(&rng.mutate(&wrapped));
        let _ = decode_standby_status_update(&payload);
        let _ = parse_dblog_watermark_scoped(DBLOG_WATERMARK_PREFIX, &payload);
    }
}

#[test]
fn fuzz_avro_ocf_and_rdbms_dialects_sql_injection_guards() {
    let mut rng = XorShift64::new(0xDEAD_BEEF_CAFE_0004);
    let ml_seed = encode_manifest_list(
        &[ManifestListEntry {
            manifest_path: "s3://bucket/warehouse/t/metadata/abc-m0.avro".into(),
            manifest_length: 2048,
            partition_spec_id: 0,
            content: 0,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: 123_456,
            added_files_count: 1,
            existing_files_count: 0,
            deleted_files_count: 0,
            added_rows_count: 50,
            existing_rows_count: 0,
            deleted_rows_count: 0,
            partitions: Some(vec![PartitionFieldSummary {
                contains_null: false,
                contains_nan: Some(false),
                lower_bound: Some(vec![1, 0, 0, 0]),
                upper_bound: Some(vec![9, 0, 0, 0]),
            }]),
            key_metadata: None,
        }],
        123_456,
        None,
        1,
    );
    let mf_seed = encode_manifest_file(
        &[ManifestEntryRecord {
            status: 1,
            snapshot_id: Some(123_456),
            sequence_number: None,
            file_sequence_number: None,
            data_file: ManifestDataFile {
                content: 0,
                file_path: "s3://bucket/warehouse/t/data/e1.parquet".into(),
                file_format: "PARQUET".into(),
                record_count: 50,
                file_size_in_bytes: 4096,
                column_sizes: Some(BTreeMap::from([(1, 1024)])),
                value_counts: Some(BTreeMap::from([(1, 50)])),
                null_value_counts: Some(BTreeMap::from([(1, 0)])),
                nan_value_counts: Some(BTreeMap::from([(2, 0)])),
                lower_bounds: Some(BTreeMap::from([(1, 1i64.to_le_bytes().to_vec())])),
                upper_bounds: Some(BTreeMap::from([(1, 50i64.to_le_bytes().to_vec())])),
                key_metadata: None,
                split_offsets: Some(vec![4]),
                equality_ids: None,
                sort_order_id: Some(0),
            },
        }],
        r#"{"type":"struct","schema-id":0,"fields":[]}"#,
        0,
    );

    let bombs: Vec<Vec<u8>> = vec![
        b"Obj\x01\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01".to_vec(),
        b"Obj\x01\xfe\xff\xff\xff\x0f\x00".to_vec(),
        b"Obj\x01\x01\x01\x00\x00\x00".to_vec(),
    ];
    for bomb in &bombs {
        let _ = decode_manifest_list(bomb);
        let _ = decode_manifest_file(bomb);
    }
    for i in 0..3_000 {
        let ml_in = if i % 2 == 0 { rng.mutate(&ml_seed) } else { rng.random_bytes(256) };
        let _ = decode_manifest_list(&ml_in);
        let mf_in = if i % 2 == 0 { rng.mutate(&mf_seed) } else { rng.random_bytes(256) };
        let _ = decode_manifest_file(&mf_in);
    }

    // Verify SqlServerDialect & OracleDialect LogicalType roundtrip and SQL injection rejection
    let mssql = SqlServerDialect;
    let ora = OracleDialect;
    assert!(mssql.quote_ident("orders; DROP TABLE x").is_err());
    assert!(ora.quote_ident("orders\"--").is_err());

    let f_uuid = mssql.to_logical_field("uid", "uniqueidentifier", None, None);
    assert_eq!(mssql.render_sql_type(&f_uuid).unwrap(), "UNIQUEIDENTIFIER");
    let f_vc = ora.to_logical_field("code", "VARCHAR2", Some(120), None);
    assert_eq!(deltaring_connector::extract_logical_type(&f_vc), Some(LogicalType::Varchar(120)));
    assert_eq!(ora.render_sql_type(&f_vc).unwrap(), "VARCHAR2(120 CHAR)");

    let spec = TableSpec::new(
        TableId::new("dbo", "order_items"),
        Arc::new(Schema::new(vec![
            mssql.to_logical_field("order_id", "bigint", None, None),
            f_uuid,
            f_vc,
        ])),
        vec!["order_id".into(), "uid".into()],
    );
    let next_q = mssql.build_next_split_query(&spec, true, 50_000).unwrap();
    assert!(next_q.contains("FETCH NEXT 1 ROWS ONLY"));
    assert!(next_q.contains("[order_id] = @p1 AND [uid] > @p2"), "must preserve composite PK keyset: {next_q}");

    // First split (`has_lower_excl=false, has_upper_incl=true`) MUST NOT contain `> @low`!
    let first_split = deltaring_connector::SplitDesc {
        split_id: 0,
        payload: serde_json::to_vec(&deltaring_connectors::DialectSplitBounds {
            has_lower_excl: false,
            has_upper_incl: true,
        })
        .unwrap(),
    };
    let first_sql = mssql.build_read_split_query(&spec, &first_split).unwrap();
    assert!(!first_sql.contains("@low") && first_sql.contains("@high0"), "first split SQL: {first_sql}");

    // Oracle MERGE MUST expand explicit columns and EXCLUDE composite PK columns from `UPDATE SET` (preventing ORA-38104)!
    let ora_merge = ora.build_dml_sql(&spec, DmlKind::UpsertByPk).unwrap();
    assert!(ora_merge.contains("ON (t.\"order_id\" = s.\"order_id\" AND t.\"uid\" = s.\"uid\")"), "ora merge: {ora_merge}");
    assert!(ora_merge.contains("WHEN MATCHED THEN UPDATE SET t.\"code\" = s.\"code\" "), "ora merge: {ora_merge}");
    assert!(!ora_merge.contains("UPDATE SET t.\"order_id\""), "PK must not appear in UPDATE SET: {ora_merge}");

    let ora_del = ora.build_dml_sql(&spec, DmlKind::DeleteByPk).unwrap();
    assert!(ora_del.contains("s.\"order_id\" = t.\"order_id\" AND s.\"uid\" = t.\"uid\""), "composite delete: {ora_del}");

    // Verify PG LogicalType annotations (`VARCHAR(50)` -> `LogicalType::Varchar(50)`)
    let pg_vc = deltaring_connectors::pg_col_to_arrow_field("title", 1043, 50 + 4, true);
    assert_eq!(deltaring_connector::extract_logical_type(&pg_vc), Some(LogicalType::Varchar(50)));
}
