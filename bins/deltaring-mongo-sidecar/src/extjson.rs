//! Bijective `bson 3.1` <-> Canonical Extended JSON v2 Codec, Change Event & Bulk Helpers.
//!
//! CRITICAL P0-3 Contract:
//! - ExtJSON -> BSON ALWAYS uses `serde_json::from_value::<bson::Bson>(val)` (NEVER `Bson::try_from(Value)`).
//! - BSON -> ExtJSON ALWAYS uses `bson::Bson::Document(doc).into_canonical_extjson()`.

#![forbid(unsafe_code)]

use bson::{doc, Bson, Document};
use deltaring_connector::{ConnectorError, TableId};
use deltaring_connectors::mongodb::backend::MongoChangeOp;
use deltaring_connectors::mongodb::bulk_write::MongoBulkOp;
use deltaring_connectors::mongodb::doc_normalizer::{
    canonical_id_to_json_value, extract_canonical_id,
};
use mongodb::change_stream::event::{ChangeStreamEvent, OperationType, ResumeToken};
use serde_json::{Map, Value};

pub const MONGO_LEDGER_COLLECTION: &str = "_deltaring_sink_commits";

/// Encoded ordered MongoDB command document for a single [`MongoBulkOp`].
#[derive(Clone, Debug, PartialEq)]
pub enum BulkCommandDoc {
    Update(Document),
    Delete(Document),
    NoOp,
}

/// Converts any MongoDB Extended JSON `serde_json::Value` into native [`bson::Bson`].
///
/// Always uses `serde_json::from_value::<Bson>` so `$oid`, `$numberDecimal`, `$numberInt`,
/// `$numberLong`, `$numberDouble`, `$date`, `$binary`, and `$uuid` decode into native BSON types.
pub fn extjson_value_to_bson(val: &Value) -> Result<Bson, ConnectorError> {
    serde_json::from_value::<Bson>(val.clone())
        .map_err(|e| ConnectorError::Protocol(format!("invalid MongoDB Extended JSON value: {e}")))
}

/// Converts a JSON object map containing MongoDB Extended JSON values into a native [`bson::Document`].
pub fn extjson_map_to_doc(map: &Map<String, Value>) -> Result<Document, ConnectorError> {
    match extjson_value_to_bson(&Value::Object(map.clone()))? {
        Bson::Document(doc) => Ok(doc),
        other => Err(ConnectorError::Protocol(format!(
            "expected BSON document from JSON object, got {other:?}"
        ))),
    }
}

/// Decodes a canonical DeltaRing `_id` string (`"$ext:..."` or plain string) into its exact native [`Bson`] value.
pub fn canonical_id_to_bson(id: &str) -> Result<Bson, ConnectorError> {
    let json_val = canonical_id_to_json_value(id)?;
    extjson_value_to_bson(&json_val)
}

/// Converts a native [`bson::Document`] to MongoDB Canonical Extended JSON v2 [`Value`].
pub fn doc_to_canonical_extjson_value(doc: Document) -> Value {
    Bson::Document(doc).into_canonical_extjson()
}

/// Serializes a native [`bson::Document`] as a Canonical Extended JSON v2 string.
pub fn doc_to_canonical_extjson_string(doc: Document) -> Result<String, ConnectorError> {
    let val = doc_to_canonical_extjson_value(doc);
    serde_json::to_string(&val).map_err(|e| ConnectorError::Protocol(e.to_string()))
}

/// Extracts DeltaRing's bijective canonical `_id` string from a native [`Bson`] `_id` value.
pub fn bson_to_canonical_id(val: Bson) -> Option<String> {
    extract_canonical_id(&val.into_canonical_extjson())
}

/// Serializes an official driver [`ResumeToken`] into raw BSON bytes for [`deltaring_connector::OpaqueCursor`].
pub fn encode_resume_token(tok: &ResumeToken) -> Result<Vec<u8>, ConnectorError> {
    bson::serialize_to_vec(tok)
        .map_err(|e| ConnectorError::Protocol(format!("serialize MongoDB ResumeToken failed: {e}")))
}

/// Deserializes raw BSON bytes from [`deltaring_connector::OpaqueCursor`] back into a [`ResumeToken`].
pub fn decode_resume_token(bytes: &[u8]) -> Result<ResumeToken, ConnectorError> {
    bson::deserialize_from_slice::<ResumeToken>(bytes)
        .map_err(|e| ConnectorError::Protocol(format!("deserialize MongoDB ResumeToken failed: {e}")))
}

fn decimal_digits(mut n: usize) -> usize {
    let mut digits = 1usize;
    while n >= 10 {
        n /= 10;
        digits += 1;
    }
    digits
}

fn estimate_bson_value_bytes(val: &Bson) -> usize {
    match val {
        Bson::Double(_) | Bson::Int64(_) | Bson::DateTime(_) | Bson::Timestamp(_) => 8,
        Bson::Int32(_) => 4,
        Bson::Boolean(_) => 1,
        Bson::Null | Bson::Undefined | Bson::MinKey | Bson::MaxKey => 0,
        Bson::ObjectId(_) => 12,
        Bson::Decimal128(_) => 16,
        Bson::String(s) | Bson::JavaScriptCode(s) | Bson::Symbol(s) => 4 + s.len() + 1,
        Bson::Binary(b) => {
            4 + 1
                + b.bytes.len()
                + usize::from(matches!(b.subtype, bson::spec::BinarySubtype::BinaryOld)) * 4
        }
        Bson::RegularExpression(r) => {
            r.pattern.as_str().len() + 1 + r.options.as_str().len() + 1
        }
        Bson::JavaScriptCodeWithScope(c) => {
            4 + 4 + c.code.len() + 1 + estimate_doc_bson_bytes(&c.scope)
        }
        Bson::Document(d) => estimate_doc_bson_bytes(d),
        Bson::Array(arr) => {
            5usize.saturating_add(
                arr.iter()
                    .enumerate()
                    .map(|(i, v)| 1 + decimal_digits(i) + 1 + estimate_bson_value_bytes(v))
                    .sum::<usize>(),
            )
        }
        Bson::DbPointer(_) => 64,
    }
}

/// Computes exact encoded BSON byte length of a [`Document`] without heap allocation or serialization.
pub fn estimate_doc_bson_bytes(doc: &Document) -> usize {
    5usize.saturating_add(
        doc.iter()
            .map(|(k, v)| 1 + k.len() + 1 + estimate_bson_value_bytes(v))
            .sum::<usize>(),
    )
}

/// Checks a MongoDB `update`/`delete` command reply document for `writeErrors` and
/// `writeConcernError` (even when `ok: 1`), scrubbing any embedded `errmsg` via `scrub`.
pub fn check_write_errors(
    reply: &Document,
    op_name: &str,
    scrub: impl Fn(&str) -> String,
) -> Result<(), ConnectorError> {
    let extract_code = |d: &Document| {
        d.get_i32("code")
            .map(i64::from)
            .or_else(|_| d.get_i64("code"))
            .unwrap_or(-1)
    };
    if let Ok(errs) = reply.get_array("writeErrors") {
        if let Some(first) = errs.first().and_then(Bson::as_document) {
            let msg = scrub(first.get_str("errmsg").unwrap_or("write error"));
            let code = extract_code(first);
            return Err(ConnectorError::Transport(format!(
                "MongoDB {op_name} writeError (code {code}, {} error(s)): {msg}",
                errs.len()
            )));
        }
    }
    if let Ok(wc) = reply.get_document("writeConcernError") {
        let msg = scrub(wc.get_str("errmsg").unwrap_or("write concern error"));
        let code = extract_code(wc);
        return Err(ConnectorError::Transport(format!(
            "MongoDB {op_name} writeConcernError (code {code}): {msg}"
        )));
    }
    Ok(())
}

/// Maps an official driver [`ChangeStreamEvent`] into DeltaRing's [`MongoChangeOp`],
/// ignoring internal `system.*` and `_deltaring_sink_commits` collections.
pub fn convert_change_event(
    default_db: &str,
    ev: ChangeStreamEvent<Document>,
) -> Result<Option<(TableId, MongoChangeOp)>, ConnectorError> {
    let Some(ns) = ev.ns else {
        return Ok(None);
    };
    let ns_db = if ns.db.is_empty() { default_db } else { ns.db.as_str() };
    let ns_coll = ns.coll.as_deref().unwrap_or("");
    if ns_coll.is_empty() || ns_coll == MONGO_LEDGER_COLLECTION || ns_coll.starts_with("system.") {
        return Ok(None);
    }
    let table = TableId::new(ns_db, ns_coll);
    let op = match ev.operation_type {
        OperationType::Insert => {
            let Some(fd) = ev.full_document else { return Ok(None); };
            MongoChangeOp::Insert { full_doc_json: doc_to_canonical_extjson_string(fd)? }
        }
        OperationType::Replace => {
            let Some(fd) = ev.full_document else { return Ok(None); };
            MongoChangeOp::Replace { full_doc_json: doc_to_canonical_extjson_string(fd)? }
        }
        OperationType::Update => {
            let Some(id) = ev.document_key.and_then(|mut dk| dk.remove("_id")).and_then(bson_to_canonical_id) else {
                return Ok(None);
            };
            let full_doc_json = ev.full_document.map(doc_to_canonical_extjson_string).transpose()?;
            let (updated_fields_json, removed_fields) = match ev.update_description {
                Some(upd) => (doc_to_canonical_extjson_string(upd.updated_fields)?, upd.removed_fields),
                None => ("{}".to_string(), Vec::new()),
            };
            MongoChangeOp::Update { id, full_doc_json, updated_fields_json, removed_fields }
        }
        OperationType::Delete => {
            let Some(id) = ev.document_key.and_then(|mut dk| dk.remove("_id")).and_then(bson_to_canonical_id) else {
                return Ok(None);
            };
            MongoChangeOp::Delete { id }
        }
        OperationType::Drop => MongoChangeOp::DropCollection,
        _ => return Ok(None),
    };
    Ok(Some((table, op)))
}

/// Encodes a [`MongoBulkOp`] into an ordered MongoDB `update`/`delete` command subdocument
/// compatible with MongoDB 5, 6, 7, and 8 while preserving exact native BSON `_id` types.
pub fn bulk_op_to_command_doc(op: &MongoBulkOp) -> Result<BulkCommandDoc, ConnectorError> {
    match op {
        MongoBulkOp::ReplaceOne { id, doc: map } => {
            let id_bson = canonical_id_to_bson(id)?;
            let mut full_doc = extjson_map_to_doc(map)?;
            full_doc.insert("_id", id_bson.clone());
            Ok(BulkCommandDoc::Update(doc! {
                "q": { "_id": id_bson },
                "u": full_doc,
                "upsert": true,
                "multi": false,
            }))
        }
        MongoBulkOp::UpdateSet { id, set_fields, unset_fields } => {
            let mut clean_set = Map::new();
            for (k, v) in set_fields {
                if k != "_id" { clean_set.insert(k.clone(), v.clone()); }
            }
            let mut clean_unset = Document::new();
            for k in unset_fields {
                if k != "_id" { clean_unset.insert(k.clone(), ""); }
            }
            if clean_set.is_empty() && clean_unset.is_empty() {
                return Ok(BulkCommandDoc::NoOp);
            }
            let id_bson = canonical_id_to_bson(id)?;
            let mut u_doc = Document::new();
            if !clean_set.is_empty() { u_doc.insert("$set", extjson_map_to_doc(&clean_set)?); }
            if !clean_unset.is_empty() { u_doc.insert("$unset", clean_unset); }
            Ok(BulkCommandDoc::Update(doc! {
                "q": { "_id": id_bson },
                "u": u_doc,
                "upsert": true,
                "multi": false,
            }))
        }
        MongoBulkOp::DeleteOne { id } => {
            let id_bson = canonical_id_to_bson(id)?;
            Ok(BulkCommandDoc::Delete(doc! {
                "q": { "_id": id_bson },
                "limit": 1i32,
            }))
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, StringViewArray};
    use deltaring_connector::OVERFLOW_JSON_COLUMN;
    use deltaring_connectors::mongodb::doc_normalizer::{
        decode_mongo_docs_to_batch, infer_mongo_arrow_schema, MongoSchemaMode,
    };
    use serde_json::json;

    use super::*;

    #[test]
    fn extjson_to_bson_uses_serde_and_preserves_native_types_and_canonical_roundtrip() {
        let src = json!({
            "_id": { "$oid": "65f000000000000000000001" },
            "price": { "$numberDecimal": "123456789012345678901234.5678901234" },
            "neg_dec": { "$numberDecimal": "-0.000125" },
            "created": { "$date": { "$numberLong": "1700000000123" } },
            "raw_bin": { "$binary": { "base64": "AQIDBA==", "subType": "00" } },
            "uid": { "$uuid": "550e8400-e29b-41d4-a716-446655440000" },
            "i32_v": { "$numberInt": "100" },
            "i64_v": { "$numberLong": "9000000000001" },
            "f64_v": { "$numberDouble": "12.5" }
        });
        let doc = extjson_map_to_doc(src.as_object().unwrap()).expect("extjson -> bson");
        assert!(matches!(doc.get("_id"), Some(Bson::ObjectId(_))));
        assert!(matches!(doc.get("price"), Some(Bson::Decimal128(_))));
        assert!(matches!(doc.get("created"), Some(Bson::DateTime(_))));
        assert!(matches!(doc.get("raw_bin"), Some(Bson::Binary(_))));
        assert!(matches!(doc.get("uid"), Some(Bson::Binary(_))));
        assert_eq!(doc.get("i32_v"), Some(&Bson::Int32(100)));
        assert_eq!(doc.get("i64_v"), Some(&Bson::Int64(9_000_000_000_001)));

        let canonical = doc_to_canonical_extjson_value(doc);
        assert_eq!(canonical["_id"], json!({ "$oid": "65f000000000000000000001" }));
        assert_eq!(
            canonical["price"],
            json!({ "$numberDecimal": "123456789012345678901234.5678901234" })
        );
        assert_eq!(canonical["neg_dec"], json!({ "$numberDecimal": "-0.000125" }));
        assert_eq!(canonical["created"], json!({ "$date": { "$numberLong": "1700000000123" } }));
        assert_eq!(canonical["i32_v"], json!({ "$numberInt": "100" }));
        assert_eq!(canonical["i64_v"], json!({ "$numberLong": "9000000000001" }));
        assert_eq!(canonical["raw_bin"]["$binary"]["base64"], json!("AQIDBA=="));
        assert_eq!(canonical["uid"]["$binary"]["subType"], json!("04"));
    }

    #[test]
    fn bijective_canonical_id_roundtrips_all_mixed_bson_types() {
        let cases = [
            (json!({ "$oid": "65f0000000000000000000aa" }), "$ext:{\"$oid\":\"65f0000000000000000000aa\"}"),
            (json!("plain_str"), "plain_str"),
            (json!("$ext:literal_prefix"), "$ext:{\"$str\":\"$ext:literal_prefix\"}"),
            (json!({ "$numberInt": "100" }), "$ext:{\"$numberInt\":\"100\"}"),
            (json!({ "$numberLong": "9000000000001" }), "$ext:{\"$numberLong\":\"9000000000001\"}"),
            (
                json!({ "region": "us", "seq": { "$numberInt": "3" } }),
                "$ext:{\"region\":\"us\",\"seq\":{\"$numberInt\":\"3\"}}",
            ),
        ];
        for (input, expected_id) in cases {
            let bson_in = extjson_value_to_bson(&input).expect("parse input");
            let cid = bson_to_canonical_id(bson_in.clone()).expect("canonical id");
            assert_eq!(cid, expected_id);
            let bson_back = canonical_id_to_bson(&cid).expect("canonical -> bson");
            assert_eq!(bson_back, bson_in, "bijective BSON _id mismatch for {expected_id}");
        }
    }

    #[test]
    fn canonical_extjson_preserves_overflow_json_128_and_decimal128_parity() {
        let mut doc = Document::new();
        doc.insert("_id", "wide_01");
        doc.insert(
            "price",
            "123456789012345678901234.5678901234"
                .parse::<bson::Decimal128>()
                .unwrap(),
        );
        for i in 0..134usize {
            doc.insert(format!("k_{i:03}"), i as i64);
        }
        let s = doc_to_canonical_extjson_string(doc).expect("canonical string");
        let schema = infer_mongo_arrow_schema(
            std::slice::from_ref(&s),
            MongoSchemaMode::ControlledFlatten {
                max_expanded_columns: 128,
            },
        );
        assert_eq!(schema.fields().len(), 130);
        let batch = decode_mongo_docs_to_batch(&schema, &[s], None, 1).expect("decode batch");
        let ov_col = batch
            .payload
            .column_by_name(OVERFLOW_JSON_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        let ov_obj: Map<String, Value> = serde_json::from_str(ov_col.value(0)).unwrap();
        assert_eq!(ov_obj.len(), 7);
    }

    #[test]
    fn bulk_op_command_doc_preserves_native_id_and_strips_id_from_updates() {
        let mut set_fields = Map::new();
        set_fields.insert("_id".into(), json!("should_be_stripped"));
        set_fields.insert("amount".into(), json!(555i64));
        let op = MongoBulkOp::UpdateSet {
            id: "$ext:{\"$oid\":\"65f0000000000000000000aa\"}".into(),
            set_fields,
            unset_fields: vec!["_id".into(), "stale".into()],
        };
        let BulkCommandDoc::Update(cmd) = bulk_op_to_command_doc(&op).expect("encode bulk op") else {
            panic!("expected Update command");
        };
        let q = cmd.get_document("q").unwrap();
        assert!(matches!(q.get("_id"), Some(Bson::ObjectId(_))));
        let u = cmd.get_document("u").unwrap();
        assert!(u.get_document("$set").unwrap().get("_id").is_none());
        assert!(u.get_document("$unset").unwrap().get("_id").is_none());
        assert!(u.get_document("$unset").unwrap().get("stale").is_some());
    }

    #[test]
    fn estimate_doc_bson_bytes_matches_exact_wire_size_without_allocating() {
        let mut doc = Document::new();
        doc.insert("_id", bson::oid::ObjectId::new());
        doc.insert("str", "hello_deltaring_zero_alloc");
        doc.insert("i32", 42i32);
        doc.insert("i64", 9_000_000_001i64);
        doc.insert("f64", 12.75f64);
        doc.insert("bool", true);
        doc.insert("null", Bson::Null);
        doc.insert("dec", "12345.6789".parse::<bson::Decimal128>().unwrap());
        doc.insert("dt", bson::DateTime::from_millis(1_700_000_000_123));
        doc.insert("ts", bson::Timestamp { time: 100, increment: 7 });
        doc.insert("bin", bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: vec![1, 2, 3, 4, 5] });
        doc.insert("arr", vec![Bson::Int32(1), Bson::String("nested".into()), Bson::Document(doc! { "k": 9i64 })]);
        doc.insert("sub", doc! { "a": "b", "c": [1i32, 2i32, 3i32, 4i32, 5i32, 6i32, 7i32, 8i32, 9i32, 10i32, 11i32] });

        let actual = bson::serialize_to_vec(&doc).unwrap().len();
        assert_eq!(estimate_doc_bson_bytes(&doc), actual);
    }
}
