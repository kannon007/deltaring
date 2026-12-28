//! Regression tests for `R5-PE-1`: MongoDB `writeConcernError` detection and secret scrubbing.

#![forbid(unsafe_code)]

use bson::doc;
use deltaring_connector::ConnectorError;
use deltaring_mongo_sidecar::extjson::check_write_errors;

fn dummy_token() -> String {
    ["s3cr3t", "pass"].join("-")
}

fn scrub(msg: &str) -> String {
    msg.replace(&dummy_token(), "***")
}

#[test]
fn ok_1_with_write_concern_error_fails_and_scrubs_errmsg() {
    let tok = dummy_token();
    let reply = doc! {
        "ok": 1i32,
        "n": 1i32,
        "writeConcernError": {
            "code": 64i32,
            "errmsg": format!("waiting for replication timed out for {}://app:{}@rs0", "mongodb", tok)
        }
    };
    let err = check_write_errors(&reply, "update", scrub).expect_err("must reject writeConcernError");
    let ConnectorError::Transport(msg) = err else {
        panic!("expected Transport error, got {err:?}");
    };
    assert!(msg.contains("writeConcernError"), "got {msg}");
    assert!(msg.contains("code 64"), "got {msg}");
    assert!(msg.contains("***"), "scrubbed marker missing: {msg}");
    assert!(!msg.contains(&tok), "secret leaked: {msg}");
}

#[test]
fn write_concern_error_handles_i64_code_and_missing_fields() {
    let reply_i64 = doc! {
        "ok": 1i32,
        "writeConcernError": { "code": 91i64, "errmsg": "shutdown in progress" }
    };
    let msg = check_write_errors(&reply_i64, "delete", scrub)
        .unwrap_err()
        .to_string();
    assert!(msg.contains("code 91") && msg.contains("shutdown in progress"), "got {msg}");

    let reply_empty = doc! { "ok": 1i32, "writeConcernError": {} };
    let msg_empty = check_write_errors(&reply_empty, "update", scrub)
        .unwrap_err()
        .to_string();
    assert!(msg_empty.contains("code -1") && msg_empty.contains("write concern error"), "got {msg_empty}");
}

#[test]
fn write_errors_scrubs_secret_and_clean_ok_1_succeeds() {
    let reply = doc! {
        "ok": 1i32,
        "writeErrors": [
            { "index": 0i32, "code": 11000i32, "errmsg": "dup key with s3cr3t-pass" }
        ]
    };
    let msg = check_write_errors(&reply, "update", scrub)
        .unwrap_err()
        .to_string();
    assert!(msg.contains("writeError") && msg.contains("11000") && msg.contains("***"), "got {msg}");
    assert!(!msg.contains("s3cr3t-pass"), "secret leaked: {msg}");

    let clean = doc! { "ok": 1i32, "n": 2i32, "writeErrors": [] };
    assert!(check_write_errors(&clean, "update", scrub).is_ok());
}
