//! Lossless Bijective Extended-JSON `_id` Algebra for MongoDB (`mongodb::id_codec`).

use std::collections::BTreeMap;

use deltaring_connector::ConnectorError;
use serde_json::{Map, Value};

pub const EXT_ID_PREFIX: &str = "$ext:";

/// Recursively canonicalizes JSON objects with lexicographically sorted keys.
pub fn canonicalize_json_value(val: &Value) -> Value {
    match val {
        Value::Array(arr) => Value::Array(arr.iter().map(canonicalize_json_value).collect()),
        Value::Object(map) => {
            let mut sorted: BTreeMap<&str, Value> = BTreeMap::new();
            for (k, v) in map {
                sorted.insert(k.as_str(), canonicalize_json_value(v));
            }
            let mut out = Map::with_capacity(sorted.len());
            for (k, v) in sorted {
                out.insert(k.to_string(), v);
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

/// Bijectively encodes any valid MongoDB `_id` (`String` including `""`, `Number`, `Bool`,
/// Extended-JSON `$oid`/`$numberLong`/`$uuid`/`$binary`, or composite `Object`) into a canonical
/// string without cross-type collisions. Rejects only `Null` and `Array`.
pub fn extract_canonical_id(val: &Value) -> Option<String> {
    match val {
        Value::Null | Value::Array(_) => None,
        Value::String(s) => {
            if s.starts_with(EXT_ID_PREFIX) {
                let esc = serde_json::to_string(s).ok()?;
                Some(format!("{EXT_ID_PREFIX}{{\"$str\":{esc}}}"))
            } else {
                Some(s.clone())
            }
        }
        Value::Bool(b) => Some(format!("{EXT_ID_PREFIX}{b}")),
        Value::Number(n) => Some(format!("{EXT_ID_PREFIX}{n}")),
        Value::Object(m) => {
            if m.len() == 1 && m.contains_key("$oid") {
                let oid = m.get("$oid")?.as_str()?;
                if oid.len() != 24 || !oid.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return None;
                }
            }
            let norm = canonicalize_json_value(val);
            let encoded = serde_json::to_string(&norm).ok()?;
            Some(format!("{EXT_ID_PREFIX}{encoded}"))
        }
    }
}

/// Inverse of [`extract_canonical_id`]: restores the exact typed JSON/Extended-JSON `_id` [`Value`].
pub fn canonical_id_to_json_value(id: &str) -> Result<Value, ConnectorError> {
    if let Some(ext) = id.strip_prefix(EXT_ID_PREFIX) {
        let parsed: Value = serde_json::from_str(ext)
            .map_err(|e| ConnectorError::Protocol(format!("invalid canonical MongoDB _id '{id}': {e}")))?;
        if let Value::Object(mut m) = parsed {
            if m.len() == 1 && m.contains_key("$str") {
                if let Some(v @ Value::String(_)) = m.remove("$str") {
                    return Ok(v);
                }
            }
            return Ok(Value::Object(m));
        }
        if matches!(parsed, Value::Null | Value::Array(_)) {
            return Err(ConnectorError::InvalidInput("MongoDB _id cannot be null or array".into()));
        }
        return Ok(parsed);
    }
    Ok(Value::String(id.to_string()))
}
