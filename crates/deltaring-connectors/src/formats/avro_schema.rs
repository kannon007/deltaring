//! DAG-Bounded Avro Schema Parser & Validator (`formats::avro_schema`).
//!
//! Stores named types behind `Arc<AvroType>` (eliminating parse-time clone OOM) and validates
//! depth, unique node count, fixed byte caps, and memoized $O(N)$ expanded DAG node count at
//! schema compile time so decode-time Billion-Laughs DAG bombs fail closed immediately.

#![forbid(unsafe_code)]

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::ConnectorError;
use serde_json::Value;

use super::avro_wire::inv;

pub(super) const MAX_AVRO_SCHEMA_DEPTH: usize = 64;
pub(super) const MAX_AVRO_SCHEMA_NODES: usize = 16_384;
pub(super) const MAX_AVRO_EXPANDED_NODES: usize = 65_536;
pub(super) const MAX_AVRO_FIXED_BYTES: usize = 65_536;
pub(super) const MAX_AVRO_DECIMAL_FIXED_BYTES: usize = 64;

#[derive(Clone, Debug)]
pub(super) enum AvroType {
    Null,
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Bytes,
    String,
    Fixed(usize),
    Enum(Vec<String>),
    Date,
    Time(bool),
    Timestamp(TimeUnit),
    Uuid,
    Decimal { p: u8, s: i8, fixed: Option<usize> },
    Array(Arc<AvroType>),
    Map(Arc<AvroType>),
    Record(Vec<(String, Arc<AvroType>)>),
    Nullable { null_idx: i32, val_idx: i32, inner: Arc<AvroType> },
    Union(Vec<Arc<AvroType>>),
}

pub(super) struct ParsedAvroRecord {
    pub(super) record_name: String,
    pub(super) fields: Vec<(String, Arc<AvroType>)>,
    pub(super) arrow_schema: SchemaRef,
}

struct ParseCtx {
    named: HashMap<String, Arc<AvroType>>,
    parsed_nodes: usize,
}

impl ParseCtx {
    fn tick_node(&mut self, depth: usize) -> Result<(), ConnectorError> {
        if depth > MAX_AVRO_SCHEMA_DEPTH {
            return Err(inv(format!(
                "avro schema nesting depth exceeds limit ({MAX_AVRO_SCHEMA_DEPTH})"
            )));
        }
        self.parsed_nodes = self.parsed_nodes.saturating_add(1);
        if self.parsed_nodes > MAX_AVRO_SCHEMA_NODES {
            return Err(inv(format!(
                "avro schema node count exceeds limit ({MAX_AVRO_SCHEMA_NODES})"
            )));
        }
        Ok(())
    }
}

pub(super) fn parse_top_level_record(schema_json: &str) -> Result<ParsedAvroRecord, ConnectorError> {
    if schema_json.trim().is_empty() {
        return Err(inv("avro schema JSON must be non-empty"));
    }
    let val: Value =
        serde_json::from_str(schema_json).map_err(|e| inv(format!("invalid avro JSON: {e}")))?;
    let obj = val
        .as_object()
        .ok_or_else(|| inv("avro top-level schema must be a JSON object"))?;
    if obj.get("type").and_then(Value::as_str) != Some("record") {
        return Err(inv("avro top-level schema must be type=record"));
    }
    let ns = obj.get("namespace").and_then(Value::as_str).unwrap_or("");
    let name = obj
        .get("name")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| inv("avro record missing 'name'"))?;
    let record_name = if ns.is_empty() || name.contains('.') {
        name.to_string()
    } else {
        format!("{ns}.{name}")
    };
    let mut ctx = ParseCtx { named: HashMap::new(), parsed_nodes: 1 };
    let fields = parse_record_fields(obj, ns, 1, &mut ctx)?;
    validate_expanded_dag(&fields)?;
    let af: Vec<Field> = fields
        .iter()
        .map(|(n, t)| {
            let (dt, nu) = avro_to_arrow(t);
            Field::new(n.clone(), dt, nu)
        })
        .collect();
    Ok(ParsedAvroRecord { record_name, fields, arrow_schema: Arc::new(Schema::new(af)) })
}

fn parse_record_fields(
    obj: &serde_json::Map<String, Value>,
    ns: &str,
    depth: usize,
    ctx: &mut ParseCtx,
) -> Result<Vec<(String, Arc<AvroType>)>, ConnectorError> {
    let arr = obj
        .get("fields")
        .and_then(Value::as_array)
        .ok_or_else(|| inv("avro record missing 'fields'"))?;
    let mut out = Vec::with_capacity(arr.len());
    for it in arr {
        let fo = it.as_object().ok_or_else(|| inv("avro field must be object"))?;
        let n = fo
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| inv("avro field missing 'name'"))?;
        let ty_val =
            fo.get("type").ok_or_else(|| inv(format!("avro field '{n}' missing 'type'")))?;
        let ty = parse_avro_type(ty_val, ns, depth + 1, ctx)?;
        out.push((n.to_string(), ty));
    }
    Ok(out)
}

fn parse_fixed_size(
    obj: &serde_json::Map<String, Value>,
    max_bytes: usize,
    label: &str,
) -> Result<usize, ConnectorError> {
    let raw = obj
        .get("size")
        .and_then(Value::as_u64)
        .filter(|&s| s > 0)
        .ok_or_else(|| inv("avro fixed missing positive 'size'"))?;
    let sz = usize::try_from(raw)
        .map_err(|_| inv(format!("avro {label} size {raw} exceeds limit ({max_bytes})")))?;
    if sz > max_bytes {
        return Err(inv(format!("avro {label} size {sz} exceeds limit ({max_bytes})")));
    }
    Ok(sz)
}

fn parse_avro_type(
    v: &Value,
    ns: &str,
    depth: usize,
    ctx: &mut ParseCtx,
) -> Result<Arc<AvroType>, ConnectorError> {
    ctx.tick_node(depth)?;
    match v {
        Value::String(s) => match s.as_str() {
            "null" => Ok(Arc::new(AvroType::Null)),
            "boolean" => Ok(Arc::new(AvroType::Boolean)),
            "int" => Ok(Arc::new(AvroType::Int)),
            "long" => Ok(Arc::new(AvroType::Long)),
            "float" => Ok(Arc::new(AvroType::Float)),
            "double" => Ok(Arc::new(AvroType::Double)),
            "bytes" => Ok(Arc::new(AvroType::Bytes)),
            "string" => Ok(Arc::new(AvroType::String)),
            o => ctx
                .named
                .get(o)
                .or_else(|| (!ns.is_empty()).then(|| ctx.named.get(&format!("{ns}.{o}"))).flatten())
                .map(Arc::clone)
                .ok_or_else(|| inv(format!("unknown avro type '{o}'"))),
        },
        Value::Array(items) => {
            if items.is_empty() {
                return Err(inv("empty avro union"));
            }
            let mut br: Vec<Arc<AvroType>> = Vec::with_capacity(items.len());
            for it in items {
                br.push(parse_avro_type(it, ns, depth + 1, ctx)?);
            }
            if br.len() == 2
                && matches!(br[0].as_ref(), AvroType::Null)
                    != matches!(br[1].as_ref(), AvroType::Null)
            {
                let (ni, vi, inner) = if matches!(br[0].as_ref(), AvroType::Null) {
                    (0, 1, br.remove(1))
                } else {
                    (1, 0, br.remove(0))
                };
                return Ok(Arc::new(AvroType::Nullable { null_idx: ni, val_idx: vi, inner }));
            }
            Ok(Arc::new(AvroType::Union(br)))
        }
        Value::Object(obj) => {
            let tval = obj.get("type").ok_or_else(|| inv("avro type object missing 'type'"))?;
            let Some(tn) = tval.as_str() else {
                return parse_avro_type(tval, ns, depth + 1, ctx);
            };
            let log = obj.get("logicalType").and_then(Value::as_str);
            let cns = obj.get("namespace").and_then(Value::as_str).unwrap_or(ns);
            let dec = |fixed: Option<usize>| -> Result<AvroType, ConnectorError> {
                let p = obj
                    .get("precision")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| inv("avro decimal missing 'precision'"))?;
                let s = match obj.get("scale") {
                    None => 0,
                    Some(v) => v
                        .as_u64()
                        .ok_or_else(|| inv("avro decimal 'scale' must be a non-negative integer"))?,
                };
                if p == 0 || p > 38 || s > p {
                    return Err(inv(format!("invalid avro decimal({p},{s})")));
                }
                Ok(AvroType::Decimal { p: p as u8, s: s as i8, fixed })
            };
            let ty = match (tn, log) {
                ("int", Some("date")) => Arc::new(AvroType::Date),
                ("int", Some("time-millis")) => Arc::new(AvroType::Time(true)),
                ("long", Some("time-micros")) => Arc::new(AvroType::Time(false)),
                ("string", Some("uuid")) => Arc::new(AvroType::Uuid),
                ("long", Some("timestamp-millis")) => {
                    Arc::new(AvroType::Timestamp(TimeUnit::Millisecond))
                }
                ("long", Some("timestamp-micros")) => {
                    Arc::new(AvroType::Timestamp(TimeUnit::Microsecond))
                }
                ("bytes", Some("decimal")) => Arc::new(dec(None)?),
                ("fixed", Some("decimal")) => {
                    let sz = parse_fixed_size(obj, MAX_AVRO_DECIMAL_FIXED_BYTES, "decimal fixed")?;
                    Arc::new(dec(Some(sz))?)
                }
                ("fixed", _) => {
                    Arc::new(AvroType::Fixed(parse_fixed_size(obj, MAX_AVRO_FIXED_BYTES, "fixed")?))
                }
                ("enum", _) => {
                    let syms: Vec<String> = obj
                        .get("symbols")
                        .and_then(Value::as_array)
                        .ok_or_else(|| inv("avro enum missing 'symbols'"))?
                        .iter()
                        .map(|s| {
                            s.as_str()
                                .map(str::to_string)
                                .ok_or_else(|| inv("avro enum symbol must be string"))
                        })
                        .collect::<Result<_, _>>()?;
                    if syms.is_empty() {
                        return Err(inv("avro enum has empty symbols"));
                    }
                    Arc::new(AvroType::Enum(syms))
                }
                ("array", _) => {
                    let items = obj.get("items").ok_or_else(|| inv("avro array missing 'items'"))?;
                    Arc::new(AvroType::Array(parse_avro_type(items, cns, depth + 1, ctx)?))
                }
                ("map", _) => {
                    let vals = obj.get("values").ok_or_else(|| inv("avro map missing 'values'"))?;
                    Arc::new(AvroType::Map(parse_avro_type(vals, cns, depth + 1, ctx)?))
                }
                ("record", _) => {
                    Arc::new(AvroType::Record(parse_record_fields(obj, cns, depth, ctx)?))
                }
                (prim, _) => parse_avro_type(&Value::String(prim.to_string()), cns, depth + 1, ctx)?,
            };
            if let Some(n) = obj.get("name").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                ctx.named.insert(n.to_string(), Arc::clone(&ty));
                if !cns.is_empty() && !n.contains('.') {
                    ctx.named.insert(format!("{cns}.{n}"), Arc::clone(&ty));
                }
            }
            Ok(ty)
        }
        _ => Err(inv("invalid avro type definition")),
    }
}

/// Validates expanded logical node count and resolved DAG depth in $O(N)$ via `Arc` pointer memoization.
fn validate_expanded_dag(fields: &[(String, Arc<AvroType>)]) -> Result<(), ConnectorError> {
    let mut memo: HashMap<usize, (usize, usize)> = HashMap::new();
    let mut visiting: HashSet<usize> = HashSet::new();
    let mut total_nodes = 1usize;
    let mut max_depth = 1usize;
    for (_, ft) in fields {
        let (nodes, d) = expanded_stats(ft, &mut memo, &mut visiting)?;
        total_nodes = total_nodes.saturating_add(nodes);
        max_depth = max_depth.max(d.saturating_add(1));
        if max_depth > MAX_AVRO_SCHEMA_DEPTH {
            return Err(inv(format!(
                "avro schema resolved depth exceeds limit ({MAX_AVRO_SCHEMA_DEPTH})"
            )));
        }
        if total_nodes > MAX_AVRO_EXPANDED_NODES {
            return Err(inv(format!(
                "avro schema expanded node count exceeds limit ({MAX_AVRO_EXPANDED_NODES})"
            )));
        }
    }
    Ok(())
}

fn expanded_stats(
    ty: &Arc<AvroType>,
    memo: &mut HashMap<usize, (usize, usize)>,
    visiting: &mut HashSet<usize>,
) -> Result<(usize, usize), ConnectorError> {
    let ptr = Arc::as_ptr(ty) as usize;
    if let Some(&cached) = memo.get(&ptr) {
        return Ok(cached);
    }
    if !visiting.insert(ptr) {
        return Err(inv("recursive/cyclic avro schema is not supported"));
    }
    let (nodes, depth) = match ty.as_ref() {
        AvroType::Array(inner) | AvroType::Map(inner) | AvroType::Nullable { inner, .. } => {
            let (n, d) = expanded_stats(inner, memo, visiting)?;
            (1usize.saturating_add(n), 1usize.saturating_add(d))
        }
        AvroType::Record(fields) => {
            let (mut sum, mut md) = (1usize, 1usize);
            for (_, ft) in fields {
                let (n, d) = expanded_stats(ft, memo, visiting)?;
                sum = sum.saturating_add(n);
                md = md.max(d.saturating_add(1));
                if sum > MAX_AVRO_EXPANDED_NODES || md > MAX_AVRO_SCHEMA_DEPTH {
                    break;
                }
            }
            (sum, md)
        }
        AvroType::Union(branches) => {
            let (mut sum, mut md) = (1usize, 1usize);
            for bt in branches {
                let (n, d) = expanded_stats(bt, memo, visiting)?;
                sum = sum.saturating_add(n);
                md = md.max(d.saturating_add(1));
                if sum > MAX_AVRO_EXPANDED_NODES || md > MAX_AVRO_SCHEMA_DEPTH {
                    break;
                }
            }
            (sum, md)
        }
        _ => (1, 1),
    };
    visiting.remove(&ptr);
    if depth > MAX_AVRO_SCHEMA_DEPTH {
        return Err(inv(format!(
            "avro schema resolved depth exceeds limit ({MAX_AVRO_SCHEMA_DEPTH})"
        )));
    }
    if nodes > MAX_AVRO_EXPANDED_NODES {
        return Err(inv(format!(
            "avro schema expanded node count exceeds limit ({MAX_AVRO_EXPANDED_NODES})"
        )));
    }
    memo.insert(ptr, (nodes, depth));
    Ok((nodes, depth))
}

fn avro_to_arrow(ty: &AvroType) -> (DataType, bool) {
    match ty {
        AvroType::Nullable { inner, .. } => (avro_to_arrow(inner).0, true),
        AvroType::Null => (DataType::Utf8View, true),
        AvroType::Boolean => (DataType::Boolean, false),
        AvroType::Int => (DataType::Int32, false),
        AvroType::Long => (DataType::Int64, false),
        AvroType::Float => (DataType::Float32, false),
        AvroType::Double => (DataType::Float64, false),
        AvroType::Bytes | AvroType::Fixed(_) => (DataType::BinaryView, false),
        AvroType::Date => (DataType::Date32, false),
        AvroType::Time(_) => (DataType::Time64(TimeUnit::Microsecond), false),
        AvroType::Timestamp(u) => (DataType::Timestamp(*u, Some(Arc::from("UTC"))), false),
        AvroType::Decimal { p, s, .. } => (DataType::Decimal128(*p, *s), false),
        _ => (DataType::Utf8View, matches!(ty, AvroType::Union(_))),
    }
}
