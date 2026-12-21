//! Pure Safe-Rust `.proto` Text Schema Compiler & Confluent Message-Index Codec (`formats::proto_text`).
//!
//! Compiles Confluent / Redpanda Schema Registry `.proto` text definitions directly into
//! `prost_types::FileDescriptorSet` bytes consumable by [`crate::formats::ProtobufCodec`],
//! and implements Confluent Protobuf wire message-index array encoding/decoding (`[0x00]`
//! single-byte fast path + zigzag multi-index varint array).

use std::collections::HashSet;

use arrow_schema::{DataType, SchemaRef};
use deltaring_connector::ConnectorError;
use prost::Message as _;
use prost_types::{
    field_descriptor_proto::{Label, Type as PbType},
    DescriptorProto, EnumDescriptorProto, EnumValueDescriptorProto, FieldDescriptorProto,
    FileDescriptorProto, FileDescriptorSet, OneofDescriptorProto,
};

use super::protobuf::ProtobufCodec;
use super::protobuf_wire::{read_varint, write_varint};

const MAX_MSG_INDEX_DEPTH: i32 = 64;
const MAX_PROTO_DEPTH: usize = 32;

fn inv(msg: impl Into<String>) -> ConnectorError { ConnectorError::InvalidInput(msg.into()) }
fn qualify(pfx: &str, name: &str) -> String { if pfx.is_empty() { name.to_string() } else { format!("{pfx}.{name}") } }

fn decode_first_file(descriptor_bytes: &[u8]) -> Result<FileDescriptorProto, ConnectorError> {
    FileDescriptorSet::decode(descriptor_bytes)
        .map_err(|e| inv(format!("invalid FileDescriptorSet: {e}")))?
        .file.into_iter().next().ok_or_else(|| inv("FileDescriptorSet has no files"))
}

/// Compiles a `.proto` text schema string into serialized `FileDescriptorSet` bytes.
pub fn compile_proto_text_to_descriptor(proto_src: &str, file_name: &str) -> Result<Vec<u8>, ConnectorError> {
    Ok(compile_proto_text_to_fds(proto_src, file_name)?.encode_to_vec())
}

/// Compiles `.proto` text into a [`ProtobufCodec`], derived Arrow [`SchemaRef`], and Confluent message index path.
pub fn compile_proto_text_to_codec(proto_src: &str, message_name: Option<&str>) -> Result<(ProtobufCodec, SchemaRef, Vec<i32>), ConnectorError> {
    let desc_bytes = compile_proto_text_to_descriptor(proto_src, "schema.proto")?;
    let (full_name, indexes) = find_message_index(&desc_bytes, message_name)?;
    let codec = ProtobufCodec::from_descriptor_set_bytes(&desc_bytes, &full_name)?;
    let schema = codec.default_schema();
    Ok((codec, schema, indexes))
}

/// Resolves a Confluent message-index path (`[i0, i1, ...]`) to its fully-qualified message name.
pub fn resolve_message_by_index(descriptor_bytes: &[u8], indices: &[i32]) -> Result<String, ConnectorError> {
    if indices.is_empty() { return Err(inv("empty protobuf message index array")); }
    let file = decode_first_file(descriptor_bytes)?;
    let pkg = file.package.as_deref().unwrap_or("");
    let i0 = usize::try_from(indices[0]).map_err(|_| inv("negative protobuf message index"))?;
    let mut cur = file.message_type.get(i0).ok_or_else(|| inv(format!("message index {i0} out of range")))?;
    let mut full = qualify(pkg, cur.name.as_deref().unwrap_or(""));
    for &idx in &indices[1..] {
        let u = usize::try_from(idx).map_err(|_| inv("negative nested message index"))?;
        cur = cur.nested_type.get(u).ok_or_else(|| inv(format!("nested message index {u} out of range")))?;
        full.push('.'); full.push_str(cur.name.as_deref().unwrap_or(""));
    }
    Ok(full)
}

/// Locates a message by optional name (defaulting to first top-level message `[0]`), returning `(full_name, index_path)`.
pub fn find_message_index(descriptor_bytes: &[u8], message_name: Option<&str>) -> Result<(String, Vec<i32>), ConnectorError> {
    let file = decode_first_file(descriptor_bytes)?;
    let pkg = file.package.as_deref().unwrap_or("");
    let Some(want) = message_name.map(|s| s.trim().trim_start_matches('.')).filter(|s| !s.is_empty()) else {
        let first = file.message_type.first().ok_or_else(|| inv(".proto schema defines no messages"))?;
        return Ok((qualify(pkg, first.name.as_deref().unwrap_or("")), vec![0]));
    };
    let mut path = Vec::new();
    for (idx, msg) in file.message_type.iter().enumerate() {
        path.push(idx as i32);
        if let Some(full) = find_msg_rec(pkg, "", msg, want, &mut path) { return Ok((full, path)); }
        path.pop();
    }
    Err(inv(format!("protobuf message '{want}' not found in .proto schema")))
}

fn find_msg_rec(pkg: &str, rel_pfx: &str, msg: &DescriptorProto, want: &str, path: &mut Vec<i32>) -> Option<String> {
    let name = msg.name.as_deref().unwrap_or("");
    let rel = qualify(rel_pfx, name);
    let full = qualify(pkg, &rel);
    if full == want || rel == want || name == want { return Some(full); }
    for (idx, nested) in msg.nested_type.iter().enumerate() {
        path.push(idx as i32);
        if let Some(found) = find_msg_rec(pkg, &rel, nested, want, path) { return Some(found); }
        path.pop();
    }
    None
}

/// Encodes a Confluent Protobuf wire message-index array (`[0x00]` single-byte fast path for `[0]`).
pub fn encode_message_indexes(indices: &[i32], out: &mut Vec<u8>) -> Result<(), ConnectorError> {
    if indices.is_empty() || indices.len() > MAX_MSG_INDEX_DEPTH as usize || indices.iter().any(|&v| v < 0) {
        return Err(inv("invalid protobuf message index array"));
    }
    if indices == [0] { out.push(0x00); return Ok(()); }
    write_zz_i32(out, indices.len() as i32);
    for &idx in indices { write_zz_i32(out, idx); }
    Ok(())
}

/// Decodes a Confluent Protobuf wire message-index array, returning `(indices, bytes_consumed)`.
pub fn decode_message_indexes(buf: &[u8]) -> Result<(Vec<i32>, usize), ConnectorError> {
    if buf.is_empty() { return Err(inv("truncated protobuf message-index array")); }
    if buf[0] == 0x00 { return Ok((vec![0], 1)); }
    let mut pos = 0usize;
    let count = read_zz_i32(buf, &mut pos)?;
    if count == 0 { return Ok((vec![0], pos)); }
    if !(1..=MAX_MSG_INDEX_DEPTH).contains(&count) {
        return Err(inv(format!("invalid Confluent protobuf message-index count {count}")));
    }
    let mut out = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let idx = read_zz_i32(buf, &mut pos)?;
        if idx < 0 { return Err(inv("negative protobuf message index")); }
        out.push(idx);
    }
    Ok((out, pos))
}

#[inline] fn write_zz_i32(out: &mut Vec<u8>, v: i32) { write_varint(out, u64::from(((v << 1) ^ (v >> 31)) as u32)); }
#[inline] fn read_zz_i32(buf: &[u8], pos: &mut usize) -> Result<i32, ConnectorError> {
    let raw = read_varint(buf, pos).map_err(|()| inv("truncated/malformed varint in protobuf message index"))?;
    let u = u32::try_from(raw).map_err(|_| inv("varint overflow in protobuf message index"))?;
    Ok(((u >> 1) as i32) ^ -((u & 1) as i32))
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Tok { Ident(String), Str(String), Sym(u8) }

fn tokenize(src: &str) -> Result<Vec<Tok>, ConnectorError> {
    let (b, mut i, mut out) = (src.as_bytes(), 0usize, Vec::new());
    while i < b.len() {
        match b[i] {
            b' ' | b'\t' | b'\r' | b'\n' => i += 1,
            b'/' if b.get(i + 1) == Some(&b'/') => { while i < b.len() && b[i] != b'\n' { i += 1; } }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                i += 2;
                let end = src[i..].find("*/").ok_or_else(|| inv("unclosed /* comment in .proto"))?;
                i += end + 2;
            }
            b'"' | b'\'' => {
                let q = b[i]; i += 1;
                let (mut s, mut seg, mut closed) = (String::new(), i, false);
                while i < b.len() {
                    if b[i] == b'\\' {
                        s.push_str(&src[seg..i]);
                        let Some(ch) = src[i + 1..].chars().next() else {
                            return Err(inv("unterminated escape sequence in .proto string literal"));
                        };
                        s.push(ch);
                        i += 1 + ch.len_utf8();
                        seg = i;
                    } else if b[i] == q {
                        s.push_str(&src[seg..i]);
                        i += 1;
                        closed = true;
                        break;
                    } else {
                        i += 1;
                    }
                }
                if !closed { return Err(inv("unclosed string literal in .proto")); }
                out.push(Tok::Str(s));
            }
            c @ (b'{' | b'}' | b'[' | b']' | b'<' | b'>' | b'(' | b')' | b';' | b'=' | b',' | b':') => { out.push(Tok::Sym(c)); i += 1; }
            c if c.is_ascii_alphanumeric() || matches!(c, b'_' | b'.' | b'-' | b'+') => {
                let st = i;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || matches!(b[i], b'_' | b'.' | b'-' | b'+')) { i += 1; }
                out.push(Tok::Ident(src[st..i].to_string()));
            }
            other => {
                let ch = src[i..].chars().next().unwrap_or(other as char);
                return Err(inv(format!("unexpected character '{ch}' in .proto")));
            }
        }
    }
    Ok(out)
}

struct ProtoParser { toks: Vec<Tok>, pos: usize }

impl ProtoParser {
    fn peek(&self) -> Option<&Tok> { self.toks.get(self.pos) }
    fn next(&mut self) -> Option<Tok> { let t = self.toks.get(self.pos)?.clone(); self.pos += 1; Some(t) }
    fn expect_sym(&mut self, c: u8) -> Result<(), ConnectorError> {
        match self.next() { Some(Tok::Sym(x)) if x == c => Ok(()), o => Err(inv(format!("expected '{}', got {o:?}", c as char))) }
    }
    fn expect_ident(&mut self) -> Result<String, ConnectorError> {
        match self.next() { Some(Tok::Ident(s)) => Ok(s), o => Err(inv(format!("expected identifier, got {o:?}"))) }
    }
    fn skip_until_semi(&mut self) {
        let mut depth = 0usize;
        while let Some(tok) = self.next() {
            match tok { Tok::Sym(b'{') => depth += 1, Tok::Sym(b'}') => depth = depth.saturating_sub(1), Tok::Sym(b';') if depth == 0 => break, _ => {} }
        }
    }
    fn skip_delimited(&mut self, open: u8, close: u8) -> Result<(), ConnectorError> {
        self.expect_sym(open)?;
        let mut depth = 1usize;
        while depth > 0 {
            match self.next() {
                Some(Tok::Sym(x)) if x == open => depth += 1,
                Some(Tok::Sym(x)) if x == close => depth -= 1,
                None => return Err(inv(format!("unclosed '{}' in .proto", open as char))), _ => {}
            }
        }
        Ok(())
    }

    fn parse_enum(&mut self) -> Result<EnumDescriptorProto, ConnectorError> {
        let name = self.expect_ident()?;
        self.expect_sym(b'{')?;
        let mut value = Vec::new();
        let mut closed = false;
        while let Some(tok) = self.peek().cloned() {
            match tok {
                Tok::Sym(b'}') => { self.pos += 1; closed = true; break; } Tok::Sym(b';') => { self.pos += 1; }
                Tok::Ident(ref k) if k == "option" || k == "reserved" => self.skip_until_semi(),
                Tok::Ident(vname) => {
                    self.pos += 1; self.expect_sym(b'=')?;
                    let num: i32 = self.expect_ident()?.parse().map_err(|_| inv(format!("bad enum number on {vname}")))?;
                    if self.peek() == Some(&Tok::Sym(b'[')) { self.skip_delimited(b'[', b']')?; }
                    self.expect_sym(b';')?;
                    value.push(EnumValueDescriptorProto { name: Some(vname), number: Some(num), ..Default::default() });
                }
                o => return Err(inv(format!("unexpected token {o:?} in enum {name}"))),
            }
        }
        if !closed { return Err(inv(format!("unclosed enum '{name}' (missing '}}')"))); }
        Ok(EnumDescriptorProto { name: Some(name), value, ..Default::default() })
    }

    fn parse_message(&mut self, depth: usize) -> Result<DescriptorProto, ConnectorError> {
        if depth >= MAX_PROTO_DEPTH {
            return Err(inv(format!("nested .proto message depth exceeds {MAX_PROTO_DEPTH}")));
        }
        let name = self.expect_ident()?;
        self.expect_sym(b'{')?;
        let mut desc = DescriptorProto { name: Some(name.clone()), ..Default::default() };
        let mut closed = false;
        while let Some(tok) = self.peek().cloned() {
            match tok {
                Tok::Sym(b'}') => { self.pos += 1; closed = true; break; } Tok::Sym(b';') => { self.pos += 1; }
                Tok::Ident(ref k) if k == "message" => { self.pos += 1; desc.nested_type.push(self.parse_message(depth + 1)?); }
                Tok::Ident(ref k) if k == "enum" => { self.pos += 1; desc.enum_type.push(self.parse_enum()?); }
                Tok::Ident(ref k) if matches!(k.as_str(), "option" | "reserved" | "extensions") => self.skip_until_semi(),
                Tok::Ident(ref k) if k == "oneof" => {
                    self.pos += 1;
                    let oidx = desc.oneof_decl.len() as i32;
                    desc.oneof_decl.push(OneofDescriptorProto { name: Some(self.expect_ident()?), ..Default::default() });
                    self.expect_sym(b'{')?;
                    while self.peek() != Some(&Tok::Sym(b'}')) {
                        if self.peek() == Some(&Tok::Sym(b';')) { self.pos += 1; continue; }
                        if matches!(self.peek(), Some(Tok::Ident(s)) if s == "option") { self.skip_until_semi(); continue; }
                        let mut f = self.parse_field(false)?; f.oneof_index = Some(oidx); desc.field.push(f);
                    }
                    self.expect_sym(b'}')?;
                }
                Tok::Ident(_) => desc.field.push(self.parse_field(true)?),
                o => return Err(inv(format!("unexpected token {o:?} in message {name}"))),
            }
        }
        if !closed { return Err(inv(format!("unclosed message '{name}' (missing '}}')"))); }
        Ok(desc)
    }

    fn parse_field(&mut self, allow_label: bool) -> Result<FieldDescriptorProto, ConnectorError> {
        let (mut label, first) = (Label::Optional, self.expect_ident()?);
        let type_str = if allow_label && matches!(first.as_str(), "optional" | "required" | "repeated") {
            label = match first.as_str() { "repeated" => Label::Repeated, "required" => Label::Required, _ => Label::Optional };
            self.expect_ident()?
        } else { first };
        let (pb_type, type_name) = if type_str == "map" && self.peek() == Some(&Tok::Sym(b'<')) {
            self.pos += 1; let _ = self.expect_ident()?; self.expect_sym(b',')?; let _ = self.expect_ident()?; self.expect_sym(b'>')?;
            label = Label::Repeated; (PbType::Message, Some("map_entry".into()))
        } else if let Some(scalar) = parse_scalar_pb_type(&type_str) { (scalar, None) } else { (PbType::Message, Some(type_str)) };
        let fname = self.expect_ident()?;
        self.expect_sym(b'=')?;
        let number: i32 = self.expect_ident()?.parse().map_err(|_| inv(format!("bad field number on '{fname}'")))?;
        if !(1..=536_870_911).contains(&number) { return Err(inv(format!("field number {number} out of range on '{fname}'"))); }
        if self.peek() == Some(&Tok::Sym(b'[')) { self.skip_delimited(b'[', b']')?; }
        self.expect_sym(b';')?;
        Ok(FieldDescriptorProto { name: Some(fname), number: Some(number), label: Some(label as i32), r#type: Some(pb_type as i32), type_name, ..Default::default() })
    }
}

fn compile_proto_text_to_fds(proto_src: &str, file_name: &str) -> Result<FileDescriptorSet, ConnectorError> {
    let toks = tokenize(proto_src)?;
    if toks.is_empty() { return Err(inv(".proto schema must be non-empty")); }
    let mut p = ProtoParser { toks, pos: 0 };
    let mut file = FileDescriptorProto { name: Some(file_name.into()), syntax: Some("proto3".into()), ..Default::default() };
    while let Some(tok) = p.peek().cloned() {
        match tok {
            Tok::Sym(b';') => { p.pos += 1; }
            Tok::Ident(ref k) if k == "syntax" || k == "edition" => {
                p.pos += 1; p.expect_sym(b'=')?;
                if let Some(Tok::Str(s)) = p.next() { if k == "syntax" { file.syntax = Some(s); } }
                p.expect_sym(b';')?;
            }
            Tok::Ident(ref k) if k == "package" => { p.pos += 1; file.package = Some(p.expect_ident()?); p.expect_sym(b';')?; }
            Tok::Ident(ref k) if k == "import" || k == "option" => p.skip_until_semi(),
            Tok::Ident(ref k) if k == "service" || k == "extend" => { p.pos += 1; let _ = p.expect_ident()?; p.skip_delimited(b'{', b'}')?; }
            Tok::Ident(ref k) if k == "enum" => { p.pos += 1; file.enum_type.push(p.parse_enum()?); }
            Tok::Ident(ref k) if k == "message" => { p.pos += 1; file.message_type.push(p.parse_message(0)?); }
            o => return Err(inv(format!("unexpected top-level token {o:?} in .proto"))),
        }
    }
    if file.message_type.is_empty() { return Err(inv(".proto schema contains no message definitions")); }
    let mut enums = HashSet::new();
    let pkg = file.package.clone().unwrap_or_default();
    for e in &file.enum_type { if let Some(ref n) = e.name { enums.insert(n.clone()); if !pkg.is_empty() { enums.insert(qualify(&pkg, n)); } } }
    collect_nested_enums(&file.message_type, &pkg, "", &mut enums);
    resolve_enum_fields(&mut file.message_type, &enums);
    Ok(FileDescriptorSet { file: vec![file] })
}

fn collect_nested_enums(msgs: &[DescriptorProto], pkg: &str, rel: &str, out: &mut HashSet<String>) {
    for m in msgs {
        let next_rel = qualify(rel, m.name.as_deref().unwrap_or(""));
        for e in &m.enum_type {
            if let Some(ref en) = e.name {
                out.insert(en.clone()); out.insert(qualify(&next_rel, en));
                if !pkg.is_empty() { out.insert(qualify(pkg, &qualify(&next_rel, en))); }
            }
        }
        collect_nested_enums(&m.nested_type, pkg, &next_rel, out);
    }
}

fn resolve_enum_fields(msgs: &mut [DescriptorProto], enums: &HashSet<String>) {
    for m in msgs {
        for f in &mut m.field {
            if f.r#type == Some(PbType::Message as i32) && f.type_name.as_deref().is_some_and(|tn| enums.contains(tn.trim_start_matches('.'))) {
                f.r#type = Some(PbType::Enum as i32);
            }
        }
        resolve_enum_fields(&mut m.nested_type, enums);
    }
}

fn parse_scalar_pb_type(s: &str) -> Option<PbType> {
    Some(match s {
        "double" => PbType::Double, "float" => PbType::Float, "int64" => PbType::Int64, "uint64" => PbType::Uint64,
        "int32" => PbType::Int32, "fixed64" => PbType::Fixed64, "fixed32" => PbType::Fixed32, "bool" => PbType::Bool,
        "string" => PbType::String, "bytes" => PbType::Bytes, "uint32" => PbType::Uint32, "sfixed32" => PbType::Sfixed32,
        "sfixed64" => PbType::Sfixed64, "sint32" => PbType::Sint32, "sint64" => PbType::Sint64, _ => return None,
    })
}

/// Derives a `proto3` message definition from an Arrow [`SchemaRef`] for `auto_register` sinks.
/// When `msg_name` is dotted (`pkg.Message`), emits `package pkg;\nmessage Message { ... }`.
pub fn derive_proto_schema_from_arrow(schema: &SchemaRef, msg_name: &str) -> String {
    let mut s = String::from("syntax = \"proto3\";\n");
    let short_name = match msg_name.rsplit_once('.') {
        Some((pkg, name)) if !pkg.is_empty() && !name.is_empty() => {
            s.push_str(&format!("package {pkg};\n"));
            name
        }
        _ => msg_name,
    };
    s.push_str(&format!("message {short_name} {{\n"));
    for (i, f) in schema.fields().iter().enumerate() {
        let pt = match f.data_type() {
            DataType::Boolean => "bool", DataType::Int32 | DataType::Int16 | DataType::Int8 => "int32",
            DataType::Int64 => "int64", DataType::UInt32 | DataType::UInt16 | DataType::UInt8 => "uint32",
            DataType::UInt64 => "uint64", DataType::Float32 => "float", DataType::Float64 => "double",
            DataType::Binary | DataType::BinaryView | DataType::LargeBinary => "bytes", _ => "string",
        };
        s.push_str(&format!("  {pt} {} = {};\n", f.name(), i + 1));
    }
    s.push('}');
    s
}
