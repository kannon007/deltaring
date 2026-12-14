//! Deterministic `pgoutput` v1 & v2 Binary Wire Encoder (`postgres::pgoutput_encode`).

use super::pgoutput::{OldTuple, PgOutputMessage, TupleField};

fn push_cstr(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(s.as_bytes());
    out.push(0);
}

fn push_tuple(out: &mut Vec<u8>, fields: &[TupleField<'_>]) {
    out.extend_from_slice(&(fields.len() as u16).to_be_bytes());
    for f in fields {
        match f {
            TupleField::Null => out.push(b'n'),
            TupleField::UnchangedToast => out.push(b'u'),
            TupleField::Text(b) => {
                out.push(b't');
                out.extend_from_slice(&(b.len() as u32).to_be_bytes());
                out.extend_from_slice(b);
            }
            TupleField::Binary(b) => {
                out.push(b'b');
                out.extend_from_slice(&(b.len() as u32).to_be_bytes());
                out.extend_from_slice(b);
            }
        }
    }
}

/// Encodes a [`PgOutputMessage`] into its exact PostgreSQL `pgoutput` v1 binary wire format.
pub fn encode_pgoutput(msg: &PgOutputMessage<'_>) -> Vec<u8> {
    encode_pgoutput_v2(msg, None)
}

/// Encodes a [`PgOutputMessage`] into `pgoutput` v1/v2 binary wire format.
/// When `in_stream_subxid` is `Some(subxid)`, writes the leading 4-byte `subxid` for DML/Truncate/Message.
pub fn encode_pgoutput_v2(msg: &PgOutputMessage<'_>, in_stream_subxid: Option<u32>) -> Vec<u8> {
    let mut out = Vec::new();
    match msg {
        PgOutputMessage::Begin { final_lsn, commit_ts_us, xid } => {
            out.push(b'B');
            out.extend_from_slice(&final_lsn.to_be_bytes());
            out.extend_from_slice(&commit_ts_us.to_be_bytes());
            out.extend_from_slice(&xid.to_be_bytes());
        }
        PgOutputMessage::Commit { flags, commit_lsn, end_lsn, commit_ts_us } => {
            out.push(b'C');
            out.push(*flags);
            out.extend_from_slice(&commit_lsn.to_be_bytes());
            out.extend_from_slice(&end_lsn.to_be_bytes());
            out.extend_from_slice(&commit_ts_us.to_be_bytes());
        }
        PgOutputMessage::Relation(rel) => {
            out.push(b'R');
            if let Some(sx) = in_stream_subxid { out.extend_from_slice(&sx.to_be_bytes()); }
            out.extend_from_slice(&rel.rel_id.to_be_bytes());
            push_cstr(&mut out, &rel.namespace);
            push_cstr(&mut out, &rel.name);
            out.push(rel.replica_identity);
            out.extend_from_slice(&(rel.columns.len() as u16).to_be_bytes());
            for c in &rel.columns {
                out.push(c.flags);
                push_cstr(&mut out, &c.name);
                out.extend_from_slice(&c.type_oid.to_be_bytes());
                out.extend_from_slice(&c.atttypmod.to_be_bytes());
            }
        }
        PgOutputMessage::Insert { rel_id, tuple } => {
            out.push(b'I');
            if let Some(sx) = in_stream_subxid { out.extend_from_slice(&sx.to_be_bytes()); }
            out.extend_from_slice(&rel_id.to_be_bytes());
            out.push(b'N');
            push_tuple(&mut out, tuple);
        }
        PgOutputMessage::Update { rel_id, old_tuple, new_tuple } => {
            out.push(b'U');
            if let Some(sx) = in_stream_subxid { out.extend_from_slice(&sx.to_be_bytes()); }
            out.extend_from_slice(&rel_id.to_be_bytes());
            if let Some(old) = old_tuple {
                match old {
                    OldTuple::Key(k) => { out.push(b'K'); push_tuple(&mut out, k); }
                    OldTuple::Full(f) => { out.push(b'O'); push_tuple(&mut out, f); }
                }
            }
            out.push(b'N');
            push_tuple(&mut out, new_tuple);
        }
        PgOutputMessage::Delete { rel_id, old_tuple } => {
            out.push(b'D');
            if let Some(sx) = in_stream_subxid { out.extend_from_slice(&sx.to_be_bytes()); }
            out.extend_from_slice(&rel_id.to_be_bytes());
            match old_tuple {
                OldTuple::Key(k) => { out.push(b'K'); push_tuple(&mut out, k); }
                OldTuple::Full(f) => { out.push(b'O'); push_tuple(&mut out, f); }
            }
        }
        PgOutputMessage::Truncate { options, rel_ids } => {
            out.push(b'T');
            if let Some(sx) = in_stream_subxid { out.extend_from_slice(&sx.to_be_bytes()); }
            out.extend_from_slice(&(rel_ids.len() as u32).to_be_bytes());
            out.push(*options);
            for rid in rel_ids {
                out.extend_from_slice(&rid.to_be_bytes());
            }
        }
        PgOutputMessage::Origin { commit_lsn, name } => {
            out.push(b'O');
            out.extend_from_slice(&commit_lsn.to_be_bytes());
            push_cstr(&mut out, name);
        }
        PgOutputMessage::Type { type_oid, namespace, name } => {
            out.push(b'Y');
            if let Some(sx) = in_stream_subxid { out.extend_from_slice(&sx.to_be_bytes()); }
            out.extend_from_slice(&type_oid.to_be_bytes());
            push_cstr(&mut out, namespace);
            push_cstr(&mut out, name);
        }
        PgOutputMessage::Message { flags, lsn, prefix, content } => {
            out.push(b'M');
            if let Some(sx) = in_stream_subxid { out.extend_from_slice(&sx.to_be_bytes()); }
            out.push(*flags);
            out.extend_from_slice(&lsn.to_be_bytes());
            push_cstr(&mut out, prefix);
            out.extend_from_slice(&(content.len() as u32).to_be_bytes());
            out.extend_from_slice(content);
        }
        PgOutputMessage::StreamStart { xid, first_segment } => {
            out.push(b'S');
            out.extend_from_slice(&xid.to_be_bytes());
            out.push(u8::from(*first_segment));
        }
        PgOutputMessage::StreamStop => {
            out.push(b'E');
        }
        PgOutputMessage::StreamCommit { xid, flags, commit_lsn, end_lsn, commit_ts_us } => {
            out.push(b'c');
            out.extend_from_slice(&xid.to_be_bytes());
            out.push(*flags);
            out.extend_from_slice(&commit_lsn.to_be_bytes());
            out.extend_from_slice(&end_lsn.to_be_bytes());
            out.extend_from_slice(&commit_ts_us.to_be_bytes());
        }
        PgOutputMessage::StreamAbort { xid, subxid } => {
            out.push(b'A');
            out.extend_from_slice(&xid.to_be_bytes());
            out.extend_from_slice(&subxid.to_be_bytes());
        }
    }
    out
}
