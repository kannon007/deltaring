//! Low-Level Kafka Wire Primitive Codecs & Topic Admin RPCs (`kafka::wire_codec`).

use deltaring_connector::ConnectorError;

use super::wire_proto::{bounded_wire_count, KafkaBrokerConn};

/// Encodes a Kafka `CreateTopics v2` request body (api_key = 19, version = 2).
/// Compatible with Apache Kafka 1.0 through 4.x+ (KIP-896) and Redpanda.
pub(crate) fn encode_create_topics_v2_request(
    topic: &str,
    num_partitions: i32,
    replication_factor: i16,
    timeout_ms: i32,
    validate_only: bool,
) -> Result<Vec<u8>, ConnectorError> {
    let mut req = Vec::with_capacity(33 + topic.len());
    req.extend_from_slice(&1i32.to_be_bytes());
    try_push_kstr(&mut req, topic)?;
    req.extend_from_slice(&num_partitions.to_be_bytes());
    req.extend_from_slice(&replication_factor.to_be_bytes());
    req.extend_from_slice(&0i32.to_be_bytes()); // assignments
    req.extend_from_slice(&0i32.to_be_bytes()); // configs
    req.extend_from_slice(&timeout_ms.to_be_bytes());
    req.push(u8::from(validate_only));
    Ok(req)
}

pub(crate) type CreateTopicOutcome = (String, i16, Option<String>);

/// Decodes a Kafka `CreateTopics v2` response body (`throttle_time_ms` + topics array).
pub(crate) fn decode_create_topics_v2_response(
    resp: &[u8],
) -> Result<(i32, Vec<CreateTopicOutcome>), ConnectorError> {
    let mut off = 0usize;
    let throttle_time_ms = read_i32(resp, &mut off)?;
    let cnt = bounded_wire_count(read_i32(resp, &mut off)?, resp.len().saturating_sub(off), 6)?;
    if cnt == 0 {
        return Err(ConnectorError::Protocol("empty CreateTopics v2 response".into()));
    }
    let mut topics = Vec::with_capacity(cnt.min(4096));
    for _ in 0..cnt {
        let name = read_kstr(resp, &mut off)?;
        let error_code = read_i16(resp, &mut off)?;
        let error_message = read_nullable_kstr(resp, &mut off)?;
        topics.push((name, error_code, error_message));
    }
    Ok((throttle_time_ms, topics))
}

impl KafkaBrokerConn {
    /// `CreateTopics v2` (api_key = 19, version = 2) — Kafka 1.0..4.x+ (KIP-896) & Redpanda.
    pub fn create_topic_v2(
        &mut self,
        topic: &str,
        num_partitions: i32,
        replication_factor: i16,
        timeout_ms: i32,
    ) -> Result<(i16, Option<String>), ConnectorError> {
        let req = encode_create_topics_v2_request(
            topic,
            num_partitions,
            replication_factor,
            timeout_ms,
            false,
        )?;
        let resp = self.send_and_recv(19, 2, &req)?;
        let (_throttle_ms, topics) = decode_create_topics_v2_response(&resp)?;
        if let Some((_, err, msg)) = topics.iter().find(|(n, _, _)| n == topic) {
            return Ok((*err, msg.clone()));
        }
        let (_, err, msg) = topics.into_iter().next().expect("non-empty topics");
        Ok((err, msg))
    }

    /// `CreatePartitions v0` (api_key = 37, version = 0).
    pub fn create_partitions_v0(
        &mut self,
        topic: &str,
        new_total_count: i32,
        timeout_ms: i32,
    ) -> Result<i16, ConnectorError> {
        let mut req = Vec::with_capacity(32 + topic.len());
        req.extend_from_slice(&1i32.to_be_bytes());
        try_push_kstr(&mut req, topic)?;
        req.extend_from_slice(&new_total_count.to_be_bytes());
        req.extend_from_slice(&(-1i32).to_be_bytes()); // null assignments (auto)
        req.extend_from_slice(&timeout_ms.to_be_bytes());
        req.push(0u8); // validate_only = false
        let resp = self.send_and_recv(37, 0, &req)?;
        let mut off = 0usize;
        let _throttle = read_i32(&resp, &mut off)?;
        let cnt = read_i32(&resp, &mut off)?;
        if cnt <= 0 {
            return Err(ConnectorError::Protocol("empty CreatePartitions response".into()));
        }
        let _name = read_kstr(&resp, &mut off)?;
        let err = read_i16(&resp, &mut off)?;
        let _msg = read_nullable_kstr(&resp, &mut off)?;
        Ok(err)
    }
}

pub(crate) fn try_push_kstr(out: &mut Vec<u8>, s: &str) -> Result<(), ConnectorError> {
    let len = i16::try_from(s.len()).map_err(|_| {
        ConnectorError::InvalidInput(format!("Kafka string exceeds 32767 bytes ({})", s.len()))
    })?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(s.as_bytes());
    Ok(())
}
pub(crate) fn try_push_nullable_kstr(out: &mut Vec<u8>, s: Option<&str>) -> Result<(), ConnectorError> {
    match s {
        Some(v) => try_push_kstr(out, v),
        None => {
            out.extend_from_slice(&(-1i16).to_be_bytes());
            Ok(())
        }
    }
}
pub(crate) fn try_push_kbytes(out: &mut Vec<u8>, b: &[u8]) -> Result<(), ConnectorError> {
    let len = i32::try_from(b.len()).map_err(|_| {
        ConnectorError::InvalidInput(format!("Kafka bytes exceed i32::MAX ({})", b.len()))
    })?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(b);
    Ok(())
}
pub(crate) fn read_u8(b: &[u8], off: &mut usize) -> Result<u8, ConnectorError> {
    let v = *b.get(*off).ok_or_else(|| ConnectorError::Protocol("truncated u8".into()))?;
    *off += 1;
    Ok(v)
}
pub(crate) fn read_i16(b: &[u8], off: &mut usize) -> Result<i16, ConnectorError> {
    let s = b.get(*off..*off + 2).ok_or_else(|| ConnectorError::Protocol("truncated i16".into()))?;
    *off += 2;
    Ok(i16::from_be_bytes([s[0], s[1]]))
}
pub(crate) fn read_i32(b: &[u8], off: &mut usize) -> Result<i32, ConnectorError> {
    let s = b.get(*off..*off + 4).ok_or_else(|| ConnectorError::Protocol("truncated i32".into()))?;
    *off += 4;
    Ok(i32::from_be_bytes([s[0], s[1], s[2], s[3]]))
}
pub(crate) fn read_i64(b: &[u8], off: &mut usize) -> Result<i64, ConnectorError> {
    let s = b.get(*off..*off + 8).ok_or_else(|| ConnectorError::Protocol("truncated i64".into()))?;
    *off += 8;
    Ok(i64::from_be_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]))
}
pub(crate) fn read_kstr(b: &[u8], off: &mut usize) -> Result<String, ConnectorError> {
    let len = read_i16(b, off)?;
    if len <= 0 {
        return Ok(String::new());
    }
    let end = off.checked_add(len as usize).filter(|&e| e <= b.len())
        .ok_or_else(|| ConnectorError::Protocol("truncated kstr".into()))?;
    let s = String::from_utf8_lossy(&b[*off..end]).into_owned();
    *off = end;
    Ok(s)
}
pub(crate) fn read_nullable_kstr(b: &[u8], off: &mut usize) -> Result<Option<String>, ConnectorError> {
    let len = read_i16(b, off)?;
    if len < 0 {
        return Ok(None);
    }
    let end = off.checked_add(len as usize).filter(|&e| e <= b.len())
        .ok_or_else(|| ConnectorError::Protocol("truncated nullable kstr".into()))?;
    let s = String::from_utf8_lossy(&b[*off..end]).into_owned();
    *off = end;
    Ok(Some(s))
}
pub(crate) fn read_kbytes(b: &[u8], off: &mut usize) -> Result<Vec<u8>, ConnectorError> {
    let len = read_i32(b, off)?;
    if len < 0 {
        return Ok(Vec::new());
    }
    let end = off.checked_add(len as usize).filter(|&e| e <= b.len())
        .ok_or_else(|| ConnectorError::Protocol("truncated kbytes".into()))?;
    let out = b[*off..end].to_vec();
    *off = end;
    Ok(out)
}
pub(crate) fn read_nullable_kbytes(b: &[u8], off: &mut usize) -> Result<Vec<u8>, ConnectorError> {
    read_kbytes(b, off)
}

#[cfg(test)]
pub(crate) fn push_kstr(out: &mut Vec<u8>, s: &str) {
    try_push_kstr(out, s).expect("test kstr fits i16");
}
#[cfg(test)]
pub(crate) fn push_nullable_kstr(out: &mut Vec<u8>, s: Option<&str>) {
    try_push_nullable_kstr(out, s).expect("test nullable kstr fits i16");
}
#[cfg(test)]
pub(crate) fn push_kbytes(out: &mut Vec<u8>, b: &[u8]) {
    try_push_kbytes(out, b).expect("test kbytes fit i32");
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;
    use std::time::Duration;

    use super::*;

    #[test]
    fn create_topics_v2_request_and_response_codec_roundtrip() {
        let req = encode_create_topics_v2_request("orders", 3, 1, 10_000, false).unwrap();
        let mut off = 0usize;
        assert_eq!(read_i32(&req, &mut off).unwrap(), 1);
        assert_eq!(read_kstr(&req, &mut off).unwrap(), "orders");
        assert_eq!(read_i32(&req, &mut off).unwrap(), 3);
        assert_eq!(read_i16(&req, &mut off).unwrap(), 1);
        assert_eq!(read_i32(&req, &mut off).unwrap(), 0); // assignments
        assert_eq!(read_i32(&req, &mut off).unwrap(), 0); // configs
        assert_eq!(read_i32(&req, &mut off).unwrap(), 10_000);
        assert_eq!(read_u8(&req, &mut off).unwrap(), 0); // validate_only = false
        assert_eq!(off, req.len());

        let req_val = encode_create_topics_v2_request("orders", 3, 1, 5_000, true).unwrap();
        assert_eq!(*req_val.last().unwrap(), 1u8);

        // Response v2: throttle_time_ms + 2 topics (one null msg, one error msg)
        let mut resp = Vec::new();
        resp.extend_from_slice(&42i32.to_be_bytes());
        resp.extend_from_slice(&2i32.to_be_bytes());
        push_kstr(&mut resp, "orders");
        resp.extend_from_slice(&0i16.to_be_bytes());
        push_nullable_kstr(&mut resp, None);
        push_kstr(&mut resp, "dup_topic");
        resp.extend_from_slice(&36i16.to_be_bytes());
        push_nullable_kstr(&mut resp, Some("Topic already exists"));

        let (throttle, topics) = decode_create_topics_v2_response(&resp).unwrap();
        assert_eq!(throttle, 42);
        assert_eq!(
            topics,
            vec![
                ("orders".into(), 0, None),
                ("dup_topic".into(), 36, Some("Topic already exists".into())),
            ]
        );

        // Empty topic array and forged count must be rejected cleanly
        let mut empty_resp = Vec::new();
        empty_resp.extend_from_slice(&0i32.to_be_bytes());
        empty_resp.extend_from_slice(&0i32.to_be_bytes());
        assert!(decode_create_topics_v2_response(&empty_resp).is_err());

        let mut forged = Vec::new();
        forged.extend_from_slice(&0i32.to_be_bytes());
        forged.extend_from_slice(&i32::MAX.to_be_bytes());
        assert!(decode_create_topics_v2_response(&forged).is_err());
    }

    #[test]
    fn kafka_broker_conn_create_topic_v2_sends_api_version_2_over_wire() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut len_b = [0u8; 4];
            s.read_exact(&mut len_b).unwrap();
            let req_len = i32::from_be_bytes(len_b) as usize;
            let mut buf = vec![0u8; req_len];
            s.read_exact(&mut buf).unwrap();
            let mut off = 0usize;
            let api_key = read_i16(&buf, &mut off).unwrap();
            let api_ver = read_i16(&buf, &mut off).unwrap();
            let corr_id = read_i32(&buf, &mut off).unwrap();
            let _cid = read_kstr(&buf, &mut off).unwrap();
            assert_eq!(api_key, 19, "must be CreateTopics api_key=19");
            assert_eq!(api_ver, 2, "must send CreateTopics v2 for Kafka 4.0 KIP-896 compat");
            assert_eq!(*buf.last().unwrap(), 0u8, "trailing validate_only must be 0");

            let mut body = Vec::new();
            body.extend_from_slice(&corr_id.to_be_bytes());
            body.extend_from_slice(&5i32.to_be_bytes()); // throttle_time_ms
            body.extend_from_slice(&1i32.to_be_bytes()); // 1 topic
            push_kstr(&mut body, "k4_topic");
            body.extend_from_slice(&36i16.to_be_bytes()); // TOPIC_ALREADY_EXISTS
            push_nullable_kstr(&mut body, Some("Topic 'k4_topic' already exists."));

            let mut framed = Vec::with_capacity(4 + body.len());
            framed.extend_from_slice(&(body.len() as i32).to_be_bytes());
            framed.extend_from_slice(&body);
            s.write_all(&framed).unwrap();
        });

        let mut conn = KafkaBrokerConn::connect(
            &addr.to_string(),
            "test-k4",
            Duration::from_secs(2),
            Duration::from_secs(2),
            None,
        )
        .unwrap();
        let (code, msg) = conn.create_topic_v2("k4_topic", 4, 1, 10_000).unwrap();
        assert_eq!(code, 36);
        assert_eq!(msg.as_deref(), Some("Topic 'k4_topic' already exists."));
        srv.join().unwrap();
    }

    #[test]
    fn try_push_kstr_and_nullable_reject_over_i16_max() {
        let mut buf = Vec::new();
        let ok = "a".repeat(i16::MAX as usize);
        try_push_kstr(&mut buf, &ok).expect("exact i16::MAX fits");
        assert_eq!(buf.len(), 2 + i16::MAX as usize);
        let too_big = "a".repeat(i16::MAX as usize + 1);
        assert!(try_push_kstr(&mut buf, &too_big).is_err());
        assert!(try_push_nullable_kstr(&mut buf, Some(&too_big)).is_err());
        buf.clear();
        try_push_nullable_kstr(&mut buf, None).expect("null fits");
        assert_eq!(buf, vec![0xFF, 0xFF]);
    }
}
