//! Low-Level Kafka Wire Primitive Codecs & Topic Admin RPCs (`kafka::wire_codec`).

use deltaring_connector::ConnectorError;

use super::wire_proto::KafkaBrokerConn;

impl KafkaBrokerConn {
    /// `CreateTopics v0` (api_key = 19, version = 0).
    pub fn create_topic_v0(
        &mut self,
        topic: &str,
        num_partitions: i32,
        replication_factor: i16,
        timeout_ms: i32,
    ) -> Result<i16, ConnectorError> {
        let mut req = Vec::with_capacity(32 + topic.len());
        req.extend_from_slice(&1i32.to_be_bytes());
        push_kstr(&mut req, topic);
        req.extend_from_slice(&num_partitions.to_be_bytes());
        req.extend_from_slice(&replication_factor.to_be_bytes());
        req.extend_from_slice(&0i32.to_be_bytes()); // assignments
        req.extend_from_slice(&0i32.to_be_bytes()); // configs
        req.extend_from_slice(&timeout_ms.to_be_bytes());
        let resp = self.send_and_recv(19, 0, &req)?;
        let mut off = 0usize;
        let cnt = read_i32(&resp, &mut off)?;
        if cnt <= 0 {
            return Err(ConnectorError::Protocol("empty CreateTopics response".into()));
        }
        let _name = read_kstr(&resp, &mut off)?;
        read_i16(&resp, &mut off)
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
        push_kstr(&mut req, topic);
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

pub(crate) fn push_kstr(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as i16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}
pub(crate) fn push_nullable_kstr(out: &mut Vec<u8>, s: Option<&str>) {
    match s {
        Some(v) => push_kstr(out, v),
        None => out.extend_from_slice(&(-1i16).to_be_bytes()),
    }
}
pub(crate) fn push_kbytes(out: &mut Vec<u8>, b: &[u8]) {
    out.extend_from_slice(&(b.len() as i32).to_be_bytes());
    out.extend_from_slice(b);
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
