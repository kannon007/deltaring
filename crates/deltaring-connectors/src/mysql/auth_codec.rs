//! MySQL `mysql_native_password`, `caching_sha2_password` Scrambles, and Length-Encoded Packet Codecs (`mysql::auth_codec`).

pub(crate) use crate::auth_crypto::{sha1_digest, sha256_digest};
use super::wire::{MysqlError, MysqlQueryColumn};

pub(crate) fn mysql_native_scramble(credential: &str, seed20: &[u8]) -> Vec<u8> {
    if credential.is_empty() {
        return Vec::new();
    }
    let stage1 = sha1_digest(credential.as_bytes());
    let stage2 = sha1_digest(&stage1);
    let mut combined = Vec::with_capacity(seed20.len() + 20);
    combined.extend_from_slice(&seed20[..seed20.len().min(20)]);
    combined.extend_from_slice(&stage2);
    let stage3 = sha1_digest(&combined);
    stage1.iter().zip(stage3.iter()).map(|(a, b)| a ^ b).collect()
}

/// MySQL 8.0 `caching_sha2_password` fast-auth scramble:
/// `XOR(SHA256(pwd), SHA256(SHA256(SHA256(pwd)) || seed20))`.
pub(crate) fn caching_sha2_scramble(credential: &str, seed20: &[u8]) -> Vec<u8> {
    if credential.is_empty() {
        return Vec::new();
    }
    let d1 = sha256_digest(credential.as_bytes());
    let d2 = sha256_digest(&d1);
    let mut combined = Vec::with_capacity(32 + 20);
    combined.extend_from_slice(&d2);
    combined.extend_from_slice(&seed20[..seed20.len().min(20)]);
    let d3 = sha256_digest(&combined);
    d1.iter().zip(d3.iter()).map(|(a, b)| a ^ b).collect()
}

pub(crate) fn read_lenenc_int(buf: &[u8], off: &mut usize) -> Result<Option<u64>, MysqlError> {
    let Some(&first) = buf.get(*off) else {
        return Err(MysqlError::Protocol("truncated lenenc int".into()));
    };
    *off += 1;
    match first {
        0..=250 => Ok(Some(u64::from(first))),
        0xFB => Ok(None),
        0xFC => {
            let end = off.checked_add(2).filter(|&e| e <= buf.len())
                .ok_or_else(|| MysqlError::Protocol("truncated lenenc u16".into()))?;
            let v = u16::from_le_bytes([buf[*off], buf[*off + 1]]);
            *off = end;
            Ok(Some(u64::from(v)))
        }
        0xFD => {
            let end = off.checked_add(3).filter(|&e| e <= buf.len())
                .ok_or_else(|| MysqlError::Protocol("truncated lenenc u24".into()))?;
            let v = u32::from(buf[*off]) | (u32::from(buf[*off + 1]) << 8) | (u32::from(buf[*off + 2]) << 16);
            *off = end;
            Ok(Some(u64::from(v)))
        }
        0xFE => {
            let end = off.checked_add(8).filter(|&e| e <= buf.len())
                .ok_or_else(|| MysqlError::Protocol("truncated lenenc u64".into()))?;
            let mut b = [0u8; 8];
            b.copy_from_slice(&buf[*off..end]);
            *off = end;
            Ok(Some(u64::from_le_bytes(b)))
        }
        0xFF => Err(MysqlError::Protocol("invalid 0xFF lenenc int".into())),
    }
}

pub(crate) fn read_lenenc_bytes<'a>(buf: &'a [u8], off: &mut usize) -> Result<Option<&'a [u8]>, MysqlError> {
    let Some(len_u64) = read_lenenc_int(buf, off)? else {
        return Ok(None);
    };
    let len = usize::try_from(len_u64).map_err(|_| MysqlError::Protocol("lenenc overflow".into()))?;
    let end = off.checked_add(len).ok_or_else(|| MysqlError::Protocol("lenenc end overflow".into()))?;
    if end > buf.len() {
        return Err(MysqlError::Protocol("truncated lenenc bytes".into()));
    }
    let slice = &buf[*off..end];
    *off = end;
    Ok(Some(slice))
}

pub(crate) fn parse_err_packet(pkt: &[u8]) -> MysqlError {
    if pkt.len() < 3 {
        return MysqlError::Protocol("truncated ERR packet".into());
    }
    let code = u16::from_le_bytes([pkt[1], pkt[2]]);
    let (sqlstate, msg_bytes) = if pkt.len() >= 9 && pkt[3] == b'#' {
        (String::from_utf8_lossy(&pkt[4..9]).into_owned(), &pkt[9..])
    } else {
        ("HY000".to_string(), &pkt[3..])
    };
    MysqlError::Server {
        code,
        sqlstate,
        message: String::from_utf8_lossy(msg_bytes).into_owned(),
    }
}

pub(crate) fn parse_column_def41(pkt: &[u8]) -> Result<MysqlQueryColumn, MysqlError> {
    let mut off = 0usize;
    for _ in 0..4 {
        let _ = read_lenenc_bytes(pkt, &mut off)?;
    }
    let name_bytes = read_lenenc_bytes(pkt, &mut off)?.unwrap_or(b"");
    let name = String::from_utf8_lossy(name_bytes).into_owned();
    let _ = read_lenenc_bytes(pkt, &mut off)?;
    let fixed_len_u64 = read_lenenc_int(pkt, &mut off)?.unwrap_or(0);
    let fixed_len = usize::try_from(fixed_len_u64)
        .map_err(|_| MysqlError::Protocol("ColumnDefinition41 fixed_len overflow".into()))?;
    if fixed_len < 12 || off.checked_add(fixed_len).is_none_or(|end| end > pkt.len()) {
        return Err(MysqlError::Protocol("truncated ColumnDefinition41 fixed fields".into()));
    }
    let col_type = pkt[off + 6];
    let flags = u16::from_le_bytes([pkt[off + 7], pkt[off + 8]]);
    Ok(MysqlQueryColumn { name, col_type, flags })
}

pub(crate) struct ParsedHandshakeV10 {
    pub(crate) server_version: String,
    pub(crate) server_caps: u32,
    pub(crate) seed: Vec<u8>,
    pub(crate) plugin_name: String,
}

const CAP_SECURE_CONN: u32 = 0x0000_8000;
const CAP_PLUGIN_AUTH: u32 = 0x0008_0000;

pub(crate) fn parse_handshake_v10(init: &[u8]) -> Result<ParsedHandshakeV10, MysqlError> {
    if init.first() == Some(&0xFF) {
        return Err(parse_err_packet(init));
    }
    if init.first() != Some(&10) {
        return Err(MysqlError::Protocol(format!("unsupported MySQL handshake version {:?}", init.first())));
    }
    let ver_nul = init[1..]
        .iter()
        .position(|&b| b == 0)
        .ok_or_else(|| MysqlError::Protocol("unterminated server_version".into()))?
        + 1;
    let server_version = String::from_utf8_lossy(&init[1..ver_nul]).into_owned();
    let mut off = ver_nul.checked_add(5).ok_or_else(|| MysqlError::Protocol("HandshakeV10 offset overflow".into()))?;
    if off.checked_add(27).is_none_or(|end| end > init.len()) {
        return Err(MysqlError::Protocol("truncated MySQL HandshakeV10".into()));
    }
    let mut seed = Vec::with_capacity(20);
    seed.extend_from_slice(&init[off..off + 8]);
    off += 9;
    let cap_lo = u16::from_le_bytes([init[off], init[off + 1]]);
    off += 5;
    let cap_hi = u16::from_le_bytes([init[off], init[off + 1]]);
    let server_caps = u32::from(cap_lo) | (u32::from(cap_hi) << 16);
    let auth_len = init[off + 2] as usize;
    off += 13;
    if (server_caps & CAP_SECURE_CONN) != 0 {
        let part2_total = auth_len.saturating_sub(8).max(13);
        if off.checked_add(part2_total).is_none_or(|end| end > init.len()) {
            return Err(MysqlError::Protocol("truncated auth_plugin_data_part_2".into()));
        }
        seed.extend_from_slice(&init[off..off + part2_total.min(12)]);
        off += part2_total;
    }
    let plugin_name = if (server_caps & CAP_PLUGIN_AUTH) != 0 && off < init.len() {
        let end = init[off..].iter().position(|&b| b == 0).map_or(init.len(), |p| off + p);
        std::str::from_utf8(&init[off..end]).unwrap_or("mysql_native_password").to_string()
    } else {
        "mysql_native_password".to_string()
    };
    Ok(ParsedHandshakeV10 { server_version, server_caps, seed, plugin_name })
}

pub(crate) fn build_handshake_response41(
    flags: u32,
    max_packet: u32,
    user: &str,
    auth_resp: &[u8],
    database: Option<&str>,
    has_plugin_auth: bool,
    plugin_name: &str,
) -> Vec<u8> {
    let mut resp = Vec::with_capacity(140);
    resp.extend_from_slice(&flags.to_le_bytes());
    resp.extend_from_slice(&max_packet.to_le_bytes());
    resp.push(45u8);
    resp.extend_from_slice(&[0u8; 23]);
    resp.extend_from_slice(user.as_bytes());
    resp.push(0);
    resp.push(auth_resp.len() as u8);
    resp.extend_from_slice(auth_resp);
    if let Some(db) = database {
        resp.extend_from_slice(db.as_bytes());
        resp.push(0);
    }
    if has_plugin_auth {
        resp.extend_from_slice(plugin_name.as_bytes());
        resp.push(0);
    }
    resp
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha1_and_sha256_vectors_and_scrambles() {
        assert_eq!(
            sha1_digest(b"abc"),
            [0xa9, 0x99, 0x3e, 0x36, 0x47, 0x06, 0x81, 0x6a, 0xba, 0x3e, 0x25, 0x71, 0x78, 0x50, 0xc2, 0x6c, 0x9c, 0xd0, 0xd8, 0x9d]
        );
        assert_eq!(
            sha256_digest(b"abc"),
            [
                0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae, 0x22, 0x23,
                0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61, 0xf2, 0x00, 0x15, 0xad
            ]
        );
        assert!(mysql_native_scramble("", &[1u8; 20]).is_empty());
        assert_eq!(mysql_native_scramble("test_cred", &[7u8; 20]).len(), 20);
        assert_eq!(caching_sha2_scramble("test_cred", &[7u8; 20]).len(), 32);
    }

    #[test]
    fn column_def41_rejects_u64_max_fixed_len_without_overflow_panic() {
        let mut pkt = vec![0u8; 6]; // 6 empty lenenc strings
        pkt.push(0xFE);
        pkt.extend_from_slice(&u64::MAX.to_le_bytes());
        assert!(parse_column_def41(&pkt).is_err());
    }
}
