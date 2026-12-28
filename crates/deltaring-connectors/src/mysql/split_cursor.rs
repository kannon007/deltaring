//! MySQL Primary-Key Split Cursor Tokens & Lexicographic Bound Predicates (`mysql::split_cursor`).

use arrow_schema::{DataType, Field};
use deltaring_connector::{extract_logical_type, LogicalType, TableSpec};
use serde::{Deserialize, Serialize};

use super::sink_cell::is_valid_mysql_decimal_literal;
use super::source::escape_mysql_str_mode;
use super::wire::MysqlError;

/// Explicitly tagged PK bound token preventing `"hex:"`-prefixed VARCHAR collisions (`B-06`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MysqlPkToken {
    Text(String),
    RawBytesHex(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MysqlSplitBound {
    pub lower_excl: Option<Vec<MysqlPkToken>>,
    pub upper_incl: Option<Vec<MysqlPkToken>>,
    #[serde(default)]
    pub keyless_limit_offset: Option<(usize, u64)>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MysqlSplitCursor {
    pub last_pk: Option<Vec<MysqlPkToken>>,
    #[serde(default)]
    pub keyless_next_offset: u64,
    pub exhausted: bool,
}

fn hex_encode_bytes(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

pub(crate) fn encode_pk_cell_token(field: &Field, cell: Option<&[u8]>) -> Result<MysqlPkToken, MysqlError> {
    let bytes = cell.ok_or_else(|| MysqlError::Protocol(format!("NULL primary key value in '{}'", field.name())))?;
    match field.data_type() {
        DataType::Binary | DataType::BinaryView | DataType::LargeBinary | DataType::FixedSizeBinary(_) => {
            Ok(MysqlPkToken::RawBytesHex(hex_encode_bytes(bytes)))
        }
        _ => match std::str::from_utf8(bytes) {
            Ok(s) => Ok(MysqlPkToken::Text(s.to_string())),
            Err(_) => Ok(MysqlPkToken::RawBytesHex(hex_encode_bytes(bytes))),
        },
    }
}

fn format_hex_token(hex_str: &str) -> Result<String, MysqlError> {
    if !hex_str.len().is_multiple_of(2) || !hex_str.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(MysqlError::Protocol("invalid hex PK bound token".into()));
    }
    Ok(format!("X'{hex_str}'"))
}

fn format_decimal_token(raw: &str) -> Result<String, MysqlError> {
    let trimmed = raw.trim();
    if !is_valid_mysql_decimal_literal(trimmed) {
        return Err(MysqlError::Protocol(format!("invalid DECIMAL PK bound '{raw}'")));
    }
    Ok(trimmed.to_string())
}

fn format_pk_bound_literal(
    field: &Field,
    tok: &MysqlPkToken,
    no_backslash_escapes: bool,
) -> Result<String, MysqlError> {
    match (field.data_type(), tok) {
        (_, MysqlPkToken::RawBytesHex(h)) => format_hex_token(h),
        (DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64, MysqlPkToken::Text(s)) => {
            let v: i64 = s.trim().parse().map_err(|_| MysqlError::Protocol(format!("invalid int PK '{s}'")))?;
            Ok(v.to_string())
        }
        (DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64, MysqlPkToken::Text(s)) => {
            let v: u64 = s.trim().parse().map_err(|_| MysqlError::Protocol(format!("invalid uint PK '{s}'")))?;
            Ok(v.to_string())
        }
        (DataType::Decimal128(_, _) | DataType::Decimal256(_, _), MysqlPkToken::Text(s)) => {
            format_decimal_token(s)
        }
        (DataType::Binary | DataType::BinaryView | DataType::LargeBinary | DataType::FixedSizeBinary(_), MysqlPkToken::Text(h)) => {
            format_hex_token(h)
        }
        (_, MysqlPkToken::Text(s))
            if extract_logical_type(field) == Some(LogicalType::DecimalVar) =>
        {
            format_decimal_token(s)
        }
        (_, MysqlPkToken::Text(s)) => escape_mysql_str_mode(s, no_backslash_escapes),
    }
}

pub(crate) fn build_mysql_lex_predicate(
    spec: &TableSpec,
    qpks: &[String],
    vals: &[MysqlPkToken],
    op: &str,
    inclusive: bool,
    no_backslash_escapes: bool,
) -> Result<String, MysqlError> {
    if qpks.is_empty() || qpks.len() != spec.pk_columns.len() || vals.len() != qpks.len() {
        return Err(MysqlError::Protocol(format!(
            "MySQL PK bound arity mismatch: pk_columns={}, qpks={}, vals={}",
            spec.pk_columns.len(), qpks.len(), vals.len()
        )));
    }
    let mut lits = Vec::with_capacity(qpks.len());
    for (pk_name, tok) in spec.pk_columns.iter().zip(vals.iter()) {
        let (_, f) = spec.schema.column_with_name(pk_name).ok_or_else(|| MysqlError::Protocol(format!("missing PK '{pk_name}'")))?;
        lits.push(format_pk_bound_literal(f, tok, no_backslash_escapes)?);
    }
    let mut disj = Vec::with_capacity(qpks.len() + usize::from(inclusive));
    for i in 0..qpks.len() {
        let mut conj = Vec::with_capacity(i + 1);
        for j in 0..i {
            conj.push(format!("{} = {}", qpks[j], lits[j]));
        }
        conj.push(format!("{} {op} {}", qpks[i], lits[i]));
        disj.push(format!("({})", conj.join(" AND ")));
    }
    if inclusive {
        let eq: Vec<String> = qpks.iter().zip(lits.iter()).map(|(k, v)| format!("{k} = {v}")).collect();
        disj.push(format!("({})", eq.join(" AND ")));
    }
    Ok(format!("({})", disj.join(" OR ")))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::TableId;
    use super::*;

    #[test]
    fn lex_predicate_rejects_mismatched_pk_bound_arity() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let spec = TableSpec::new(TableId::new("db", "t"), schema, vec!["a".into(), "b".into()]);
        let qpks = vec!["`a`".to_string(), "`b`".to_string()];
        assert!(build_mysql_lex_predicate(&spec, &qpks, &[MysqlPkToken::Text("1".into())], ">", false, false).is_err());
        assert!(build_mysql_lex_predicate(&spec, &[], &[], ">", false, false).is_err());
    }
}
