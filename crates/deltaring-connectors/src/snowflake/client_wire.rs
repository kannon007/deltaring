//! Snowflake SQL REST API v2 Wire Response Parsing & Error Formatting (`snowflake::client_wire`).

#![forbid(unsafe_code)]

use deltaring_connector::ConnectorError;
use serde_json::Value;

use crate::auth_jwt::sanitize_http_error_snippet;
use crate::http_sync::HttpResponse;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SnowflakeColumnMeta {
    pub name: String,
    pub sf_type: String,
    pub nullable: bool,
    pub precision: Option<u8>,
    pub scale: Option<i8>,
    pub length: Option<u32>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatementStats {
    pub num_rows_inserted: u64,
    pub num_rows_updated: u64,
    pub num_rows_deleted: u64,
    pub num_duplicate_rows_updated: u64,
}

#[derive(Clone, Debug, Default)]
pub struct StatementResult {
    pub statement_handle: String,
    pub num_rows: u64,
    pub total_partitions: usize,
    pub partition_row_counts: Vec<u64>,
    pub columns: Vec<SnowflakeColumnMeta>,
    pub data: Vec<Vec<Option<String>>>,
    pub stats: StatementStats,
}

pub(crate) fn parse_async_handle(body: &[u8]) -> Result<(String, Option<String>), ConnectorError> {
    let v: Value = serde_json::from_slice(body)
        .map_err(|e| ConnectorError::Protocol(format!("invalid Snowflake 202 JSON: {e}")))?;
    let handle = v
        .get("statementHandle")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ConnectorError::Protocol("Snowflake 202 response missing statementHandle".into()))?
        .to_string();
    Ok((handle, v.get("statementStatusUrl").and_then(Value::as_str).map(String::from)))
}

fn parse_data_matrix(val: &Value) -> Result<Vec<Vec<Option<String>>>, ConnectorError> {
    let Some(rows_arr) = val.get("data").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    rows_arr
        .iter()
        .map(|r| {
            let cells = r
                .as_array()
                .ok_or_else(|| ConnectorError::Protocol("Snowflake data row is not a JSON array".into()))?;
            Ok(cells
                .iter()
                .map(|c| match c {
                    Value::Null => None,
                    Value::String(s) => Some(s.clone()),
                    other => Some(other.to_string()),
                })
                .collect())
        })
        .collect()
}

pub(crate) fn parse_partition_data(body: &[u8]) -> Result<Vec<Vec<Option<String>>>, ConnectorError> {
    let v: Value = serde_json::from_slice(body)
        .map_err(|e| ConnectorError::Protocol(format!("invalid Snowflake partition JSON: {e}")))?;
    parse_data_matrix(&v)
}

pub(crate) fn parse_statement_result(body: &[u8]) -> Result<StatementResult, ConnectorError> {
    let v: Value = serde_json::from_slice(body)
        .map_err(|e| ConnectorError::Protocol(format!("invalid Snowflake statement JSON: {e}")))?;
    let statement_handle = v.get("statementHandle").and_then(Value::as_str).unwrap_or_default().to_string();
    let data = parse_data_matrix(&v)?;
    let meta = v.get("resultSetMetaData");
    let num_rows = meta.and_then(|m| m.get("numRows")).and_then(Value::as_u64).unwrap_or(data.len() as u64);
    let partition_row_counts: Vec<u64> = meta
        .and_then(|m| m.get("partitionInfo"))
        .and_then(Value::as_array)
        .map(|arr| arr.iter().map(|p| p.get("rowCount").and_then(Value::as_u64).unwrap_or(0)).collect())
        .unwrap_or_default();
    let total_partitions = if !partition_row_counts.is_empty() {
        partition_row_counts.len()
    } else if !data.is_empty() {
        1
    } else {
        0
    };
    let columns = meta
        .and_then(|m| m.get("rowType"))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .map(|c| SnowflakeColumnMeta {
                    name: c.get("name").and_then(Value::as_str).unwrap_or_default().to_string(),
                    sf_type: c.get("type").and_then(Value::as_str).unwrap_or("text").to_string(),
                    nullable: c.get("nullable").and_then(Value::as_bool).unwrap_or(true),
                    precision: c.get("precision").and_then(Value::as_u64).and_then(|x| u8::try_from(x).ok()),
                    scale: c.get("scale").and_then(Value::as_i64).and_then(|x| i8::try_from(x).ok()),
                    length: c.get("length").and_then(Value::as_u64).and_then(|x| u32::try_from(x).ok()),
                })
                .collect()
        })
        .unwrap_or_default();
    let sv = v.get("stats");
    let stat = |k| sv.and_then(|s| s.get(k)).and_then(Value::as_u64).unwrap_or(0);
    let stats = StatementStats {
        num_rows_inserted: stat("numRowsInserted"),
        num_rows_updated: stat("numRowsUpdated"),
        num_rows_deleted: stat("numRowsDeleted"),
        num_duplicate_rows_updated: stat("numDuplicateRowsUpdated"),
    };
    Ok(StatementResult { statement_handle, num_rows, total_partitions, partition_row_counts, columns, data, stats })
}

pub(crate) fn snowflake_http_error(ctx: &str, resp: &HttpResponse, jwt: &str) -> ConnectorError {
    let detail = serde_json::from_slice::<Value>(&resp.body)
        .ok()
        .map(|v| {
            let msg = sanitize_http_error_snippet(v.get("message").and_then(Value::as_str).unwrap_or("").as_bytes(), &[jwt]);
            format!(
                "code={} sqlState={} message={msg}",
                v.get("code").and_then(Value::as_str).unwrap_or(""),
                v.get("sqlState").and_then(Value::as_str).unwrap_or(""),
            )
        })
        .unwrap_or_else(|| sanitize_http_error_snippet(&resp.body, &[jwt]));
    if resp.status >= 500 || matches!(resp.status, 401 | 403 | 429) {
        ConnectorError::Transport(format!("Snowflake {ctx} failed HTTP {}: {detail}", resp.status))
    } else {
        ConnectorError::Protocol(format!("Snowflake {ctx} failed HTTP {}: {detail}", resp.status))
    }
}
