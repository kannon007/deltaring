//! Snowflake SQL REST API v2 Wire Response Parsing & Error Formatting (`snowflake::client_wire`).

#![forbid(unsafe_code)]

use deltaring_connector::ConnectorError;
use serde::Deserialize;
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

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct AsyncHandleRaw {
    statement_handle: Option<String>,
    statement_status_url: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct PartitionInfoRaw {
    row_count: Option<u64>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct ColumnMetaRaw {
    name: Option<String>,
    #[serde(rename = "type")]
    sf_type: Option<String>,
    nullable: Option<bool>,
    precision: Option<u64>,
    scale: Option<i64>,
    length: Option<u64>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct ResultSetMetaRaw {
    num_rows: Option<u64>,
    partition_info: Option<Vec<PartitionInfoRaw>>,
    row_type: Option<Vec<ColumnMetaRaw>>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct StatsRaw {
    num_rows_inserted: Option<u64>,
    num_rows_updated: Option<u64>,
    num_rows_deleted: Option<u64>,
    num_duplicate_rows_updated: Option<u64>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct StatementRaw {
    statement_handle: Option<String>,
    result_set_meta_data: Option<ResultSetMetaRaw>,
    data: Option<Vec<Vec<Value>>>,
    stats: Option<StatsRaw>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct ErrorRaw {
    code: Option<String>,
    sql_state: Option<String>,
    message: Option<String>,
}

pub(crate) fn parse_async_handle(body: &[u8]) -> Result<(String, Option<String>), ConnectorError> {
    let raw: AsyncHandleRaw = serde_json::from_slice(body)
        .map_err(|e| ConnectorError::Protocol(format!("invalid Snowflake 202 JSON: {e}")))?;
    let handle = raw
        .statement_handle
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ConnectorError::Protocol("Snowflake 202 response missing statementHandle".into()))?;
    Ok((handle, raw.statement_status_url))
}

fn convert_data_matrix(rows: Option<Vec<Vec<Value>>>) -> Vec<Vec<Option<String>>> {
    rows.unwrap_or_default()
        .into_iter()
        .map(|cells| {
            cells
                .into_iter()
                .map(|c| match c {
                    Value::Null => None,
                    Value::String(s) => Some(s),
                    other => Some(other.to_string()),
                })
                .collect()
        })
        .collect()
}

pub(crate) fn parse_partition_data(body: &[u8]) -> Result<Vec<Vec<Option<String>>>, ConnectorError> {
    let raw: StatementRaw = serde_json::from_slice(body)
        .map_err(|e| ConnectorError::Protocol(format!("invalid Snowflake partition JSON: {e}")))?;
    Ok(convert_data_matrix(raw.data))
}

pub(crate) fn parse_statement_result(body: &[u8]) -> Result<StatementResult, ConnectorError> {
    let raw: StatementRaw = serde_json::from_slice(body)
        .map_err(|e| ConnectorError::Protocol(format!("invalid Snowflake statement JSON: {e}")))?;
    let statement_handle = raw.statement_handle.unwrap_or_default();
    let data = convert_data_matrix(raw.data);
    let meta = raw.result_set_meta_data.unwrap_or_default();
    let num_rows = meta.num_rows.unwrap_or(data.len() as u64);
    let partition_row_counts: Vec<u64> = meta
        .partition_info
        .unwrap_or_default()
        .into_iter()
        .map(|p| p.row_count.unwrap_or(0))
        .collect();
    let total_partitions = if !partition_row_counts.is_empty() {
        partition_row_counts.len()
    } else if !data.is_empty() {
        1
    } else {
        0
    };
    let columns = meta
        .row_type
        .unwrap_or_default()
        .into_iter()
        .map(|c| SnowflakeColumnMeta {
            name: c.name.unwrap_or_default(),
            sf_type: c.sf_type.unwrap_or_else(|| "text".to_string()),
            nullable: c.nullable.unwrap_or(true),
            precision: c.precision.and_then(|x| u8::try_from(x).ok()),
            scale: c.scale.and_then(|x| i8::try_from(x).ok()),
            length: c.length.and_then(|x| u32::try_from(x).ok()),
        })
        .collect();
    let sv = raw.stats.unwrap_or_default();
    let stats = StatementStats {
        num_rows_inserted: sv.num_rows_inserted.unwrap_or(0),
        num_rows_updated: sv.num_rows_updated.unwrap_or(0),
        num_rows_deleted: sv.num_rows_deleted.unwrap_or(0),
        num_duplicate_rows_updated: sv.num_duplicate_rows_updated.unwrap_or(0),
    };
    Ok(StatementResult { statement_handle, num_rows, total_partitions, partition_row_counts, columns, data, stats })
}

pub(crate) fn snowflake_http_error(ctx: &str, resp: &HttpResponse, jwt: &str) -> ConnectorError {
    let detail = serde_json::from_slice::<ErrorRaw>(&resp.body)
        .ok()
        .map(|e| {
            let msg = sanitize_http_error_snippet(e.message.as_deref().unwrap_or("").as_bytes(), &[jwt]);
            format!(
                "code={} sqlState={} message={msg}",
                e.code.as_deref().unwrap_or(""),
                e.sql_state.as_deref().unwrap_or(""),
            )
        })
        .unwrap_or_else(|| sanitize_http_error_snippet(&resp.body, &[jwt]));
    if resp.status >= 500 || matches!(resp.status, 401 | 403 | 429) {
        ConnectorError::Transport(format!("Snowflake {ctx} failed HTTP {}: {detail}", resp.status))
    } else {
        ConnectorError::Protocol(format!("Snowflake {ctx} failed HTTP {}: {detail}", resp.status))
    }
}
