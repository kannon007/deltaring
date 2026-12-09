//! Arrow Flight SQL control-plane query routing backed by `ControlPlaneCatalog`.

use std::pin::Pin;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::sql::{Any, CommandStatementQuery, TicketStatementQuery};
use arrow_flight::{FlightData, FlightDescriptor, FlightEndpoint, FlightInfo, Ticket};
use arrow_schema::Schema;
use bytes::Bytes;
use futures::{stream, Stream, TryStreamExt};
use prost::Message;
use tonic::Status;

use crate::pgwire_srv::{CatalogError, ControlPlaneCatalog};

pub const TICKET_SQL_PREFIX: &[u8] = b"deltaring:sql:";

pub type FlightDataStream =
    Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send + 'static>>;

pub(super) fn catalog_err_to_status(err: CatalogError) -> Status {
    match err {
        CatalogError::AlreadyExists(m) => Status::already_exists(m),
        CatalogError::NotFound(m) => Status::not_found(m),
        CatalogError::InvalidStatement(m) => Status::invalid_argument(m),
        CatalogError::UnsupportedQuery(m) => Status::unimplemented(m),
        CatalogError::LimitExceeded(m) => Status::resource_exhausted(m),
        CatalogError::Core(e) => Status::internal(e.to_string()),
    }
}

/// Encodes a SQL statement as a Flight SQL `CommandStatementQuery` wrapped in `FlightDescriptor::cmd`.
pub fn encode_flight_sql_query_descriptor(sql: &str) -> Result<FlightDescriptor, Status> {
    let cmd = CommandStatementQuery {
        query: sql.to_owned(),
        transaction_id: None,
    };
    let any = Any::pack(&cmd).map_err(|e| Status::internal(format!("pack CommandStatementQuery: {e}")))?;
    Ok(FlightDescriptor::new_cmd(any.encode_to_vec()))
}

/// Encodes a SQL statement as a Flight SQL `TicketStatementQuery` wrapped in `Ticket`.
pub fn encode_flight_sql_ticket(sql: &str) -> Result<Ticket, Status> {
    let ticket = TicketStatementQuery {
        statement_handle: Bytes::from(sql.as_bytes().to_vec()),
    };
    let any = Any::pack(&ticket).map_err(|e| Status::internal(format!("pack TicketStatementQuery: {e}")))?;
    Ok(Ticket::new(any.encode_to_vec()))
}

const FLIGHT_SQL_TYPE_PREFIX: &[u8] = b"type.googleapis.com/arrow.flight.protocol.sql.";

fn looks_like_flight_sql_any(bytes: &[u8]) -> bool {
    if bytes.first().copied() != Some(0x0a) {
        return false;
    }
    let mut len: usize = 0;
    let mut shift: u32 = 0;
    let mut idx = 1usize;
    while idx < bytes.len() && shift < usize::BITS {
        let b = bytes[idx];
        idx += 1;
        len |= ((b & 0x7f) as usize) << shift;
        if (b & 0x80) == 0 {
            return idx
                .checked_add(len)
                .is_some_and(|end| end <= bytes.len() && bytes[idx..end].starts_with(FLIGHT_SQL_TYPE_PREFIX));
        }
        shift += 7;
    }
    false
}

/// Decodes a SQL query from Flight SQL `Any` (`CommandStatementQuery` / `TicketStatementQuery`),
/// `deltaring:sql:<sql>`, or raw UTF-8 SQL bytes.
///
/// Exact protobuf `type_url` checks run before any raw UTF-8 fallback so ASCII SQL can never
/// be mis-decoded as a protobuf `Any` message.
pub fn decode_flight_sql_query(cmd_bytes: &[u8]) -> Result<String, Status> {
    if let Some(rest) = cmd_bytes.strip_prefix(TICKET_SQL_PREFIX) {
        let sql = std::str::from_utf8(rest)
            .map_err(|_| Status::invalid_argument("non-UTF8 deltaring:sql ticket"))?
            .trim();
        if sql.is_empty() {
            return Err(Status::invalid_argument("empty deltaring:sql ticket"));
        }
        return Ok(sql.to_owned());
    }

    if looks_like_flight_sql_any(cmd_bytes) {
        let any = Any::decode(cmd_bytes)
            .map_err(|e| Status::invalid_argument(format!("invalid Flight SQL Any: {e}")))?;
        if any.encoded_len() != cmd_bytes.len() {
            return Err(Status::invalid_argument("trailing bytes in Flight SQL Any"));
        }
        if any.is::<CommandStatementQuery>() {
            let cmd = any
                .unpack::<CommandStatementQuery>()
                .map_err(|e| Status::invalid_argument(format!("unpack CommandStatementQuery: {e}")))?
                .ok_or_else(|| Status::invalid_argument("empty CommandStatementQuery"))?;
            let sql = cmd.query.trim();
            if sql.is_empty() {
                return Err(Status::invalid_argument("empty CommandStatementQuery SQL"));
            }
            return Ok(sql.to_owned());
        }
        if any.is::<TicketStatementQuery>() {
            let t = any
                .unpack::<TicketStatementQuery>()
                .map_err(|e| Status::invalid_argument(format!("unpack TicketStatementQuery: {e}")))?
                .ok_or_else(|| Status::invalid_argument("empty TicketStatementQuery"))?;
            let sql = String::from_utf8(t.statement_handle.to_vec())
                .map_err(|_| Status::invalid_argument("non-UTF8 TicketStatementQuery handle"))?;
            let sql = sql.trim();
            if sql.is_empty() {
                return Err(Status::invalid_argument("empty TicketStatementQuery SQL"));
            }
            return Ok(sql.to_owned());
        }
        return Err(Status::unimplemented(format!(
            "unsupported Flight SQL message: {}",
            any.type_url
        )));
    }

    let raw = std::str::from_utf8(cmd_bytes)
        .map_err(|_| Status::invalid_argument("invalid Flight SQL command bytes"))?
        .trim();
    if raw.is_empty() {
        return Err(Status::invalid_argument("empty Flight SQL command"));
    }
    Ok(raw.to_owned())
}

/// Strictly read-only Flight SQL `get_flight_info`: resolves schema without executing DDL mutations.
pub fn handle_get_flight_info(
    catalog: &ControlPlaneCatalog,
    descriptor: FlightDescriptor,
) -> Result<FlightInfo, Status> {
    let sql = decode_flight_sql_query(&descriptor.cmd)?;
    let schema = catalog
        .schema_for_query(&sql)
        .map_err(catalog_err_to_status)?
        .unwrap_or_else(|| Arc::new(Schema::empty()));
    let ticket = encode_flight_sql_ticket(&sql)?;
    let info = FlightInfo::new()
        .try_with_schema(schema.as_ref())
        .map_err(|e| Status::internal(format!("encode FlightInfo schema: {e}")))?
        .with_descriptor(descriptor)
        .with_endpoint(FlightEndpoint::new().with_ticket(ticket))
        .with_total_records(-1)
        .with_total_bytes(-1);
    Ok(info)
}

/// Executes a Flight SQL ticket against `ControlPlaneCatalog` and streams the resulting
/// Arrow `RecordBatch` via `FlightDataEncoderBuilder`.
pub fn handle_do_get(
    catalog: &ControlPlaneCatalog,
    ticket: Ticket,
) -> Result<FlightDataStream, Status> {
    let sql = decode_flight_sql_query(&ticket.ticket)?;
    let res = catalog.execute_sql(&sql).map_err(catalog_err_to_status)?;
    let (schema, batches) = match res.batch {
        Some(batch) => (batch.schema(), vec![Ok(batch)]),
        None => {
            let empty_schema = Arc::new(Schema::empty());
            let empty_batch = RecordBatch::new_empty(Arc::clone(&empty_schema));
            (empty_schema, vec![Ok(empty_batch)])
        }
    };
    let flight_stream = FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .build(stream::iter(batches))
        .map_err(Status::from);
    Ok(Box::pin(flight_stream))
}
