//! Pure Safe-Rust PostgreSQL v3 Wire Gateway & Shared Control-Plane Catalog (`deltaring-gateway`).

pub mod catalog;
pub mod codec;
#[cfg(feature = "pg-server")]
pub mod server;
pub mod sql_ast;

use std::collections::HashMap;

pub const MAX_NAMED_STATEMENTS: usize = 256;
pub const MAX_NAMED_PORTALS: usize = 256;

pub use catalog::{
    backpressure_schema, iron_ledgers_schema, pipelines_schema, BackpressureCatalogRow,
    CatalogError, CatalogLimits, CatalogQueryResult, ControlPlaneCatalog, LedgerCatalogRow,
    PipelineDescriptor, PipelineStatus,
};
pub use codec::{
    decode_frontend_message, decode_startup_or_ssl, encode_bind_complete, encode_close_complete,
    encode_command_complete, encode_data_rows, encode_data_rows_slice, encode_empty_query,
    encode_error_response, encode_no_data, encode_parameter_description, encode_parse_complete,
    encode_portal_suspended, encode_ready_for_query, encode_row_description, encode_ssl_reject,
    encode_startup_ok, PgFrontendMessage, PgStartupPacket, PgWireError, MAX_PG_FRAME_BYTES,
    PG_PROTOCOL_V3, PG_SERVER_VERSION, PG_SSL_REQUEST_CODE,
};

#[derive(Clone, Debug)]
struct PreparedStmt {
    query: String,
    param_types: Vec<i32>,
}

#[derive(Clone, Debug)]
struct PortalState {
    query: String,
    cached: Option<CatalogQueryResult>,
    cursor_offset: usize,
    completed_tag: Option<String>,
}

/// Synchronous PG v3 Simple + Extended Query protocol state machine (zero `tokio`).
#[derive(Debug, Default)]
pub struct PgWireSession {
    statements: HashMap<String, PreparedStmt>,
    portals: HashMap<String, PortalState>,
    in_error: bool,
}

impl PgWireSession {
    pub fn new() -> Self { Self::default() }

    /// Handles one decoded frontend message, appending PG v3 response frames to `out`.
    /// Returns `true` when the client sent `Terminate ('X')` and the connection should close.
    pub fn handle_message(
        &mut self,
        msg: PgFrontendMessage,
        catalog: &ControlPlaneCatalog,
        out: &mut Vec<u8>,
    ) -> bool {
        match msg {
            PgFrontendMessage::Terminate => return true,
            PgFrontendMessage::Sync => {
                self.in_error = false;
                self.portals.clear();
                encode_ready_for_query(b'I', out);
                return false;
            }
            PgFrontendMessage::Flush => return false,
            PgFrontendMessage::Query(sql) => {
                self.in_error = false;
                self.portals.clear();
                self.exec_simple_query(&sql, catalog, out);
                encode_ready_for_query(b'I', out);
                return false;
            }
            other => {
                if self.in_error {
                    return false;
                }
                self.handle_extended(other, catalog, out);
            }
        }
        false
    }

    fn exec_simple_query(&self, sql: &str, catalog: &ControlPlaneCatalog, out: &mut Vec<u8>) {
        match catalog.execute_sql(sql) {
            Ok(res) if res.command_tag.is_empty() && res.batch.is_none() => encode_empty_query(out),
            Ok(res) => {
                if let Some(ref batch) = res.batch {
                    encode_row_description(batch.schema().as_ref(), out);
                    encode_data_rows(batch, out);
                }
                encode_command_complete(&res.command_tag, out);
            }
            Err(err) => encode_error_response(err.sqlstate(), &err.to_string(), out),
        }
    }

    fn handle_extended(&mut self, msg: PgFrontendMessage, catalog: &ControlPlaneCatalog, out: &mut Vec<u8>) {
        match msg {
            PgFrontendMessage::Parse { statement, query, param_types } => {
                if !statement.is_empty() && !self.statements.contains_key(&statement) {
                    let named = self.statements.keys().filter(|k| !k.is_empty()).count();
                    if named >= MAX_NAMED_STATEMENTS {
                        self.fail_extended("54000", "prepared statement limit exceeded", out);
                        return;
                    }
                }
                if let Err(err) = catalog.schema_for_query(&query) {
                    self.fail_extended(err.sqlstate(), &err.to_string(), out);
                    return;
                }
                self.statements.insert(statement, PreparedStmt { query, param_types });
                encode_parse_complete(out);
            }
            PgFrontendMessage::Bind { portal, statement, params: _ } => {
                let Some(stmt) = self.statements.get(&statement) else {
                    self.fail_extended("26000", &format!("prepared statement not found: {statement}"), out);
                    return;
                };
                if !portal.is_empty() && !self.portals.contains_key(&portal) {
                    let named = self.portals.keys().filter(|k| !k.is_empty()).count();
                    if named >= MAX_NAMED_PORTALS {
                        self.fail_extended("54000", "portal limit exceeded", out);
                        return;
                    }
                }
                self.portals.insert(portal, PortalState {
                    query: stmt.query.clone(),
                    cached: None,
                    cursor_offset: 0,
                    completed_tag: None,
                });
                encode_bind_complete(out);
            }
            PgFrontendMessage::Describe { kind, name } => {
                let query = if kind == b'S' {
                    let Some(stmt) = self.statements.get(&name) else {
                        self.fail_extended("26000", &format!("prepared statement not found: {name}"), out);
                        return;
                    };
                    encode_parameter_description(&stmt.param_types, out);
                    stmt.query.as_str()
                } else {
                    let Some(portal) = self.portals.get(&name) else {
                        self.fail_extended("34000", &format!("portal not found: {name}"), out);
                        return;
                    };
                    portal.query.as_str()
                };
                match catalog.schema_for_query(query) {
                    Ok(Some(schema)) => encode_row_description(schema.as_ref(), out),
                    Ok(None) => encode_no_data(out),
                    Err(err) => self.fail_extended(err.sqlstate(), &err.to_string(), out),
                }
            }
            PgFrontendMessage::Execute { portal, max_rows } => {
                let Some(pstate) = self.portals.get_mut(&portal) else {
                    self.fail_extended("34000", &format!("portal not found: {portal}"), out);
                    return;
                };
                if let Some(ref tag) = pstate.completed_tag {
                    if tag.is_empty() { encode_empty_query(out); }
                    else { encode_command_complete(tag, out); }
                    return;
                }
                if pstate.cached.is_none() {
                    match catalog.execute_sql(&pstate.query) {
                        Ok(res) => { pstate.cached = Some(res); pstate.cursor_offset = 0; }
                        Err(err) => { self.fail_extended(err.sqlstate(), &err.to_string(), out); return; }
                    }
                }
                let res = pstate.cached.as_ref().expect("cached just populated");
                if res.command_tag.is_empty() && res.batch.is_none() {
                    encode_empty_query(out);
                    pstate.completed_tag = Some(String::new());
                    pstate.cached = None;
                    pstate.cursor_offset = 0;
                    return;
                }
                if let Some(ref batch) = res.batch {
                    let total = batch.num_rows();
                    let remaining = total.saturating_sub(pstate.cursor_offset);
                    if max_rows > 0 && remaining > (max_rows as usize) {
                        let count = max_rows as usize;
                        encode_data_rows_slice(batch, pstate.cursor_offset, count, out);
                        pstate.cursor_offset += count;
                        encode_portal_suspended(out);
                        return;
                    }
                    encode_data_rows_slice(batch, pstate.cursor_offset, remaining, out);
                }
                encode_command_complete(&res.command_tag, out);
                pstate.completed_tag = Some(res.command_tag.clone());
                pstate.cached = None;
                pstate.cursor_offset = 0;
            }
            PgFrontendMessage::Close { kind, name } => {
                if kind == b'S' { self.statements.remove(&name); }
                else { self.portals.remove(&name); }
                encode_close_complete(out);
            }
            PgFrontendMessage::Query(_) | PgFrontendMessage::Flush | PgFrontendMessage::Sync | PgFrontendMessage::Terminate => {}
        }
    }

    fn fail_extended(&mut self, sqlstate: &str, message: &str, out: &mut Vec<u8>) {
        self.in_error = true;
        encode_error_response(sqlstate, message, out);
    }
}
