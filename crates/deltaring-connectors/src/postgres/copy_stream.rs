//! True Streaming PostgreSQL `COPY ... TO STDOUT` Split Iterator (`postgres::copy_stream`).
//!
//! Pulls `CopyData ('d')` frames incrementally inside `Iterator::next()` instead of buffering
//! an entire split in RAM, optionally scatters vnodes batch-by-batch, commits the short
//! `REPEATABLE READ READ ONLY` transaction on exhaustion, and drains/rolls back safely on `Drop`.

#![forbid(unsafe_code)]

use std::collections::VecDeque;

use deltaring_connector::{ConnectorError, TableId};
use deltaring_core::DeltaBatch;

use crate::pg_wal::adapter_keyless::{extract_pg_pk_row, format_typed_pg_literal};
use crate::pg_wal::auth::parse_pg_error_fields;
use crate::pg_wal::catalog::DiscoveredPgTable;
use crate::pg_wal::cloud_compat::query_rows_soft;
use crate::pg_wal::pg_fast_snapshot::{
    select_copy_format, CopyDecoder, FastSnapshotRangeConfig, PgCopyFormat,
};
use crate::pg_wal::pgoutput::PgColumn;
use crate::pg_wal::query_wire::PgQueryClient;
use crate::pg_wal::sink_ddl::quote_pg_ident;
use crate::pg_wal::vnode_scatter::scatter_batch_by_key_columns;
use crate::pg_wal::wire::PgWalError;

fn proto_err(e: impl ToString) -> ConnectorError {
    ConnectorError::Protocol(e.to_string())
}

fn build_where_copy_sql(
    table: &DiscoveredPgTable,
    where_clause: Option<&str>,
    fmt: PgCopyFormat,
) -> Result<String, ConnectorError> {
    if table.columns.is_empty() {
        return Err(proto_err("cannot build COPY SQL for table with no columns"));
    }
    let cols_sql = table.columns.iter().map(|c| quote_pg_ident(&c.name)).collect::<Result<Vec<_>, _>>().map_err(proto_err)?.join(", ");
    let fqn = format!("{}.{}", quote_pg_ident(&table.namespace).map_err(proto_err)?, quote_pg_ident(&table.name).map_err(proto_err)?);
    let fmt_str = match fmt { PgCopyFormat::Binary => "binary", PgCopyFormat::Text => "text" };
    Ok(match where_clause.filter(|w| !w.trim().is_empty()) {
        Some(wh) => format!("COPY (SELECT {cols_sql} FROM {fqn} WHERE {wh}) TO STDOUT (FORMAT {fmt_str})"),
        None => format!("COPY (SELECT {cols_sql} FROM {fqn}) TO STDOUT (FORMAT {fmt_str})"),
    })
}

pub(crate) fn probe_single_pk_max(
    client: &mut PgQueryClient,
    table: &TableId,
    pk_col: &PgColumn,
    lower_excl: Option<&str>,
) -> Result<Option<String>, ConnectorError> {
    let q_pk = quote_pg_ident(&pk_col.name).map_err(proto_err)?;
    let fqn = format!("{}.{}", quote_pg_ident(&table.namespace).map_err(proto_err)?, quote_pg_ident(&table.name).map_err(proto_err)?);
    let where_sql = lower_excl
        .map(|lo| format!(" WHERE {q_pk} > {}", format_typed_pg_literal(lo, pk_col)))
        .unwrap_or_default();
    let max_sql = format!(
        "SELECT ({q_pk})::text AS \"_dr_pk_max\" FROM {fqn}{where_sql} ORDER BY {fqn}.{q_pk} DESC LIMIT 1"
    );
    Ok(query_rows_soft(client, &max_sql)
        .map_err(proto_err)?
        .and_then(|r| r.rows.into_iter().next())
        .and_then(|row| extract_pg_pk_row(&row).ok())
        .and_then(|mut v| (v.len() == 1).then(|| v.pop().unwrap())))
}

pub(crate) struct PgRangeCopyIter<'a> {
    client: &'a mut PgQueryClient,
    decoder: CopyDecoder,
    frame_buf: Vec<u8>,
    pending: VecDeque<DeltaBatch>,
    pipeline_id: u32,
    table_id: u32,
    epoch_id: u64,
    watermark_ts: i64,
    scatter_pks: Option<Vec<String>>,
    pg_err: Option<String>,
    copy_done: bool,
    tx_open: bool,
    finished: bool,
}

impl<'a> PgRangeCopyIter<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start_where(
        client: &'a mut PgQueryClient,
        table: &DiscoveredPgTable,
        where_clause: Option<&str>,
        cfg: &FastSnapshotRangeConfig,
        pipeline_id: u32,
        table_id: u32,
        epoch_id: u64,
        watermark_ts: i64,
        scatter_pks: Option<Vec<String>>,
        in_open_tx: bool,
    ) -> Result<Self, ConnectorError> {
        if client.is_closed() {
            return Err(proto_err("PgQueryClient is already closed"));
        }
        let fmt = select_copy_format(table, cfg.force_text);
        let sql = build_where_copy_sql(table, where_clause, fmt)?;
        if sql.as_bytes().contains(&0) {
            return Err(proto_err("COPY SQL must not contain NUL bytes"));
        }
        let decoder = CopyDecoder::new(table, fmt, cfg);

        if !in_open_tx {
            client
                .execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                .map_err(proto_err)?;
        }
        if let Err(e) = client.send_cstr_frame(b'Q', &sql) {
            if !in_open_tx && !client.is_closed() {
                let _ = client.execute("ROLLBACK");
            }
            return Err(proto_err(e));
        }

        let mut frame_buf = Vec::with_capacity(64 * 1024);
        let mut pre_err: Option<String> = None;
        loop {
            let tag = match client.read_backend_frame_into(&mut frame_buf) {
                Ok(t) => t,
                Err(e) => return Err(proto_err(e)),
            };
            match tag {
                b'H' if pre_err.is_none() => break,
                b'E' => {
                    if pre_err.is_none() {
                        pre_err = Some(parse_pg_error_fields(&frame_buf));
                    }
                }
                b'N' | b'S' | b'A' | b'I' | b'C' => {}
                b'Z' => {
                    client.set_tx_status(frame_buf.first().copied().unwrap_or(b'I'));
                    if !in_open_tx && !client.is_closed() {
                        let _ = client.execute("ROLLBACK");
                    }
                    let msg = pre_err.unwrap_or_else(|| "COPY OUT terminated without CopyOutResponse".into());
                    return Err(proto_err(format!("PostgreSQL COPY OUT error: {msg}")));
                }
                other => {
                    client.mark_closed();
                    return Err(proto_err(format!("unexpected backend tag 0x{other:02x} awaiting CopyOutResponse")));
                }
            }
        }

        Ok(Self {
            client,
            decoder,
            frame_buf,
            pending: VecDeque::new(),
            pipeline_id,
            table_id,
            epoch_id,
            watermark_ts,
            scatter_pks,
            pg_err: None,
            copy_done: false,
            tx_open: !in_open_tx,
            finished: false,
        })
    }

    fn push_decoded(&mut self, raw: Vec<DeltaBatch>) -> Result<(), ConnectorError> {
        let key_refs: Option<Vec<&str>> = self
            .scatter_pks
            .as_ref()
            .map(|pks| pks.iter().map(String::as_str).collect());
        for mut batch in raw {
            batch.envelope.pipeline_id = self.pipeline_id;
            batch.envelope.table_id = self.table_id;
            batch.envelope.epoch_id = self.epoch_id;
            batch.envelope.watermark_ts = self.watermark_ts;
            if let Some(ref keys) = key_refs {
                let parts = scatter_batch_by_key_columns(batch, keys, self.table_id).map_err(proto_err)?;
                self.pending.extend(parts);
            } else {
                self.pending.push_back(batch);
            }
        }
        Ok(())
    }

    fn drain_copy_to_ready(&mut self) {
        if self.copy_done || self.client.is_closed() {
            self.copy_done = true;
            return;
        }
        loop {
            match self.client.read_backend_frame_into(&mut self.frame_buf) {
                Ok(b'Z') => {
                    self.client.set_tx_status(self.frame_buf.first().copied().unwrap_or(b'I'));
                    self.copy_done = true;
                    break;
                }
                Ok(b'd' | b'c' | b'C' | b'N' | b'S' | b'A' | b'I' | b'E') => {}
                Ok(_) | Err(_) => {
                    self.client.mark_closed();
                    self.copy_done = true;
                    self.tx_open = false;
                    break;
                }
            }
        }
    }

    fn rollback_if_open(&mut self) {
        if self.tx_open && !self.client.is_closed() {
            self.tx_open = false;
            let _ = self.client.execute("ROLLBACK");
        } else {
            self.tx_open = false;
        }
    }

    fn fail_stream(&mut self, err: ConnectorError) -> Option<Result<DeltaBatch, ConnectorError>> {
        self.finished = true;
        self.drain_copy_to_ready();
        self.rollback_if_open();
        Some(Err(err))
    }

    fn feed_and_collect(&mut self, raw: &mut Vec<DeltaBatch>) -> Result<(), PgWalError> {
        self.decoder.feed_chunk(&self.frame_buf, raw)
    }
}

impl Iterator for PgRangeCopyIter<'_> {
    type Item = Result<DeltaBatch, ConnectorError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(batch) = self.pending.pop_front() {
                return Some(Ok(batch));
            }
            if self.finished {
                return None;
            }
            let tag = match self.client.read_backend_frame_into(&mut self.frame_buf) {
                Ok(t) => t,
                Err(e) => {
                    self.copy_done = true;
                    self.tx_open = false;
                    self.finished = true;
                    return Some(Err(proto_err(e)));
                }
            };
            match tag {
                b'd' => {
                    if self.pg_err.is_none() {
                        let mut raw = Vec::new();
                        if let Err(e) = self.feed_and_collect(&mut raw) {
                            return self.fail_stream(proto_err(e));
                        }
                        if !raw.is_empty() {
                            if let Err(e) = self.push_decoded(raw) {
                                return self.fail_stream(e);
                            }
                        }
                    }
                }
                b'c' | b'C' | b'N' | b'S' | b'A' | b'I' => {}
                b'E' => {
                    if self.pg_err.is_none() {
                        self.pg_err = Some(parse_pg_error_fields(&self.frame_buf));
                    }
                }
                b'Z' => {
                    self.client.set_tx_status(self.frame_buf.first().copied().unwrap_or(b'I'));
                    self.copy_done = true;
                    if let Some(err) = self.pg_err.take() {
                        self.finished = true;
                        self.rollback_if_open();
                        return Some(Err(proto_err(format!("PostgreSQL COPY OUT error: {err}"))));
                    }
                    let mut raw = Vec::new();
                    if let Err(e) = self.decoder.finish(&mut raw) {
                        self.finished = true;
                        self.rollback_if_open();
                        return Some(Err(proto_err(e)));
                    }
                    if let Err(e) = self.push_decoded(raw) {
                        self.finished = true;
                        self.rollback_if_open();
                        return Some(Err(e));
                    }
                    let should_commit = self.tx_open;
                    self.tx_open = false;
                    self.finished = true;
                    if should_commit {
                        if let Err(e) = self.client.execute("COMMIT") {
                            if !self.client.is_closed() {
                                let _ = self.client.execute("ROLLBACK");
                            }
                            return Some(Err(proto_err(e)));
                        }
                    }
                }
                other => {
                    self.client.mark_closed();
                    self.copy_done = true;
                    self.tx_open = false;
                    self.finished = true;
                    return Some(Err(proto_err(format!("unexpected backend tag 0x{other:02x} during COPY OUT"))));
                }
            }
        }
    }
}

impl Drop for PgRangeCopyIter<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.drain_copy_to_ready();
            self.rollback_if_open();
        }
    }
}
