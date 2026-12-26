//! Framing-invariant ClickHouse chunk preparation & single-endpoint HTTP dispatch
//! (`clickhouse::sink_dispatch`).

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arrow_array::RecordBatch;
use deltaring_connector::TableId;

use crate::clickhouse::stream_ingest::{
    build_insert_arrow_stream_sql, enqueue_wire_batches, ClickHouseStreamIngester,
};
use crate::clickhouse::{ClickHouseEngine, ClickHouseHttpClient};
use crate::error::LakehouseError;

#[derive(Debug)]
pub(crate) struct PreparedChunk {
    pub(crate) query: String,
    pub(crate) rows: u64,
    pub(crate) body: Option<Vec<u8>>, // None => zero-copy in ingester.ipc_buf()
    pub(crate) delivered: AtomicBool,
}

/// Encodes `batches` into framing-invariant canonical ArrowStream [`PreparedChunk`]s respecting
/// both `target_batch_rows` and `target_batch_bytes`. Releases raw `RecordBatch` memory before
/// returning and keeps the final chunk zero-copy inside `ingester.ipc_buf()`.
pub(crate) fn prepare_canonical_chunks(
    ingester: &mut ClickHouseStreamIngester,
    table_id: &TableId,
    batches: Vec<RecordBatch>,
) -> Result<Vec<PreparedChunk>, LakehouseError> {
    let mut wire_q = enqueue_wire_batches(&batches)?;
    drop(batches);
    let mut chunks = Vec::new();
    while let Some((wire_schema, encoded_rows)) = ingester.encode_next_canonical_chunk(&mut wire_q)? {
        let has_more = wire_q.iter().any(|(b, _)| b.num_rows() > 0);
        if encoded_rows > 0 {
            let query = build_insert_arrow_stream_sql(
                &table_id.namespace,
                &table_id.name,
                wire_schema.as_ref(),
            )
            .inspect_err(|_| ingester.reset_buf())?;
            let body = if has_more {
                Some(ingester.ipc_buf().to_vec())
            } else {
                None
            };
            if has_more {
                ingester.reset_buf();
            }
            chunks.push(PreparedChunk {
                query,
                rows: encoded_rows as u64,
                body,
                delivered: AtomicBool::new(false),
            });
            if !has_more {
                break;
            }
        } else {
            ingester.reset_buf();
        }
    }
    if chunks.is_empty() {
        ingester.reset_buf();
    }
    Ok(chunks)
}

pub(crate) fn send_chunk(
    cli: &ClickHouseHttpClient,
    lbl: &str,
    idx: usize,
    c: &PreparedChunk,
    ipc: &[u8],
    supports_dedup_token: bool,
) -> Result<u64, LakehouseError> {
    let suf = (idx > 0).then(|| format!("{lbl}_s{idx}"));
    let mut params = vec![("query", c.query.as_str()), ("insert_deduplicate", "1")];
    if supports_dedup_token {
        params.push(("insert_deduplication_token", suf.as_deref().unwrap_or(lbl)));
    }
    cli.post_single_endpoint(
        &params,
        "application/octet-stream",
        c.body.as_deref().unwrap_or(ipc),
    )?;
    Ok(c.rows)
}

/// Uploads prepared chunks strictly sequentially for single-chunk epochs and `CollapsingMergeTree`
/// (preserving `-1/+1` order), and with bounded 4-worker concurrency for other engines.
pub(crate) fn dispatch_prepared_chunks(
    client: &ClickHouseHttpClient,
    engine: &ClickHouseEngine,
    txn_label: &str,
    chunks: &[PreparedChunk],
    ipc_buf: &[u8],
    supports_dedup_token: bool,
) -> Result<(), LakehouseError> {
    let sequential =
        chunks.len() <= 1 || matches!(engine, ClickHouseEngine::CollapsingMergeTree { .. });
    if sequential {
        for (i, c) in chunks.iter().enumerate() {
            if c.delivered.load(Ordering::Acquire) {
                continue;
            }
            send_chunk(client, txn_label, i, c, ipc_buf, supports_dedup_token)?;
            c.delivered.store(true, Ordering::Release);
        }
        return Ok(());
    }
    let (next, cancel) = (AtomicUsize::new(0), AtomicBool::new(false));
    std::thread::scope(|s| {
        let hs: Vec<_> = (0..chunks.len().min(4))
            .map(|_| {
                let (cli, cs, nxt, cnl) = (client.clone(), chunks, &next, &cancel);
                s.spawn(move || -> Result<(), LakehouseError> {
                    while !cnl.load(Ordering::Acquire) {
                        let i = nxt.fetch_add(1, Ordering::Relaxed);
                        let Some(c) = cs.get(i) else {
                            return Ok(());
                        };
                        if c.delivered.load(Ordering::Acquire) {
                            continue;
                        }
                        match send_chunk(&cli, txn_label, i, c, ipc_buf, supports_dedup_token) {
                            Ok(_) => c.delivered.store(true, Ordering::Release),
                            Err(e) => {
                                cnl.store(true, Ordering::Release);
                                return Err(e);
                            }
                        }
                    }
                    Ok(())
                })
            })
            .collect();
        let mut first_err: Option<LakehouseError> = None;
        for h in hs {
            let r = h.join().unwrap_or_else(|_| {
                Err(LakehouseError::Transport("clickhouse chunk thread panicked".into()))
            });
            if let Err(e) = r {
                first_err.get_or_insert(e);
            }
        }
        first_err.map_or(Ok(()), Err)
    })
}
