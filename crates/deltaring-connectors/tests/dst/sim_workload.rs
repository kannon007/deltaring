//! Deterministic Multi-Table Workload Generator & Rewind-Capable `SimCdcSource` (`T5.9`).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::{
    CdcEvent, ChangelogBatch, ConnectorError, CursorFence, MultiplexedCdcStream, OpaqueCursor,
    TableId,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};

use crate::dst::sim_rng::SimRng;

pub fn dst_trade_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]))
}

pub fn dst_vwap_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
        Field::new("vwap_factor", DataType::Float64, false),
    ]))
}

#[derive(Clone)]
pub struct SimCdcRecord {
    pub table: TableId,
    pub lsn: u64,
    pub batch: ChangelogBatch,
}

/// Generates a deterministic interleaved multi-table CDC stream with upserts, same-key updates,
/// and optional Z-set deletions (`-1` weights).
pub fn generate_workload(
    rng: &mut SimRng,
    table_ids: &[TableId],
    rounds: usize,
    rows_per_batch: usize,
    allow_deletes: bool,
) -> Vec<SimCdcRecord> {
    let mut records = Vec::with_capacity(table_ids.len() * rounds);
    let mut lsn = 10u64;
    let schema = dst_trade_schema();
    let key_space = (rows_per_batch * 2).max(16) as i64;
    let mut live: Vec<BTreeMap<i64, (String, f64, f64)>> =
        (0..table_ids.len()).map(|_| BTreeMap::new()).collect();

    for r in 0..rounds {
        // Shuffle table emission order deterministically per round.
        let mut order: Vec<usize> = (0..table_ids.len()).collect();
        for i in (1..order.len()).rev() {
            let j = rng.gen_range(i + 1);
            order.swap(i, j);
        }
        for ti in order {
            let tid = &table_ids[ti];
            let mut ids = Vec::with_capacity(rows_per_batch * 2);
            let mut syms = Vec::with_capacity(rows_per_batch * 2);
            let mut prices = Vec::with_capacity(rows_per_batch * 2);
            let mut vols = Vec::with_capacity(rows_per_batch * 2);
            let mut weights = Vec::with_capacity(rows_per_batch * 2);

            for row in 0..rows_per_batch {
                if allow_deletes {
                    let id = (rng.next_u64() % (key_space as u64)) as i64 + 1;
                    let sym_id = (id % 8) + 1;
                    let new_sym = format!("SYM_{sym_id:02}");
                    let new_price = 100.0 + ((rng.next_u64() % 400) as f64) * 0.25;
                    let new_vol = 1.0 + ((rng.next_u64() % 50) as f64);
                    if let Some((old_sym, old_px, old_vol)) = live[ti].remove(&id) {
                        // Emit exact Z-set before-image (-1) for both DELETE and UPDATE.
                        ids.push(id);
                        syms.push(old_sym);
                        prices.push(old_px);
                        vols.push(old_vol);
                        weights.push(-1);
                        if !(r > 0 && rng.chance_pct(30)) {
                            // UPDATE: follow retraction with new after-image (+1).
                            ids.push(id);
                            syms.push(new_sym.clone());
                            prices.push(new_price);
                            vols.push(new_vol);
                            weights.push(1);
                            live[ti].insert(id, (new_sym, new_price, new_vol));
                        }
                    } else {
                        // INSERT: fresh live key (+1).
                        ids.push(id);
                        syms.push(new_sym.clone());
                        prices.push(new_price);
                        vols.push(new_vol);
                        weights.push(1);
                        live[ti].insert(id, (new_sym, new_price, new_vol));
                    }
                } else {
                    let id = (r * rows_per_batch + row) as i64 + 1;
                    let sym_id = (id % 8) + 1;
                    let price = 100.0 + ((rng.next_u64() % 400) as f64) * 0.25;
                    let vol = 1.0 + ((rng.next_u64() % 50) as f64);
                    ids.push(id);
                    syms.push(format!("SYM_{sym_id:02}"));
                    prices.push(price);
                    vols.push(vol);
                    weights.push(1);
                }
            }

            let num_rows = ids.len() as u32;
            let rb = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(StringViewArray::from_iter_values(syms.iter().map(String::as_str))),
                    Arc::new(Float64Array::from(prices)),
                    Arc::new(Float64Array::from(vols)),
                ],
            )
            .expect("dst batch");
            let env = FrameEnvelope::new_data(
                1,
                (ti + 1) as u32,
                0,
                (r + 1) as u64,
                ((r + 1) * 1_000) as i64,
                1,
                num_rows,
            );
            let z = allow_deletes.then(|| ScalarBuffer::from(weights));
            let batch = ChangelogBatch::from_deltaring(
                DeltaBatch::try_new(env, rb, None, z).expect("dst delta"),
            );
            records.push(SimCdcRecord { table: tid.clone(), lsn, batch });
            lsn += 1;
        }
    }
    records
}

/// Virtual CDC stream supporting deterministic transient disconnects and post-restart cursor rewind.
pub struct SimCdcSource {
    records: Arc<Vec<SimCdcRecord>>,
    pos: usize,
    acked_lsn: u64,
    rng: SimRng,
    disconnect_pct: u8,
    remaining_disconnects: usize,
    pub injected_disconnects: usize,
}

impl SimCdcSource {
    pub fn new(
        records: Arc<Vec<SimCdcRecord>>,
        resume_after_lsn: u64,
        rewind_events: usize,
        disconnect_pct: u8,
        max_disconnects: usize,
        rng: SimRng,
    ) -> Self {
        let base_pos = records
            .iter()
            .position(|r| r.lsn > resume_after_lsn)
            .unwrap_or(records.len());
        let pos = base_pos.saturating_sub(rewind_events);
        Self {
            records,
            pos,
            acked_lsn: resume_after_lsn,
            rng,
            disconnect_pct,
            remaining_disconnects: max_disconnects,
            injected_disconnects: 0,
        }
    }

    pub fn is_exhausted(&self) -> bool {
        self.pos >= self.records.len()
    }
}

impl MultiplexedCdcStream for SimCdcSource {
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if self.pos >= self.records.len() {
            return Ok(None);
        }
        if self.remaining_disconnects > 0 && self.rng.chance_pct(self.disconnect_pct) {
            self.remaining_disconnects -= 1;
            self.injected_disconnects += 1;
            return Err(ConnectorError::Transport("sim cdc transient disconnect".into()));
        }
        let rec = &self.records[self.pos];
        self.pos += 1;
        Ok(Some(CdcEvent::Data {
            table: rec.table.clone(),
            cursor: OpaqueCursor::from_u64(rec.lsn),
            xid: None,
            batch: rec.batch.clone(),
        }))
    }

    fn ack_cursor(&mut self, cursor: &OpaqueCursor) -> Result<(), ConnectorError> {
        if let Some(v) = cursor.to_u64() {
            self.acked_lsn = self.acked_lsn.max(v);
        }
        Ok(())
    }

    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark {
            cursor: OpaqueCursor::from_u64(self.acked_lsn),
        })
    }
}
