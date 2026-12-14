//! Synchronous microkernel operator trait (`OperatorCartridge`), deterministic evaluation
//! context (`EvalContext`), and per-operator local iron-ledger conservation checks.

use deltaring_core::{CartridgeContract, CoreError, DeltaBatch};
use deltaring_state::VNodeState;

/// Strictly deterministic evaluation context passed to synchronous ring operators.
///
/// Physical wall-clock (`SystemTime::now` / `Instant::now`) is absent by design:
/// operators observe event time solely via `watermark_ts`.
#[derive(Copy, Clone, Debug)]
pub struct EvalContext {
    pub epoch_id: u64,
    pub watermark_ts: i64,
    pub filtered_rows: u64,
    /// Legitimate additional rows synthesized by stateful operators (DBSP `-1` retraction
    /// amplification rows and watermark-emitted window aggregate rows).
    pub synthesized_rows: u64,
}

/// Lifetime-free synchronous microkernel operator trait (`#[cartridge]` target).
pub trait OperatorCartridge: Send {
    fn contract(&self) -> CartridgeContract;

    fn resolved_columns(&self) -> (Vec<String>, Vec<String>) {
        let c = self.contract();
        (
            c.read_columns.iter().map(|s| (*s).to_string()).collect(),
            c.write_columns.iter().map(|s| (*s).to_string()).collect(),
        )
    }

    /// Opt-in flag enabling full-tuple intra-batch DBSP `+1/-1` cancellation before `process`.
    ///
    /// Defaults to `false` so physical micro-batch boundaries (`batch=64` vs `batch=16,384`)
    /// never alter physical row counts on standard stream-batch deterministic pipelines.
    fn enable_intra_batch_zset_cancel(&self) -> bool {
        false
    }

    /// Returns structural state schema fingerprint for stateful operators so startup upgrade
    /// preflight can validate checkpoint compatibility before restoring state. Stateless operators
    /// return `None`.
    fn state_schema_signature(
        &self,
    ) -> Option<crate::checkpoint_manifest::OperatorStateSchema> {
        None
    }

    fn process(
        &mut self,
        ctx: &mut EvalContext,
        batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError>;

    /// Invoked on `FrameKind::WatermarkHeartbeat` so event-time stateful operators
    /// can flush zero, one, or multiple closed window batches without waiting for `Data` frames.
    ///
    /// Returning `Ok(Vec::new())` allocates zero heap bytes on the idle fast path.
    fn on_watermark(
        &mut self,
        _ctx: &mut EvalContext,
        _watermark_ts: i64,
        _vnode_id: u16,
        _state: &mut VNodeState,
    ) -> Result<Vec<DeltaBatch>, CoreError> {
        Ok(Vec::new())
    }
}

fn conservation_err(
    op: &dyn OperatorCartridge,
    rows_in: u64,
    synthesized_delta: u64,
    rows_out: u64,
    filtered_delta: u64,
    dirty_in: u64,
    dirty_out: u64,
) -> CoreError {
    CoreError::OperatorConservationViolated {
        operator: op.contract().name,
        rows_in,
        synthesized_delta,
        rows_out,
        filtered_delta,
        dirty_in,
        dirty_out,
    }
}

/// Enforces the per-operator local conservation identity around every `op.process` call:
/// `rows_in + d_synth == rows_out + d_filt` and `dirty_out >= dirty_in`.
#[inline]
pub(crate) fn run_checked_process(
    op: &mut dyn OperatorCartridge,
    ctx: &mut EvalContext,
    batch: DeltaBatch,
    state: &mut VNodeState,
) -> Result<DeltaBatch, CoreError> {
    let (rows_in, dirty_in) = (batch.num_rows() as u64, batch.dlq_count() as u64);
    let (filt_0, synth_0) = (ctx.filtered_rows, ctx.synthesized_rows);
    let out = op.process(ctx, batch, state)?;
    let (rows_out, dirty_out) = (out.num_rows() as u64, out.dlq_count() as u64);
    let (Some(d_filt), Some(d_synth)) = (
        ctx.filtered_rows.checked_sub(filt_0),
        ctx.synthesized_rows.checked_sub(synth_0),
    ) else {
        return Err(conservation_err(op, rows_in, 0, rows_out, 0, dirty_in, dirty_out));
    };
    if dirty_out < dirty_in || rows_in.saturating_add(d_synth) != rows_out.saturating_add(d_filt) {
        return Err(conservation_err(op, rows_in, d_synth, rows_out, d_filt, dirty_in, dirty_out));
    }
    Ok(out)
}

/// Enforces the per-operator local conservation identity around every `op.on_watermark` call:
/// `d_synth == emitted_rows + d_filt`.
#[inline]
pub(crate) fn run_checked_watermark(
    op: &mut dyn OperatorCartridge,
    ctx: &mut EvalContext,
    watermark_ts: i64,
    vnode_id: u16,
    state: &mut VNodeState,
) -> Result<Vec<DeltaBatch>, CoreError> {
    let (filt_0, synth_0) = (ctx.filtered_rows, ctx.synthesized_rows);
    let emitted = op.on_watermark(ctx, watermark_ts, vnode_id, state)?;
    let emitted_rows: u64 = emitted.iter().map(|b| b.num_rows() as u64).sum();
    let (Some(d_filt), Some(d_synth)) = (
        ctx.filtered_rows.checked_sub(filt_0),
        ctx.synthesized_rows.checked_sub(synth_0),
    ) else {
        return Err(conservation_err(op, 0, 0, emitted_rows, 0, 0, 0));
    };
    if d_synth != emitted_rows.saturating_add(d_filt) {
        return Err(conservation_err(op, 0, d_synth, emitted_rows, d_filt, 0, 0));
    }
    Ok(emitted)
}
