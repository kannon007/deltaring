//! Fault-Injecting Transactional Sink (`SimFaultSink`) Wrapping Real `SyncIcebergTransactionalSink`
//! for S3 DST (`T5.9`).
//!
//! Supports both `TwoPhase` and `AtomicCas` commit modes and injects:
//! - transient `prepare_epoch` disconnects,
//! - transient `commit_epoch` pre-commit disconnects,
//! - **post-commit dropped ACKs** (commits to Iceberg, then returns a transient error so the
//!   runner must recover idempotently without duplicating rows!),
//! - permanent per-table `PreflightRejected` errors for quarantine isolation tests.

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use deltaring_connector::{
    CommitGuarantee, ConnectorError, PreparedToken, SinkCapabilities, SinkReceipt, SinkSchemaAdmin,
    SinkWriteOp, TableId, TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode,
};
use deltaring_connectors::lakehouse::SyncIcebergTransactionalSink;

use crate::dst::sim_rng::SimRng;

#[derive(Clone, Debug, Default)]
pub struct SinkFaultProfile {
    pub as_two_phase: bool,
    pub prepare_fail_pct: u8,
    pub commit_pre_fail_pct: u8,
    pub commit_post_drop_ack_pct: u8,
    pub permanent_fail: bool,
}

#[derive(Debug, Default)]
pub struct SimFaultBudget {
    pub remaining_transient: AtomicUsize,
    pub prepare_fails: AtomicUsize,
    pub commit_pre_fails: AtomicUsize,
    pub commit_post_drops: AtomicUsize,
}

impl SimFaultBudget {
    pub fn new(max_transient: usize) -> Self {
        Self {
            remaining_transient: AtomicUsize::new(max_transient),
            ..Self::default()
        }
    }

    fn try_consume_transient(&self) -> bool {
        let mut cur = self.remaining_transient.load(Ordering::Acquire);
        while cur > 0 {
            match self.remaining_transient.compare_exchange_weak(
                cur,
                cur - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(next) => cur = next,
            }
        }
        false
    }
}

pub struct SimFaultSink {
    table_id: TableId,
    inner: Arc<Mutex<SyncIcebergTransactionalSink>>,
    profile: SinkFaultProfile,
    rng: Arc<Mutex<SimRng>>,
    budget: Arc<SimFaultBudget>,
}

impl SimFaultSink {
    pub fn new(
        inner: SyncIcebergTransactionalSink,
        profile: SinkFaultProfile,
        rng: Arc<Mutex<SimRng>>,
        budget: Arc<SimFaultBudget>,
    ) -> Self {
        let table_id = TransactionalTableSink::table_id(&inner).clone();
        Self { table_id, inner: Arc::new(Mutex::new(inner)), profile, rng, budget }
    }

    pub fn new_shared(
        table_id: TableId,
        inner: Arc<Mutex<SyncIcebergTransactionalSink>>,
        profile: SinkFaultProfile,
        rng: Arc<Mutex<SimRng>>,
        budget: Arc<SimFaultBudget>,
    ) -> Self {
        Self { table_id, inner, profile, rng, budget }
    }

    fn eff_caps(&self) -> SinkCapabilities {
        let mut c = SinkSchemaAdmin::capabilities(&*self.inner.lock().unwrap());
        if self.profile.as_two_phase {
            c.commit_guarantee = CommitGuarantee::TwoPhase;
        }
        c
    }

    fn roll_pct(&self, pct: u8) -> bool {
        if pct == 0 {
            return false;
        }
        self.rng.lock().unwrap().chance_pct(pct)
    }
}

impl SinkSchemaAdmin for SimFaultSink {
    fn capabilities(&self) -> SinkCapabilities {
        self.eff_caps()
    }

    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        self.inner.lock().unwrap().inspect_table(table)
    }

    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        self.inner.lock().unwrap().apply_plan(table, plan)
    }
}

impl TransactionalTableSink for SimFaultSink {
    fn capabilities(&self) -> SinkCapabilities {
        self.eff_caps()
    }

    fn table_id(&self) -> &TableId {
        &self.table_id
    }

    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        self.inner.lock().unwrap().begin_epoch(txn_label, epoch_id, mode)
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        self.inner.lock().unwrap().write_op(op)
    }

    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        if self.profile.permanent_fail {
            return Err(ConnectorError::PreflightRejected(format!(
                "sim permanent fault on {}",
                self.table_id.qualified_name()
            )));
        }
        if self.roll_pct(self.profile.prepare_fail_pct) && self.budget.try_consume_transient() {
            self.budget.prepare_fails.fetch_add(1, Ordering::Relaxed);
            return Err(ConnectorError::Transport("sim transient prepare_epoch disconnect".into()));
        }
        self.inner.lock().unwrap().prepare_epoch(txn_label, epoch_id)
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        if self.roll_pct(self.profile.commit_pre_fail_pct) && self.budget.try_consume_transient() {
            self.budget.commit_pre_fails.fetch_add(1, Ordering::Relaxed);
            return Err(ConnectorError::Transport("sim transient commit_epoch pre-commit disconnect".into()));
        }
        let receipt = self.inner.lock().unwrap().commit_epoch(token)?;
        if self.roll_pct(self.profile.commit_post_drop_ack_pct) && self.budget.try_consume_transient() {
            self.budget.commit_post_drops.fetch_add(1, Ordering::Relaxed);
            return Err(ConnectorError::Transport("sim commit succeeded but ack lost".into()));
        }
        Ok(receipt)
    }

    fn abort_by_label(&mut self, txn_label: &str, token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.inner.lock().unwrap().abort_by_label(txn_label, token)
    }
}
