//! StarRocks / Doris Stream-Load 2PC transactional committer (`Idle -> Prepared -> PreCommitted -> Committed | Aborted`).
//!
//! Enforces deterministic table-scoped labels `deltaring_p{pipeline_id}_t{table_ord}_e{epoch_id}`
//! so multiple tables targeting the same OLAP database never collide labels.

use arrow_array::RecordBatch;
use deltaring_connector::deterministic_txn_label;

use crate::error::LakehouseError;

/// Builds the deterministic, table-scoped StarRocks/Doris 2PC transaction label.
#[inline]
pub fn starrocks_txn_label(pipeline_id: u32, table_ord: u32, epoch_id: u64) -> String {
    deterministic_txn_label(pipeline_id, table_ord, epoch_id)
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum StarRocksTxnState {
    Idle,
    Prepared,
    PreCommitted,
    Committed,
    Aborted,
}

impl StarRocksTxnState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "Idle",
            Self::Prepared => "Prepared",
            Self::PreCommitted => "PreCommitted",
            Self::Committed => "Committed",
            Self::Aborted => "Aborted",
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum BeginTxnResponse {
    Started { txn_id: i64 },
    AlreadyCommitted,
    ExistingUncommitted { txn_id: i64 },
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum BeginEpochOutcome {
    Started { txn_id: i64 },
    AlreadyCommitted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StarRocksCommitReceipt {
    pub label: String,
    pub txn_id: Option<i64>,
    pub epoch_id: u64,
    pub rows_loaded: u64,
    pub skipped_duplicate: bool,
}

pub trait StarRocksTransport {
    fn begin(&mut self, label: &str) -> Result<BeginTxnResponse, LakehouseError>;
    fn load(&mut self, label: &str, txn_id: i64, batch: &RecordBatch) -> Result<u64, LakehouseError>;
    fn pre_commit(&mut self, label: &str, txn_id: i64) -> Result<(), LakehouseError>;
    fn commit(&mut self, label: &str, txn_id: i64) -> Result<(), LakehouseError>;
    fn abort(&mut self, label: &str, txn_id: Option<i64>) -> Result<(), LakehouseError>;
    fn set_dialect(&mut self, _dialect: crate::olap::OlapDialect) {}
}

#[derive(Debug)]
pub struct StarRocks2PcCommitter<T: StarRocksTransport> {
    pipeline_id: u32,
    table_ord: u32,
    transport: T,
    state: StarRocksTxnState,
    active_label: Option<String>,
    active_txn_id: Option<i64>,
    active_epoch_id: Option<u64>,
    active_rows_loaded: u64,
    committed_epochs: u64,
    aborted_txns: u64,
    skipped_duplicate_epochs: u64,
}

impl<T: StarRocksTransport> StarRocks2PcCommitter<T> {
    pub fn new(pipeline_id: u32, transport: T) -> Self {
        Self::new_for_table(pipeline_id, 1, transport)
    }

    pub fn new_for_table(pipeline_id: u32, table_ord: u32, transport: T) -> Self {
        Self {
            pipeline_id,
            table_ord,
            transport,
            state: StarRocksTxnState::Idle,
            active_label: None,
            active_txn_id: None,
            active_epoch_id: None,
            active_rows_loaded: 0,
            committed_epochs: 0,
            aborted_txns: 0,
            skipped_duplicate_epochs: 0,
        }
    }

    pub fn with_table_ord(mut self, table_ord: u32) -> Self {
        self.table_ord = table_ord;
        self
    }

    pub fn set_table_ord(&mut self, table_ord: u32) {
        self.table_ord = table_ord;
    }

    pub fn table_ord(&self) -> u32 { self.table_ord }
    pub fn state(&self) -> StarRocksTxnState { self.state }
    pub fn active_label(&self) -> Option<&str> { self.active_label.as_deref() }
    pub fn active_txn_id(&self) -> Option<i64> { self.active_txn_id }
    pub fn committed_epochs(&self) -> u64 { self.committed_epochs }
    pub fn aborted_txns(&self) -> u64 { self.aborted_txns }
    pub fn skipped_duplicate_epochs(&self) -> u64 { self.skipped_duplicate_epochs }
    pub fn transport(&self) -> &T { &self.transport }
    pub fn transport_mut(&mut self) -> &mut T { &mut self.transport }

    pub fn recover_uncommitted_labels(&mut self, labels: &[String]) -> Result<usize, LakehouseError> {
        let mut aborted = 0usize;
        for label in labels {
            self.transport.abort(label, None)?;
            self.aborted_txns = self.aborted_txns.saturating_add(1);
            aborted += 1;
        }
        self.state = StarRocksTxnState::Idle;
        self.active_label = None;
        self.active_txn_id = None;
        self.active_epoch_id = None;
        self.active_rows_loaded = 0;
        Ok(aborted)
    }

    pub fn begin_epoch(&mut self, epoch_id: u64) -> Result<BeginEpochOutcome, LakehouseError> {
        let label = starrocks_txn_label(self.pipeline_id, self.table_ord, epoch_id);
        self.begin_epoch_with_label(&label, epoch_id)
    }

    pub fn begin_epoch_with_label(
        &mut self,
        label: &str,
        epoch_id: u64,
    ) -> Result<BeginEpochOutcome, LakehouseError> {
        if !matches!(
            self.state,
            StarRocksTxnState::Idle | StarRocksTxnState::Committed | StarRocksTxnState::Aborted
        ) {
            return Err(LakehouseError::InvalidTxnTransition {
                state: self.state.as_str(),
                action: "begin_epoch",
            });
        }
        let resp = match self.transport.begin(label)? {
            BeginTxnResponse::ExistingUncommitted { txn_id } => {
                self.transport.abort(label, (txn_id > 0).then_some(txn_id))?;
                self.aborted_txns = self.aborted_txns.saturating_add(1);
                match self.transport.begin(label)? {
                    BeginTxnResponse::ExistingUncommitted { txn_id: again } => {
                        return Err(LakehouseError::Transport(format!(
                            "label '{label}' remained uncommitted (txn {again}) after abort retry"
                        )));
                    }
                    other => other,
                }
            }
            other => other,
        };

        match resp {
            BeginTxnResponse::Started { txn_id } => {
                self.state = StarRocksTxnState::Prepared;
                self.active_label = Some(label.to_string());
                self.active_txn_id = Some(txn_id);
                self.active_epoch_id = Some(epoch_id);
                self.active_rows_loaded = 0;
                Ok(BeginEpochOutcome::Started { txn_id })
            }
            BeginTxnResponse::AlreadyCommitted => {
                self.state = StarRocksTxnState::Committed;
                self.active_label = Some(label.to_string());
                self.active_txn_id = None;
                self.active_epoch_id = Some(epoch_id);
                self.active_rows_loaded = 0;
                self.skipped_duplicate_epochs = self.skipped_duplicate_epochs.saturating_add(1);
                Ok(BeginEpochOutcome::AlreadyCommitted)
            }
            BeginTxnResponse::ExistingUncommitted { .. } => unreachable!(),
        }
    }

    /// Commits a pre-committed `(label, txn_id)` pair either in-session (`PreCommitted`) or
    /// during post-crash checkpoint recovery when a fresh committer starts in `Idle`.
    pub fn commit_prepared_label(&mut self, label: &str, txn_id: i64) -> Result<(), LakehouseError> {
        if self.state == StarRocksTxnState::PreCommitted
            && self.active_label.as_deref() == Some(label)
        {
            return self.commit();
        }
        self.transport.commit(label, txn_id)?;
        self.state = StarRocksTxnState::Committed;
        self.active_label = Some(label.to_string());
        self.active_txn_id = Some(txn_id);
        self.committed_epochs = self.committed_epochs.saturating_add(1);
        Ok(())
    }

    pub fn abort_label(&mut self, label: &str, txn_id: Option<i64>) -> Result<(), LakehouseError> {
        if matches!(self.state, StarRocksTxnState::Prepared | StarRocksTxnState::PreCommitted)
            && self.active_label.as_deref() == Some(label)
        {
            return self.abort();
        }
        self.transport.abort(label, txn_id)?;
        self.aborted_txns = self.aborted_txns.saturating_add(1);
        Ok(())
    }

    pub fn load_batch(&mut self, batch: &RecordBatch) -> Result<u64, LakehouseError> {
        if self.state != StarRocksTxnState::Prepared {
            return Err(LakehouseError::InvalidTxnTransition {
                state: self.state.as_str(),
                action: "load_batch",
            });
        }
        let label = self.active_label.as_deref().expect("prepared label");
        let txn_id = self.active_txn_id.expect("prepared txn_id");
        let loaded = self.transport.load(label, txn_id, batch)?;
        self.active_rows_loaded = self.active_rows_loaded.saturating_add(loaded);
        Ok(loaded)
    }

    pub fn pre_commit(&mut self) -> Result<(), LakehouseError> {
        if self.state != StarRocksTxnState::Prepared {
            return Err(LakehouseError::InvalidTxnTransition {
                state: self.state.as_str(),
                action: "pre_commit",
            });
        }
        let label = self.active_label.as_deref().expect("prepared label");
        let txn_id = self.active_txn_id.expect("prepared txn_id");
        self.transport.pre_commit(label, txn_id)?;
        self.state = StarRocksTxnState::PreCommitted;
        Ok(())
    }

    pub fn commit(&mut self) -> Result<(), LakehouseError> {
        if self.state != StarRocksTxnState::PreCommitted {
            return Err(LakehouseError::InvalidTxnTransition {
                state: self.state.as_str(),
                action: "commit",
            });
        }
        let label = self.active_label.as_deref().expect("pre-committed label");
        let txn_id = self.active_txn_id.expect("pre-committed txn_id");
        self.transport.commit(label, txn_id)?;
        self.state = StarRocksTxnState::Committed;
        self.committed_epochs = self.committed_epochs.saturating_add(1);
        Ok(())
    }

    pub fn abort(&mut self) -> Result<(), LakehouseError> {
        if !matches!(self.state, StarRocksTxnState::Prepared | StarRocksTxnState::PreCommitted) {
            return Err(LakehouseError::InvalidTxnTransition {
                state: self.state.as_str(),
                action: "abort",
            });
        }
        let label = self.active_label.take().expect("active label");
        let txn_id = self.active_txn_id.take();
        self.state = StarRocksTxnState::Aborted;
        self.active_epoch_id = None;
        self.active_rows_loaded = 0;
        self.aborted_txns = self.aborted_txns.saturating_add(1);
        self.transport.abort(&label, txn_id)
    }

    pub(crate) fn abort_or_force_reset(&mut self, primary: LakehouseError) -> LakehouseError {
        match self.abort() {
            Ok(()) => primary,
            Err(abort_err) => {
                self.state = StarRocksTxnState::Aborted;
                self.active_txn_id = None;
                self.active_label = None;
                self.active_epoch_id = None;
                self.active_rows_loaded = 0;
                LakehouseError::Transport(format!("{primary}; StarRocks abort failed: {abort_err}"))
            }
        }
    }

    pub fn commit_epoch_batches(
        &mut self,
        epoch_id: u64,
        batches: &[RecordBatch],
    ) -> Result<StarRocksCommitReceipt, LakehouseError> {
        let label = starrocks_txn_label(self.pipeline_id, self.table_ord, epoch_id);
        if self.state == StarRocksTxnState::PreCommitted && self.active_epoch_id == Some(epoch_id) {
            let txn_id = self.active_txn_id;
            let rows_loaded = self.active_rows_loaded;
            self.commit()?;
            return Ok(StarRocksCommitReceipt {
                label,
                txn_id,
                epoch_id,
                rows_loaded,
                skipped_duplicate: false,
            });
        }
        if batches.iter().all(|b| b.num_rows() == 0) {
            if !matches!(
                self.state,
                StarRocksTxnState::Idle | StarRocksTxnState::Committed | StarRocksTxnState::Aborted
            ) {
                return Err(LakehouseError::InvalidTxnTransition {
                    state: self.state.as_str(),
                    action: "begin_epoch",
                });
            }
            return Ok(StarRocksCommitReceipt {
                label,
                txn_id: None,
                epoch_id,
                rows_loaded: 0,
                skipped_duplicate: false,
            });
        }
        let txn_id = match self.begin_epoch(epoch_id)? {
            BeginEpochOutcome::AlreadyCommitted => {
                return Ok(StarRocksCommitReceipt {
                    label,
                    txn_id: None,
                    epoch_id,
                    rows_loaded: 0,
                    skipped_duplicate: true,
                });
            }
            BeginEpochOutcome::Started { txn_id } => txn_id,
        };

        for batch in batches.iter().filter(|b| b.num_rows() > 0) {
            if let Err(e) = self.load_batch(batch) {
                return Err(self.abort_or_force_reset(e));
            }
        }
        if let Err(e) = self.pre_commit() {
            return Err(self.abort_or_force_reset(e));
        }
        self.commit()?;

        Ok(StarRocksCommitReceipt {
            label,
            txn_id: Some(txn_id),
            epoch_id,
            rows_loaded: self.active_rows_loaded,
            skipped_duplicate: false,
        })
    }
}
