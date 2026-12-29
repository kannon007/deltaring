use crate::error::CoreError;

/// Epoch-level conservation ledger ("Iron Ledger" invariant).
///
/// Enforces at every `EpochBarrier`:
/// `source_rows + synthesized_rows == sink_committed_rows + filtered_rows + aux_dlq_rows`.
///
/// For 1-to-1 and pure filter pipelines `synthesized_rows == 0`. For stateful DBSP operators
/// (retraction amplification `-1` rows and watermark-emitted window rows), `synthesized_rows`
/// explicitly accounts for legitimately generated rows so `sink_committed_rows` always equals
/// the true physical row count committed to downstream sinks.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct EpochIronLedger {
    pub epoch_id: u64,
    pub source_rows: u64,
    pub synthesized_rows: u64,
    pub sink_committed_rows: u64,
    pub filtered_rows: u64,
    pub aux_dlq_rows: u64,
    /// Fixed-point scaled, `z_weight`-signed checksum (`z_weight * round(val * 1_000_000)`)
    /// over tracked monetary/metric columns (skipping `NULL` and non-finite entries).
    pub numeric_checksum: i128,
}

impl EpochIronLedger {
    #[inline]
    pub const fn new(epoch_id: u64) -> Self {
        Self {
            epoch_id,
            source_rows: 0,
            synthesized_rows: 0,
            sink_committed_rows: 0,
            filtered_rows: 0,
            aux_dlq_rows: 0,
            numeric_checksum: 0,
        }
    }

    #[inline]
    pub const fn expected_rows(&self) -> u64 {
        self.source_rows.saturating_add(self.synthesized_rows)
    }

    #[inline]
    pub const fn accounted_rows(&self) -> u64 {
        self.sink_committed_rows
            .saturating_add(self.filtered_rows)
            .saturating_add(self.aux_dlq_rows)
    }

    #[inline]
    pub const fn is_balanced(&self) -> bool {
        (self.source_rows as u128) + (self.synthesized_rows as u128)
            == (self.sink_committed_rows as u128)
                + (self.filtered_rows as u128)
                + (self.aux_dlq_rows as u128)
    }

    #[inline]
    pub const fn verify(&self) -> Result<(), CoreError> {
        if !self.is_balanced() {
            return Err(CoreError::IronLedgerImbalance {
                epoch_id: self.epoch_id,
                source_rows: self.source_rows,
                synthesized_rows: self.synthesized_rows,
                accounted_rows: self.accounted_rows(),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ledger_balanced_with_synthesized_rows() {
        let ledger = EpochIronLedger {
            epoch_id: 7,
            source_rows: 100,
            synthesized_rows: 25,
            sink_committed_rows: 90,
            filtered_rows: 30,
            aux_dlq_rows: 5,
            numeric_checksum: 0,
        };
        assert!(ledger.is_balanced());
        assert!(ledger.verify().is_ok());
    }

    #[test]
    fn ledger_imbalanced_returns_error() {
        let ledger = EpochIronLedger {
            epoch_id: 9,
            source_rows: 100,
            synthesized_rows: 10,
            sink_committed_rows: 100,
            filtered_rows: 5,
            aux_dlq_rows: 4,
            numeric_checksum: 0,
        };
        assert!(!ledger.is_balanced());
        assert!(matches!(
            ledger.verify(),
            Err(CoreError::IronLedgerImbalance {
                epoch_id: 9,
                source_rows: 100,
                synthesized_rows: 10,
                accounted_rows: 109,
            })
        ));
    }

    #[test]
    fn ledger_u64_max_double_overflow_never_false_balances() {
        // Both sides saturate to u64::MAX under saturating_add, but exact u128 sums differ!
        let ledger = EpochIronLedger {
            epoch_id: 42,
            source_rows: u64::MAX,
            synthesized_rows: 10,
            sink_committed_rows: u64::MAX,
            filtered_rows: 10,
            aux_dlq_rows: 1,
            numeric_checksum: 0,
        };
        assert_eq!(ledger.expected_rows(), u64::MAX);
        assert_eq!(ledger.accounted_rows(), u64::MAX);
        assert!(!ledger.is_balanced());
        assert!(matches!(
            ledger.verify(),
            Err(CoreError::IronLedgerImbalance { epoch_id: 42, .. })
        ));
    }
}
