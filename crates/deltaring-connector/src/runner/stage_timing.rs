//! Per-Stage Runner Wall-Clock Timing & Profiling Breakdown (`deltaring-connector::runner::stage_timing`).
//!
//! Strictly lives in L2 `deltaring-connector::runner` (NEVER inside deterministic `deltaring-ring`).
//! Tracks the 7 pipeline stages per table and job-wide for `status.json`, `/metrics`, and S0 profiling.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Accumulated wall-clock microseconds across the 7 pipeline stages.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageTimingMicros {
    /// Stage 1: source CDC poll/decode + VOQ ingest.
    #[serde(default)]
    pub source_decode_us: u64,
    /// Stage 2: VOQ segment dequeue & spilled-commit pumping.
    #[serde(default)]
    pub voq_dequeue_us: u64,
    /// Stage 3: Ring transform & staged ring snapshot.
    #[serde(default)]
    pub ring_compute_us: u64,
    /// Stage 4: Epoch alignment, 3-path lowering & payload hash.
    #[serde(default)]
    pub lowering_us: u64,
    /// Stage 5: C1 VNode fingerprint staging & numeric checksums.
    #[serde(default)]
    pub fingerprint_us: u64,
    /// Stage 6: Sink `begin_epoch` + encode/write ops + `prepare_epoch`.
    #[serde(default)]
    pub sink_prepare_us: u64,
    /// Stage 7: DLQ persist, `sync_manifest.json` save, `commit_epoch`, staged publish & source ACK.
    #[serde(default)]
    pub commit_ack_us: u64,
    /// Total timed table epochs accumulated into this counter.
    #[serde(default)]
    pub epochs_timed: u64,
}

impl StageTimingMicros {
    #[inline]
    pub fn saturating_add_assign(&mut self, other: &Self) {
        self.source_decode_us = self.source_decode_us.saturating_add(other.source_decode_us);
        self.voq_dequeue_us = self.voq_dequeue_us.saturating_add(other.voq_dequeue_us);
        self.ring_compute_us = self.ring_compute_us.saturating_add(other.ring_compute_us);
        self.lowering_us = self.lowering_us.saturating_add(other.lowering_us);
        self.fingerprint_us = self.fingerprint_us.saturating_add(other.fingerprint_us);
        self.sink_prepare_us = self.sink_prepare_us.saturating_add(other.sink_prepare_us);
        self.commit_ack_us = self.commit_ack_us.saturating_add(other.commit_ack_us);
        self.epochs_timed = self.epochs_timed.saturating_add(other.epochs_timed);
    }

    /// Total microseconds across all 7 stages.
    #[inline]
    pub fn total_us(&self) -> u64 {
        self.source_decode_us
            .saturating_add(self.voq_dequeue_us)
            .saturating_add(self.ring_compute_us)
            .saturating_add(self.lowering_us)
            .saturating_add(self.fingerprint_us)
            .saturating_add(self.sink_prepare_us)
            .saturating_add(self.commit_ack_us)
    }

    /// Parallelizable per-table processing work (stages 3..=6, excluding serial commit/ACK).
    #[inline]
    pub fn per_table_work_us(&self) -> u64 {
        self.ring_compute_us
            .saturating_add(self.lowering_us)
            .saturating_add(self.fingerprint_us)
            .saturating_add(self.sink_prepare_us)
    }

    /// Returns `(stage_name, micros, pct_of_total)` for all 7 stages in pipeline order.
    pub fn breakdown(&self) -> [(&'static str, u64, f64); 7] {
        let total = self.total_us();
        let pct = |v: u64| {
            if total == 0 {
                0.0
            } else {
                (v as f64) * 100.0 / (total as f64)
            }
        };
        [
            ("source_decode", self.source_decode_us, pct(self.source_decode_us)),
            ("voq_dequeue", self.voq_dequeue_us, pct(self.voq_dequeue_us)),
            ("ring_compute", self.ring_compute_us, pct(self.ring_compute_us)),
            ("lowering", self.lowering_us, pct(self.lowering_us)),
            ("fingerprint", self.fingerprint_us, pct(self.fingerprint_us)),
            ("sink_prepare", self.sink_prepare_us, pct(self.sink_prepare_us)),
            ("commit_ack", self.commit_ack_us, pct(self.commit_ack_us)),
        ]
    }
}

/// Job-wide and per-table accumulated 7-stage pipeline timings (`status.json` & `/metrics`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipelineStageTimings {
    #[serde(default)]
    pub total: StageTimingMicros,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub by_table: BTreeMap<String, StageTimingMicros>,
}

impl PipelineStageTimings {
    #[inline]
    pub fn record_source_decode(&mut self, us: u64) {
        self.total.source_decode_us = self.total.source_decode_us.saturating_add(us);
    }

    #[inline]
    pub fn record_voq_dequeue(&mut self, table_name: Option<&str>, us: u64) {
        self.total.voq_dequeue_us = self.total.voq_dequeue_us.saturating_add(us);
        if let Some(t) = table_name {
            let entry = self.by_table.entry(t.to_string()).or_default();
            entry.voq_dequeue_us = entry.voq_dequeue_us.saturating_add(us);
        }
    }

    #[inline]
    pub fn record_global_commit_ack(&mut self, us: u64) {
        self.total.commit_ack_us = self.total.commit_ack_us.saturating_add(us);
    }

    /// Accumulates a completed table epoch sample into both `total` and `by_table[table_name]`.
    pub fn record_table_epoch(&mut self, table_name: &str, sample: &StageTimingMicros) {
        self.total.saturating_add_assign(sample);
        self.by_table
            .entry(table_name.to_string())
            .or_default()
            .saturating_add_assign(sample);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stage_timing_accumulates_and_computes_breakdown_pcts() {
        let mut t = PipelineStageTimings::default();
        t.record_source_decode(100);
        t.record_voq_dequeue(Some("public.orders"), 50);
        let sample = StageTimingMicros {
            ring_compute_us: 200,
            lowering_us: 150,
            fingerprint_us: 50,
            sink_prepare_us: 400,
            commit_ack_us: 50,
            epochs_timed: 1,
            ..Default::default()
        };
        t.record_table_epoch("public.orders", &sample);

        assert_eq!(t.total.total_us(), 1_000);
        assert_eq!(t.total.per_table_work_us(), 800);
        assert_eq!(t.total.epochs_timed, 1);
        assert_eq!(t.by_table["public.orders"].voq_dequeue_us, 50);
        assert_eq!(t.by_table["public.orders"].sink_prepare_us, 400);

        let bd = t.total.breakdown();
        assert_eq!(bd[0].0, "source_decode");
        assert!((bd[0].2 - 10.0).abs() < 1e-6);
        assert_eq!(bd[5].0, "sink_prepare");
        assert!((bd[5].2 - 40.0).abs() < 1e-6);

        let json = serde_json::to_string(&t).unwrap();
        let back: PipelineStageTimings = serde_json::from_str(&json).unwrap();
        assert_eq!(back, t);
    }
}
