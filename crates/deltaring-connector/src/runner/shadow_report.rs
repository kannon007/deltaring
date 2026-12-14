//! Shadow Diff Report Types & Streaming Numeric Column Drift Accumulator (`C3`).

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};

use arrow_array::{
    Array, Decimal128Array, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
    Int8Array, RecordBatch, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Field};
use serde::Serialize;

use crate::runner::checkpoint_store::SyncIronLedger;

#[derive(Clone, Debug)]
pub enum NumericStatsValue {
    Int { min: Option<i128>, max: Option<i128>, sum: i128, scale: i8 },
    Float { min: Option<f64>, max: Option<f64>, sum: f64, kahan_c: f64 },
}

#[derive(Clone, Debug)]
pub struct NumericColumnStats {
    pub column: String,
    pub count: u64,
    pub null_count: u64,
    pub value: NumericStatsValue,
}

impl NumericColumnStats {
    pub(crate) fn from_field(f: &Field) -> Option<Self> {
        let value = match f.data_type() {
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
                NumericStatsValue::Int { min: None, max: None, sum: 0, scale: 0 }
            }
            DataType::Decimal128(_, scale) => {
                NumericStatsValue::Int { min: None, max: None, sum: 0, scale: *scale }
            }
            DataType::Float32 | DataType::Float64 => {
                NumericStatsValue::Float { min: None, max: None, sum: 0.0, kahan_c: 0.0 }
            }
            _ => return None,
        };
        Some(Self { column: f.name().clone(), count: 0, null_count: 0, value })
    }

    fn observe_int(&mut self, v: i128, sign: i8) {
        self.count = self.count.saturating_add(1);
        if let NumericStatsValue::Int { ref mut min, ref mut max, ref mut sum, .. } = self.value {
            if sign >= 0 {
                *min = Some(min.map_or(v, |m| m.min(v)));
                *max = Some(max.map_or(v, |m| m.max(v)));
                *sum = sum.saturating_add(v);
            } else {
                *sum = sum.saturating_sub(v);
            }
        }
    }

    fn observe_float(&mut self, v: f64, sign: i8) {
        self.count = self.count.saturating_add(1);
        if !v.is_finite() { return; }
        if let NumericStatsValue::Float { ref mut min, ref mut max, ref mut sum, ref mut kahan_c } = self.value {
            let delta = if sign >= 0 {
                *min = Some(min.map_or(v, |m| m.min(v)));
                *max = Some(max.map_or(v, |m| m.max(v)));
                v
            } else {
                -v
            };
            let y = delta - *kahan_c;
            let t = *sum + y;
            *kahan_c = (t - *sum) - y;
            *sum = t;
        }
    }
}

pub(crate) fn observe_numeric_batch_into(
    stats: &mut BTreeMap<String, NumericColumnStats>,
    batch: &RecordBatch,
    sign: i8,
) {
    let nr = batch.num_rows();
    for (ci, f) in batch.schema().fields().iter().enumerate() {
        let Some(st) = stats.get_mut(f.name()) else { continue };
        let col = batch.column(ci);
        for r in 0..nr {
            if col.is_null(r) {
                st.null_count = st.null_count.saturating_add(1);
                continue;
            }
            match col.data_type() {
                DataType::Int8 => st.observe_int(i128::from(col.as_any().downcast_ref::<Int8Array>().expect("i8").value(r)), sign),
                DataType::Int16 => st.observe_int(i128::from(col.as_any().downcast_ref::<Int16Array>().expect("i16").value(r)), sign),
                DataType::Int32 => st.observe_int(i128::from(col.as_any().downcast_ref::<Int32Array>().expect("i32").value(r)), sign),
                DataType::Int64 => st.observe_int(i128::from(col.as_any().downcast_ref::<Int64Array>().expect("i64").value(r)), sign),
                DataType::UInt8 => st.observe_int(i128::from(col.as_any().downcast_ref::<UInt8Array>().expect("u8").value(r)), sign),
                DataType::UInt16 => st.observe_int(i128::from(col.as_any().downcast_ref::<UInt16Array>().expect("u16").value(r)), sign),
                DataType::UInt32 => st.observe_int(i128::from(col.as_any().downcast_ref::<UInt32Array>().expect("u32").value(r)), sign),
                DataType::UInt64 => st.observe_int(i128::from(col.as_any().downcast_ref::<UInt64Array>().expect("u64").value(r)), sign),
                DataType::Decimal128(_, _) => st.observe_int(col.as_any().downcast_ref::<Decimal128Array>().expect("dec").value(r), sign),
                DataType::Float32 => st.observe_float(f64::from(col.as_any().downcast_ref::<Float32Array>().expect("f32").value(r)), sign),
                DataType::Float64 => st.observe_float(col.as_any().downcast_ref::<Float64Array>().expect("f64").value(r), sign),
                _ => {}
            }
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ChangedKeySample {
    pub key: String,
    pub common_cols_changed: bool,
    pub baseline_json: String,
    pub candidate_json: String,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ShadowSchemaDiff {
    pub added_columns: Vec<String>,
    pub removed_columns: Vec<String>,
    pub type_changes: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct NumericColumnDrift {
    pub column: String,
    pub kind: String,
    pub count_baseline: u64,
    pub count_candidate: u64,
    pub null_baseline: u64,
    pub null_candidate: u64,
    pub min_baseline: Option<String>,
    pub min_candidate: Option<String>,
    pub max_baseline: Option<String>,
    pub max_candidate: Option<String>,
    pub sum_baseline: String,
    pub sum_candidate: String,
    pub sum_delta: String,
    pub sum_drift_pct: Option<f64>,
    pub has_drift: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct ShadowPerfComparison {
    pub baseline_elapsed_ms: u64,
    pub candidate_elapsed_ms: u64,
    pub baseline_rss_bytes: Option<u64>,
    pub candidate_rss_bytes: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ShadowGuarantees {
    pub prod_sink_writes: u64,
    pub external_http_calls: u64,
    pub snapshot_mutated: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct ShadowDiffReport {
    pub baseline_job: String,
    pub candidate_job: String,
    pub identical: bool,
    pub key_diff_mode: String,
    pub table: String,
    pub sample_rows: usize,
    pub base_epoch: u64,
    pub candidate_cold_start: bool,
    pub row_count_baseline: u64,
    pub row_count_candidate: u64,
    pub row_count_delta: i64,
    pub added_keys_count: u64,
    pub removed_keys_count: u64,
    pub changed_keys_count: u64,
    pub common_cols_changed_count: u64,
    pub keys_truncated: bool,
    pub drifted_vnode_buckets_count: usize,
    pub drifted_vnode_buckets_sample: Vec<u16>,
    pub added_key_samples: Vec<String>,
    pub removed_key_samples: Vec<String>,
    pub changed_key_samples: Vec<ChangedKeySample>,
    pub schema_diff: ShadowSchemaDiff,
    pub numeric_drifts: Vec<NumericColumnDrift>,
    pub dlq_baseline: u64,
    pub dlq_candidate: u64,
    pub dlq_delta: i64,
    pub dlq_codes_baseline: BTreeMap<String, u64>,
    pub dlq_codes_candidate: BTreeMap<String, u64>,
    pub baseline_ledger: SyncIronLedger,
    pub candidate_ledger: SyncIronLedger,
    pub ledgers_balanced: bool,
    pub perf: ShadowPerfComparison,
    pub guarantees: ShadowGuarantees,
}

pub(crate) fn compare_numeric_stats(
    base: &BTreeMap<String, NumericColumnStats>,
    cand: &BTreeMap<String, NumericColumnStats>,
) -> Vec<NumericColumnDrift> {
    let cols: BTreeSet<&String> = base.keys().chain(cand.keys()).collect();
    let mut out = Vec::new();
    for col in cols {
        let (Some(b), Some(c)) = (base.get(col), cand.get(col)) else { continue };
        match (&b.value, &c.value) {
            (
                NumericStatsValue::Int { min: bmin, max: bmax, sum: bsum, .. },
                NumericStatsValue::Int { min: cmin, max: cmax, sum: csum, .. },
            ) => {
                let delta = csum.saturating_sub(*bsum);
                let pct = (*bsum != 0).then(|| (delta as f64 / *bsum as f64) * 100.0);
                let has_drift = delta != 0 || bmin != cmin || bmax != cmax || b.count != c.count || b.null_count != c.null_count;
                out.push(NumericColumnDrift {
                    column: col.clone(), kind: "exact_int".into(),
                    count_baseline: b.count, count_candidate: c.count,
                    null_baseline: b.null_count, null_candidate: c.null_count,
                    min_baseline: bmin.map(|v| v.to_string()), min_candidate: cmin.map(|v| v.to_string()),
                    max_baseline: bmax.map(|v| v.to_string()), max_candidate: cmax.map(|v| v.to_string()),
                    sum_baseline: bsum.to_string(), sum_candidate: csum.to_string(),
                    sum_delta: delta.to_string(), sum_drift_pct: pct, has_drift,
                });
            }
            (
                NumericStatsValue::Float { min: bmin, max: bmax, sum: bsum, .. },
                NumericStatsValue::Float { min: cmin, max: cmax, sum: csum, .. },
            ) => {
                let delta = *csum - *bsum;
                let pct = (bsum.abs() > 1e-12).then(|| (delta / *bsum) * 100.0);
                let has_drift = delta.abs() > 1e-9 || bmin != cmin || bmax != cmax || b.count != c.count || b.null_count != c.null_count;
                out.push(NumericColumnDrift {
                    column: col.clone(), kind: "float64".into(),
                    count_baseline: b.count, count_candidate: c.count,
                    null_baseline: b.null_count, null_candidate: c.null_count,
                    min_baseline: bmin.map(|v| format!("{v:.6}")), min_candidate: cmin.map(|v| format!("{v:.6}")),
                    max_baseline: bmax.map(|v| format!("{v:.6}")), max_candidate: cmax.map(|v| format!("{v:.6}")),
                    sum_baseline: format!("{bsum:.6}"), sum_candidate: format!("{csum:.6}"),
                    sum_delta: format!("{delta:.6}"), sum_drift_pct: pct, has_drift,
                });
            }
            _ => {}
        }
    }
    out
}
