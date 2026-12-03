//! `POST /v1/aggregate` `attr_metrics`: count/sum/avg/min/max/p50/p95/p99 of numeric custom
//! attributes per group (`grain: spans`).
//!
//! Values come from `attr_cmp::numbers_for_ordinals`: the `cols` sidecar numbers of runs that
//! promoted the attribute (zero Parquet reads), else `attributes_json` from Parquet, so promoted,
//! unpromoted, and compacted layouts all give the same numbers.

use std::collections::{BTreeMap, HashMap};

use roaring::RoaringBitmap;

use crate::attr_cmp::numbers_for_ordinals;
use crate::model::{AggregateGrain, AttrMetricStats, KuraError, Result};
use crate::promoted_attrs::valid_path;
use crate::run::{ColsSidecar, RoutesSidecar, RunRef};
use crate::store::RunIo;

const MAX_ATTR_METRICS: usize = 8;
/// Values kept per group and attribute for percentiles (same cap as duration percentiles).
const MAX_SAMPLES_PER_GROUP: usize = 4_096;

/// Group key of one aggregate row: `(bucket_start_ms, group values)`.
pub(crate) type GroupKey = (Option<i64>, Vec<String>);

/// Validated `attr_metrics` request: lowercase attribute paths in request order.
#[derive(Default)]
pub(crate) struct AttrMetricsPlan {
    paths: Vec<String>,
}

impl AttrMetricsPlan {
    pub(crate) fn parse(raw: &[String], grain: AggregateGrain) -> Result<Self> {
        let mut paths: Vec<String> = Vec::new();
        for r in raw {
            let t = r.trim();
            let p = t.strip_prefix("attr.").unwrap_or(t).to_ascii_lowercase();
            if !valid_path(&p) {
                return Err(KuraError::InvalidInput(format!(
                    "invalid attr_metrics path '{t}' (dot-separated ASCII letters, digits, '_', '-', or '/')"
                )));
            }
            if !paths.contains(&p) {
                paths.push(p);
            }
        }
        if paths.len() > MAX_ATTR_METRICS {
            return Err(KuraError::InvalidInput(format!("attr_metrics accepts at most {MAX_ATTR_METRICS} paths")));
        }
        if !paths.is_empty() && grain != AggregateGrain::Spans {
            return Err(KuraError::InvalidInput("attr_metrics requires grain=spans".into()));
        }
        Ok(Self { paths })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.paths.is_empty()
    }

    /// Numbers of every requested attribute for the `matched` rows of one run.
    pub(crate) async fn load_run(
        &self,
        io: &RunIo,
        run: &RunRef,
        cols: &ColsSidecar,
        routes: &RoutesSidecar,
        matched: &RoaringBitmap,
    ) -> Result<Vec<HashMap<u32, f64>>> {
        let mut out = Vec::with_capacity(self.paths.len());
        for p in &self.paths {
            let nums = numbers_for_ordinals(io, run, Some(cols), Some(routes), p, matched).await?;
            out.push(nums.into_iter().collect());
        }
        Ok(out)
    }
}

#[derive(Clone)]
struct Accum {
    count: u64,
    sum: f64,
    min: f64,
    max: f64,
    samples: Vec<f64>,
    rng: u64,
}

impl Default for Accum {
    fn default() -> Self {
        Self { count: 0, sum: 0.0, min: f64::INFINITY, max: f64::NEG_INFINITY, samples: Vec::new(), rng: 0x243f_6a88_85a3_08d3 }
    }
}

impl Accum {
    fn record(&mut self, v: f64) {
        self.count += 1;
        self.sum += v;
        self.min = self.min.min(v);
        self.max = self.max.max(v);
        if self.samples.len() < MAX_SAMPLES_PER_GROUP {
            self.samples.push(v);
        } else {
            // Vitter's Algorithm R with a deterministic splitmix64 stream.
            self.rng = self.rng.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.rng;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            let slot = ((z ^ (z >> 31)) % self.count) as usize;
            if slot < MAX_SAMPLES_PER_GROUP {
                self.samples[slot] = v;
            }
        }
    }

    fn stats(mut self) -> AttrMetricStats {
        self.samples.sort_unstable_by(f64::total_cmp);
        let pct = |q: f64| {
            let idx = (((self.samples.len() - 1) as f64) * q).round() as usize;
            self.samples[idx.min(self.samples.len() - 1)]
        };
        AttrMetricStats {
            count: self.count,
            sum: self.sum,
            avg: self.sum / self.count as f64,
            min: self.min,
            max: self.max,
            p50: pct(0.50),
            p95: pct(0.95),
            p99: pct(0.99),
        }
    }
}

/// Per-group accumulators for every requested attribute.
#[derive(Default)]
pub(crate) struct AttrMetricsAccum {
    groups: HashMap<GroupKey, Vec<Accum>>,
}

impl AttrMetricsAccum {
    /// Add row `ord` of the current run (values from [`AttrMetricsPlan::load_run`]) to group `key`.
    pub(crate) fn record(&mut self, plan: &AttrMetricsPlan, key: &GroupKey, run_vals: &[HashMap<u32, f64>], ord: u32) {
        if plan.is_empty() {
            return;
        }
        let accs = match self.groups.get_mut(key) {
            Some(a) => a,
            None => self.groups.entry(key.clone()).or_insert_with(|| vec![Accum::default(); plan.paths.len()]),
        };
        for (acc, vals) in accs.iter_mut().zip(run_vals) {
            if let Some(&v) = vals.get(&ord) {
                acc.record(v);
            }
        }
    }

    /// Final stats for group `key`, keyed by path (paths with no numbers in the group are omitted).
    pub(crate) fn finish(&mut self, plan: &AttrMetricsPlan, key: &GroupKey) -> BTreeMap<String, AttrMetricStats> {
        let Some(accs) = self.groups.remove(key) else {
            return BTreeMap::new();
        };
        plan.paths.iter().zip(accs).filter(|(_, a)| a.count > 0).map(|(p, a)| (p.clone(), a.stats())).collect()
    }
}
