//! `POST /v1/aggregate` `attr_metrics`: count/sum/avg/min/max/p50/p95/p99 of numeric custom
//! attributes per group (`grain: spans`).
//!
//! Values come from `attr_cmp::numbers_for_paths`: the `cols` sidecar numbers of runs that
//! promoted the attribute (zero Parquet reads), else one `attributes_json` pass over Parquet, so
//! promoted, unpromoted, and compacted layouts all give the same numbers.
//!
//! Every statistic depends only on the set of `(span, value)` pairs in a group, never on the
//! order rows arrive in, so compaction (which reorders rows across runs) cannot change an answer:
//! `sum`/`avg` come from an exact running sum (rounded once at the end), and the percentile
//! sample above 4,096 values keeps the values whose spans hash lowest (a bottom-k sample).

use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap, HashMap};
use std::sync::atomic::AtomicBool;

use roaring::RoaringBitmap;

use crate::attr_cmp::numbers_for_paths;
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
            let lower = t.to_ascii_lowercase();
            let p = lower.strip_prefix("attr.").unwrap_or(&lower).to_string();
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

    /// Numbers of every requested attribute for the `matched` rows of one run (one
    /// `attributes_json` pass for all the paths this run did not promote).
    pub(crate) async fn load_run(
        &self,
        io: &RunIo,
        run: &RunRef,
        cols: &ColsSidecar,
        routes: &RoutesSidecar,
        matched: &RoaringBitmap,
        cancelled: &AtomicBool,
    ) -> Result<Vec<HashMap<u32, f64>>> {
        if self.paths.is_empty() {
            return Ok(Vec::new());
        }
        let nums = numbers_for_paths(io, run, Some(cols), Some(routes), &self.paths, matched, Some(cancelled)).await?;
        Ok(nums.into_iter().map(|n| n.into_iter().collect()).collect())
    }
}

/// `2^-64`: values are summed scaled down by this (exact for every normal `f64` of magnitude at
/// least `2^-958`), so the running sum of up to `2^64` values can never overflow and
/// `avg([1e308, 1e308])` is `1e308`.
const SUM_SCALE: f64 = 1.0 / 18_446_744_073_709_551_616.0;

/// Exact running sum (Shewchuk's non-overlapping partials, as in Python's `math.fsum`). Its
/// [`value`](Self::value) is the correctly rounded exact sum, so it never depends on the order
/// values were added in.
#[derive(Clone, Default)]
struct ExactSum {
    partials: Vec<f64>,
}

impl ExactSum {
    fn add(&mut self, mut x: f64) {
        let mut kept = 0;
        for j in 0..self.partials.len() {
            let mut y = self.partials[j];
            if x.abs() < y.abs() {
                std::mem::swap(&mut x, &mut y);
            }
            let hi = x + y;
            let lo = y - (hi - x);
            if lo != 0.0 {
                self.partials[kept] = lo;
                kept += 1;
            }
            x = hi;
        }
        self.partials.truncate(kept);
        self.partials.push(x);
    }

    fn value(&self) -> f64 {
        let p = &self.partials;
        let Some(mut n) = p.len().checked_sub(1) else {
            return 0.0;
        };
        let (mut hi, mut lo) = (p[n], 0.0);
        while n > 0 {
            n -= 1;
            let x = hi;
            hi = x + p[n];
            lo = p[n] - (hi - x);
            if lo != 0.0 {
                break;
            }
        }
        // Round half-even across the remaining partials (the `fsum` correction step).
        if n > 0 && ((lo < 0.0 && p[n - 1] < 0.0) || (lo > 0.0 && p[n - 1] > 0.0)) {
            let y = lo * 2.0;
            let x = hi + y;
            if y == x - hi {
                hi = x;
            }
        }
        hi
    }
}

/// One percentile sample: a value and the hash of the span it came from.
#[derive(Clone, Copy)]
struct Sample {
    key: u64,
    v: f64,
}

impl Ord for Sample {
    fn cmp(&self, o: &Self) -> Ordering {
        self.key.cmp(&o.key).then(self.v.total_cmp(&o.v))
    }
}

impl PartialOrd for Sample {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}

impl PartialEq for Sample {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o) == Ordering::Equal
    }
}

impl Eq for Sample {}

/// splitmix64 finalizer: spreads `span_hash` so the bottom-k sample is uniform.
fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

#[derive(Clone)]
struct Accum {
    count: u64,
    sum: ExactSum,
    min: f64,
    max: f64,
    /// Max-heap of the (at most 4,096) samples with the lowest keys seen so far.
    samples: BinaryHeap<Sample>,
}

impl Default for Accum {
    fn default() -> Self {
        Self { count: 0, sum: ExactSum::default(), min: f64::INFINITY, max: f64::NEG_INFINITY, samples: BinaryHeap::new() }
    }
}

impl Accum {
    fn record(&mut self, v: f64, span_hash: u64) {
        self.count += 1;
        self.sum.add(v * SUM_SCALE);
        self.min = self.min.min(v);
        self.max = self.max.max(v);
        let s = Sample { key: mix(span_hash), v };
        if self.samples.len() < MAX_SAMPLES_PER_GROUP {
            self.samples.push(s);
        } else if self.samples.peek().is_some_and(|top| s < *top) {
            self.samples.pop();
            self.samples.push(s);
        }
    }

    fn stats(self) -> AttrMetricStats {
        let mut samples: Vec<f64> = self.samples.into_iter().map(|s| s.v).collect();
        samples.sort_unstable_by(f64::total_cmp);
        let pct = |q: f64| {
            let idx = (((samples.len() - 1) as f64) * q).round() as usize;
            samples[idx.min(samples.len() - 1)]
        };
        let scaled = self.sum.value();
        AttrMetricStats {
            count: self.count,
            sum: scaled / SUM_SCALE,
            avg: scaled / self.count as f64 / SUM_SCALE,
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
    /// Add row `ord` (span hash `span_hash`) of the current run (values from
    /// [`AttrMetricsPlan::load_run`]) to group `key`.
    pub(crate) fn record(&mut self, plan: &AttrMetricsPlan, key: &GroupKey, run_vals: &[HashMap<u32, f64>], ord: u32, span_hash: u64) {
        if plan.is_empty() {
            return;
        }
        let accs = match self.groups.get_mut(key) {
            Some(a) => a,
            None => self.groups.entry(key.clone()).or_insert_with(|| vec![Accum::default(); plan.paths.len()]),
        };
        for (acc, vals) in accs.iter_mut().zip(run_vals) {
            if let Some(&v) = vals.get(&ord) {
                acc.record(v, span_hash);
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
