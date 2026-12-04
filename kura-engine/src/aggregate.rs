//! Wave 7: Sidecar-only aggregate analytics (`POST /v1/aggregate` / MCP `kura_aggregate`).
//!
//! Computes grouped rollups, time-bucketed trends, latency percentiles (p50/p95/p99),
//! error rates, token/cost sums & averages, and annotation score averages across
//! `spans`, `traces`, or `threads` using ONLY `ColsSidecar` (`KRCL2`), `RoutesSidecar`,
//! `FtsIndex` (`fts_v3`), and `.kannot` annotations — zero Parquet reads unless `q`
//! contains a quoted phrase producing `maybe` rows, or `q` / `attr_metrics` read an attribute
//! that a run did not promote (`attr_cmp.rs` then reads its `attributes_json`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};

use roaring::RoaringBitmap;

use crate::aggregate_util::{
    build_ordinal_threads, build_ordinal_traces, dict_val, dict_val_u32, percentile_sorted,
};
use crate::attr_metrics::{AttrMetricsAccum, AttrMetricsPlan};
use crate::catalog::{effective_annotations, load_all_annotations, Manifest};
use crate::dedup::{superseded, Superseded};
use crate::index::fetch_postings_batch;
use crate::model::{
    AggregateBucketRow, AggregateGrain, AggregateRequest, AggregateResponse, Annotation,
    KuraError, Result, SpanId, TraceId,
};
use crate::query::phrase_candidate_matcher;
use crate::run::{
    hash_span_id64, load_cols, load_fts, load_routes, ColsSidecar, RoutesSidecar, TextColumnReader,
};
use crate::search::{
    eval_expr_in_run, expr_needs_annotations, expr_requires_v3_fts, expr_verify_columns,
    parse_annotations_once, parse_query, run_may_match_time_bounds, Expr,
};
use crate::store::RunIo;

const MAX_AGGREGATE_SCAN_SPANS: usize = 1_000_000;
const MAX_ENTITY_ROLLUP: usize = 250_000;
const MAX_AGGREGATE_GROUPS: usize = 50_000;
const MAX_GROUP_BY_DIMS: usize = 4;
const MAX_SCORE_KEYS: usize = 8;
const MAX_FIELD_NAME_LEN: usize = 128;
const MAX_ATTR_DICT_SCAN_PER_RUN: usize = 16_384;
const MAX_ATTR_DISTINCT_MATCHED_PER_RUN: usize = 1_024;
const MAX_DURATION_SAMPLES_PER_GROUP: usize = 4_096;

#[inline]
fn check_cancelled(cancelled: &AtomicBool) -> Result<()> {
    if cancelled.load(Ordering::Relaxed) {
        return Err(KuraError::QueryTimeout(
            "aggregate query cancelled after exceeding timeout".into(),
        ));
    }
    Ok(())
}

#[inline]
fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e3779b97f4a7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^ (z >> 31)
}

#[inline]
fn hash_str64(s: &str) -> u64 {
    let h = blake3::hash(s.as_bytes());
    u64::from_le_bytes(h.as_bytes()[..8].try_into().unwrap())
}

#[derive(Clone, Debug)]
enum GroupDim {
    Agent,
    Model,
    Provider,
    ToolName,
    Status,
    SpanType,
    Name,
    Attr(String),
    Label(String),
}

impl GroupDim {
    fn parse(raw: &str) -> Result<(String, Self)> {
        let trimmed = raw.trim();
        if trimmed.len() > MAX_FIELD_NAME_LEN {
            return Err(KuraError::InvalidInput(format!(
                "group_by dimension exceeds {MAX_FIELD_NAME_LEN}-byte limit"
            )));
        }
        let lower = trimmed.to_ascii_lowercase();
        let dim = match lower.as_str() {
            "agent" => Self::Agent,
            "model" => Self::Model,
            "provider" => Self::Provider,
            "tool_name" | "tool" => Self::ToolName,
            "status" => Self::Status,
            "span_type" => Self::SpanType,
            "name" => Self::Name,
            other if other.starts_with("attr.") && other.len() > 5 => {
                Self::Attr(other[5..].to_string())
            }
            other if other.starts_with("label.") && other.len() > 6 => {
                Self::Label(other[6..].to_string())
            }
            other => {
                return Err(KuraError::InvalidInput(format!(
                    "unsupported group_by dimension '{other}' (expected agent, model, provider, tool_name, status, span_type, name, attr.<path>, or label.<key>)"
                )));
            }
        };
        let canonical_name = match &dim {
            Self::ToolName => "tool_name".to_string(),
            _ => lower,
        };
        Ok((canonical_name, dim))
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum SortBy {
    Count,
    ErrorRate,
    P95DurationMs,
    SumCostUsd,
    SumTokens,
    BucketStartMs,
}

impl SortBy {
    fn parse(raw: Option<&str>, has_bucket: bool) -> Result<Self> {
        match raw.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
            None | Some("") => Ok(if has_bucket {
                Self::BucketStartMs
            } else {
                Self::Count
            }),
            Some("count") => Ok(Self::Count),
            Some("error_rate") => Ok(Self::ErrorRate),
            Some("p95_duration_ms") => Ok(Self::P95DurationMs),
            Some("sum_cost_usd") => Ok(Self::SumCostUsd),
            Some("sum_tokens") => Ok(Self::SumTokens),
            Some("bucket_start_ms") => Ok(Self::BucketStartMs),
            Some(other) => Err(KuraError::InvalidInput(format!(
                "unsupported sort_by '{other}' (expected count, error_rate, p95_duration_ms, sum_cost_usd, sum_tokens, or bucket_start_ms)"
            ))),
        }
    }
}

/// Parse bucket width such as `1m`, `5m`, `15m`, `1h`, `6h`, `1d` into milliseconds (`>= 60_000`).
fn parse_bucket_ms(raw: &str) -> Result<i64> {
    let s = raw.trim().to_ascii_lowercase();
    if s.len() < 2 {
        return Err(KuraError::InvalidInput(format!(
            "invalid bucket '{raw}' (expected e.g. 1m, 5m, 1h, 1d)"
        )));
    }
    let (num_s, mult) = if let Some(n) = s.strip_suffix('s') {
        (n, 1_000i64)
    } else if let Some(n) = s.strip_suffix('m') {
        (n, 60_000i64)
    } else if let Some(n) = s.strip_suffix('h') {
        (n, 3_600_000i64)
    } else if let Some(n) = s.strip_suffix('d') {
        (n, 86_400_000i64)
    } else {
        return Err(KuraError::InvalidInput(format!(
            "invalid bucket '{raw}' (expected unit s, m, h, or d)"
        )));
    };
    let n: i64 = num_s
        .parse()
        .map_err(|_| KuraError::InvalidInput(format!("invalid bucket number in '{raw}'")))?;
    let ms = n
        .checked_mul(mult)
        .ok_or_else(|| KuraError::InvalidInput(format!("bucket '{raw}' overflowed")))?;
    if ms < 60_000 || ms > 30 * 86_400_000 {
        return Err(KuraError::InvalidInput(format!(
            "bucket '{raw}' must be between 1m and 30d"
        )));
    }
    Ok(ms)
}

#[inline]
fn align_bucket(ts_ms: i64, bucket_ms: i64) -> i64 {
    ts_ms.div_euclid(bucket_ms).saturating_mul(bucket_ms)
}

/// Indexed effective annotations for O(1) label & score lookup during aggregation.
/// Most-specific scope wins: span-scoped (`trace_id` + `span_id`), trace-scoped (`trace_id`),
/// or thread-scoped (`trace_id.is_none()` + `thread_id`).
struct AnnLookup {
    by_span: HashMap<(TraceId, u64), Vec<Annotation>>,
    span_anns_by_trace: HashMap<TraceId, Vec<Annotation>>,
    by_trace: HashMap<TraceId, Vec<Annotation>>,
    by_thread: HashMap<String, Vec<Annotation>>,
}

impl AnnLookup {
    fn from_effective(anns: Vec<Annotation>) -> Self {
        let mut by_span: HashMap<(TraceId, u64), Vec<Annotation>> = HashMap::new();
        let mut span_anns_by_trace: HashMap<TraceId, Vec<Annotation>> = HashMap::new();
        let mut by_trace: HashMap<TraceId, Vec<Annotation>> = HashMap::new();
        let mut by_thread: HashMap<String, Vec<Annotation>> = HashMap::new();
        for a in anns {
            let tid = a.trace_id.as_deref().and_then(|s| TraceId::parse(s).ok());
            let sh = a
                .span_id
                .as_deref()
                .and_then(|s| SpanId::parse(s).ok())
                .map(hash_span_id64);
            if let (Some(t), Some(h)) = (tid, sh) {
                span_anns_by_trace.entry(t).or_default().push(a.clone());
                by_span.entry((t, h)).or_default().push(a);
                continue;
            }
            if let Some(t) = tid {
                by_trace.entry(t).or_default().push(a);
            } else if let Some(ref th) = a.thread_id {
                if !th.is_empty() {
                    by_thread.entry(th.clone()).or_default().push(a);
                }
            }
        }
        Self {
            by_span,
            span_anns_by_trace,
            by_trace,
            by_thread,
        }
    }

    fn label_for_span(
        &self,
        tid: Option<TraceId>,
        span_hash: u64,
        thread_id: &str,
        key_lower: &str,
    ) -> Option<&str> {
        if let Some(t) = tid {
            if span_hash != 0 {
                if let Some(list) = self.by_span.get(&(t, span_hash)) {
                    if let Some(lbl) = find_label(list, key_lower) {
                        return Some(lbl);
                    }
                }
            }
            if let Some(list) = self.by_trace.get(&t) {
                if let Some(lbl) = find_label(list, key_lower) {
                    return Some(lbl);
                }
            }
        }
        if !thread_id.is_empty() {
            if let Some(list) = self.by_thread.get(thread_id) {
                if let Some(lbl) = find_label(list, key_lower) {
                    return Some(lbl);
                }
            }
        }
        None
    }

    /// Returns `(score, annotation_id_hash)` so span-grain aggregation averages each distinct
    /// trace/thread annotation once per group instead of weighting by span count.
    fn score_for_span(
        &self,
        tid: Option<TraceId>,
        span_hash: u64,
        thread_id: &str,
        key_lower: &str,
    ) -> Option<(f64, u64)> {
        if let Some(t) = tid {
            if span_hash != 0 {
                if let Some(list) = self.by_span.get(&(t, span_hash)) {
                    if let Some(sc) = find_score_with_id(list, key_lower) {
                        return Some(sc);
                    }
                }
            }
            if let Some(list) = self.by_trace.get(&t) {
                if let Some(sc) = find_score_with_id(list, key_lower) {
                    return Some(sc);
                }
            }
        }
        if !thread_id.is_empty() {
            if let Some(list) = self.by_thread.get(thread_id) {
                if let Some(sc) = find_score_with_id(list, key_lower) {
                    return Some(sc);
                }
            }
        }
        None
    }

    fn label_for_trace(&self, tid: TraceId, thread_id: &str, key_lower: &str) -> Option<&str> {
        if let Some(list) = self.by_trace.get(&tid) {
            if let Some(lbl) = find_label(list, key_lower) {
                return Some(lbl);
            }
        }
        if let Some(list) = self.span_anns_by_trace.get(&tid) {
            if let Some(lbl) = find_label(list, key_lower) {
                return Some(lbl);
            }
        }
        if !thread_id.is_empty() {
            if let Some(list) = self.by_thread.get(thread_id) {
                if let Some(lbl) = find_label(list, key_lower) {
                    return Some(lbl);
                }
            }
        }
        None
    }

    fn score_for_trace(&self, tid: TraceId, thread_id: &str, key_lower: &str) -> Option<(f64, u64)> {
        if let Some(list) = self.by_trace.get(&tid) {
            if let Some(sc) = find_score_with_id(list, key_lower) {
                return Some(sc);
            }
        }
        // Roll up span-level scores (mean across scored spans; each span once, newest source).
        if let Some(list) = self.span_anns_by_trace.get(&tid) {
            let (mut sum, mut cnt, mut seen) = (0.0f64, 0u64, HashSet::new());
            for a in list.iter().rev() {
                if a.key.eq_ignore_ascii_case(key_lower) {
                    if let Some(v) = a.score.filter(|v| v.is_finite() && seen.insert(&a.span_id)) {
                        sum += v;
                        cnt += 1;
                    }
                }
            }
            if cnt > 0 {
                return Some((sum / (cnt as f64), hash_str64(&tid.to_ulid_string())));
            }
        }
        if !thread_id.is_empty() {
            if let Some(list) = self.by_thread.get(thread_id) {
                if let Some(sc) = find_score_with_id(list, key_lower) {
                    return Some(sc);
                }
            }
        }
        None
    }

    fn label_for_thread(
        &self,
        thread_id: &str,
        trace_ids: &HashSet<TraceId>,
        key_lower: &str,
    ) -> Option<&str> {
        if !thread_id.is_empty() {
            if let Some(list) = self.by_thread.get(thread_id) {
                if let Some(lbl) = find_label(list, key_lower) {
                    return Some(lbl);
                }
            }
        }
        let mut sorted: Vec<TraceId> = trace_ids.iter().copied().collect();
        sorted.sort_unstable();
        for tid in sorted {
            if let Some(list) = self.by_trace.get(&tid) {
                if let Some(lbl) = find_label(list, key_lower) {
                    return Some(lbl);
                }
            }
            if let Some(list) = self.span_anns_by_trace.get(&tid) {
                if let Some(lbl) = find_label(list, key_lower) {
                    return Some(lbl);
                }
            }
        }
        None
    }

    fn score_for_thread(
        &self,
        thread_id: &str,
        trace_ids: &HashSet<TraceId>,
        key_lower: &str,
    ) -> Option<(f64, u64)> {
        if !thread_id.is_empty() {
            if let Some(list) = self.by_thread.get(thread_id) {
                if let Some(sc) = find_score_with_id(list, key_lower) {
                    return Some(sc);
                }
            }
        }
        let mut sum = 0.0f64;
        let mut cnt = 0u64;
        for &tid in trace_ids {
            if let Some((v, _)) = self.score_for_trace(tid, "", key_lower) {
                sum += v;
                cnt += 1;
            }
        }
        (cnt > 0).then(|| (sum / (cnt as f64), hash_str64(thread_id)))
    }
}

fn find_label<'a>(list: &'a [Annotation], key_lower: &str) -> Option<&'a str> {
    list.iter()
        .rev()
        .find(|a| a.key.eq_ignore_ascii_case(key_lower) && a.label.is_some())
        .and_then(|a| a.label.as_deref())
}

fn find_score_with_id(list: &[Annotation], key_lower: &str) -> Option<(f64, u64)> {
    list.iter()
        .rev()
        .find(|a| {
            a.key.eq_ignore_ascii_case(key_lower)
                && a.score.is_some_and(|v| v.is_finite())
        })
        .and_then(|a| a.score.map(|v| (v, hash_str64(&a.id))))
}

/// Cost in whole pico-USD. Integer sums give the same total in any order, so `sum_cost_usd`
/// (and a `sort_by: sum_cost_usd` ranking, and offset cursors over it) is identical before and
/// after compaction reorders the spans.
fn pico_usd(cost: f64) -> i128 {
    if cost.is_finite() { (cost * 1e12).round() as i128 } else { 0 }
}

fn usd(pico: i128) -> f64 {
    pico as f64 / 1e12
}

struct GroupAccum {
    count: u64,
    error_count: u64,
    sum_duration_ms: i128,
    durations: Vec<i64>,
    rng_state: u64,
    sum_input_tokens: i64,
    sum_output_tokens: i64,
    sum_cost_pico: i128,
    score_sums: Vec<(f64, u64)>,
    seen_score_anns: Vec<HashSet<u64>>,
}

impl GroupAccum {
    fn new(n_scores: usize) -> Self {
        Self {
            count: 0,
            error_count: 0,
            sum_duration_ms: 0,
            durations: Vec::new(),
            rng_state: 0x243f_6a88_85a3_08d3,
            sum_input_tokens: 0,
            sum_output_tokens: 0,
            sum_cost_pico: 0,
            score_sums: vec![(0.0, 0); n_scores],
            seen_score_anns: (0..n_scores).map(|_| HashSet::new()).collect(),
        }
    }

    fn record(
        &mut self,
        duration_ms: i64,
        is_error: bool,
        in_tok: i64,
        out_tok: i64,
        cost_pico: i128,
        scores: &[Option<(f64, u64)>],
    ) {
        self.count += 1;
        if is_error {
            self.error_count += 1;
        }
        let d = duration_ms.max(0);
        self.sum_duration_ms += i128::from(d);
        if self.durations.len() < MAX_DURATION_SAMPLES_PER_GROUP {
            self.durations.push(d);
        } else {
            // Classic Vitter Algorithm R with deterministic splitmix64 PRNG -> exact uniform
            // inclusion probability K / N across arbitrarily large streams.
            let slot = splitmix64(&mut self.rng_state) % self.count;
            if (slot as usize) < MAX_DURATION_SAMPLES_PER_GROUP {
                self.durations[slot as usize] = d;
            }
        }
        self.sum_input_tokens = self.sum_input_tokens.saturating_add(in_tok.max(0));
        self.sum_output_tokens = self.sum_output_tokens.saturating_add(out_tok.max(0));
        self.sum_cost_pico = self.sum_cost_pico.saturating_add(cost_pico);
        for (i, sc) in scores.iter().enumerate() {
            if let Some((v, ann_hash)) = sc {
                if v.is_finite() {
                    // Cap dedup set per group/key at 50k entries to bound memory; each distinct
                    // annotation contributes once per group.
                    if self.seen_score_anns[i].len() < 50_000
                        && !self.seen_score_anns[i].insert(*ann_hash)
                    {
                        continue;
                    }
                    self.score_sums[i].0 += *v;
                    self.score_sums[i].1 += 1;
                }
            }
        }
    }

    fn compute_metrics(&mut self) -> GroupMetrics {
        self.durations.sort_unstable();
        let p50 = percentile_sorted(&self.durations, 0.50);
        let p95 = percentile_sorted(&self.durations, 0.95);
        let p99 = percentile_sorted(&self.durations, 0.99);
        let denom = self.count.max(1) as f64;
        let sum_tokens = self.sum_input_tokens.saturating_add(self.sum_output_tokens);
        GroupMetrics {
            error_rate: (self.error_count as f64) / denom,
            p50_duration_ms: p50,
            p95_duration_ms: p95,
            p99_duration_ms: p99,
            avg_duration_ms: (self.sum_duration_ms as f64) / denom,
            sum_tokens,
            avg_tokens: (sum_tokens as f64) / denom,
            avg_cost_usd: usd(self.sum_cost_pico) / denom,
        }
    }

    fn into_row(
        self,
        metrics: GroupMetrics,
        bucket_start_ms: Option<i64>,
        dim_names: &[String],
        group_vals: Vec<String>,
        score_keys: &[String],
    ) -> AggregateBucketRow {
        let mut group = BTreeMap::new();
        for (k, v) in dim_names.iter().zip(group_vals.into_iter()) {
            group.insert(k.clone(), v);
        }
        let mut avg_scores = BTreeMap::new();
        for (k, (sum, cnt)) in score_keys.iter().zip(self.score_sums.into_iter()) {
            if cnt > 0 {
                avg_scores.insert(k.clone(), sum / (cnt as f64));
            }
        }
        AggregateBucketRow {
            bucket_start_ms,
            group,
            count: self.count,
            error_count: self.error_count,
            error_rate: metrics.error_rate,
            p50_duration_ms: metrics.p50_duration_ms,
            p95_duration_ms: metrics.p95_duration_ms,
            p99_duration_ms: metrics.p99_duration_ms,
            avg_duration_ms: metrics.avg_duration_ms,
            sum_input_tokens: self.sum_input_tokens,
            sum_output_tokens: self.sum_output_tokens,
            sum_tokens: metrics.sum_tokens,
            avg_tokens: metrics.avg_tokens,
            sum_cost_usd: usd(self.sum_cost_pico),
            avg_cost_usd: metrics.avg_cost_usd,
            avg_scores,
            attr_metrics: BTreeMap::new(),
        }
    }
}

struct GroupMetrics {
    error_rate: f64,
    p50_duration_ms: i64,
    p95_duration_ms: i64,
    p99_duration_ms: i64,
    avg_duration_ms: f64,
    sum_tokens: i64,
    avg_tokens: f64,
    avg_cost_usd: f64,
}

#[inline]
pub(crate) fn is_error_status(status: &str) -> bool {
    status.eq_ignore_ascii_case("error") || status.eq_ignore_ascii_case("timeout")
}

/// Evaluate an optional `q` filter on ONE run returning the exact matching ordinal bitmap.
async fn matched_ordinals_in_run(
    io: &RunIo,
    run: &crate::run::RunRef,
    cols: &ColsSidecar,
    routes: &RoutesSidecar,
    expr: Option<&Expr>,
    parsed_anns: &[crate::search::ParsedAnnotation],
    dd: &Superseded,
    cancelled: &AtomicBool,
) -> Result<RoaringBitmap> {
    check_cancelled(cancelled)?;
    let n_rows = cols.start_time_ms.len() as u32;
    let Some(expr) = expr else {
        let mut all = RoaringBitmap::new();
        all.insert_range(0..n_rows);
        dd.strip(run, &mut all);
        return Ok(all);
    };
    let fts = load_fts(io, run).await?;
    if expr_requires_v3_fts(expr) && !fts.is_field_prefixed() {
        return Err(KuraError::InvalidInput(
            "legacy v1/v2 FTS runs require POST /v1/compact before running filtered aggregates"
                .into(),
        ));
    }
    let mut eval = eval_expr_in_run(io, run, &fts, Some(cols), Some(routes), parsed_anns, expr).await?;
    dd.strip(run, &mut eval.surely);
    dd.strip(run, &mut eval.maybe);
    let mut matched = eval.surely;
    if !eval.maybe.is_empty() {
        let (need_p, need_c, need_t) = expr_verify_columns(expr);
        let mut text_reader = TextColumnReader::new(io, run, routes, need_p, need_c, need_t);
        let confirm = phrase_candidate_matcher(eval.resolved);
        let mut maybe_iter = eval.maybe.iter().peekable();
        for rg in &routes.row_groups {
            check_cancelled(cancelled)?;
            while let Some(&ord) = maybe_iter.peek() {
                if ord < rg.row_start {
                    maybe_iter.next();
                } else {
                    break;
                }
            }
            let mut rg_ords = Vec::new();
            while let Some(&ord) = maybe_iter.peek() {
                if ord < rg.row_end {
                    rg_ords.push(ord);
                    maybe_iter.next();
                } else {
                    break;
                }
            }
            if rg_ords.is_empty() {
                continue;
            }
            let confirmed = text_reader
                .filter_map_ordinals(&rg_ords, confirm.clone())
                .await?;
            for ord in confirmed {
                matched.insert(ord);
            }
        }
    }
    Ok(matched)
}

/// Build sparse per-ordinal value lookup maps ONLY for `matched` ordinals on each requested
/// `attr.<path>` dimension, fetching all postings in coalesced range reads via `fetch_postings_batch`.
async fn build_attr_dim_lookups(
    io: &RunIo,
    run: &crate::run::RunRef,
    matched: &RoaringBitmap,
    attr_paths: &[String],
    cancelled: &AtomicBool,
) -> Result<HashMap<String, HashMap<u32, String>>> {
    let mut out = HashMap::with_capacity(attr_paths.len());
    if attr_paths.is_empty() || matched.is_empty() {
        return Ok(out);
    }
    let fts = load_fts(io, run).await?;
    for path in attr_paths {
        check_cancelled(cancelled)?;
        let pairs = fts.lookup_attr_value_refs(path, MAX_ATTR_DICT_SCAN_PER_RUN)?;
        if pairs.is_empty() {
            out.insert(path.clone(), HashMap::new());
            continue;
        }
        let refs: Vec<_> = pairs.iter().map(|(_, r)| *r).collect();
        let bitmaps = fetch_postings_batch(io, run, &fts, &refs).await?;
        let mut ord_vals: HashMap<u32, String> = HashMap::new();
        let mut distinct_matched = 0usize;
        for ((val, _), mut bm) in pairs.into_iter().zip(bitmaps.into_iter()) {
            bm &= matched;
            if bm.is_empty() {
                continue;
            }
            distinct_matched += 1;
            if distinct_matched > MAX_ATTR_DISTINCT_MATCHED_PER_RUN {
                return Err(KuraError::InvalidInput(format!(
                    "attr.{path} exceeds {MAX_ATTR_DISTINCT_MATCHED_PER_RUN} distinct matched values in one run; narrow filter before grouping"
                )));
            }
            for ord in bm.iter() {
                ord_vals.entry(ord).or_insert_with(|| val.clone());
            }
        }
        out.insert(path.clone(), ord_vals);
    }
    Ok(out)
}

/// Execute `POST /v1/aggregate` / MCP `kura_aggregate` over pinned `manifest`.
pub(crate) async fn execute_aggregate_query(
    io: &RunIo,
    manifest: &Manifest,
    req: &AggregateRequest,
    now_ms: i64,
    cancelled: &AtomicBool,
) -> Result<AggregateResponse> {
    if let (Some(ws), Some(we)) = (req.window_start_ms, req.window_end_ms) {
        if ws > we {
            return Err(KuraError::InvalidInput(format!(
                "window_start_ms ({ws}) must be <= window_end_ms ({we})"
            )));
        }
    }
    if req.group_by.len() > MAX_GROUP_BY_DIMS {
        return Err(KuraError::InvalidInput(format!(
            "group_by accepts at most {MAX_GROUP_BY_DIMS} dimensions"
        )));
    }
    if req.score_keys.len() > MAX_SCORE_KEYS {
        return Err(KuraError::InvalidInput(format!(
            "score_keys accepts at most {MAX_SCORE_KEYS} keys"
        )));
    }
    let limit = req.limit.clamp(1, 1_000);
    let bucket_ms = match req.bucket.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => Some(parse_bucket_ms(raw)?),
        None => None,
    };
    let sort_by = SortBy::parse(req.sort_by.as_deref(), bucket_ms.is_some())?;

    let mut dim_names = Vec::with_capacity(req.group_by.len());
    let mut dims = Vec::with_capacity(req.group_by.len());
    let mut attr_paths = Vec::new();
    let mut need_anns = !req.score_keys.is_empty();
    for raw_dim in &req.group_by {
        let (name, dim) = GroupDim::parse(raw_dim)?;
        if dim_names.contains(&name) {
            continue;
        }
        if let GroupDim::Attr(ref p) = dim {
            attr_paths.push(p.clone());
        }
        if matches!(dim, GroupDim::Label(_)) {
            need_anns = true;
        }
        dim_names.push(name);
        dims.push(dim);
    }
    let mut score_keys_clean: Vec<String> = Vec::with_capacity(req.score_keys.len());
    for raw_sk in &req.score_keys {
        let trimmed = raw_sk.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.len() > MAX_FIELD_NAME_LEN {
            return Err(KuraError::InvalidInput(format!(
                "score_keys entry exceeds {MAX_FIELD_NAME_LEN}-byte limit"
            )));
        }
        score_keys_clean.push(trimmed.to_string());
    }
    let score_keys_lower: Vec<String> = score_keys_clean
        .iter()
        .map(|s| s.to_ascii_lowercase())
        .collect();
    let attr_plan = AttrMetricsPlan::parse(&req.attr_metrics, req.grain)?;
    let mut attr_acc = AttrMetricsAccum::default();

    let expr = match req.q.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(q) => {
            let e = parse_query(q, now_ms)?;
            if expr_needs_annotations(&e) {
                need_anns = true;
            }
            Some(e)
        }
        None => None,
    };

    let (parsed_anns, ann_lookup) = if need_anns {
        let raw = load_all_annotations(io, manifest).await?;
        let eff = effective_annotations(&raw);
        let parsed = if expr.as_ref().is_some_and(expr_needs_annotations) {
            parse_annotations_once(&eff)
        } else {
            Vec::new()
        };
        (parsed, Some(AnnLookup::from_effective(eff)))
    } else {
        (Vec::new(), None)
    };

    let dd = superseded(io, manifest).await?;
    // Runs that overlap the requested time window and `q`'s time bounds.
    let mut primary_runs = Vec::new();
    let mut secondary_runs = Vec::new();
    for run in &manifest.live_runs {
        let in_win = req.window_start_ms.map_or(true, |ws| run.max_start_ms >= ws)
            && req.window_end_ms.map_or(true, |we| run.min_start_ms <= we)
            && expr
                .as_ref()
                .map_or(true, |e| run_may_match_time_bounds(e, run.min_start_ms, run.max_start_ms));
        if in_win {
            primary_runs.push(run);
        } else {
            secondary_runs.push(run);
        }
    }

    let mut groups: HashMap<(Option<i64>, Vec<String>), GroupAccum> = HashMap::new();
    let mut spans_scanned = 0usize;

    match req.grain {
        AggregateGrain::Spans => {
            for run in primary_runs {
                check_cancelled(cancelled)?;
                let cols = load_cols(io, run).await?.ok_or_else(|| {
                    KuraError::InvalidInput(
                        "legacy runs require POST /v1/compact before running aggregates".into(),
                    )
                })?;
                let routes = load_routes(io, run).await?;
                let mut matched = matched_ordinals_in_run(
                    io,
                    run,
                    &cols,
                    &routes,
                    expr.as_ref(),
                    &parsed_anns,
                    &dd,
                    cancelled,
                )
                .await?;
                if matched.is_empty() {
                    continue;
                }
                let n_rows = cols.start_time_ms.len();
                // Narrow `matched` to the span window BEFORE loading attr postings so
                // `attr.<path>` cardinality only counts spans in the requested window.
                if req.window_start_ms.is_some() || req.window_end_ms.is_some() {
                    let mut in_win_bm = RoaringBitmap::new();
                    for ord in matched.iter() {
                        let idx = ord as usize;
                        if idx >= n_rows {
                            continue;
                        }
                        let ts = cols.start_time_ms[idx];
                        if req.window_start_ms.is_some_and(|ws| ts < ws) {
                            continue;
                        }
                        if req.window_end_ms.is_some_and(|we| ts > we) {
                            continue;
                        }
                        in_win_bm.insert(ord);
                    }
                    matched = in_win_bm;
                    if matched.is_empty() {
                        continue;
                    }
                }
                let ord_traces = if ann_lookup.is_some() {
                    build_ordinal_traces(&routes, n_rows)
                } else {
                    Vec::new()
                };
                let ord_threads = if ann_lookup.is_some() {
                    build_ordinal_threads(&routes, n_rows)
                } else {
                    Vec::new()
                };
                let attr_maps =
                    build_attr_dim_lookups(io, run, &matched, &attr_paths, cancelled).await?;
                let attr_vals = attr_plan
                    .load_run(io, run, &cols, &routes, &matched, cancelled)
                    .await?;

                let mut score_buf = vec![None; score_keys_lower.len()];
                for ord in matched.iter() {
                    let idx = ord as usize;
                    if idx >= n_rows {
                        continue;
                    }
                    spans_scanned += 1;
                    if spans_scanned & 255 == 0 {
                        check_cancelled(cancelled)?;
                    }
                    if spans_scanned > MAX_AGGREGATE_SCAN_SPANS {
                        return Err(KuraError::InvalidInput(format!(
                            "aggregate query exceeded {MAX_AGGREGATE_SCAN_SPANS}-span scan limit; add window_start_ms/window_end_ms or q filter"
                        )));
                    }

                    let ts = cols.start_time_ms[idx];
                    let tid = ord_traces.get(idx).copied().flatten();
                    let th = ord_threads.get(idx).copied().unwrap_or("");
                    let sh = cols.span_hash.get(idx).copied().unwrap_or(0);
                    let status = dict_val(&cols.status_dict, &cols.status_ids, idx);

                    let mut key_vals = Vec::with_capacity(dims.len());
                    for d in &dims {
                        let v = match d {
                            GroupDim::Agent => dict_val(&cols.agent_dict, &cols.agent_ids, idx),
                            GroupDim::Model => dict_val(&cols.model_dict, &cols.model_ids, idx),
                            GroupDim::Provider => {
                                dict_val(&cols.provider_dict, &cols.provider_ids, idx)
                            }
                            GroupDim::ToolName => dict_val(&cols.tool_dict, &cols.tool_ids, idx),
                            GroupDim::Status => status,
                            GroupDim::SpanType => {
                                dict_val(&cols.span_type_dict, &cols.span_type_ids, idx)
                            }
                            GroupDim::Name => dict_val_u32(&cols.name_dict, &cols.name_ids, idx),
                            GroupDim::Attr(path) => attr_maps
                                .get(path)
                                .and_then(|m| m.get(&ord))
                                .map(String::as_str)
                                .unwrap_or(""),
                            GroupDim::Label(k) => ann_lookup
                                .as_ref()
                                .and_then(|al| al.label_for_span(tid, sh, th, k))
                                .unwrap_or(""),
                        };
                        key_vals.push(if v.is_empty() {
                            "(none)".to_string()
                        } else {
                            v.to_string()
                        });
                    }

                    if let Some(ref al) = ann_lookup {
                        for (i, sk) in score_keys_lower.iter().enumerate() {
                            score_buf[i] = al.score_for_span(tid, sh, th, sk);
                        }
                    }

                    let bkt = bucket_ms.map(|b| align_bucket(ts, b));
                    let gkey = (bkt, key_vals);
                    if !groups.contains_key(&gkey) && groups.len() >= MAX_AGGREGATE_GROUPS {
                        return Err(KuraError::InvalidInput(format!(
                            "aggregate exceeded {MAX_AGGREGATE_GROUPS}-group cardinality limit; remove high-cardinality group_by dimensions or narrow window"
                        )));
                    }
                    attr_acc.record(&attr_plan, &gkey, &attr_vals, ord, sh);
                    let acc = groups
                        .entry(gkey)
                        .or_insert_with(|| GroupAccum::new(score_keys_lower.len()));
                    acc.record(
                        cols.duration_ms[idx],
                        is_error_status(status),
                        i64::from(cols.input_tokens[idx]),
                        i64::from(cols.output_tokens[idx]),
                        pico_usd(cols.cost_usd[idx]),
                        &score_buf,
                    );
                }
            }
        }
        AggregateGrain::Traces => {
            // 2-pass entity rollup so results are 100% invariant to run/compaction layout AND
            // `q` / window selects complete traces (never half-traces!).
            // Pass 1: identify candidate TraceIds that have at least one span matching `q` and the window.
            let has_filter = expr.is_some()
                || req.window_start_ms.is_some()
                || req.window_end_ms.is_some();
            let mut candidate_traces: HashSet<TraceId> = HashSet::new();
            if has_filter {
                for run in &primary_runs {
                    check_cancelled(cancelled)?;
                    let cols = load_cols(io, run).await?.ok_or_else(|| {
                        KuraError::InvalidInput(
                            "legacy runs require POST /v1/compact before running aggregates".into(),
                        )
                    })?;
                    let routes = load_routes(io, run).await?;
                    let matched = matched_ordinals_in_run(
                        io,
                        run,
                        &cols,
                        &routes,
                        expr.as_ref(),
                        &parsed_anns,
                        &dd,
                        cancelled,
                    )
                    .await?;
                    if matched.is_empty() {
                        continue;
                    }
                    let n_rows = cols.start_time_ms.len();
                    let ord_traces = build_ordinal_traces(&routes, n_rows);
                    for ord in matched.iter() {
                        let idx = ord as usize;
                        if idx >= n_rows {
                            continue;
                        }
                        let ts = cols.start_time_ms[idx];
                        let end_ms = ts.saturating_add(cols.duration_ms[idx].max(0));
                        if req.window_start_ms.is_some_and(|ws| end_ms < ws) {
                            continue;
                        }
                        if req.window_end_ms.is_some_and(|we| ts > we) {
                            continue;
                        }
                        if let Some(tid) = ord_traces[idx] {
                            if !candidate_traces.contains(&tid)
                                && candidate_traces.len() >= MAX_ENTITY_ROLLUP
                            {
                                return Err(KuraError::InvalidInput(format!(
                                    "aggregate matched more than {MAX_ENTITY_ROLLUP} traces; narrow window_start_ms/window_end_ms or q filter"
                                )));
                            }
                            candidate_traces.insert(tid);
                        }
                    }
                }
            }

            struct TraceRollup {
                thread_id: String,
                earliest_ts: i64,
                latest_end_ms: i64,
                has_root_meta: bool,
                agent: String,
                model: String,
                model_ts: i64,
                provider: String,
                provider_ts: i64,
                tool_name: String,
                tool_ts: i64,
                status: String,
                span_type: String,
                name: String,
                attrs: HashMap<String, (i64, String)>,
                has_error: bool,
                sum_in: i64,
                sum_out: i64,
                sum_cost: i128,
            }
            let mut traces: HashMap<TraceId, TraceRollup> = HashMap::new();

            // Pass 2: roll up ALL spans of every candidate trace across ALL live runs
            // (pruned via Bloom `may_contain_trace` when filtering).
            let blooms = match has_filter && !candidate_traces.is_empty() {
                true => crate::bloom_load::load_blooms_for_traces(io, &manifest.live_runs, candidate_traces.iter()).await,
                false => Default::default(),
            };
            let runs_to_rollup: Vec<&crate::run::RunRef> = if has_filter {
                if candidate_traces.is_empty() {
                    Vec::new()
                } else {
                    manifest
                        .live_runs
                        .iter()
                        .filter(|r| candidate_traces.iter().any(|&t| blooms.may_contain_trace(r, t)))
                        .collect()
                }
            } else {
                manifest.live_runs.iter().collect()
            };

            for run in runs_to_rollup {
                check_cancelled(cancelled)?;
                let routes = load_routes(io, run).await?;
                let mut run_ords = RoaringBitmap::new();
                if has_filter {
                    for &tid in &candidate_traces {
                        if let Ok(pos) = routes.traces.binary_search_by_key(&tid, |(t, _)| *t) {
                            for &(lo, hi) in &routes.traces[pos].1 {
                                run_ords.insert_range(lo..hi);
                            }
                        }
                    }
                    if run_ords.is_empty() {
                        continue;
                    }
                }
                let cols = load_cols(io, run).await?.ok_or_else(|| {
                    KuraError::InvalidInput(
                        "legacy runs require POST /v1/compact before running aggregates".into(),
                    )
                })?;
                let n_rows = cols.start_time_ms.len();
                if !has_filter {
                    run_ords.insert_range(0..(n_rows as u32));
                }
                dd.strip(run, &mut run_ords);
                let ord_traces = build_ordinal_traces(&routes, n_rows);
                let ord_threads = build_ordinal_threads(&routes, n_rows);
                let attr_maps =
                    build_attr_dim_lookups(io, run, &run_ords, &attr_paths, cancelled).await?;

                for ord in run_ords.iter() {
                    let idx = ord as usize;
                    if idx >= n_rows {
                        continue;
                    }
                    let Some(tid) = ord_traces[idx] else {
                        continue;
                    };
                    spans_scanned += 1;
                    if spans_scanned & 255 == 0 {
                        check_cancelled(cancelled)?;
                    }
                    if spans_scanned > MAX_AGGREGATE_SCAN_SPANS {
                        return Err(KuraError::InvalidInput(format!(
                            "aggregate query exceeded {MAX_AGGREGATE_SCAN_SPANS}-span scan limit; add window_start_ms/window_end_ms or q filter"
                        )));
                    }
                    if !traces.contains_key(&tid) && traces.len() >= MAX_ENTITY_ROLLUP {
                        return Err(KuraError::InvalidInput(format!(
                            "aggregate exceeded {MAX_ENTITY_ROLLUP}-trace rollup limit; narrow window_start_ms/window_end_ms or q filter"
                        )));
                    }
                    let ts = cols.start_time_ms[idx];
                    let end_ms = ts.saturating_add(cols.duration_ms[idx].max(0));
                    let status = dict_val(&cols.status_dict, &cols.status_ids, idx);
                    let agent = dict_val(&cols.agent_dict, &cols.agent_ids, idx);
                    let model = dict_val(&cols.model_dict, &cols.model_ids, idx);
                    let provider = dict_val(&cols.provider_dict, &cols.provider_ids, idx);
                    let tool_name = dict_val(&cols.tool_dict, &cols.tool_ids, idx);
                    let span_type = dict_val(&cols.span_type_dict, &cols.span_type_ids, idx);
                    let name = dict_val_u32(&cols.name_dict, &cols.name_ids, idx);
                    let is_root = cols.has_tree_cols && cols.parent_hash[idx] == 0;
                    let th = ord_threads[idx];

                    let entry = traces.entry(tid).or_insert_with(|| TraceRollup {
                        thread_id: th.to_string(),
                        earliest_ts: ts,
                        latest_end_ms: end_ms,
                        has_root_meta: is_root,
                        agent: agent.to_string(),
                        model: String::new(),
                        model_ts: i64::MAX,
                        provider: String::new(),
                        provider_ts: i64::MAX,
                        tool_name: String::new(),
                        tool_ts: i64::MAX,
                        status: status.to_string(),
                        span_type: span_type.to_string(),
                        name: name.to_string(),
                        attrs: HashMap::new(),
                        has_error: false,
                        sum_in: 0,
                        sum_out: 0,
                        sum_cost: 0,
                    });
                    if entry.thread_id.is_empty() && !th.is_empty() {
                        entry.thread_id = th.to_string();
                    }
                    if is_root || (!entry.has_root_meta && ts < entry.earliest_ts) {
                        if is_root {
                            entry.has_root_meta = true;
                        }
                        entry.agent = agent.to_string();
                        entry.status = status.to_string();
                        entry.span_type = span_type.to_string();
                        entry.name = name.to_string();
                    }
                    if !model.is_empty()
                        && (ts < entry.model_ts
                            || (ts == entry.model_ts && model < entry.model.as_str()))
                    {
                        entry.model = model.to_string();
                        entry.model_ts = ts;
                    }
                    if !provider.is_empty()
                        && (ts < entry.provider_ts
                            || (ts == entry.provider_ts && provider < entry.provider.as_str()))
                    {
                        entry.provider = provider.to_string();
                        entry.provider_ts = ts;
                    }
                    if !tool_name.is_empty()
                        && (ts < entry.tool_ts
                            || (ts == entry.tool_ts && tool_name < entry.tool_name.as_str()))
                    {
                        entry.tool_name = tool_name.to_string();
                        entry.tool_ts = ts;
                    }
                    for path in &attr_paths {
                        if let Some(val) = attr_maps.get(path).and_then(|m| m.get(&ord)) {
                            let replace = match entry.attrs.get(path) {
                                None => true,
                                Some((prev_ts, prev_val)) => {
                                    ts < *prev_ts || (ts == *prev_ts && val < prev_val)
                                }
                            };
                            if replace {
                                entry.attrs.insert(path.clone(), (ts, val.clone()));
                            }
                        }
                    }
                    entry.earliest_ts = entry.earliest_ts.min(ts);
                    entry.latest_end_ms = entry.latest_end_ms.max(end_ms);
                    if is_error_status(status) {
                        entry.has_error = true;
                    }
                    entry.sum_in = entry
                        .sum_in
                        .saturating_add(i64::from(cols.input_tokens[idx]).max(0));
                    entry.sum_out = entry
                        .sum_out
                        .saturating_add(i64::from(cols.output_tokens[idx]).max(0));
                    entry.sum_cost = entry.sum_cost.saturating_add(pico_usd(cols.cost_usd[idx]));
                }
            }

            let mut score_buf = vec![None; score_keys_lower.len()];
            for (tid, tr) in traces {
                if let Some(ws) = req.window_start_ms {
                    if tr.latest_end_ms < ws {
                        continue;
                    }
                }
                if let Some(we) = req.window_end_ms {
                    if tr.earliest_ts > we {
                        continue;
                    }
                }
                let mut key_vals = Vec::with_capacity(dims.len());
                for d in &dims {
                    let v: &str = match d {
                        GroupDim::Agent => &tr.agent,
                        GroupDim::Model => &tr.model,
                        GroupDim::Provider => &tr.provider,
                        GroupDim::ToolName => &tr.tool_name,
                        GroupDim::Status => {
                            if tr.has_error {
                                "error"
                            } else {
                                &tr.status
                            }
                        }
                        GroupDim::SpanType => &tr.span_type,
                        GroupDim::Name => &tr.name,
                        GroupDim::Attr(path) => tr
                            .attrs
                            .get(path)
                            .map(|(_, v)| v.as_str())
                            .unwrap_or(""),
                        GroupDim::Label(k) => ann_lookup
                            .as_ref()
                            .and_then(|al| al.label_for_trace(tid, &tr.thread_id, k))
                            .unwrap_or(""),
                    };
                    key_vals.push(if v.is_empty() {
                        "(none)".to_string()
                    } else {
                        v.to_string()
                    });
                }
                if let Some(ref al) = ann_lookup {
                    for (i, sk) in score_keys_lower.iter().enumerate() {
                        score_buf[i] = al.score_for_trace(tid, &tr.thread_id, sk);
                    }
                }
                let bkt = bucket_ms.map(|b| align_bucket(tr.earliest_ts, b));
                let gkey = (bkt, key_vals);
                if !groups.contains_key(&gkey) && groups.len() >= MAX_AGGREGATE_GROUPS {
                    return Err(KuraError::InvalidInput(format!(
                        "aggregate exceeded {MAX_AGGREGATE_GROUPS}-group cardinality limit; remove high-cardinality group_by dimensions or narrow window"
                    )));
                }
                let acc = groups
                    .entry(gkey)
                    .or_insert_with(|| GroupAccum::new(score_keys_lower.len()));
                acc.record(
                    tr.latest_end_ms.saturating_sub(tr.earliest_ts),
                    tr.has_error,
                    tr.sum_in,
                    tr.sum_out,
                    tr.sum_cost,
                    &score_buf,
                );
            }
        }
        AggregateGrain::Threads => {
            // 2-pass entity rollup so thread totals are 100% invariant to run/compaction layout
            // AND `q` / window selects complete threads!
            let has_filter = expr.is_some()
                || req.window_start_ms.is_some()
                || req.window_end_ms.is_some();
            let mut candidate_threads: HashSet<String> = HashSet::new();
            if has_filter {
                for run in &primary_runs {
                    check_cancelled(cancelled)?;
                    let cols = load_cols(io, run).await?.ok_or_else(|| {
                        KuraError::InvalidInput(
                            "legacy runs require POST /v1/compact before running aggregates".into(),
                        )
                    })?;
                    let routes = load_routes(io, run).await?;
                    let matched = matched_ordinals_in_run(
                        io,
                        run,
                        &cols,
                        &routes,
                        expr.as_ref(),
                        &parsed_anns,
                        &dd,
                        cancelled,
                    )
                    .await?;
                    if matched.is_empty() {
                        continue;
                    }
                    let n_rows = cols.start_time_ms.len();
                    let ord_threads = build_ordinal_threads(&routes, n_rows);
                    for ord in matched.iter() {
                        let idx = ord as usize;
                        if idx >= n_rows {
                            continue;
                        }
                        let th = ord_threads[idx];
                        if th.is_empty() {
                            continue;
                        }
                        let ts = cols.start_time_ms[idx];
                        let end_ms = ts.saturating_add(cols.duration_ms[idx].max(0));
                        if req.window_start_ms.is_some_and(|ws| end_ms < ws) {
                            continue;
                        }
                        if req.window_end_ms.is_some_and(|we| ts > we) {
                            continue;
                        }
                        if !candidate_threads.contains(th) {
                            if candidate_threads.len() >= MAX_ENTITY_ROLLUP {
                                return Err(KuraError::InvalidInput(format!(
                                    "aggregate matched more than {MAX_ENTITY_ROLLUP} threads; narrow window_start_ms/window_end_ms or q filter"
                                )));
                            }
                            candidate_threads.insert(th.to_string());
                        }
                    }
                }
            }

            struct ThreadRollup {
                earliest_ts: i64,
                latest_end_ms: i64,
                agent: String,
                model: String,
                model_ts: i64,
                provider: String,
                provider_ts: i64,
                tool_name: String,
                tool_ts: i64,
                last_status: String,
                span_type: String,
                name: String,
                attrs: HashMap<String, (i64, String)>,
                has_error: bool,
                sum_in: i64,
                sum_out: i64,
                sum_cost: i128,
                trace_ids: HashSet<TraceId>,
            }
            let mut threads: HashMap<String, ThreadRollup> = HashMap::new();

            let blooms = match has_filter && !candidate_threads.is_empty() {
                true => crate::bloom_load::load_blooms_for_threads(io, &manifest.live_runs, candidate_threads.iter()).await,
                false => Default::default(),
            };
            let runs_to_rollup: Vec<&crate::run::RunRef> = if has_filter {
                if candidate_threads.is_empty() {
                    Vec::new()
                } else {
                    manifest
                        .live_runs
                        .iter()
                        .filter(|r| candidate_threads.iter().any(|th| blooms.may_contain_thread(r, th)))
                        .collect()
                }
            } else {
                manifest.live_runs.iter().collect()
            };

            for run in runs_to_rollup {
                check_cancelled(cancelled)?;
                let routes = load_routes(io, run).await?;
                let mut run_ords = RoaringBitmap::new();
                if has_filter {
                    for th in &candidate_threads {
                        if let Ok(pos) = routes
                            .threads
                            .binary_search_by(|(t, _, _)| t.as_str().cmp(th.as_str()))
                        {
                            let (_, lo, hi) = &routes.threads[pos];
                            run_ords.insert_range(*lo..*hi);
                        }
                    }
                    if run_ords.is_empty() {
                        continue;
                    }
                }
                let cols = load_cols(io, run).await?.ok_or_else(|| {
                    KuraError::InvalidInput(
                        "legacy runs require POST /v1/compact before running aggregates".into(),
                    )
                })?;
                let n_rows = cols.start_time_ms.len();
                if !has_filter {
                    run_ords.insert_range(0..(n_rows as u32));
                }
                dd.strip(run, &mut run_ords);
                let ord_traces = build_ordinal_traces(&routes, n_rows);
                let ord_threads = build_ordinal_threads(&routes, n_rows);
                let attr_maps =
                    build_attr_dim_lookups(io, run, &run_ords, &attr_paths, cancelled).await?;

                for ord in run_ords.iter() {
                    let idx = ord as usize;
                    if idx >= n_rows {
                        continue;
                    }
                    let th = ord_threads[idx];
                    if th.is_empty() {
                        continue;
                    }
                    spans_scanned += 1;
                    if spans_scanned & 255 == 0 {
                        check_cancelled(cancelled)?;
                    }
                    if spans_scanned > MAX_AGGREGATE_SCAN_SPANS {
                        return Err(KuraError::InvalidInput(format!(
                            "aggregate query exceeded {MAX_AGGREGATE_SCAN_SPANS}-span scan limit; add window_start_ms/window_end_ms or q filter"
                        )));
                    }
                    if !threads.contains_key(th) && threads.len() >= MAX_ENTITY_ROLLUP {
                        return Err(KuraError::InvalidInput(format!(
                            "aggregate exceeded {MAX_ENTITY_ROLLUP}-thread rollup limit; narrow window_start_ms/window_end_ms or q filter"
                        )));
                    }
                    let ts = cols.start_time_ms[idx];
                    let end_ms = ts.saturating_add(cols.duration_ms[idx].max(0));
                    let status = dict_val(&cols.status_dict, &cols.status_ids, idx);
                    let agent = dict_val(&cols.agent_dict, &cols.agent_ids, idx);
                    let model = dict_val(&cols.model_dict, &cols.model_ids, idx);
                    let provider = dict_val(&cols.provider_dict, &cols.provider_ids, idx);
                    let tool_name = dict_val(&cols.tool_dict, &cols.tool_ids, idx);
                    let span_type = dict_val(&cols.span_type_dict, &cols.span_type_ids, idx);
                    let name = dict_val_u32(&cols.name_dict, &cols.name_ids, idx);

                    let entry = threads
                        .entry(th.to_string())
                        .or_insert_with(|| ThreadRollup {
                            earliest_ts: ts,
                            latest_end_ms: end_ms,
                            agent: agent.to_string(),
                            model: String::new(),
                            model_ts: i64::MAX,
                            provider: String::new(),
                            provider_ts: i64::MAX,
                            tool_name: String::new(),
                            tool_ts: i64::MAX,
                            last_status: status.to_string(),
                            span_type: span_type.to_string(),
                            name: name.to_string(),
                            attrs: HashMap::new(),
                            has_error: false,
                            sum_in: 0,
                            sum_out: 0,
                            sum_cost: 0,
                            trace_ids: HashSet::new(),
                        });
                    if ts < entry.earliest_ts {
                        entry.earliest_ts = ts;
                        entry.agent = agent.to_string();
                        entry.span_type = span_type.to_string();
                        entry.name = name.to_string();
                    }
                    if end_ms >= entry.latest_end_ms {
                        entry.latest_end_ms = end_ms;
                        entry.last_status = status.to_string();
                    }
                    if !model.is_empty()
                        && (ts < entry.model_ts
                            || (ts == entry.model_ts && model < entry.model.as_str()))
                    {
                        entry.model = model.to_string();
                        entry.model_ts = ts;
                    }
                    if !provider.is_empty()
                        && (ts < entry.provider_ts
                            || (ts == entry.provider_ts && provider < entry.provider.as_str()))
                    {
                        entry.provider = provider.to_string();
                        entry.provider_ts = ts;
                    }
                    if !tool_name.is_empty()
                        && (ts < entry.tool_ts
                            || (ts == entry.tool_ts && tool_name < entry.tool_name.as_str()))
                    {
                        entry.tool_name = tool_name.to_string();
                        entry.tool_ts = ts;
                    }
                    for path in &attr_paths {
                        if let Some(val) = attr_maps.get(path).and_then(|m| m.get(&ord)) {
                            let replace = match entry.attrs.get(path) {
                                None => true,
                                Some((prev_ts, prev_val)) => {
                                    ts < *prev_ts || (ts == *prev_ts && val < prev_val)
                                }
                            };
                            if replace {
                                entry.attrs.insert(path.clone(), (ts, val.clone()));
                            }
                        }
                    }
                    if is_error_status(status) {
                        entry.has_error = true;
                    }
                    if let Some(tid) = ord_traces[idx] {
                        entry.trace_ids.insert(tid);
                    }
                    entry.sum_in = entry
                        .sum_in
                        .saturating_add(i64::from(cols.input_tokens[idx]).max(0));
                    entry.sum_out = entry
                        .sum_out
                        .saturating_add(i64::from(cols.output_tokens[idx]).max(0));
                    entry.sum_cost = entry.sum_cost.saturating_add(pico_usd(cols.cost_usd[idx]));
                }
            }

            let mut score_buf = vec![None; score_keys_lower.len()];
            for (thread_id, th) in threads {
                if let Some(ws) = req.window_start_ms {
                    if th.latest_end_ms < ws {
                        continue;
                    }
                }
                if let Some(we) = req.window_end_ms {
                    if th.earliest_ts > we {
                        continue;
                    }
                }
                let mut key_vals = Vec::with_capacity(dims.len());
                for d in &dims {
                    let v: &str = match d {
                        GroupDim::Agent => &th.agent,
                        GroupDim::Model => &th.model,
                        GroupDim::Provider => &th.provider,
                        GroupDim::ToolName => &th.tool_name,
                        GroupDim::Status => &th.last_status,
                        GroupDim::SpanType => &th.span_type,
                        GroupDim::Name => &th.name,
                        GroupDim::Attr(path) => th
                            .attrs
                            .get(path)
                            .map(|(_, v)| v.as_str())
                            .unwrap_or(""),
                        GroupDim::Label(k) => ann_lookup
                            .as_ref()
                            .and_then(|al| al.label_for_thread(&thread_id, &th.trace_ids, k))
                            .unwrap_or(""),
                    };
                    key_vals.push(if v.is_empty() {
                        "(none)".to_string()
                    } else {
                        v.to_string()
                    });
                }
                if let Some(ref al) = ann_lookup {
                    for (i, sk) in score_keys_lower.iter().enumerate() {
                        score_buf[i] = al.score_for_thread(&thread_id, &th.trace_ids, sk);
                    }
                }
                let bkt = bucket_ms.map(|b| align_bucket(th.earliest_ts, b));
                let gkey = (bkt, key_vals);
                if !groups.contains_key(&gkey) && groups.len() >= MAX_AGGREGATE_GROUPS {
                    return Err(KuraError::InvalidInput(format!(
                        "aggregate exceeded {MAX_AGGREGATE_GROUPS}-group cardinality limit; remove high-cardinality group_by dimensions or narrow window"
                    )));
                }
                let acc = groups
                    .entry(gkey)
                    .or_insert_with(|| GroupAccum::new(score_keys_lower.len()));
                acc.record(
                    th.latest_end_ms.saturating_sub(th.earliest_ts),
                    th.has_error,
                    th.sum_in,
                    th.sum_out,
                    th.sum_cost,
                    &score_buf,
                );
            }
        }
    }

    let _ = secondary_runs;
    let total_groups = groups.len();
    let mut total_items = 0u64;
    let mut ranked: Vec<(Option<i64>, Vec<String>, GroupAccum, GroupMetrics)> =
        Vec::with_capacity(total_groups);
    for ((bkt, vals), mut acc) in groups {
        total_items = total_items.saturating_add(acc.count);
        let m = acc.compute_metrics();
        ranked.push((bkt, vals, acc, m));
    }

    // Sort and truncate to `limit` BEFORE cloning dimension/score key names into `BTreeMap`s.
    ranked.sort_by(|a, b| match sort_by {
        SortBy::BucketStartMs => a
            .0
            .cmp(&b.0)
            .then_with(|| b.2.count.cmp(&a.2.count))
            .then_with(|| a.1.cmp(&b.1)),
        SortBy::Count => b
            .2
            .count
            .cmp(&a.2.count)
            .then_with(|| a.0.cmp(&b.0))
            .then_with(|| a.1.cmp(&b.1)),
        SortBy::ErrorRate => b
            .3
            .error_rate
            .total_cmp(&a.3.error_rate)
            .then_with(|| b.2.count.cmp(&a.2.count))
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.0.cmp(&b.0)),
        SortBy::P95DurationMs => b
            .3
            .p95_duration_ms
            .cmp(&a.3.p95_duration_ms)
            .then_with(|| b.2.count.cmp(&a.2.count))
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.0.cmp(&b.0)),
        SortBy::SumCostUsd => b
            .2
            .sum_cost_pico
            .cmp(&a.2.sum_cost_pico)
            .then_with(|| b.2.count.cmp(&a.2.count))
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.0.cmp(&b.0)),
        SortBy::SumTokens => b
            .3
            .sum_tokens
            .cmp(&a.3.sum_tokens)
            .then_with(|| b.2.count.cmp(&a.2.count))
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.0.cmp(&b.0)),
    });
    ranked.truncate(limit);

    let rows: Vec<AggregateBucketRow> = ranked
        .into_iter()
        .map(|(bkt, vals, acc, m)| {
            let attr_metrics = attr_acc.finish(&attr_plan, &(bkt, vals.clone()));
            AggregateBucketRow { attr_metrics, ..acc.into_row(m, bkt, &dim_names, vals, &score_keys_clean) }
        })
        .collect();

    Ok(AggregateResponse {
        grain: req.grain,
        bucket_ms,
        total_items,
        total_groups,
        spans_scanned,
        rows,
    })
}
