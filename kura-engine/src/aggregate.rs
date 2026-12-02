//! Wave 7: Sidecar-only aggregate analytics (`POST /v1/aggregate` / MCP `kura_aggregate`).
//!
//! Computes grouped rollups, time-bucketed trends, latency percentiles (p50/p95/p99),
//! error rates, token/cost sums & averages, and annotation score averages across
//! `spans`, `traces`, or `threads` using ONLY `ColsSidecar` (`KRCL2`), `RoutesSidecar`,
//! `FtsIndex` (`fts_v3`), and `.kannot` annotations — zero Parquet reads unless `q`
//! contains a quoted phrase producing `maybe` rows.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use roaring::RoaringBitmap;

use crate::catalog::{effective_annotations, load_all_annotations, Manifest};
use crate::index::{fetch_postings_union, lower_like_duckdb};
use crate::model::{
    AggregateBucketRow, AggregateGrain, AggregateRequest, AggregateResponse, Annotation,
    KuraError, Result, SpanId, TraceId,
};
use crate::run::{
    hash_span_id64, load_cols, load_fts, load_routes, read_text_columns_for_ordinals_uncached,
    ColsSidecar, RoutesSidecar,
};
use crate::search::{
    eval_expr_in_run, expr_needs_annotations, expr_requires_v3_fts, expr_verify_columns,
    parse_annotations_once, parse_query, run_may_match_time_bounds, verify_row_resolved, Expr,
};
use crate::store::RunIo;

const MAX_AGGREGATE_SCAN_SPANS: usize = 1_000_000;
const MAX_AGGREGATE_GROUPS: usize = 50_000;
const MAX_GROUP_BY_DIMS: usize = 4;
const MAX_SCORE_KEYS: usize = 8;
const MAX_ATTR_DISTINCT_PER_RUN: usize = 1_024;
const MAX_DURATION_SAMPLES_PER_GROUP: usize = 4_096;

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
    ts_ms.div_euclid(bucket_ms) * bucket_ms
}

/// Indexed effective annotations for O(1) label & score lookup during aggregation.
struct AnnLookup {
    by_span: HashMap<(TraceId, u64), Vec<Annotation>>,
    by_trace: HashMap<TraceId, Vec<Annotation>>,
    by_thread: HashMap<String, Vec<Annotation>>,
}

impl AnnLookup {
    fn from_effective(anns: Vec<Annotation>) -> Self {
        let mut by_span: HashMap<(TraceId, u64), Vec<Annotation>> = HashMap::new();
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
                by_span.entry((t, h)).or_default().push(a);
                continue;
            }
            if let Some(t) = tid {
                by_trace.entry(t).or_default().push(a.clone());
            }
            if let Some(ref th) = a.thread_id {
                if !th.is_empty() {
                    by_thread.entry(th.clone()).or_default().push(a);
                }
            }
        }
        Self {
            by_span,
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

    fn score_for_span(
        &self,
        tid: Option<TraceId>,
        span_hash: u64,
        thread_id: &str,
        key_lower: &str,
    ) -> Option<f64> {
        if let Some(t) = tid {
            if span_hash != 0 {
                if let Some(list) = self.by_span.get(&(t, span_hash)) {
                    if let Some(sc) = find_score(list, key_lower) {
                        return Some(sc);
                    }
                }
            }
            if let Some(list) = self.by_trace.get(&t) {
                if let Some(sc) = find_score(list, key_lower) {
                    return Some(sc);
                }
            }
        }
        if !thread_id.is_empty() {
            if let Some(list) = self.by_thread.get(thread_id) {
                if let Some(sc) = find_score(list, key_lower) {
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
        if !thread_id.is_empty() {
            if let Some(list) = self.by_thread.get(thread_id) {
                if let Some(lbl) = find_label(list, key_lower) {
                    return Some(lbl);
                }
            }
        }
        None
    }

    fn score_for_trace(&self, tid: TraceId, thread_id: &str, key_lower: &str) -> Option<f64> {
        if let Some(list) = self.by_trace.get(&tid) {
            if let Some(sc) = find_score(list, key_lower) {
                return Some(sc);
            }
        }
        if !thread_id.is_empty() {
            if let Some(list) = self.by_thread.get(thread_id) {
                if let Some(sc) = find_score(list, key_lower) {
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
        // Fall back to deterministic min TraceId that carries a label for `key_lower`.
        let mut sorted: Vec<TraceId> = trace_ids.iter().copied().collect();
        sorted.sort_unstable();
        for tid in sorted {
            if let Some(list) = self.by_trace.get(&tid) {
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
    ) -> Option<f64> {
        if !thread_id.is_empty() {
            if let Some(list) = self.by_thread.get(thread_id) {
                if let Some(sc) = find_score(list, key_lower) {
                    return Some(sc);
                }
            }
        }
        let mut sum = 0.0f64;
        let mut cnt = 0u64;
        for tid in trace_ids {
            if let Some(list) = self.by_trace.get(tid) {
                if let Some(sc) = find_score(list, key_lower) {
                    sum += sc;
                    cnt += 1;
                }
            }
        }
        (cnt > 0).then(|| sum / (cnt as f64))
    }
}

fn find_label<'a>(list: &'a [Annotation], key_lower: &str) -> Option<&'a str> {
    list.iter()
        .rev()
        .find(|a| a.key.eq_ignore_ascii_case(key_lower) && a.label.is_some())
        .and_then(|a| a.label.as_deref())
}

fn find_score(list: &[Annotation], key_lower: &str) -> Option<f64> {
    list.iter()
        .rev()
        .find(|a| a.key.eq_ignore_ascii_case(key_lower) && a.score.is_some())
        .and_then(|a| a.score)
}

struct GroupAccum {
    count: u64,
    error_count: u64,
    sum_duration_ms: i128,
    durations: Vec<i64>,
    sum_input_tokens: i64,
    sum_output_tokens: i64,
    sum_cost_usd: f64,
    score_sums: Vec<(f64, u64)>,
}

impl GroupAccum {
    fn new(n_scores: usize) -> Self {
        Self {
            count: 0,
            error_count: 0,
            sum_duration_ms: 0,
            durations: Vec::new(),
            sum_input_tokens: 0,
            sum_output_tokens: 0,
            sum_cost_usd: 0.0,
            score_sums: vec![(0.0, 0); n_scores],
        }
    }

    fn record(
        &mut self,
        duration_ms: i64,
        is_error: bool,
        in_tok: i64,
        out_tok: i64,
        cost: f64,
        scores: &[Option<f64>],
    ) {
        self.count += 1;
        if is_error {
            self.error_count += 1;
        }
        self.sum_duration_ms += i128::from(duration_ms.max(0));
        if self.durations.len() < MAX_DURATION_SAMPLES_PER_GROUP {
            self.durations.push(duration_ms.max(0));
        } else {
            // Deterministic hash-based reservoir replacement so memory stays bounded while
            // percentiles remain accurate and repeatable across runs.
            let slot = (self.count.wrapping_mul(6364136223846793005).wrapping_add(1))
                % self.count;
            if (slot as usize) < MAX_DURATION_SAMPLES_PER_GROUP {
                self.durations[slot as usize] = duration_ms.max(0);
            }
        }
        self.sum_input_tokens = self.sum_input_tokens.saturating_add(in_tok);
        self.sum_output_tokens = self.sum_output_tokens.saturating_add(out_tok);
        self.sum_cost_usd += cost;
        for (i, sc) in scores.iter().enumerate() {
            if let Some(v) = sc {
                if v.is_finite() {
                    self.score_sums[i].0 += *v;
                    self.score_sums[i].1 += 1;
                }
            }
        }
    }

    fn finalize(
        mut self,
        bucket_start_ms: Option<i64>,
        dim_names: &[String],
        group_vals: Vec<String>,
        score_keys: &[String],
    ) -> AggregateBucketRow {
        let mut group = BTreeMap::new();
        for (k, v) in dim_names.iter().zip(group_vals.into_iter()) {
            group.insert(k.clone(), v);
        }
        self.durations.sort_unstable();
        let p50 = percentile_sorted(&self.durations, 0.50);
        let p95 = percentile_sorted(&self.durations, 0.95);
        let p99 = percentile_sorted(&self.durations, 0.99);
        let denom = self.count.max(1) as f64;
        let sum_tokens = self.sum_input_tokens.saturating_add(self.sum_output_tokens);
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
            error_rate: (self.error_count as f64) / denom,
            p50_duration_ms: p50,
            p95_duration_ms: p95,
            p99_duration_ms: p99,
            avg_duration_ms: (self.sum_duration_ms as f64) / denom,
            sum_input_tokens: self.sum_input_tokens,
            sum_output_tokens: self.sum_output_tokens,
            sum_tokens,
            avg_tokens: (sum_tokens as f64) / denom,
            sum_cost_usd: self.sum_cost_usd,
            avg_cost_usd: self.sum_cost_usd / denom,
            avg_scores,
        }
    }
}

fn percentile_sorted(sorted: &[i64], q: f64) -> i64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = (((sorted.len() - 1) as f64) * q).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn build_ordinal_traces(routes: &RoutesSidecar, n_rows: usize) -> Vec<Option<TraceId>> {
    let mut out = vec![None; n_rows];
    for &(tid, ref intervals) in &routes.traces {
        for &(lo, hi) in intervals {
            let start = (lo as usize).min(n_rows);
            let end = (hi as usize).min(n_rows);
            for slot in &mut out[start..end] {
                *slot = Some(tid);
            }
        }
    }
    out
}

fn build_ordinal_threads<'a>(routes: &'a RoutesSidecar, n_rows: usize) -> Vec<&'a str> {
    let mut out = vec![""; n_rows];
    for (th, lo, hi) in &routes.threads {
        let start = (*lo as usize).min(n_rows);
        let end = (*hi as usize).min(n_rows);
        for slot in &mut out[start..end] {
            *slot = th.as_str();
        }
    }
    out
}

fn dict_val<'a>(dict: &'a [String], ids: &[u16], ord: usize) -> &'a str {
    ids.get(ord)
        .and_then(|&id| dict.get(id as usize))
        .map(String::as_str)
        .unwrap_or("")
}

fn dict_val_u32<'a>(dict: &'a [String], ids: &[u32], ord: usize) -> &'a str {
    ids.get(ord)
        .and_then(|&id| dict.get(id as usize))
        .map(String::as_str)
        .unwrap_or("")
}

#[inline]
fn is_error_status(status: &str) -> bool {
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
) -> Result<RoaringBitmap> {
    let n_rows = cols.start_time_ms.len() as u32;
    let Some(expr) = expr else {
        let mut all = RoaringBitmap::new();
        all.insert_range(0..n_rows);
        return Ok(all);
    };
    let fts = load_fts(io, run).await?;
    if expr_requires_v3_fts(expr) && !fts.is_field_prefixed() {
        return Err(KuraError::InvalidInput(
            "legacy v1/v2 FTS runs require POST /v1/compact before running filtered aggregates"
                .into(),
        ));
    }
    let eval = eval_expr_in_run(io, run, &fts, Some(cols), Some(routes), parsed_anns, expr).await?;
    let mut matched = eval.surely;
    if !eval.maybe.is_empty() {
        let (need_p, need_c, need_t) = expr_verify_columns(expr);
        let resolved = Arc::new(eval.resolved);
        let mut maybe_iter = eval.maybe.iter().peekable();
        for rg in &routes.row_groups {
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
            let text_rows = read_text_columns_for_ordinals_uncached(
                io, run, routes, &rg_ords, need_p, need_c, need_t,
            )
            .await?;
            let res_clone = resolved.clone();
            let confirmed: Vec<u32> = tokio::task::spawn_blocking(move || {
                let mut ok = Vec::new();
                for (ord, p, c, t) in text_rows {
                    let p_lo = p.as_deref().map(lower_like_duckdb);
                    let c_lo = c.as_deref().map(lower_like_duckdb);
                    let t_lo = t.as_deref().map(lower_like_duckdb);
                    if verify_row_resolved(
                        &res_clone,
                        ord,
                        p_lo.as_deref(),
                        c_lo.as_deref(),
                        t_lo.as_deref(),
                    ) {
                        ok.push(ord);
                    }
                }
                ok
            })
            .await
            .map_err(|e| KuraError::Internal(format!("aggregate verify join: {e}")))?;
            for ord in confirmed {
                matched.insert(ord);
            }
        }
    }
    Ok(matched)
}

/// Build per-ordinal value lookup vectors for each requested `attr.<path>` dimension using FTS v3
/// dictionary + postings (zero Parquet reads!).
async fn build_attr_dim_lookups(
    io: &RunIo,
    run: &crate::run::RunRef,
    n_rows: usize,
    attr_paths: &[String],
) -> Result<HashMap<String, Vec<Option<String>>>> {
    let mut out = HashMap::with_capacity(attr_paths.len());
    if attr_paths.is_empty() {
        return Ok(out);
    }
    let fts = load_fts(io, run).await?;
    for path in attr_paths {
        let pairs = fts.lookup_attr_value_refs(path, MAX_ATTR_DISTINCT_PER_RUN)?;
        let mut ord_vals: Vec<Option<String>> = vec![None; n_rows];
        for (val, pref) in pairs {
            let bm = fetch_postings_union(io, run, &fts, &[pref]).await?;
            for ord in bm.iter() {
                if let Some(slot) = ord_vals.get_mut(ord as usize) {
                    if slot.is_none() {
                        *slot = Some(val.clone());
                    }
                }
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
) -> Result<AggregateResponse> {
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
    let score_keys_clean: Vec<String> = req
        .score_keys
        .iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    let score_keys_lower: Vec<String> = score_keys_clean
        .iter()
        .map(|s| s.to_ascii_lowercase())
        .collect();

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

    // Prune runs using top-level window + query time bounds (when grain == Spans).
    // For Traces/Threads, when a window is specified, we only scan runs overlapping the window
    // (or matching `q`), then filter final rolled-up items by window bounds cleanly.
    let mut candidate_runs = Vec::new();
    for run in &manifest.live_runs {
        if let Some(ws) = req.window_start_ms {
            if run.max_start_ms < ws {
                continue;
            }
        }
        if let Some(we) = req.window_end_ms {
            if run.min_start_ms > we {
                continue;
            }
        }
        if let Some(ref e) = expr {
            if !run_may_match_time_bounds(e, run.min_start_ms, run.max_start_ms) {
                continue;
            }
        }
        candidate_runs.push(run);
    }

    let mut groups: HashMap<(Option<i64>, Vec<String>), GroupAccum> = HashMap::new();
    let mut spans_scanned = 0usize;

    match req.grain {
        AggregateGrain::Spans => {
            for run in candidate_runs {
                let cols = load_cols(io, run).await?.ok_or_else(|| {
                    KuraError::InvalidInput(
                        "legacy runs require POST /v1/compact before running aggregates".into(),
                    )
                })?;
                let routes = load_routes(io, run).await?;
                let matched =
                    matched_ordinals_in_run(io, run, &cols, &routes, expr.as_ref(), &parsed_anns)
                        .await?;
                if matched.is_empty() {
                    continue;
                }
                let n_rows = cols.start_time_ms.len();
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
                let attr_maps = build_attr_dim_lookups(io, run, n_rows, &attr_paths).await?;

                let mut score_buf = vec![None; score_keys_lower.len()];
                for ord in matched.iter() {
                    let idx = ord as usize;
                    if idx >= n_rows {
                        continue;
                    }
                    let ts = cols.start_time_ms[idx];
                    if let Some(ws) = req.window_start_ms {
                        if ts < ws {
                            continue;
                        }
                    }
                    if let Some(we) = req.window_end_ms {
                        if ts > we {
                            continue;
                        }
                    }
                    spans_scanned += 1;
                    if spans_scanned > MAX_AGGREGATE_SCAN_SPANS {
                        return Err(KuraError::InvalidInput(format!(
                            "aggregate query exceeded {MAX_AGGREGATE_SCAN_SPANS}-span scan limit; add window_start_ms/window_end_ms or q filter"
                        )));
                    }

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
                                .and_then(|v| v.get(idx))
                                .and_then(|o| o.as_deref())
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
                    let acc = groups
                        .entry(gkey)
                        .or_insert_with(|| GroupAccum::new(score_keys_lower.len()));
                    acc.record(
                        cols.duration_ms[idx],
                        is_error_status(status),
                        i64::from(cols.input_tokens[idx]),
                        i64::from(cols.output_tokens[idx]),
                        cols.cost_usd[idx],
                        &score_buf,
                    );
                }
            }
        }
        AggregateGrain::Traces => {
            struct TraceRollup {
                thread_id: String,
                earliest_ts: i64,
                latest_end_ms: i64,
                has_root_meta: bool,
                agent: String,
                model: String,
                provider: String,
                tool_name: String,
                status: String,
                span_type: String,
                name: String,
                attrs: HashMap<String, String>,
                has_error: bool,
                sum_in: i64,
                sum_out: i64,
                sum_cost: f64,
            }
            let mut traces: HashMap<TraceId, TraceRollup> = HashMap::new();

            for run in candidate_runs {
                let cols = load_cols(io, run).await?.ok_or_else(|| {
                    KuraError::InvalidInput(
                        "legacy runs require POST /v1/compact before running aggregates".into(),
                    )
                })?;
                let routes = load_routes(io, run).await?;
                let matched =
                    matched_ordinals_in_run(io, run, &cols, &routes, expr.as_ref(), &parsed_anns)
                        .await?;
                if matched.is_empty() {
                    continue;
                }
                let n_rows = cols.start_time_ms.len();
                let ord_traces = build_ordinal_traces(&routes, n_rows);
                let ord_threads = build_ordinal_threads(&routes, n_rows);
                let attr_maps = build_attr_dim_lookups(io, run, n_rows, &attr_paths).await?;

                for ord in matched.iter() {
                    let idx = ord as usize;
                    if idx >= n_rows {
                        continue;
                    }
                    let Some(tid) = ord_traces[idx] else {
                        continue;
                    };
                    spans_scanned += 1;
                    if spans_scanned > MAX_AGGREGATE_SCAN_SPANS {
                        return Err(KuraError::InvalidInput(format!(
                            "aggregate query exceeded {MAX_AGGREGATE_SCAN_SPANS}-span scan limit; add window_start_ms/window_end_ms or q filter"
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
                        model: model.to_string(),
                        provider: provider.to_string(),
                        tool_name: tool_name.to_string(),
                        status: status.to_string(),
                        span_type: span_type.to_string(),
                        name: name.to_string(),
                        attrs: HashMap::new(),
                        has_error: false,
                        sum_in: 0,
                        sum_out: 0,
                        sum_cost: 0.0,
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
                    if entry.model.is_empty() && !model.is_empty() {
                        entry.model = model.to_string();
                    }
                    if entry.provider.is_empty() && !provider.is_empty() {
                        entry.provider = provider.to_string();
                    }
                    if entry.tool_name.is_empty() && !tool_name.is_empty() {
                        entry.tool_name = tool_name.to_string();
                    }
                    for path in &attr_paths {
                        if !entry.attrs.contains_key(path) {
                            if let Some(Some(val)) = attr_maps.get(path).and_then(|v| v.get(idx)) {
                                entry.attrs.insert(path.clone(), val.clone());
                            }
                        }
                    }
                    entry.earliest_ts = entry.earliest_ts.min(ts);
                    entry.latest_end_ms = entry.latest_end_ms.max(end_ms);
                    if is_error_status(status) {
                        entry.has_error = true;
                    }
                    entry.sum_in = entry.sum_in.saturating_add(i64::from(cols.input_tokens[idx]));
                    entry.sum_out = entry.sum_out.saturating_add(i64::from(cols.output_tokens[idx]));
                    entry.sum_cost += cols.cost_usd[idx];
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
                        GroupDim::Attr(path) => tr.attrs.get(path).map(String::as_str).unwrap_or(""),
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
            struct ThreadRollup {
                earliest_ts: i64,
                latest_end_ms: i64,
                agent: String,
                model: String,
                provider: String,
                tool_name: String,
                last_status: String,
                span_type: String,
                name: String,
                attrs: HashMap<String, String>,
                has_error: bool,
                sum_in: i64,
                sum_out: i64,
                sum_cost: f64,
                trace_ids: HashSet<TraceId>,
            }
            let mut threads: HashMap<String, ThreadRollup> = HashMap::new();

            for run in candidate_runs {
                let cols = load_cols(io, run).await?.ok_or_else(|| {
                    KuraError::InvalidInput(
                        "legacy runs require POST /v1/compact before running aggregates".into(),
                    )
                })?;
                let routes = load_routes(io, run).await?;
                let matched =
                    matched_ordinals_in_run(io, run, &cols, &routes, expr.as_ref(), &parsed_anns)
                        .await?;
                if matched.is_empty() {
                    continue;
                }
                let n_rows = cols.start_time_ms.len();
                let ord_traces = build_ordinal_traces(&routes, n_rows);
                let ord_threads = build_ordinal_threads(&routes, n_rows);
                let attr_maps = build_attr_dim_lookups(io, run, n_rows, &attr_paths).await?;

                for ord in matched.iter() {
                    let idx = ord as usize;
                    if idx >= n_rows {
                        continue;
                    }
                    let th = ord_threads[idx];
                    if th.is_empty() {
                        continue;
                    }
                    spans_scanned += 1;
                    if spans_scanned > MAX_AGGREGATE_SCAN_SPANS {
                        return Err(KuraError::InvalidInput(format!(
                            "aggregate query exceeded {MAX_AGGREGATE_SCAN_SPANS}-span scan limit; add window_start_ms/window_end_ms or q filter"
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
                            model: model.to_string(),
                            provider: provider.to_string(),
                            tool_name: tool_name.to_string(),
                            last_status: status.to_string(),
                            span_type: span_type.to_string(),
                            name: name.to_string(),
                            attrs: HashMap::new(),
                            has_error: false,
                            sum_in: 0,
                            sum_out: 0,
                            sum_cost: 0.0,
                            trace_ids: HashSet::new(),
                        });
                    if ts < entry.earliest_ts {
                        entry.earliest_ts = ts;
                        entry.agent = agent.to_string();
                    }
                    if end_ms >= entry.latest_end_ms {
                        entry.latest_end_ms = end_ms;
                        entry.last_status = status.to_string();
                    }
                    if entry.model.is_empty() && !model.is_empty() {
                        entry.model = model.to_string();
                    }
                    if entry.provider.is_empty() && !provider.is_empty() {
                        entry.provider = provider.to_string();
                    }
                    if entry.tool_name.is_empty() && !tool_name.is_empty() {
                        entry.tool_name = tool_name.to_string();
                    }
                    for path in &attr_paths {
                        if !entry.attrs.contains_key(path) {
                            if let Some(Some(val)) = attr_maps.get(path).and_then(|v| v.get(idx)) {
                                entry.attrs.insert(path.clone(), val.clone());
                            }
                        }
                    }
                    if is_error_status(status) {
                        entry.has_error = true;
                    }
                    if let Some(tid) = ord_traces[idx] {
                        entry.trace_ids.insert(tid);
                    }
                    entry.sum_in = entry.sum_in.saturating_add(i64::from(cols.input_tokens[idx]));
                    entry.sum_out = entry.sum_out.saturating_add(i64::from(cols.output_tokens[idx]));
                    entry.sum_cost += cols.cost_usd[idx];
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
                        GroupDim::Attr(path) => th.attrs.get(path).map(String::as_str).unwrap_or(""),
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

    let mut total_items = 0u64;
    let mut rows: Vec<AggregateBucketRow> = Vec::with_capacity(groups.len());
    for ((bkt, vals), acc) in groups {
        total_items = total_items.saturating_add(acc.count);
        rows.push(acc.finalize(bkt, &dim_names, vals, &score_keys_clean));
    }

    rows.sort_by(|a, b| match sort_by {
        SortBy::BucketStartMs => a
            .bucket_start_ms
            .cmp(&b.bucket_start_ms)
            .then_with(|| b.count.cmp(&a.count))
            .then_with(|| a.group.cmp(&b.group)),
        SortBy::Count => b
            .count
            .cmp(&a.count)
            .then_with(|| a.bucket_start_ms.cmp(&b.bucket_start_ms))
            .then_with(|| a.group.cmp(&b.group)),
        SortBy::ErrorRate => b
            .error_rate
            .total_cmp(&a.error_rate)
            .then_with(|| b.count.cmp(&a.count))
            .then_with(|| a.group.cmp(&b.group)),
        SortBy::P95DurationMs => b
            .p95_duration_ms
            .cmp(&a.p95_duration_ms)
            .then_with(|| b.count.cmp(&a.count))
            .then_with(|| a.group.cmp(&b.group)),
        SortBy::SumCostUsd => b
            .sum_cost_usd
            .total_cmp(&a.sum_cost_usd)
            .then_with(|| b.count.cmp(&a.count))
            .then_with(|| a.group.cmp(&b.group)),
        SortBy::SumTokens => b
            .sum_tokens
            .cmp(&a.sum_tokens)
            .then_with(|| b.count.cmp(&a.count))
            .then_with(|| a.group.cmp(&b.group)),
    });

    let total_groups = rows.len();
    rows.truncate(limit);

    Ok(AggregateResponse {
        grain: req.grain,
        bucket_ms,
        total_items,
        total_groups,
        spans_scanned,
        rows,
    })
}
