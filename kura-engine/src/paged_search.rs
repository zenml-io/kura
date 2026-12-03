//! Cursor pages and seeded samples for `POST /v1/search` (and the search side of `/v1/export`).
//!
//! Page 1 of a plain search still runs the unchanged executor in `query.rs`; this module only
//! builds its `next_cursor`. Every later page, and every sampled request, evaluates the query
//! exactly over all live runs (`ExactQuery`), orders the matches by
//! `(start_time_ms DESC, span_id ASC, trace_id ASC)` (spans) or `(newest match DESC, trace_id ASC)`
//! (traces), and resumes strictly after the cursor's position. Positions are sort keys, so a
//! compaction between two pages changes nothing.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};

use crate::catalog::{effective_annotations, load_all_annotations, Manifest};
use crate::cursor::{self, Boundary, CursorKind, CursorPos, SampleSpec, TieKey};
use crate::engine::Kura;
use crate::hits::read_hit_spans;
use crate::index::FtsIndex;
use crate::model::{
    GroupCount, KuraError, Result, SearchCountMode, SearchRequest, SearchResponse,
    SearchReturnMode, SearchSpanHit, SpanId, TraceId, TraceSpan,
};
use crate::query::{phrase_candidate_matcher, span_to_complex_hit};
use crate::run::{load_cols, load_fts, load_routes, ColsSidecar, RoutesSidecar, RunRef, TextColumnReader};
use crate::search::{
    eval_expr_in_run, expr_needs_annotations, expr_needs_cols, expr_requires_v3_fts,
    expr_verify_columns, parse_annotations_once, parse_query, primary_snippet_needle,
    row_group_key, run_may_match_time_bounds, validate_group_by, Expr, ParsedAnnotation,
};
use crate::store::RunIo;

const MAX_SEARCH_PAGE: usize = 500;

/// `POST /v1/search` body: the existing search fields plus `cursor` and `sample`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PagedSearchRequest {
    #[serde(flatten)]
    pub search: SearchRequest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample: Option<SampleSpec>,
}

impl From<SearchRequest> for PagedSearchRequest {
    fn from(search: SearchRequest) -> Self {
        Self { search, cursor: None, sample: None }
    }
}

/// `POST /v1/search` response: the existing fields plus `next_cursor` (absent on the last page).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PagedSearchResponse {
    #[serde(flatten)]
    pub page: SearchResponse,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

pub(crate) fn wall_now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64
}

pub(crate) fn has_cursor(c: &Option<String>) -> bool {
    c.as_deref().is_some_and(|c| !c.is_empty())
}

fn ulid_u128(s: &str, span: bool) -> u128 {
    if span { SpanId::parse(s).map(|x| x.0).unwrap_or(0) } else { TraceId::parse(s).map(|x| x.0).unwrap_or(0) }
}

/// Sort key of a returned hit: `(start_time_ms, (span, trace))` for spans, `(.., (0, trace))` for traces.
pub(crate) fn hit_key(h: &SearchSpanHit, traces: bool) -> (i64, TieKey) {
    let trace = ulid_u128(&h.trace_id, false);
    let span = if traces { 0 } else { ulid_u128(&h.span_id, true) };
    (h.start_time_ms, (span, trace))
}

/// All `(start_ms, ordinal)` pairs of `bm`, newest first.
fn ranked(fts: &FtsIndex, bm: &RoaringBitmap) -> Vec<(i64, u32)> {
    fts.top_k_newest_ordinals(bm, bm.len() as usize)
}

/// A search expression prepared for exact evaluation (every `maybe` row verified).
pub(crate) struct ExactQuery {
    pub expr: Expr,
    annotations: Vec<ParsedAnnotation>,
    need_cols: bool,
    need_v3: bool,
    need_annotations: bool,
    verify: (bool, bool, bool),
}

/// Exact matches of one run plus the sidecars loaded on the way.
pub(crate) struct RunMatch {
    pub fts: Arc<FtsIndex>,
    pub cols: Option<Arc<ColsSidecar>>,
    pub routes: Option<Arc<RoutesSidecar>>,
    pub matched: RoaringBitmap,
}

impl ExactQuery {
    pub(crate) async fn new(io: &RunIo, manifest: &Manifest, expr: Expr, group_cols: bool) -> Result<Self> {
        let need_annotations = expr_needs_annotations(&expr);
        let annotations = if need_annotations {
            parse_annotations_once(&effective_annotations(&load_all_annotations(io, manifest).await?))
        } else {
            Vec::new()
        };
        Ok(Self {
            need_cols: expr_needs_cols(&expr) || group_cols,
            need_v3: expr_requires_v3_fts(&expr),
            verify: expr_verify_columns(&expr),
            need_annotations,
            annotations,
            expr,
        })
    }

    pub(crate) fn may_match_run(&self, run: &RunRef) -> bool {
        run_may_match_time_bounds(&self.expr, run.min_start_ms, run.max_start_ms)
    }

    /// Exact matches in `run`, keeping only rows with `start_ms <= max_start` when set.
    pub(crate) async fn eval_run(&self, io: &RunIo, run: &RunRef, max_start: Option<i64>, verified: &mut u64) -> Result<RunMatch> {
        let fts = load_fts(io, run).await?;
        let cols = if self.need_cols { load_cols(io, run).await? } else { None };
        if (self.need_cols && cols.is_none()) || (self.need_v3 && !fts.is_field_prefixed()) {
            return Err(KuraError::InvalidInput(
                "legacy runs require POST /v1/compact before running this search query".into(),
            ));
        }
        let mut routes = if self.need_annotations { Some(load_routes(io, run).await?) } else { None };
        let eval = eval_expr_in_run(io, run, &fts, cols.as_deref(), routes.as_deref(), &self.annotations, &self.expr).await?;
        let keep = |bm: RoaringBitmap| match max_start {
            Some(b) => ranked(&fts, &bm).into_iter().filter(|&(ts, _)| ts <= b).map(|(_, o)| o).collect(),
            None => bm,
        };
        let mut matched = keep(eval.surely);
        let maybe = keep(eval.maybe);
        if !maybe.is_empty() {
            let r = match routes.take() {
                Some(r) => r,
                None => load_routes(io, run).await?,
            };
            let (p, c, t) = self.verify;
            let mut reader = TextColumnReader::new(io, run, &r, p, c, t);
            let confirm = phrase_candidate_matcher(eval.resolved);
            for rg in &r.row_groups {
                let ords: Vec<u32> = maybe.range(rg.row_start..rg.row_end).collect();
                if ords.is_empty() {
                    continue;
                }
                *verified += ords.len() as u64;
                matched.extend(reader.filter_map_ordinals(&ords, confirm.clone()).await?);
            }
            drop(reader);
            routes = Some(r);
        }
        Ok(RunMatch { fts, cols, routes, matched })
    }
}

/// Row ordinal -> trace id, from the routes sidecar.
fn trace_map(routes: &RoutesSidecar) -> Vec<(u32, u32, TraceId)> {
    let mut iv: Vec<(u32, u32, TraceId)> =
        routes.traces.iter().flat_map(|(t, ivs)| ivs.iter().map(move |&(lo, hi)| (lo, hi, *t))).collect();
    iv.sort_unstable_by_key(|&(lo, _, _)| lo);
    iv
}

fn trace_at(map: &[(u32, u32, TraceId)], ord: u32) -> Option<TraceId> {
    let i = map.partition_point(|&(lo, _, _)| lo <= ord);
    let (lo, hi, t) = *map.get(i.checked_sub(1)?)?;
    (ord >= lo && ord < hi).then_some(t)
}

/// What a page asks for.
#[derive(Clone, Copy, Debug)]
pub(crate) enum PageMode {
    Spans,
    Traces,
    Sample(SampleSpec),
}

/// One page of hits with the cursor position after each hit.
pub(crate) struct CorePage {
    pub hits: Vec<SearchSpanHit>,
    pub positions: Vec<CursorPos>,
    pub more: bool,
    pub total_matches: u64,
    pub exact: bool,
    pub verified_rows: u64,
    pub groups: BTreeMap<String, u64>,
}

struct LoadedRun<'m> {
    run: &'m RunRef,
    routes: Option<Arc<RoutesSidecar>>,
}

/// Read the rows `(run_idx, ord)` as complex-search hits (one hit per row, in any order).
async fn read_rows(io: &RunIo, runs: &mut [LoadedRun<'_>], rows: &[(usize, u32)], needle: &str) -> Result<Vec<SearchSpanHit>> {
    let mut by_run: BTreeMap<usize, Vec<u32>> = BTreeMap::new();
    for &(ri, ord) in rows {
        by_run.entry(ri).or_default().push(ord);
    }
    let mut out = Vec::with_capacity(rows.len());
    for (ri, ords) in by_run {
        let lr = &mut runs[ri];
        let routes = match lr.routes.clone() {
            Some(r) => r,
            None => load_routes(io, lr.run).await?,
        };
        lr.routes = Some(routes.clone());
        let spans: Vec<TraceSpan> = read_hit_spans(io, lr.run, &routes, &ords).await?;
        out.extend(spans.iter().map(|s| span_to_complex_hit(s, needle)));
    }
    Ok(out)
}

/// Exact page of `q` after `pos`. `pos` must be a `Boundary` (spans/traces) or `Sample` cursor.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn search_core(
    io: &RunIo,
    manifest: &Manifest,
    q: &str,
    mode: PageMode,
    pos: Option<&CursorPos>,
    limit: usize,
    count: SearchCountMode,
    group_by: &str,
) -> Result<CorePage> {
    let expr = parse_query(q, wall_now_ms())?;
    let needle = primary_snippet_needle(&expr);
    let eq = ExactQuery::new(io, manifest, expr, count != SearchCountMode::None && group_by != "agent").await?;
    let prev = match pos {
        Some(CursorPos::Boundary(b)) => Some(b),
        _ => None,
    };
    let after_sample = match pos {
        Some(&CursorPos::Sample { hash, trace }) => Some((hash, trace)),
        _ => None,
    };
    // Only a spans page that does not count can skip runs newer than the cursor.
    let bound = match mode {
        PageMode::Spans if count == SearchCountMode::None => prev.map(|b| b.start_ms),
        _ => None,
    };
    let mut runs_newest: Vec<&RunRef> = manifest
        .live_runs
        .iter()
        .filter(|r| eq.may_match_run(r) && bound.is_none_or(|b| r.min_start_ms <= b))
        .collect();
    runs_newest.sort_by(|a, b| b.max_start_ms.cmp(&a.max_start_ms).then_with(|| a.id.cmp(&b.id)));

    let mut page = CorePage {
        hits: Vec::new(),
        positions: Vec::new(),
        more: false,
        total_matches: 0,
        exact: bound.is_none(),
        verified_rows: 0,
        groups: BTreeMap::new(),
    };
    let mut loaded: Vec<LoadedRun> = Vec::with_capacity(runs_newest.len());
    let mut cands: Vec<(i64, usize, u32)> = Vec::new();
    let mut reps: HashMap<TraceId, (i64, usize, u32)> = HashMap::new();
    for (ri, run) in runs_newest.iter().enumerate() {
        let mut rm = eq.eval_run(io, run, bound, &mut page.verified_rows).await?;
        page.total_matches += rm.matched.len();
        if count != SearchCountMode::None && !rm.matched.is_empty() {
            if group_by == "agent" {
                for ac in rm.fts.counts_by_agent_for_bitmap(&rm.matched)? {
                    *page.groups.entry(ac.agent).or_insert(0) += ac.match_count;
                }
            } else if let Some(ref c) = rm.cols {
                for ord in rm.matched.iter() {
                    if let Some(k) = row_group_key(Some(c), group_by, ord) {
                        *page.groups.entry(k).or_insert(0) += 1;
                    }
                }
            }
        }
        if limit > 0 && !rm.matched.is_empty() {
            match mode {
                PageMode::Spans => {
                    let top = prev.map_or(i64::MAX, |b| b.start_ms);
                    cands.extend(ranked(&rm.fts, &rm.matched).into_iter().filter(|&(ts, _)| ts <= top).map(|(ts, o)| (ts, ri, o)));
                }
                PageMode::Traces | PageMode::Sample(_) => {
                    let routes = match rm.routes.take() {
                        Some(r) => r,
                        None => load_routes(io, run).await?,
                    };
                    let map = trace_map(&routes);
                    for (ts, ord) in ranked(&rm.fts, &rm.matched) {
                        let Some(t) = trace_at(&map, ord) else { continue };
                        let e = reps.entry(t).or_insert((ts, ri, ord));
                        if ts > e.0 {
                            *e = (ts, ri, ord);
                        }
                    }
                    rm.routes = Some(routes);
                }
            }
        }
        loaded.push(LoadedRun { run, routes: rm.routes });
    }
    if limit == 0 {
        return Ok(page);
    }

    match mode {
        PageMode::Spans => {
            cands.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)).then_with(|| a.2.cmp(&b.2)));
            // Read whole milliseconds (so each is ordered by `(span_id, trace_id)`) until the
            // page is full; rows the cursor already returned are dropped after reading.
            let (mut start, mut extra) = (0usize, prev.map_or(0, |b| b.seen.len()));
            let mut hits: Vec<((i64, TieKey), SearchSpanHit)> = Vec::new();
            while start < cands.len() && hits.len() <= limit {
                let want = limit + 1 - hits.len() + std::mem::take(&mut extra);
                let end = if cands.len() - start > want {
                    let cut = cands[start + want - 1].0;
                    start + cands[start..].partition_point(|c| c.0 >= cut)
                } else {
                    cands.len()
                };
                let rows: Vec<(usize, u32)> = cands[start..end].iter().map(|&(_, ri, o)| (ri, o)).collect();
                let mut chunk: Vec<((i64, TieKey), SearchSpanHit)> = read_rows(io, &mut loaded, &rows, &needle)
                    .await?
                    .into_iter()
                    .map(|h| (hit_key(&h, false), h))
                    .filter(|((ts, k), _)| prev.is_none_or(|b| b.is_pending(*ts, *k)))
                    .collect();
                chunk.sort_by(|a, b| b.0 .0.cmp(&a.0 .0).then_with(|| a.0 .1.cmp(&b.0 .1)));
                hits.extend(chunk);
                start = end;
            }
            page.more = hits.len() > limit || start < cands.len();
            hits.truncate(limit);
            for ((ts, k), h) in hits {
                page.positions.push(CursorPos::Boundary(Boundary::strict_next(prev, ts, k)));
                page.hits.push(h);
            }
        }
        PageMode::Traces => {
            let mut list: Vec<(i64, u128, usize, u32)> = reps
                .into_iter()
                .map(|(t, (ts, ri, o))| (ts, t.0, ri, o))
                .filter(|&(ts, t, _, _)| prev.is_none_or(|b| b.is_pending(ts, (0, t))))
                .collect();
            list.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
            page.more = list.len() > limit;
            list.truncate(limit);
            let rows: Vec<(usize, u32)> = list.iter().map(|&(_, _, ri, o)| (ri, o)).collect();
            let by_trace = index_by_trace(read_rows(io, &mut loaded, &rows, &needle).await?);
            for (ts, t, _, _) in list {
                let h = by_trace.get(&t).cloned().ok_or_else(|| KuraError::Internal("search page lost a hit".into()))?;
                page.positions.push(CursorPos::Boundary(Boundary::strict_next(prev, ts, (0, t))));
                page.hits.push(h);
            }
        }
        PageMode::Sample(spec) => {
            let mut sample = spec.select(reps.keys().map(|t| t.0));
            if let Some(a) = after_sample {
                sample.retain(|&k| k > a);
            }
            page.more = sample.len() > limit;
            sample.truncate(limit);
            let rows: Vec<(usize, u32)> =
                sample.iter().filter_map(|&(_, t)| reps.get(&TraceId(t)).map(|&(_, ri, o)| (ri, o))).collect();
            let by_trace = index_by_trace(read_rows(io, &mut loaded, &rows, &needle).await?);
            for (hash, trace) in sample {
                let h = by_trace.get(&trace).cloned().ok_or_else(|| KuraError::Internal("sample lost a hit".into()))?;
                page.positions.push(CursorPos::Sample { hash, trace });
                page.hits.push(h);
            }
        }
    }
    Ok(page)
}

fn index_by_trace(hits: Vec<SearchSpanHit>) -> HashMap<u128, SearchSpanHit> {
    hits.into_iter().map(|h| (ulid_u128(&h.trace_id, false), h)).collect()
}

fn normalized_group_by(req: &SearchRequest) -> Result<String> {
    let g = req.group_by.as_deref().unwrap_or("agent").trim().to_ascii_lowercase();
    let g = if g.is_empty() { "agent".to_string() } else { g };
    validate_group_by(&g)?;
    Ok(g)
}

fn search_kind(req: &PagedSearchRequest) -> CursorKind {
    match (req.sample.is_some(), req.search.return_mode) {
        (true, _) => CursorKind::SearchSample,
        (false, SearchReturnMode::Traces) => CursorKind::SearchTraces,
        (false, SearchReturnMode::Spans) => CursorKind::SearchSpans,
    }
}

/// `next_cursor` for a page-1 response from the unchanged executor.
pub(crate) fn first_page_cursor(req: &PagedSearchRequest, resp: &SearchResponse) -> Result<Option<String>> {
    let limit = req.search.limit.min(MAX_SEARCH_PAGE);
    if limit == 0 || resp.hits.len() < limit {
        return Ok(None);
    }
    let kind = search_kind(req);
    let traces = kind == CursorKind::SearchTraces;
    let rows: Vec<(i64, TieKey)> = resp.hits.iter().map(|h| hit_key(h, traces)).collect();
    let Some(b) = Boundary::subset_next(&rows) else { return Ok(None) };
    Ok(Some(cursor::encode(kind, cursor::query_hash(kind, req)?, CursorPos::Boundary(b))))
}

/// A cursor page or a sampled request (never page 1 of a plain search).
pub(crate) async fn execute_search_page(io: &RunIo, manifest: &Manifest, req: &PagedSearchRequest) -> Result<PagedSearchResponse> {
    let kind = search_kind(req);
    let query = cursor::query_hash(kind, req)?;
    let pos = match req.cursor.as_deref() {
        Some(c) if !c.is_empty() => Some(cursor::decode(kind, query, c)?),
        _ => None,
    };
    let mode = match (req.sample, req.search.return_mode) {
        (Some(s), _) => PageMode::Sample(s),
        (None, SearchReturnMode::Traces) => PageMode::Traces,
        (None, SearchReturnMode::Spans) => PageMode::Spans,
    };
    let group_by = normalized_group_by(&req.search)?;
    let limit = req.search.limit.min(MAX_SEARCH_PAGE);
    let core = search_core(io, manifest, &req.search.q, mode, pos.as_ref(), limit, req.search.count, &group_by).await?;
    let next_cursor = match (core.more, core.positions.last()) {
        (true, Some(p)) => Some(cursor::encode(kind, query, p.clone())),
        _ => None,
    };
    let mut groups: Vec<GroupCount> =
        core.groups.into_iter().filter(|(_, c)| *c > 0).map(|(key, match_count)| GroupCount { key, match_count }).collect();
    groups.sort_by(|a, b| b.match_count.cmp(&a.match_count).then_with(|| a.key.cmp(&b.key)));
    Ok(PagedSearchResponse {
        page: SearchResponse {
            query: req.search.q.clone(),
            total_matches: core.total_matches,
            count_is_exact: core.exact,
            total_matches_upper_bound: core.total_matches,
            verified_rows: core.verified_rows,
            group_by,
            groups,
            hits: core.hits,
        },
        next_cursor,
    })
}

impl Kura {
    /// `POST /v1/search` with optional `cursor` and `sample`. Page 1 of a plain search runs the
    /// existing executor unchanged and only adds `next_cursor`.
    pub async fn search_paged(&self, req: &PagedSearchRequest) -> Result<PagedSearchResponse> {
        if let Some(s) = req.sample {
            s.validate()?;
        }
        if !has_cursor(&req.cursor) && req.sample.is_none() {
            let page = self.search(&req.search).await?;
            let next_cursor = first_page_cursor(req, &page)?;
            return Ok(PagedSearchResponse { page, next_cursor });
        }
        self.run_guarded_query(async {
            let snap = self.catalog.pin();
            execute_search_page(&self.io, &snap, req).await
        })
        .await
    }
}
