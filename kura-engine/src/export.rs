//! `POST /v1/export`: matching traces as an eval dataset (`jsonl` or `parquet`), with optional
//! paging (`cursor`) and seeded sampling (`sample`).
//!
//! Without `cursor` and `sample` the request behaves exactly as before: `trace_ids` first, then
//! the newest `q` matches, at most `limit` traces, and an error when a safety ceiling is hit.
//! With neither `q` nor `trace_ids` (`{}`), every live trace matches, newest first.
//! With `cursor` (send `""` for the first page) a page instead ends cleanly before the trace
//! that would cross a ceiling, and the response carries `X-Kura-Next-Cursor` until the last page.
//! The ceilings are checked against the bytes actually sent: each trace's JSONL lines are encoded
//! before the trace joins the page, and a Parquet page that encodes too large drops whole traces
//! from its end. Only a single trace that alone crosses a ceiling is an error. Every page,
//! including the first, resumes from a strict sort key, so the cursor stays about 120 bytes even
//! when thousands of traces share one millisecond.

use std::collections::HashSet;

use crate::cursor::{self, CursorKind, CursorPos};
use crate::engine::Kura;
use crate::model::{
    ExportFormat, ExportRequest, KuraError, Result, SearchCountMode, SearchRequest,
    SearchReturnMode, Span, SpanDetailWireOut, SpanId, ThreadId, TraceId,
};
use crate::paged_search::{search_core, wall_now_ms, ExactQuery, PageMode};
use crate::pagesize::PageLayout;
use crate::query::{execute_complex_search_with_max_limit, execute_trace_detail_query};
use crate::run::{encode_spans_parquet, load_routes};
use crate::search::parse_query;

const MAX_EXPORT_TRACES: usize = 2_000;
const MAX_EXPORT_SPANS: usize = 50_000;
const MAX_EXPORT_BYTES: usize = 64 * 1024 * 1024;

/// One export page.
pub struct ExportPage {
    pub bytes: Vec<u8>,
    pub content_type: &'static str,
    /// Cursor for the next page; `None` on the last page.
    pub next_cursor: Option<String>,
}

/// Traces chosen for one page, each with the cursor position just after it.
struct Selection {
    traces: Vec<(TraceId, CursorPos)>,
    /// More traces exist after the last selected one.
    more: bool,
}

fn export_kind(req: &ExportRequest, has_query: bool) -> CursorKind {
    match (req.sample.is_some(), !req.trace_ids.is_empty() || (req.trace_ids_explicit && !has_query)) {
        (true, _) => CursorKind::ExportSample,
        (false, true) => CursorKind::ExportIds,
        (false, false) => CursorKind::ExportSearch,
    }
}

fn dedup_ids(raw: &[String]) -> Result<Vec<TraceId>> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for r in raw {
        let t = TraceId::parse(r)?;
        if seen.insert(t) {
            out.push(t);
        }
    }
    Ok(out)
}

fn approx_span_bytes(s: &Span) -> usize {
    256 + s.prompt.as_ref().map_or(0, String::len)
        + s.completion.as_ref().map_or(0, String::len)
        + s.tool_io_text.as_ref().map_or(0, String::len)
        + s.attributes_json.len()
}

fn ceiling_error() -> KuraError {
    KuraError::InvalidInput(format!(
        "export exceeded safety ceiling ({MAX_EXPORT_SPANS} spans / {} MiB); lower limit or narrow query",
        MAX_EXPORT_BYTES / (1024 * 1024)
    ))
}

impl Kura {
    /// Export as before and drop the paging cursor.
    pub async fn export_dataset(&self, req: &ExportRequest) -> Result<(Vec<u8>, &'static str)> {
        let page = self.export_page(req).await?;
        Ok((page.bytes, page.content_type))
    }

    /// Export one page (see module docs).
    pub async fn export_page(&self, req: &ExportRequest) -> Result<ExportPage> {
        self.run_guarded_query(async {
            let limit = req.limit.clamp(1, MAX_EXPORT_TRACES);
            // Neither `q` nor `trace_ids` exports every live trace; an explicit `"trace_ids": []` exports 0.
            let q = match req.q.as_deref().filter(|q| !q.trim().is_empty()) {
                None if !req.trace_ids_explicit && req.trace_ids.is_empty() => Some(""),
                q => q,
            };
            let paged = req.cursor.is_some() || req.sample.is_some();
            if paged && q.is_some() && !req.trace_ids.is_empty() {
                return Err(KuraError::InvalidInput(
                    "cursor and sample need either q or trace_ids, not both".into(),
                ));
            }
            let kind = export_kind(req, q.is_some());
            let query = cursor::query_hash(kind, req)?;
            let (pos, now_ms) = match req.cursor.as_deref().filter(|c| !c.is_empty()) {
                Some(c) => {
                    let (p, now) = cursor::decode(kind, query, c)?;
                    (Some(p), now)
                }
                None => (None, self.catalog.now_ms()),
            };
            let sel = if paged { self.select_paged(req, q, limit, pos, now_ms).await? } else { self.select_unpaged(req, q, limit).await? };
            let may_cut = req.cursor.is_some();
            let snap = self.catalog.pin();
            // Parquet keeps each included trace's spans; JSONL keeps only their encoded lines.
            let (mut traces, mut taken): (Vec<Vec<Span>>, usize) = (Vec::new(), 0);
            let mut lines: Vec<(ExportKey, Vec<u8>)> = Vec::new();
            let (mut n_spans, mut n_bytes) = (0usize, 0usize);
            for (tid, _) in &sel.traces {
                let tr_spans = execute_trace_detail_query(&self.io, &snap, *tid).await?;
                let (tr_lines, tr_bytes) = match req.format {
                    ExportFormat::Jsonl => jsonl_lines(&tr_spans)?,
                    ExportFormat::Parquet => (Vec::new(), tr_spans.iter().map(approx_span_bytes).sum()),
                };
                if n_spans + tr_spans.len() > MAX_EXPORT_SPANS || n_bytes + tr_bytes > MAX_EXPORT_BYTES {
                    if may_cut && taken > 0 {
                        break;
                    }
                    return Err(ceiling_error());
                }
                n_spans += tr_spans.len();
                n_bytes += tr_bytes;
                lines.extend(tr_lines);
                taken += 1;
                if req.format == ExportFormat::Parquet {
                    traces.push(tr_spans);
                }
            }
            let (bytes, content_type, included) = match req.format {
                ExportFormat::Jsonl => {
                    lines.sort_by(|a, b| a.0.cmp(&b.0));
                    let mut buf = Vec::with_capacity(n_bytes);
                    for (_, line) in lines {
                        buf.extend_from_slice(&line);
                    }
                    (buf, "application/x-ndjson", taken)
                }
                ExportFormat::Parquet => {
                    let (buf, included) = self.encode_parquet_page(traces, may_cut).await?;
                    (buf, "application/vnd.apache.parquet", included)
                }
            };
            let more = included < sel.traces.len() || sel.more;
            let next_cursor = match (paged && more, included.checked_sub(1)) {
                (true, Some(last)) => Some(cursor::encode(kind, query, now_ms, sel.traces[last].1.clone())?),
                _ => None,
            };
            Ok(ExportPage { bytes, content_type, next_cursor })
        })
        .await
    }

    /// The original selection: `trace_ids`, then the newest `q` matches, truncated to `limit`.
    async fn select_unpaged(&self, req: &ExportRequest, q: Option<&str>, limit: usize) -> Result<Selection> {
        let mut ids = dedup_ids(&req.trace_ids)?;
        if let Some(q) = q {
            let mut seen: HashSet<TraceId> = ids.iter().copied().collect();
            for h in self.newest_trace_hits(q, limit).await? {
                if let Ok(t) = TraceId::parse(&h.trace_id) {
                    if seen.insert(t) {
                        ids.push(t);
                    }
                }
            }
        }
        ids.truncate(limit);
        // Never encoded: an unpaged export returns no cursor.
        Ok(Selection { traces: ids.into_iter().map(|t| (t, CursorPos::Offset(0))).collect(), more: false })
    }

    async fn newest_trace_hits(&self, q: &str, limit: usize) -> Result<Vec<crate::model::SearchSpanHit>> {
        let sreq = SearchRequest {
            q: q.to_owned(),
            limit,
            count: SearchCountMode::None,
            group_by: None,
            return_mode: SearchReturnMode::Traces,
        };
        let snap = self.catalog.pin();
        Ok(execute_complex_search_with_max_limit(&self.io, &snap, &sreq, MAX_EXPORT_TRACES, wall_now_ms()).await?.hits)
    }

    async fn select_paged(&self, req: &ExportRequest, q: Option<&str>, limit: usize, pos: Option<CursorPos>, now_ms: i64) -> Result<Selection> {
        if let Some(spec) = req.sample {
            spec.validate()?;
            let after = match pos {
                Some(CursorPos::Sample { hash, trace }) => Some((hash, trace)),
                None => None,
                Some(_) => return Err(cursor::wrong_position()),
            };
            let pool: Vec<u128> = match q {
                Some(q) => self.matching_traces(q, now_ms).await?,
                None => dedup_ids(&req.trace_ids)?.into_iter().map(|t| t.0).collect(),
            };
            let mut sample = spec.select(pool);
            if let Some(a) = after {
                sample.retain(|&k| k > a);
            }
            let more = sample.len() > limit;
            sample.truncate(limit);
            let traces = sample.into_iter().map(|(hash, t)| (TraceId(t), CursorPos::Sample { hash, trace: t })).collect();
            return Ok(Selection { traces, more });
        }
        let Some(q) = q else {
            let ids = dedup_ids(&req.trace_ids)?;
            let start = match pos {
                None => 0,
                Some(CursorPos::Offset(o)) => usize::try_from(o).unwrap_or(usize::MAX),
                Some(_) => return Err(cursor::wrong_position()),
            };
            let end = start.saturating_add(limit).min(ids.len());
            let traces = (start.min(end)..end).map(|i| (ids[i], CursorPos::Offset(i as u64 + 1))).collect();
            return Ok(Selection { traces, more: end < ids.len() });
        };
        // Page 1 too goes through the strict-key search, so its cursor never lists tied traces.
        let snap = self.catalog.pin();
        let core = search_core(&self.io, &snap, q, PageMode::Traces, pos.as_ref(), limit, SearchCountMode::None, "agent", now_ms).await?;
        let traces = core
            .hits
            .iter()
            .zip(core.positions)
            .filter_map(|(h, pos)| TraceId::parse(&h.trace_id).ok().map(|t| (t, pos)))
            .collect();
        Ok(Selection { traces, more: core.more })
    }

    /// Every trace with at least one live span matching `q` (exact).
    async fn matching_traces(&self, q: &str, now_ms: i64) -> Result<Vec<u128>> {
        let snap = self.catalog.pin();
        let eq = ExactQuery::new(&self.io, &snap, parse_query(q, now_ms)?, false).await?;
        let mut out: HashSet<u128> = HashSet::new();
        let mut verified = 0u64;
        for run in snap.live_runs.iter().filter(|r| eq.may_match_run(r)) {
            let rm = eq.eval_run(&self.io, run, None, &mut verified).await?;
            if rm.matched.is_empty() {
                continue;
            }
            let routes = match rm.routes {
                Some(r) => r,
                None => load_routes(&self.io, run).await?,
            };
            for (t, ivs) in &routes.traces {
                if ivs.iter().any(|&(lo, hi)| rm.matched.range(lo..hi).next().is_some()) {
                    out.insert(t.0);
                }
            }
        }
        Ok(out.into_iter().collect())
    }

    /// Encode `traces` as one Parquet file of at most `MAX_EXPORT_BYTES`. When `may_cut`, drop
    /// whole traces from the end until it fits; returns the bytes and how many traces they hold.
    async fn encode_parquet_page(&self, traces: Vec<Vec<Span>>, may_cut: bool) -> Result<(Vec<u8>, usize)> {
        let zstd_level = self.cfg.compact_zstd_level;
        let mut included = traces.len();
        loop {
            let mut spans: Vec<Span> = traces[..included].iter().flatten().cloned().collect();
            spans.sort_by(|a, b| a.physical_sort_key().cmp(&b.physical_sort_key()));
            let buf = tokio::task::spawn_blocking(move || encode_spans_parquet(&spans, zstd_level, PageLayout::LARGE))
                .await
                .map_err(|e| KuraError::Internal(format!("export parquet join: {e}")))??;
            if buf.len() <= MAX_EXPORT_BYTES {
                return Ok((buf, included));
            }
            if !may_cut || included <= 1 {
                return Err(ceiling_error());
            }
            let scaled = (included as u128 * MAX_EXPORT_BYTES as u128 / buf.len() as u128) as usize;
            included = scaled.clamp(1, included - 1);
        }
    }
}

/// Physical row order of one exported span (`Span::physical_sort_key`, owned).
type ExportKey = (ThreadId, i32, TraceId, i64, SpanId);

/// One JSONL line (with its newline) per span, keyed for the final sort, plus their total size.
fn jsonl_lines(spans: &[Span]) -> Result<(Vec<(ExportKey, Vec<u8>)>, usize)> {
    let mut total = 0usize;
    let mut out = Vec::with_capacity(spans.len());
    for s in spans {
        let key = (s.thread_id.clone(), s.turn_index, s.trace_id, s.start_time_ms, s.span_id);
        let mut line = serde_json::to_vec(&SpanDetailWireOut::from(s.clone()))
            .map_err(|e| KuraError::Internal(format!("export jsonl encode: {e}")))?;
        line.push(b'\n');
        total += line.len();
        out.push((key, line));
    }
    Ok((out, total))
}
