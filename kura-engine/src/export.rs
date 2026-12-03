//! `POST /v1/export`: matching traces as an eval dataset (`jsonl` or `parquet`), with optional
//! paging (`cursor`) and seeded sampling (`sample`).
//!
//! Without `cursor` and `sample` the request behaves exactly as before: `trace_ids` first, then
//! the newest `q` matches, at most `limit` traces, and an error when a safety ceiling is hit.
//! With `cursor` (send `""` for the first page) a page instead ends cleanly before the trace
//! that would cross a ceiling, and the response carries `X-Kura-Next-Cursor` until the last page.

use std::collections::HashSet;

use crate::cursor::{self, Boundary, CursorKind, CursorPos};
use crate::engine::Kura;
use crate::model::{
    ExportFormat, ExportRequest, KuraError, Result, SearchCountMode, SearchRequest,
    SearchReturnMode, Span, SpanDetailWireOut, TraceId,
};
use crate::paged_search::{has_cursor, hit_key, search_core, ExactQuery, PageMode};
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

fn export_kind(req: &ExportRequest) -> CursorKind {
    match (req.sample.is_some(), req.trace_ids.is_empty()) {
        (true, _) => CursorKind::ExportSample,
        (false, false) => CursorKind::ExportIds,
        (false, true) => CursorKind::ExportSearch,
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
            let q = req.q.as_deref().filter(|q| !q.trim().is_empty());
            let paged = req.cursor.is_some() || req.sample.is_some();
            if paged && q.is_some() && !req.trace_ids.is_empty() {
                return Err(KuraError::InvalidInput(
                    "cursor and sample need either q or trace_ids, not both".into(),
                ));
            }
            let sel = if paged { self.select_paged(req, q, limit).await? } else { self.select_unpaged(req, q, limit).await? };
            let kind = export_kind(req);
            let query = cursor::query_hash(kind, req)?;
            let snap = self.catalog.pin();
            let mut spans: Vec<Span> = Vec::new();
            let mut approx_bytes = 0usize;
            let mut included = 0usize;
            for (tid, _) in &sel.traces {
                let tr_spans = execute_trace_detail_query(&self.io, &snap, *tid).await?;
                let tr_bytes: usize = tr_spans.iter().map(approx_span_bytes).sum();
                if spans.len() + tr_spans.len() > MAX_EXPORT_SPANS || approx_bytes + tr_bytes > MAX_EXPORT_BYTES {
                    if req.cursor.is_some() && included > 0 {
                        break;
                    }
                    return Err(ceiling_error());
                }
                approx_bytes += tr_bytes;
                spans.extend(tr_spans);
                included += 1;
            }
            let next_cursor = (included > 0 && (included < sel.traces.len() || sel.more))
                .then(|| cursor::encode(kind, query, sel.traces[included - 1].1.clone()));
            spans.sort_by(|a, b| a.physical_sort_key().cmp(&b.physical_sort_key()));
            let (bytes, content_type) = self.encode_export(req.format, spans).await?;
            Ok(ExportPage { bytes, content_type, next_cursor })
        })
        .await
    }

    /// The original selection: `trace_ids`, then the newest `q` matches, truncated to `limit`.
    async fn select_unpaged(&self, req: &ExportRequest, q: Option<&str>, limit: usize) -> Result<Selection> {
        let mut traces: Vec<(TraceId, CursorPos)> = dedup_ids(&req.trace_ids)?
            .into_iter()
            .enumerate()
            .map(|(i, t)| (t, CursorPos::Offset(i as u64 + 1)))
            .collect();
        let mut more = false;
        if let Some(q) = q {
            let hits = self.newest_trace_hits(q, limit).await?;
            more = req.trace_ids.is_empty() && hits.len() >= limit;
            let keys: Vec<(i64, (u128, u128))> = hits.iter().map(|h| hit_key(h, true)).collect();
            let mut seen: HashSet<TraceId> = traces.iter().map(|(t, _)| *t).collect();
            for (i, h) in hits.iter().enumerate() {
                if let Ok(t) = TraceId::parse(&h.trace_id) {
                    if seen.insert(t) {
                        let pos = Boundary::subset_next(&keys[..=i]).unwrap_or_default();
                        traces.push((t, CursorPos::Boundary(pos)));
                    }
                }
            }
        }
        // A cursor only continues a pure `q` or a pure `trace_ids` export.
        let more = if q.is_none() { traces.len() > limit } else { more };
        traces.truncate(limit);
        Ok(Selection { more, traces })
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
        Ok(execute_complex_search_with_max_limit(&self.io, &snap, &sreq, MAX_EXPORT_TRACES).await?.hits)
    }

    async fn select_paged(&self, req: &ExportRequest, q: Option<&str>, limit: usize) -> Result<Selection> {
        let kind = export_kind(req);
        let pos = if has_cursor(&req.cursor) {
            Some(cursor::decode(kind, cursor::query_hash(kind, req)?, req.cursor.as_deref().unwrap_or(""))?)
        } else {
            None
        };
        if let Some(spec) = req.sample {
            spec.validate()?;
            let after = match pos {
                Some(CursorPos::Sample { hash, trace }) => Some((hash, trace)),
                None => None,
                Some(_) => return Err(KuraError::InvalidInput("malformed cursor".into())),
            };
            let pool: Vec<u128> = match q {
                Some(q) => self.matching_traces(q).await?,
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
        if q.is_none() {
            let ids = dedup_ids(&req.trace_ids)?;
            let start = match pos {
                None => 0,
                Some(CursorPos::Offset(o)) => o as usize,
                Some(_) => return Err(KuraError::InvalidInput("malformed cursor".into())),
            };
            let end = start.saturating_add(limit).min(ids.len());
            let traces = (start.min(end)..end).map(|i| (ids[i], CursorPos::Offset(i as u64 + 1))).collect();
            return Ok(Selection { traces, more: end < ids.len() });
        }
        let q = q.unwrap_or_default();
        match pos {
            None => self.select_unpaged(req, Some(q), limit).await,
            Some(p @ CursorPos::Boundary(_)) => {
                let snap = self.catalog.pin();
                let core = search_core(&self.io, &snap, q, PageMode::Traces, Some(&p), limit, SearchCountMode::None, "agent").await?;
                let traces = core
                    .hits
                    .iter()
                    .zip(core.positions)
                    .filter_map(|(h, pos)| TraceId::parse(&h.trace_id).ok().map(|t| (t, pos)))
                    .collect();
                Ok(Selection { traces, more: core.more })
            }
            Some(_) => Err(KuraError::InvalidInput("malformed cursor".into())),
        }
    }

    /// Every trace with at least one span matching `q` (exact).
    async fn matching_traces(&self, q: &str) -> Result<Vec<u128>> {
        let snap = self.catalog.pin();
        let eq = ExactQuery::new(&self.io, &snap, parse_query(q, crate::paged_search::wall_now_ms())?, false).await?;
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

    async fn encode_export(&self, format: ExportFormat, spans: Vec<Span>) -> Result<(Vec<u8>, &'static str)> {
        match format {
            ExportFormat::Jsonl => {
                let mut buf = Vec::new();
                for s in spans {
                    let line = serde_json::to_vec(&SpanDetailWireOut::from(s))
                        .map_err(|e| KuraError::Internal(format!("export jsonl encode: {e}")))?;
                    if buf.len() + line.len() + 1 > MAX_EXPORT_BYTES {
                        return Err(KuraError::InvalidInput(format!(
                            "JSONL export exceeded {} MiB ceiling; lower limit or narrow query",
                            MAX_EXPORT_BYTES / (1024 * 1024)
                        )));
                    }
                    buf.extend_from_slice(&line);
                    buf.push(b'\n');
                }
                Ok((buf, "application/x-ndjson"))
            }
            ExportFormat::Parquet => {
                let zstd_level = self.cfg.compact_zstd_level;
                let buf = tokio::task::spawn_blocking(move || encode_spans_parquet(&spans, zstd_level, PageLayout::LARGE))
                    .await
                    .map_err(|e| KuraError::Internal(format!("export parquet join: {e}")))??;
                Ok((buf, "application/vnd.apache.parquet"))
            }
        }
    }
}
