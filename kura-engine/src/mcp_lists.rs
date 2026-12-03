//! Budgeted MCP list answers: `kura_search`, `kura_query_traces`, `kura_query_threads` and
//! `kura_aggregate`, as JSON or as compact tab-separated tables.
//!
//! A list stops at the last item that fits `max_bytes`. Its `next_cursor` resumes right after that
//! item: the endpoint's own cursor when the whole page fit, otherwise a cursor built for the cut
//! (`paged_search::cursor_after_hits`, `cursor::sorted_after`, or a row offset for aggregates).
//! Compact tables escape every cell (`mcp_budget::cell`), so a cell never holds a tab, a line
//! break or the answer's marker; only lines starting with the marker are structure.

use serde_json::{json, Value};

use crate::catalog::load_all_annotations;
use crate::cursor::{self, CursorKind, CursorPos};
use crate::engine::Kura;
use crate::mcp_budget::{cell, compact_banner, fit_keeping, fit_prefix, fit_with_nonce, head_escaped, head_json, pick_nonce, Budget, Format};
use crate::mcp_hints::parse_args;
use crate::mcp_spans::{json_foot, json_head};
use crate::model::{
    AggregateBucketRow, AggregateRequest, Annotation, ThreadPatternHit, ThreadPatternQuery, TracePatternHit, TracePatternQuery,
    TracePatternResponse,
};
use crate::paged_search::{cursor_after_hits, PagedSearchRequest};
use crate::trajectory::execute_trace_pattern_query;
use crate::variants::TraceVariantsRequest;

type ToolResult = Result<String, String>;

fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// Fields of one list item that are never shortened: JSON keys, and the number of leading compact
/// cells (the ids a caller needs to fetch the item).
#[derive(Clone, Copy)]
pub(crate) struct Keep<'a> {
    pub fields: &'a [&'a str],
    pub cells: usize,
}

/// `head + items[..k] + foot(k)` for the largest `k` that fits. An item too large on its own is
/// shortened, never its `keep` fields: JSON strings and arrays are cut, compact cells are cut one
/// by one so the row keeps every column. An error when even that does not fit.
pub(crate) fn list_page(b: Budget, nonce: &str, head_text: &str, mut items: Vec<String>, keep: Keep, foot: &dyn Fn(usize) -> String) -> ToolResult {
    let sep = if b.format == Format::Json { "," } else { "" };
    let render = |items: &[String], k: usize| format!("{head_text}{}{}", items[..k].join(sep), foot(k));
    if let Some((_, text)) = fit_prefix(b.max_bytes, items.len(), |k| render(&items, k)) {
        return Ok(text);
    }
    let too_small = || format!("max_bytes {} is too small to show one item of this list; raise max_bytes", b.max_bytes);
    if items.is_empty() {
        return Err(format!("max_bytes {} is too small for this answer's header; raise max_bytes", b.max_bytes));
    }
    let room = b.max_bytes.saturating_sub(head_text.len() + foot(1).len());
    items[0] = match b.format {
        Format::Json => fit_keeping(&serde_json::from_str(&items[0]).unwrap_or(Value::Null), keep.fields, room, nonce),
        Format::Compact => fit_row(&items[0], keep.cells, room, nonce),
    }
    .ok_or_else(too_small)?;
    let text = render(&items, 1);
    // Never answer "complete" while items remain.
    if text.len() <= b.max_bytes { Ok(text) } else { Err(too_small()) }
}

/// Compact row `r` within `room` bytes with every cell kept: cells after the first `keep` are cut
/// to shorter and shorter heads (never inside an escape), each cut ending in a marked notice.
fn fit_row(r: &str, keep: usize, room: usize, nonce: &str) -> Option<String> {
    let cells: Vec<&str> = r.strip_suffix('\n').unwrap_or(r).split('\t').collect();
    [4096, 1024, 256, 64, 16, 0].into_iter().find_map(|max| {
        let cut: Vec<String> = cells
            .iter()
            .enumerate()
            .map(|(i, c)| {
                let notice = format!("[#{nonce} omitted {} bytes]", c.len());
                if i < keep || c.len() <= max.max(notice.len()) {
                    return c.to_string();
                }
                let h = head_escaped(c, max);
                format!("{h}[#{nonce} omitted {} bytes]", c.len() - h.len())
            })
            .collect();
        let text = format!("{}\n", cut.join("\t"));
        (text.len() <= room).then_some(text)
    })
}

/// One compact table row (cells escaped, tab-separated, newline-terminated).
fn row(cells: &[String]) -> String {
    let mut s = cells.iter().map(|c| cell(c)).collect::<Vec<_>>().join("\t");
    s.push('\n');
    s
}

pub(crate) fn cols_line(nonce: &str, cols: &[&str]) -> String {
    format!("#{nonce} cols {}\n", cols.join("\t"))
}

pub(crate) fn end_line(nonce: &str, what: &str, k: usize, next: &Option<String>) -> String {
    match next {
        Some(c) => format!("#{nonce} end {what}={k} next_cursor={c}\n"),
        None => format!("#{nonce} end {what}={k} complete\n"),
    }
}

pub(crate) fn nonce_for(v: &impl serde::Serialize) -> String {
    let text = serde_json::to_string(v).unwrap_or_default();
    pick_nonce(|n| text.contains(n))
}

/// A number for a compact cell: integers as they are, fractions with at most 6 decimals
/// (`0.333333` instead of `0.3333333333333333`; below 0.001 as `3.00e-7`), so a wide aggregate
/// row stays short.
fn short_num(v: &Value) -> String {
    match v.as_f64() {
        Some(f) if !(v.is_i64() || v.is_u64()) && f.is_finite() && f != 0.0 && f.abs() < 1e-3 => format!("{f:.2e}"),
        Some(f) if !(v.is_i64() || v.is_u64()) && f.is_finite() => {
            let s = format!("{f:.6}");
            let s = s.trim_end_matches('0').trim_end_matches('.');
            if s == "-0" { "0".into() } else { s.into() }
        }
        _ => v.to_string(),
    }
}

fn opt<T: ToString>(x: Option<T>) -> String {
    x.map(|v| v.to_string()).unwrap_or_default()
}

fn annotations_cell(anns: &[Annotation]) -> String {
    anns.iter()
        .map(|a| format!("{}={}", a.key, a.label.clone().or_else(|| a.score.map(|s| s.to_string())).unwrap_or_default()))
        .collect::<Vec<_>>()
        .join("; ")
}

/// `kura_search` within the budget.
pub(crate) async fn search(engine: &Kura, args: Value, b: Budget) -> ToolResult {
    let req: PagedSearchRequest = parse_args("kura_search", args)?;
    let (resp, now_ms) = engine.search_paged_now(&req).await.map_err(err)?;
    let page = &resp.page;
    let nonce = nonce_for(&resp);
    let hits = &page.hits;
    if !hits.is_empty() {
        cursor_after_hits(&req, &hits[..1], now_ms).map_err(err)?;
    }
    let next = |k: usize| -> Option<String> {
        if k == hits.len() { resp.next_cursor.clone() } else { cursor_after_hits(&req, &hits[..k], now_ms).ok().flatten() }
    };
    let query_shown = head_json(&page.query, b.max_bytes / 8);
    let groups: Vec<String> = match b.format {
        Format::Json => page.groups.iter().map(|g| serde_json::to_string(g).unwrap_or_default()).collect(),
        Format::Compact => page.groups.iter().map(|g| row(&[g.key.clone(), g.match_count.to_string()])).collect(),
    };
    let render_groups = |k: usize| match b.format {
        Format::Json => format!("[{}]", groups[..k].join(",")),
        Format::Compact => groups[..k].concat(),
    };
    let (gk, gtext) = fit_prefix(b.max_bytes / 4, groups.len(), render_groups).unwrap_or_else(|| (0, render_groups(0)));
    let head_text = match b.format {
        Format::Json => json_head(
            json!({"query": query_shown, "query_truncated": query_shown.len() < page.query.len(), "total_matches": page.total_matches, "count_is_exact": page.count_is_exact,
                   "total_matches_upper_bound": page.total_matches_upper_bound, "verified_rows": page.verified_rows,
                   "group_by": page.group_by, "groups_omitted": groups.len() - gk, "marker_nonce": nonce}),
            &[("groups", &gtext)],
            "hits",
        ),
        Format::Compact => format!(
            "{}#{nonce} search total_matches={} count_is_exact={} group_by={} groups_omitted={}\n#{nonce} groups cols key\tmatch_count\n{gtext}{}",
            compact_banner(&nonce),
            page.total_matches,
            page.count_is_exact,
            page.group_by,
            groups.len() - gk,
            cols_line(&nonce, &["trace_id", "span_id", "thread_id", "start_time_ms", "agent", "name", "span_type", "status", "matched_field", "snippet"]),
        ),
    };
    let items: Vec<String> = hits
        .iter()
        .map(|h| match b.format {
            Format::Json => serde_json::to_string(h).unwrap_or_default(),
            Format::Compact => row(&[
                h.trace_id.clone(), h.span_id.clone(), h.thread_id.clone(), h.start_time_ms.to_string(), h.agent.clone(), h.name.clone(),
                h.span_type.clone(), h.status.clone(), h.matched_field.clone(), h.snippet.clone(),
            ]),
        })
        .collect();
    let foot = |k: usize| match b.format {
        Format::Json => json_foot(json!({"hit_count": k, "next_cursor": next(k)})),
        Format::Compact => end_line(&nonce, "hits", k, &next(k)),
    };
    list_page(b, &nonce, &head_text, items, Keep { fields: &["trace_id", "span_id"], cells: 2 }, &foot)
}

impl Kura {
    /// `aggregate` with relative times evaluated against `now_ms` (stable across cursor pages).
    async fn aggregate_at(&self, req: &AggregateRequest, now_ms: i64) -> crate::model::Result<crate::model::AggregateResponse> {
        self.metrics.q_aggregate_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let cancelled = std::sync::atomic::AtomicBool::new(false);
        self.run_guarded_query(async {
            let snap = self.catalog.pin();
            crate::aggregate::execute_aggregate_query(&self.io, &snap, req, now_ms, &cancelled).await
        })
        .await
    }

    /// `query_traces` plus the clock the first page used for `open.idle_for_ms`.
    async fn query_traces_now(&self, req: &TracePatternQuery) -> crate::model::Result<(TracePatternResponse, i64)> {
        let now_ms = self.catalog.now_ms();
        self.run_guarded_query(async {
            let snap = self.catalog.pin();
            let annotations = if snap.annotation_runs.is_empty() { Vec::new() } else { load_all_annotations(&self.io, &snap).await? };
            execute_trace_pattern_query(&self.io, &snap, &annotations, req, now_ms).await
        })
        .await
        .map(|r| (r, now_ms))
    }
}

fn trace_hit_row(h: &TracePatternHit) -> String {
    let steps = h.step_match.as_ref().map(|m| m.steps.iter().map(|s| format!("S{}", s.step)).collect::<Vec<_>>().join(",")).unwrap_or_default();
    row(&[
        h.trace_id.clone(), h.thread_id.clone(), h.root_agent.clone(), h.root_status.clone(), h.start_time_ms.to_string(),
        h.end_time_ms.to_string(), h.span_count.to_string(), opt(h.has_root), h.max_depth.to_string(), opt(h.max_handoff_depth),
        h.max_repeat_tool_loop.to_string(), h.max_growing_token_streak.to_string(), h.total_tokens.to_string(),
        h.total_cost_usd.to_string(), h.matched_reasons.join("; "), steps, annotations_cell(&h.annotations),
    ])
}

const TRACE_HIT_COLS: [&str; 17] = [
    "trace_id", "thread_id", "root_agent", "root_status", "start_time_ms", "end_time_ms", "span_count", "has_root", "max_depth",
    "max_handoff_depth", "max_repeat_tool_loop", "max_growing_token_streak", "total_tokens", "total_cost_usd", "matched_reasons",
    "steps", "annotations",
];

/// `kura_query_traces` within the budget; `step_match.steps[].step` are stable step numbers.
pub(crate) async fn query_traces(engine: &Kura, args: Value, b: Budget) -> ToolResult {
    let req: TracePatternQuery = parse_args("kura_query_traces", args)?;
    let (resp, now_ms) = engine.query_traces_now(&req).await.map_err(err)?;
    let nonce = nonce_for(&resp);
    let hits = &resp.hits;
    let next = |k: usize| -> Option<String> {
        if k == hits.len() {
            return resp.next_cursor.clone();
        }
        let last = &hits[k.checked_sub(1)?];
        cursor::sorted_after(CursorKind::TraceQuery, &req, req.cursor.as_deref(), now_ms, last.start_time_ms, &last.trace_id).ok()
    };
    if let Some(h) = hits.first() {
        cursor::sorted_after(CursorKind::TraceQuery, &req, req.cursor.as_deref(), now_ms, h.start_time_ms, &h.trace_id).map_err(err)?;
    }
    let head_text = match b.format {
        Format::Json => json_head(json!({"total_matched_traces": resp.total_matched_traces, "traces_scanned": resp.traces_scanned, "marker_nonce": nonce}), &[], "hits"),
        Format::Compact => format!(
            "{}#{nonce} trace_query total_matched_traces={} traces_scanned={}\n{}",
            compact_banner(&nonce),
            resp.total_matched_traces,
            resp.traces_scanned,
            cols_line(&nonce, &TRACE_HIT_COLS)
        ),
    };
    let items = hits
        .iter()
        .map(|h| match b.format {
            Format::Json => serde_json::to_string(h).unwrap_or_default(),
            Format::Compact => trace_hit_row(h),
        })
        .collect();
    let foot = |k: usize| match b.format {
        Format::Json => json_foot(json!({"hit_count": k, "next_cursor": next(k)})),
        Format::Compact => end_line(&nonce, "hits", k, &next(k)),
    };
    list_page(b, &nonce, &head_text, items, Keep { fields: &["trace_id"], cells: 1 }, &foot)
}

fn thread_hit_row(h: &ThreadPatternHit) -> String {
    row(&[
        h.thread_id.clone(), h.agent.clone(), h.trace_count.to_string(), h.span_count.to_string(), h.max_repeated_prompt_count.to_string(),
        h.last_status.clone(), h.first_start_ms.to_string(), h.last_start_ms.to_string(), h.total_cost_usd.to_string(),
        annotations_cell(&h.annotations),
    ])
}

/// `kura_query_threads` within the budget.
pub(crate) async fn query_threads(engine: &Kura, args: Value, b: Budget) -> ToolResult {
    let req: ThreadPatternQuery = parse_args("kura_query_threads", args)?;
    let resp = engine.query_threads(&req).await.map_err(err)?;
    let nonce = nonce_for(&resp);
    let hits = &resp.hits;
    let next = |k: usize| -> Option<String> {
        if k == hits.len() {
            return resp.next_cursor.clone();
        }
        let last = &hits[k.checked_sub(1)?];
        cursor::sorted_after(CursorKind::ThreadQuery, &req, req.cursor.as_deref(), 0, last.last_start_ms, &last.thread_id).ok()
    };
    if let Some(h) = hits.first() {
        cursor::sorted_after(CursorKind::ThreadQuery, &req, req.cursor.as_deref(), 0, h.last_start_ms, &h.thread_id).map_err(err)?;
    }
    let cols = ["thread_id", "agent", "trace_count", "span_count", "max_repeated_prompt_count", "last_status", "first_start_ms", "last_start_ms", "total_cost_usd", "annotations"];
    let head_text = match b.format {
        Format::Json => json_head(json!({"total_matched_threads": resp.total_matched_threads, "marker_nonce": nonce}), &[], "hits"),
        Format::Compact => format!("{}#{nonce} thread_query total_matched_threads={}\n{}", compact_banner(&nonce), resp.total_matched_threads, cols_line(&nonce, &cols)),
    };
    let items = hits
        .iter()
        .map(|h| match b.format {
            Format::Json => serde_json::to_string(h).unwrap_or_default(),
            Format::Compact => thread_hit_row(h),
        })
        .collect();
    let foot = |k: usize| match b.format {
        Format::Json => json_foot(json!({"hit_count": k, "next_cursor": next(k)})),
        Format::Compact => end_line(&nonce, "hits", k, &next(k)),
    };
    list_page(b, &nonce, &head_text, items, Keep { fields: &["thread_id"], cells: 1 }, &foot)
}

/// `kura_aggregate` within the budget. `cursor` pages through the same top-`limit` groups.
pub(crate) async fn aggregate(engine: &Kura, mut args: Value, b: Budget) -> ToolResult {
    let cursor_in = match args.as_object_mut().and_then(|o| o.remove("cursor")) {
        None | Some(Value::Null) => None,
        Some(Value::String(c)) => Some(c).filter(|c| !c.is_empty()),
        Some(_) => return Err(format!("invalid kura_aggregate arguments: field `cursor` must be a string (the next_cursor of the previous page). Valid example: {}", crate::mcp_hints::example("kura_aggregate"))),
    };
    let req: AggregateRequest = parse_args("kura_aggregate", args)?;
    let query = cursor::query_hash(CursorKind::AggregateRows, &req).map_err(err)?;
    let (offset, now_ms) = match cursor_in.as_deref() {
        Some(c) => match cursor::decode(CursorKind::AggregateRows, query, c).map_err(err)? {
            (CursorPos::Offset(o), now) => (o as usize, now),
            _ => return Err(err(cursor::wrong_position())),
        },
        None => (0, engine.catalog.now_ms()),
    };
    // Every page evaluates relative times (`start:>now-6h`) against page 1's clock.
    let resp = engine.aggregate_at(&req, now_ms).await.map_err(err)?;
    let nonce = nonce_for(&resp);
    let rows: &[AggregateBucketRow] = resp.rows.get(offset..).unwrap_or(&[]);
    let next = |k: usize| (k < rows.len() && k > 0).then(|| cursor::encode(CursorKind::AggregateRows, query, now_ms, CursorPos::Offset((offset + k) as u64)).unwrap_or_default());
    let mut dims: Vec<&str> = rows.iter().flat_map(|r| r.group.keys().map(String::as_str)).collect();
    dims.sort_unstable();
    dims.dedup();
    let mut scores: Vec<&str> = rows.iter().flat_map(|r| r.avg_scores.keys().map(String::as_str)).collect();
    scores.sort_unstable();
    scores.dedup();
    let metrics = [
        "count", "error_count", "error_rate", "p50_duration_ms", "p95_duration_ms", "p99_duration_ms", "avg_duration_ms", "sum_input_tokens",
        "sum_output_tokens", "sum_tokens", "avg_tokens", "sum_cost_usd", "avg_cost_usd",
    ];
    let head_text = match b.format {
        Format::Json => json_head(
            json!({"grain": resp.grain, "bucket_ms": resp.bucket_ms, "total_items": resp.total_items, "total_groups": resp.total_groups,
                   "spans_scanned": resp.spans_scanned, "row_offset": offset, "marker_nonce": nonce}),
            &[],
            "rows",
        ),
        Format::Compact => {
            let mut cols: Vec<String> = Vec::new();
            if resp.bucket_ms.is_some() {
                cols.push("bucket_start_ms".into());
            }
            cols.extend(dims.iter().map(|d| cell(d)));
            cols.extend(metrics.iter().map(|m| m.to_string()));
            cols.extend(scores.iter().map(|s| format!("score.{}", cell(s))));
            format!(
                "{}#{nonce} aggregate total_items={} total_groups={} spans_scanned={} row_offset={offset}\n#{nonce} cols {}\n",
                compact_banner(&nonce),
                resp.total_items,
                resp.total_groups,
                resp.spans_scanned,
                cols.join("\t")
            )
        }
    };
    let items = rows
        .iter()
        .map(|r| match b.format {
            Format::Json => serde_json::to_string(r).unwrap_or_default(),
            Format::Compact => {
                let mut c: Vec<String> = Vec::new();
                if resp.bucket_ms.is_some() {
                    c.push(opt(r.bucket_start_ms));
                }
                c.extend(dims.iter().map(|d| r.group.get(*d).cloned().unwrap_or_default()));
                let m = serde_json::to_value(r).unwrap_or(Value::Null);
                c.extend(metrics.iter().map(|k| m.get(*k).map(short_num).unwrap_or_default()));
                c.extend(scores.iter().map(|s| r.avg_scores.get(*s).map(|x| short_num(&json!(x))).unwrap_or_default()));
                row(&c)
            }
        })
        .collect();
    let foot = |k: usize| match b.format {
        Format::Json => json_foot(json!({"row_count": k, "next_cursor": next(k)})),
        Format::Compact => end_line(&nonce, "rows", k, &next(k)),
    };
    list_page(b, &nonce, &head_text, items, Keep { fields: &["bucket_start_ms", "group"], cells: usize::from(resp.bucket_ms.is_some()) + dims.len() }, &foot)
}

/// `kura_trace_variants` within the budget: the whole answer when it fits, else with long step
/// names and long lists cut (each cut marked with `marker_nonce`).
pub(crate) async fn variants(engine: &Kura, args: Value, b: Budget) -> ToolResult {
    let req: TraceVariantsRequest = parse_args("kura_trace_variants", args)?;
    let resp = engine.trace_variants(&req).await.map_err(err)?;
    let nonce = nonce_for(&resp);
    let v = serde_json::to_value(&resp).map_err(err)?;
    fit_with_nonce(&v, b.max_bytes, &nonce)
}
