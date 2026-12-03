//! Budgeted MCP answers that carry full spans: `kura_get_trace`, `kura_get_thread`, `kura_changes`.
//!
//! A page is `head + spans + foot`. Spans are added in order until the next one would push the
//! answer past `max_bytes`; the foot then carries a cursor that resumes right after the last span
//! shown, so following cursors returns every span exactly once. If even the first span does not
//! fit, its text fields are cut further, and as a last resort it is replaced by a stub that names
//! it, so every page makes progress.

use serde::Deserialize;
use serde_json::{json, Value};

use crate::changes::ChangesRequest;
use crate::cursor::{self, CursorKind, CursorPos};
use crate::engine::Kura;
use crate::mcp_budget::{compact_banner, fit_prefix, head_json, pick_nonce, quoted, too_small, Budget, Format};
use crate::mcp_hints::parse_args;
use crate::model::{Annotation, Span, ThreadId, TraceId};
use crate::span_render::{annotation_strings, render_annotation, render_span, render_stub, Row, SpanView};
use crate::step_order::{into_steps, step_numbers};

type ToolResult = Result<String, String>;

fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// Assemble `head + rows + foot(k)` within the budget; returns the text and `k`.
fn assemble(b: Budget, nonce: &str, head: &str, rows: &[Row], foot: &dyn Fn(usize) -> String) -> ToolResult {
    let sep = if b.format == Format::Json { "," } else { "" };
    let mut items: Vec<String> = Vec::new();
    let mut used = head.len();
    for row in rows {
        if used > b.max_bytes {
            break;
        }
        let item = render_span(row, b.field_bytes, b.format, nonce);
        used += item.len() + sep.len();
        items.push(item);
    }
    let render = |items: &[String], k: usize| format!("{head}{}{}", items[..k].join(sep), foot(k));
    if let Some((_, text)) = fit_prefix(b.max_bytes, items.len(), |k| render(&items, k)) {
        return Ok(text);
    }
    // Not even the first span fits: cut its fields harder (largest cap that fits), else a stub.
    let first = &rows[0];
    let try_cap = |cap: usize| render(&[render_span(first, cap, b.format, nonce)], 1);
    let (mut lo, mut hi, mut best) = (0usize, b.field_bytes, None);
    while lo <= hi {
        let mid = lo + (hi - lo) / 2;
        let text = try_cap(mid);
        if text.len() <= b.max_bytes {
            best = Some(text);
            lo = mid + 1;
        } else if mid == 0 {
            break;
        } else {
            hi = mid - 1;
        }
    }
    if let Some(text) = best {
        return Ok(text);
    }
    for bare in [false, true] {
        let stub = render(&[render_stub(first, b.format, nonce, bare)], 1);
        if stub.len() <= b.max_bytes {
            return Ok(stub);
        }
    }
    Err(format!("max_bytes {} is too small to show one span here; raise max_bytes", b.max_bytes))
}

/// A page with no spans: the header and foot, or an error when even they do not fit.
fn empty_page(text: String, b: Budget) -> ToolResult {
    if text.len() <= b.max_bytes { Ok(text) } else { Err(too_small(b.max_bytes)) }
}

/// Annotations block: as many as fit in a quarter of the budget.
fn annotations_block(anns: &[Annotation], b: Budget, nonce: &str) -> (String, usize) {
    let rendered: Vec<String> = anns.iter().map(|a| render_annotation(a, b.format)).collect();
    let render = |k: usize| match b.format {
        Format::Json => format!("[{}]", rendered[..k].join(",")),
        Format::Compact if k == 0 => String::new(),
        Format::Compact => format!("#{nonce} annotations cols=target,key,score,label,source,created_at_ms,comment\n{}", rendered[..k].concat()),
    };
    let (k, text) = fit_prefix(b.max_bytes / 4, rendered.len(), render).unwrap_or_else(|| (0, render(0)));
    (text, k)
}

/// `{fields..., "<raw key>": <raw JSON>, "<list_key>": [` (the list items and foot follow).
pub(crate) fn json_head(fields: Value, raw: &[(&str, &str)], list_key: &str) -> String {
    let mut s = fields.to_string();
    s.pop();
    for (k, v) in raw {
        s.push_str(&format!(",\"{k}\":{v}"));
    }
    format!("{s},\"{list_key}\":[")
}

pub(crate) fn json_foot(fields: Value) -> String {
    let s = fields.to_string();
    format!("],{}", &s[1..])
}

fn steps_range(rows: &[Row], k: usize) -> String {
    match (rows.first().and_then(|r| r.step), rows.get(k.wrapping_sub(1)).and_then(|r| r.step)) {
        (Some(a), Some(b)) if k > 0 => format!("S{a}-S{b}"),
        _ => "-".into(),
    }
}

fn compact_end(nonce: &str, k: usize, rows: &[Row], next: &Option<String>) -> String {
    match next {
        Some(c) => format!("#{nonce} end spans={k} steps={} next_cursor={c}\n", steps_range(rows, k)),
        None => format!("#{nonce} end spans={k} steps={} complete\n", steps_range(rows, k)),
    }
}

fn marker_free(rows: &[Row], anns: &[Annotation]) -> String {
    pick_nonce(|n| rows.iter().any(|r| r.view.untrusted().any(|t| t.contains(n))) || anns.iter().any(|a| annotation_strings(a).any(|t| t.contains(n))))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TraceArgs {
    trace_id: String,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    from_step: Option<u32>,
}

/// `kura_get_trace`: spans in step order (`[S1]`, `[S2]`, ...) within `max_bytes`.
pub(crate) async fn get_trace(engine: &Kura, args: Value, b: Budget) -> ToolResult {
    let a: TraceArgs = parse_args("kura_get_trace", args)?;
    let tid = TraceId::parse(&a.trace_id).map_err(err)?;
    let steps = into_steps(engine.query_trace_detail(tid).await.map_err(err)?);
    let query = cursor::query_hash(CursorKind::TraceSteps, &json!({"trace_id": tid.to_ulid_string()})).map_err(err)?;
    let cursor_in = a.cursor.as_deref().filter(|c| !c.is_empty());
    let start = match (cursor_in, a.from_step) {
        (Some(_), Some(_)) => return Err("pass either cursor or from_step, not both; example: {\"trace_id\": \"...\", \"from_step\": 7}".into()),
        (Some(c), None) => match cursor::decode(CursorKind::TraceSteps, query, c).map_err(err)?.0 {
            CursorPos::Span { a, b, c, span, .. } => {
                let after = (a, b, c, span);
                steps.partition_point(|s| (s.key.start_ms, i64::from(s.key.depth), s.key.hash, s.key.span) <= after)
            }
            _ => return Err(err(cursor::wrong_position())),
        },
        (None, Some(0)) => return Err("from_step is 1-based; example: \"from_step\": 1".into()),
        (None, Some(n)) => (n as usize - 1).min(steps.len()),
        (None, None) => 0,
    };
    let first_page = cursor_in.is_none() && a.from_step.is_none();
    let anns = if first_page { engine.list_annotations(Some(&a.trace_id), None, None).await.map_err(err)? } else { Vec::new() };
    let rest = &steps[start..];
    let rows: Vec<Row> = rest.iter().map(|s| Row { view: SpanView::from(&s.span), step: Some(s.step), position: None, show_trace: false }).collect();
    let nonce = marker_free(&rows, &anns);
    let (ann_text, ann_k) = annotations_block(&anns, b, &nonce);
    let next_after = |k: usize| -> Option<String> {
        (k < rest.len() && k > 0).then(|| {
            let key = rest[k - 1].key;
            let pos = CursorPos::Span { a: key.start_ms, b: i64::from(key.depth), c: key.hash, span: key.span, trace: 0 };
            cursor::encode(CursorKind::TraceSteps, query, 0, pos).unwrap_or_default()
        })
    };
    let tid_s = tid.to_ulid_string();
    let head = match b.format {
        Format::Json => json_head(
            json!({"trace_id": tid_s, "total_spans": steps.len(), "marker_nonce": nonce, "annotations_total": anns.len(),
                   "annotations_omitted": anns.len() - ann_k}),
            &[("annotations", &ann_text)],
            "spans",
        ),
        Format::Compact => format!(
            "{}#{nonce} trace {tid_s} total_spans={} annotations={} annotations_omitted={}\n{ann_text}",
            compact_banner(&nonce),
            steps.len(),
            anns.len(),
            anns.len() - ann_k
        ),
    };
    let foot = |k: usize| {
        let next = next_after(k);
        match b.format {
            Format::Json => json_foot(json!({"span_count": k, "first_step": rows.first().filter(|_| k > 0).and_then(|r| r.step),
                "last_step": rows.get(k.wrapping_sub(1)).and_then(|r| r.step), "truncated": next.is_some(), "next_cursor": next})),
            Format::Compact => compact_end(&nonce, k, &rows, &next),
        }
    };
    if rows.is_empty() {
        return empty_page(format!("{head}{}", foot(0)), b);
    }
    assemble(b, &nonce, &head, &rows, &foot)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ThreadArgs {
    thread_id: String,
    #[serde(default)]
    cursor: Option<String>,
}

/// `kura_get_thread`: spans in turn order, each with its step inside its own trace.
pub(crate) async fn get_thread(engine: &Kura, args: Value, b: Budget) -> ToolResult {
    let a: ThreadArgs = parse_args("kura_get_thread", args)?;
    let spans = engine.query_thread_detail(&ThreadId(a.thread_id.clone())).await.map_err(err)?;
    // Number each span over its whole trace (a trace can hold spans of other threads), so the
    // steps match `kura_get_trace` and `kura_annotate` with `step`.
    let mut traces: Vec<TraceId> = spans.iter().map(|s| s.trace_id).collect();
    traces.sort_unstable();
    traces.dedup();
    let mut steps = std::collections::HashMap::new();
    for t in traces {
        steps.extend(step_numbers(&engine.query_trace_detail(t).await.map_err(err)?));
    }
    let key = |s: &Span| (i64::from(s.turn_index), s.start_time_ms, s.span_id.0, s.trace_id.0);
    let mut order: Vec<&Span> = spans.iter().collect();
    order.sort_by_key(|s| key(s));
    let query = cursor::query_hash(CursorKind::ThreadSpans, &json!({"thread_id": a.thread_id})).map_err(err)?;
    let cursor_in = a.cursor.as_deref().filter(|c| !c.is_empty());
    let start = match cursor_in {
        Some(c) => match cursor::decode(CursorKind::ThreadSpans, query, c).map_err(err)?.0 {
            CursorPos::Span { a, b, span, trace, .. } => order.partition_point(|s| key(s) <= (a, b, span, trace)),
            _ => return Err(err(cursor::wrong_position())),
        },
        None => 0,
    };
    let anns = if cursor_in.is_none() { engine.list_annotations(None, Some(&a.thread_id), None).await.map_err(err)? } else { Vec::new() };
    let rest = &order[start..];
    let rows: Vec<Row> = rest
        .iter()
        .map(|s| Row { view: SpanView::from(*s), step: steps.get(&(s.trace_id.0, s.span_id.0)).copied(), position: None, show_trace: true })
        .collect();
    let nonce = marker_free(&rows, &anns);
    let (ann_text, ann_k) = annotations_block(&anns, b, &nonce);
    let next_after = |k: usize| -> Option<String> {
        (k < rest.len() && k > 0).then(|| {
            let (t, s, sp, tr) = key(rest[k - 1]);
            let pos = CursorPos::Span { a: t, b: s, c: 0, span: sp, trace: tr };
            cursor::encode(CursorKind::ThreadSpans, query, 0, pos).unwrap_or_default()
        })
    };
    // The thread id is the caller's own text: echo at most an eighth of the budget of it, so a
    // long, escape-heavy id still leaves room for spans.
    let tid_shown = head_json(&a.thread_id, b.max_bytes / 8);
    let tid_cut = tid_shown.len() < a.thread_id.len();
    let head = match b.format {
        Format::Json => json_head(
            json!({"thread_id": tid_shown, "thread_id_truncated": tid_cut, "total_spans": spans.len(), "marker_nonce": nonce, "annotations_total": anns.len(),
                   "annotations_omitted": anns.len() - ann_k}),
            &[("annotations", &ann_text)],
            "spans",
        ),
        Format::Compact => format!(
            "{}#{nonce} thread {}{} total_spans={} annotations={} annotations_omitted={}\n{ann_text}",
            compact_banner(&nonce),
            quoted(tid_shown),
            if tid_cut { " thread_id_truncated=true" } else { "" },
            spans.len(),
            anns.len(),
            anns.len() - ann_k
        ),
    };
    let foot = |k: usize| {
        let next = next_after(k);
        match b.format {
            Format::Json => json_foot(json!({"span_count": k, "truncated": next.is_some(), "next_cursor": next})),
            Format::Compact => match &next {
                Some(c) => format!("#{nonce} end spans={k} next_cursor={c}\n"),
                None => format!("#{nonce} end spans={k} complete\n"),
            },
        }
    };
    if rows.is_empty() {
        return empty_page(format!("{head}{}", foot(0)), b);
    }
    assemble(b, &nonce, &head, &rows, &foot)
}

/// `kura_changes`: change-feed rows within `max_bytes`; `next_position` follows the last row shown.
pub(crate) async fn changes(engine: &Kura, args: Value, b: Budget) -> ToolResult {
    let req: ChangesRequest = parse_args("kura_changes", args)?;
    let resp = engine.changes(&req).await.map_err(err)?;
    let rows: Vec<Row> = resp
        .changes
        .iter()
        .map(|c| Row { view: SpanView::from(&c.span), step: None, position: Some(c.position.as_str()), show_trace: true })
        .collect();
    let nonce = marker_free(&rows, &[]);
    let n = rows.len();
    let next_pos = |k: usize| if k < n && k > 0 { resp.changes[k - 1].position.clone() } else { resp.next_position.clone() };
    let head = match b.format {
        Format::Json => json_head(json!({"marker_nonce": nonce, "horizon_ms": resp.horizon_ms, "held_back_traces": resp.held_back_traces}), &[], "changes"),
        Format::Compact => format!("{}#{nonce} changes horizon_ms={} held_back_traces={}\n", compact_banner(&nonce), resp.horizon_ms, resp.held_back_traces),
    };
    let foot = |k: usize| {
        let has_more = k < n || resp.has_more;
        match b.format {
            Format::Json => json_foot(json!({"count": k, "next_position": next_pos(k), "has_more": has_more})),
            Format::Compact => format!("#{nonce} end rows={k} next_position={} has_more={has_more}\n", next_pos(k)),
        }
    };
    if rows.is_empty() {
        return empty_page(format!("{head}{}", foot(0)), b);
    }
    assemble(b, &nonce, &head, &rows, &foot)
}

/// `kura_annotate` with `trace_id` + `step`: replace `step` by that span's `span_id`.
pub(crate) async fn resolve_step(engine: &Kura, args: &mut Value) -> Result<(), String> {
    let Some(obj) = args.as_object_mut() else { return Ok(()) };
    // `null` means "not given" for both optional fields.
    let step = match obj.remove("step") {
        None | Some(Value::Null) => return Ok(()),
        Some(v) => v,
    };
    let n = step.as_u64().filter(|n| *n >= 1).ok_or_else(|| format!("step must be a 1-based integer (got {step}); example: \"step\": 3"))?;
    if obj.get("span_id").is_some_and(|v| !v.is_null()) {
        return Err("pass either span_id or step, not both".into());
    }
    let tid_s = obj.get("trace_id").and_then(Value::as_str).ok_or("step needs trace_id; example: {\"trace_id\": \"...\", \"step\": 3, \"key\": \"triage\", \"label\": \"x\"}")?;
    let tid = TraceId::parse(tid_s).map_err(err)?;
    let steps = into_steps(engine.query_trace_detail(tid).await.map_err(err)?);
    if steps.is_empty() {
        return Err(format!("trace '{tid_s}' not found"));
    }
    let found = steps.get(n as usize - 1).ok_or_else(|| format!("trace '{tid_s}' has {} steps; step must be from 1 to {}", steps.len(), steps.len()))?;
    obj.insert("span_id".into(), Value::String(found.span.span_id.to_ulid_string()));
    Ok(())
}
