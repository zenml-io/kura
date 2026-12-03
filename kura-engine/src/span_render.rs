//! Rendering of full spans for MCP answers (JSON or compact text) with long fields cut.
//!
//! A cut field keeps its first bytes and ends in a notice that says how many bytes were left out
//! and gives the exact `kura_get_span_field` call (`trace_id`, `span_id`, `field`, `offset`,
//! `length`) that returns them. JSON spans also list every cut in `truncated_fields`, so a client
//! can rebuild a field byte for byte: the first `shown_bytes` bytes of the value, then the fetched
//! range. Every notice and compact structure line carries the answer's marker (`mcp_budget.rs`).

use std::fmt::Write as _;

use serde_json::{json, Map, Value};

use crate::mcp_budget::{head, quoted, Format};
use crate::model::{Annotation, Span, SpanDetailWireOut};

/// The span fields that can be cut and fetched by byte range.
pub(crate) const TEXT_FIELDS: [&str; 4] = ["prompt", "completion", "tool_io_text", "attributes_json"];

/// Text of one cuttable field (`None` when absent or the name is not a text field).
pub(crate) fn field_text<'a>(s: &'a Span, field: &str) -> Option<&'a str> {
    match field {
        "prompt" => s.prompt.as_deref(),
        "completion" => s.completion.as_deref(),
        "tool_io_text" => s.tool_io_text.as_deref(),
        "attributes_json" => Some(s.attributes_json.as_str()),
        _ => None,
    }
}

/// Borrowed view of one span, built from a `Span` or a `SpanDetailWireOut` without copying text.
pub(crate) struct SpanView<'a> {
    pub trace_id: String,
    pub span_id: String,
    pub parent: Option<String>,
    pub thread_id: &'a str,
    pub turn_index: i32,
    pub agent: &'a str,
    pub name: &'a str,
    pub span_type: &'a str,
    pub status: &'a str,
    pub model: Option<&'a str>,
    pub provider: Option<&'a str>,
    pub tool_name: Option<&'a str>,
    pub start_time_ms: i64,
    pub end_time_ms: i64,
    pub arrival_time_ms: i64,
    pub input_tokens: i32,
    pub output_tokens: i32,
    pub cost_usd: f64,
    pub texts: [Option<&'a str>; 4],
}

impl<'a> From<&'a Span> for SpanView<'a> {
    fn from(s: &'a Span) -> Self {
        Self {
            trace_id: s.trace_id.to_ulid_string(),
            span_id: s.span_id.to_ulid_string(),
            parent: s.parent_span_id.map(|p| p.to_ulid_string()),
            thread_id: &s.thread_id.0,
            turn_index: s.turn_index,
            agent: &s.agent,
            name: &s.name,
            span_type: &s.span_type,
            status: &s.status,
            model: s.model.as_deref(),
            provider: s.provider.as_deref(),
            tool_name: s.tool_name.as_deref(),
            start_time_ms: s.start_time_ms,
            end_time_ms: s.end_time_ms,
            arrival_time_ms: s.arrival_time_ms,
            input_tokens: s.input_tokens,
            output_tokens: s.output_tokens,
            cost_usd: s.cost_usd,
            texts: TEXT_FIELDS.map(|f| field_text(s, f)),
        }
    }
}

impl<'a> From<&'a SpanDetailWireOut> for SpanView<'a> {
    fn from(s: &'a SpanDetailWireOut) -> Self {
        Self {
            trace_id: s.trace_id.clone(),
            span_id: s.span_id.clone(),
            parent: s.parent_span_id.clone(),
            thread_id: &s.thread_id,
            turn_index: s.turn_index,
            agent: &s.agent,
            name: &s.name,
            span_type: &s.span_type,
            status: &s.status,
            model: s.model.as_deref(),
            provider: s.provider.as_deref(),
            tool_name: s.tool_name.as_deref(),
            start_time_ms: s.start_time_ms,
            end_time_ms: s.end_time_ms,
            arrival_time_ms: s.arrival_time_ms,
            input_tokens: s.input_tokens,
            output_tokens: s.output_tokens,
            cost_usd: s.cost_usd,
            texts: [s.prompt.as_deref(), s.completion.as_deref(), s.tool_io_text.as_deref(), Some(s.attributes_json.as_str())],
        }
    }
}

impl SpanView<'_> {
    /// Every string trace content can control (for marker collision checks).
    pub(crate) fn untrusted(&self) -> impl Iterator<Item = &str> {
        [self.thread_id, self.agent, self.name, self.span_type, self.status]
            .into_iter()
            .chain([self.model, self.provider, self.tool_name].into_iter().flatten())
            .chain(self.texts.iter().flatten().copied())
    }
}

/// One span to render with its place in the answer.
pub(crate) struct Row<'a> {
    pub view: SpanView<'a>,
    /// 1-based step in its trace (`step_order.rs`); absent on change-feed rows.
    pub step: Option<u32>,
    /// Change-feed position of this row.
    pub position: Option<&'a str>,
    /// Name the trace on every span (threads and the change feed mix traces).
    pub show_trace: bool,
}

impl Row<'_> {
    fn tag(&self) -> String {
        self.step.map_or_else(|| "[-]".to_string(), |s| format!("[S{s}]"))
    }
}

/// The fetch call for bytes `offset..offset+length` of one field, as `key=value` pairs.
fn fetch_args(v: &SpanView, field: &str, offset: usize, length: usize) -> String {
    format!("kura_get_span_field trace_id={} span_id={} field={field} offset={offset} length={length}", v.trace_id, v.span_id)
}

/// Render one span; every text field longer than `cap` bytes is cut at a character boundary.
pub(crate) fn render_span(row: &Row, cap: usize, format: Format, nonce: &str) -> String {
    match format {
        Format::Json => render_json(row, cap, nonce),
        Format::Compact => render_compact(row, cap, nonce),
    }
}

fn render_json(row: &Row, cap: usize, nonce: &str) -> String {
    let v = &row.view;
    let mut m = Map::new();
    let mut put = |k: &str, x: Value| {
        m.insert(k.to_string(), x);
    };
    if let Some(s) = row.step {
        put("step", json!(s));
    }
    if let Some(p) = row.position {
        put("position", json!(p));
    }
    put("trace_id", json!(v.trace_id));
    put("span_id", json!(v.span_id));
    put("parent_span_id", json!(v.parent));
    put("thread_id", json!(v.thread_id));
    put("turn_index", json!(v.turn_index));
    put("agent", json!(v.agent));
    put("name", json!(v.name));
    put("span_type", json!(v.span_type));
    put("status", json!(v.status));
    put("model", json!(v.model));
    put("provider", json!(v.provider));
    put("tool_name", json!(v.tool_name));
    put("start_time_ms", json!(v.start_time_ms));
    put("end_time_ms", json!(v.end_time_ms));
    put("arrival_time_ms", json!(v.arrival_time_ms));
    put("input_tokens", json!(v.input_tokens));
    put("output_tokens", json!(v.output_tokens));
    put("cost_usd", json!(v.cost_usd));
    let mut cuts = Vec::new();
    for (field, text) in TEXT_FIELDS.iter().zip(v.texts) {
        let Some(text) = text else {
            put(field, Value::Null);
            continue;
        };
        if text.len() <= cap {
            put(field, json!(text));
            continue;
        }
        let shown = head(text, cap);
        let (offset, omitted) = (shown.len(), text.len() - shown.len());
        put(field, json!(format!("{shown}[#{nonce} omitted {omitted} bytes; kura_get_span_field span_id={} field={field} offset={offset} length={omitted}]", v.span_id)));
        cuts.push(json!({"field": field, "offset": offset, "length": omitted, "total_bytes": text.len()}));
    }
    if !cuts.is_empty() {
        put("truncated_fields", Value::Array(cuts));
    }
    Value::Object(m).to_string()
}

fn opt_q(x: Option<&str>) -> String {
    x.map_or_else(|| "-".to_string(), quoted)
}

fn render_compact(row: &Row, cap: usize, nonce: &str) -> String {
    let v = &row.view;
    let tag = row.tag();
    let mut out = format!(
        "#{nonce} {tag} span={} parent={} type={} name={} agent={} status={} tool={} model={} start_ms={} dur_ms={} tokens={}/{} cost={}",
        v.span_id,
        v.parent.as_deref().unwrap_or("-"),
        quoted(v.span_type),
        quoted(v.name),
        quoted(v.agent),
        quoted(v.status),
        opt_q(v.tool_name),
        opt_q(v.model),
        v.start_time_ms,
        v.end_time_ms.saturating_sub(v.start_time_ms),
        v.input_tokens,
        v.output_tokens,
        v.cost_usd,
    );
    if row.show_trace {
        let _ = write!(out, " trace={} thread={} turn={}", v.trace_id, quoted(v.thread_id), v.turn_index);
    }
    if let Some(p) = row.position {
        let _ = write!(out, " position={p}");
    }
    out.push('\n');
    for (field, text) in TEXT_FIELDS.iter().zip(v.texts) {
        let Some(text) = text.filter(|t| !t.is_empty() && !(*field == "attributes_json" && *t == "{}")) else { continue };
        let shown = head(text, cap);
        if shown.len() == text.len() {
            let _ = writeln!(out, "#{nonce} {tag} {field} bytes={}", text.len());
        } else {
            let _ = writeln!(out, "#{nonce} {tag} {field} bytes={} shown={}", text.len(), shown.len());
        }
        out.push_str(shown);
        out.push('\n');
        if shown.len() < text.len() {
            let omitted = text.len() - shown.len();
            let _ = writeln!(out, "#{nonce} {tag} {field} omitted={omitted} fetch: {}", fetch_args(v, field, shown.len(), omitted));
        }
    }
    out
}

/// A span with every text field left out (only their sizes), for budgets too small to show even
/// the cut notices; `bare` keeps only the ids. Fetch a field from offset 0 with
/// `kura_get_span_field`.
pub(crate) fn render_stub(row: &Row, format: Format, nonce: &str, bare: bool) -> String {
    let v = &row.view;
    let sizes: Vec<(&str, usize)> = TEXT_FIELDS.iter().zip(v.texts).filter_map(|(f, t)| t.map(|t| (*f, t.len()))).collect();
    match (format, bare) {
        (Format::Json, false) => json!({
            "step": row.step, "position": row.position, "trace_id": v.trace_id, "span_id": v.span_id, "parent_span_id": v.parent,
            "name": crate::mcp_budget::head(v.name, 64), "span_type": crate::mcp_budget::head(v.span_type, 32), "status": crate::mcp_budget::head(v.status, 32),
            "tool_name": v.tool_name.map(|t| crate::mcp_budget::head(t, 64)), "start_time_ms": v.start_time_ms, "end_time_ms": v.end_time_ms,
            "omitted_fields": sizes.iter().map(|(f, n)| (f.to_string(), json!(n))).collect::<Map<_, _>>(),
            "omitted": "fields left out to fit max_bytes; read them with kura_get_span_field from offset 0",
        })
        .to_string(),
        (Format::Json, true) => json!({"step": row.step, "position": row.position, "trace_id": v.trace_id, "span_id": v.span_id, "omitted": "raise max_bytes"}).to_string(),
        (Format::Compact, _) => {
            let sizes: Vec<String> = sizes.iter().map(|(f, n)| format!("{f}={n}")).collect();
            format!(
                "#{nonce} {} span={} trace={} omitted_fields={} (raise max_bytes or use kura_get_span_field from offset 0)\n",
                row.tag(),
                v.span_id,
                v.trace_id,
                if bare { "-".to_string() } else { sizes.join(",") }
            )
        }
    }
}

/// One annotation as a JSON object or a compact TSV row.
pub(crate) fn render_annotation(a: &Annotation, format: Format) -> String {
    match format {
        Format::Json => serde_json::to_string(a).unwrap_or_default(),
        Format::Compact => {
            let target = match (&a.span_id, &a.trace_id, &a.thread_id) {
                (Some(s), _, _) => format!("span:{s}"),
                (None, Some(t), _) => format!("trace:{t}"),
                (None, None, Some(th)) => format!("thread:{th}"),
                _ => "-".into(),
            };
            let cells = [
                target,
                a.key.clone(),
                a.score.map(|s| s.to_string()).unwrap_or_default(),
                a.label.clone().unwrap_or_default(),
                a.source.clone(),
                a.created_at_ms.to_string(),
                a.comment.clone().unwrap_or_default(),
            ];
            let mut row = cells.iter().map(|c| crate::mcp_budget::cell(c)).collect::<Vec<_>>().join("\t");
            row.push('\n');
            row
        }
    }
}

/// Every string of an annotation that a writer controls.
pub(crate) fn annotation_strings(a: &Annotation) -> impl Iterator<Item = &str> {
    [Some(a.key.as_str()), Some(a.source.as_str()), a.label.as_deref(), a.comment.as_deref(), a.span_id.as_deref(), a.trace_id.as_deref(), a.thread_id.as_deref()]
        .into_iter()
        .flatten()
}
