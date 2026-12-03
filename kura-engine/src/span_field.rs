//! Byte-range reads of one text field of one span: MCP `kura_get_span_field` and
//! `GET /v1/traces/{trace_id}/spans/{span_id}/field?field=prompt&offset=0&length=65536`.
//!
//! Offsets count UTF-8 bytes of the stored text. The answer returns `text` for bytes
//! `offset..offset+length` (shortened to fit the byte budget, always at a character boundary) and
//! `next_offset` while the field goes on, so the pieces join back into the field byte for byte.
//! The trace read goes through `query_trace_detail`, which holds a query slot (`429`/`504` guards).

use serde::Deserialize;
use serde_json::{json, Value};

use crate::engine::Kura;
use crate::mcp_budget::head_json;
use crate::model::{KuraError, Result, SpanId, TraceId};
use crate::span_render::{field_text, TEXT_FIELDS};
use crate::step_order::into_steps;

/// Default `length` for the HTTP route.
const HTTP_DEFAULT_LENGTH: usize = 64 * 1024;
const HTTP_MAX_LENGTH: usize = 4 * 1024 * 1024;

/// Which span, which field, which bytes.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FieldRequest {
    pub trace_id: String,
    #[serde(default)]
    pub span_id: Option<String>,
    /// 1-based step (alternative to `span_id`).
    #[serde(default)]
    pub step: Option<u32>,
    pub field: String,
    #[serde(default)]
    pub offset: usize,
    #[serde(default)]
    pub length: Option<usize>,
}

/// Query string of the HTTP route.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FieldParams {
    pub field: String,
    #[serde(default)]
    pub offset: usize,
    #[serde(default)]
    pub length: Option<usize>,
}

fn bad(msg: String) -> KuraError {
    KuraError::InvalidInput(msg)
}

/// Read the requested range; the JSON answer is at most `max_json` bytes.
pub(crate) async fn read_field(engine: &Kura, req: &FieldRequest, max_json: usize) -> Result<String> {
    if req.length == Some(0) {
        // An empty range would return next_offset == offset, and a reader paging on it loops forever.
        return Err(bad("length must be at least 1 (omit it to read to the end of the field)".into()));
    }
    if !TEXT_FIELDS.contains(&req.field.as_str()) {
        return Err(bad(format!("unknown field '{}'; use one of {}", req.field, TEXT_FIELDS.join(", "))));
    }
    let tid = TraceId::parse(&req.trace_id)?;
    let steps = into_steps(engine.query_trace_detail(tid).await?);
    if steps.is_empty() {
        return Err(bad(format!("trace '{}' not found", req.trace_id)));
    }
    let found = match (&req.span_id, req.step) {
        (Some(_), Some(_)) => return Err(bad("pass either span_id or step, not both".into())),
        (Some(sid), None) => {
            let sid = SpanId::parse(sid)?;
            steps.iter().find(|s| s.span.span_id == sid)
        }
        (None, Some(n)) => steps.get((n as usize).wrapping_sub(1)),
        (None, None) => return Err(bad("pass span_id or step (1-based); example: \"span_id\": \"01JEZ0000000000000000000AB\"".into())),
    };
    let Some(step) = found else {
        return Err(bad(format!("no such span in trace '{}' (it has {} steps, numbered 1 to {})", req.trace_id, steps.len(), steps.len())));
    };
    let text = field_text(&step.span, &req.field).unwrap_or("");
    let total = text.len();
    if req.offset > total {
        return Err(bad(format!("offset {} is past the end of {} ({total} bytes)", req.offset, req.field)));
    }
    if !text.is_char_boundary(req.offset) {
        let before = (0..req.offset).rev().find(|&i| text.is_char_boundary(i)).unwrap_or(0);
        let after = (req.offset..=total).find(|&i| text.is_char_boundary(i)).unwrap_or(total);
        return Err(bad(format!("offset {} falls inside a UTF-8 character; use {before} or {after}", req.offset)));
    }
    let mut want_end = req.length.map_or(total, |l| req.offset.saturating_add(l).min(total));
    while !text.is_char_boundary(want_end) {
        want_end += 1; // never stop inside a character: return the whole character
    }
    let wanted = &text[req.offset..want_end];
    let answer = |piece: &str| {
        let end = req.offset + piece.len();
        json!({
            "trace_id": tid.to_ulid_string(), "span_id": step.span.span_id.to_ulid_string(), "step": step.step,
            "field": req.field, "present": field_text(&step.span, &req.field).is_some(), "total_bytes": total,
            "offset": req.offset, "length": piece.len(), "next_offset": (end < total).then_some(end),
            "remaining_bytes": total - end, "text": piece,
        })
        .to_string()
    };
    // Skeleton with an empty text and the widest next_offset, then fill what fits.
    let base = answer("").len() + 24;
    let piece = head_json(wanted, max_json.saturating_sub(base));
    if piece.is_empty() && !wanted.is_empty() {
        return Err(bad(format!("max_bytes {max_json} is too small to return any of this field; raise max_bytes")));
    }
    let out = answer(piece);
    if out.len() > max_json {
        return Err(bad(format!("max_bytes {max_json} is too small to return any of this field; raise max_bytes")));
    }
    Ok(out)
}

/// MCP `kura_get_span_field`.
pub(crate) async fn tool(engine: &Kura, args: Value, max_bytes: usize) -> std::result::Result<String, String> {
    let req: FieldRequest = crate::mcp_hints::parse_args("kura_get_span_field", args)?;
    read_field(engine, &req, max_bytes).await.map_err(|e| e.to_string())
}

/// `GET /v1/traces/{trace_id}/spans/{span_id}/field`.
pub(crate) async fn http(engine: &Kura, trace_id: String, span_id: String, p: FieldParams) -> Result<String> {
    let length = p.length.unwrap_or(HTTP_DEFAULT_LENGTH);
    if length > HTTP_MAX_LENGTH {
        return Err(bad(format!("length must be at most {HTTP_MAX_LENGTH}; page with offset/next_offset")));
    }
    let req = FieldRequest { trace_id, span_id: Some(span_id), step: None, field: p.field, offset: p.offset, length: Some(length) };
    read_field(engine, &req, length.saturating_mul(6).saturating_add(4096)).await
}
