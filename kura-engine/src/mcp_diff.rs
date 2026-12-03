//! Budgeted MCP `kura_diff_traces`: the diff summary plus a window of `steps_a` / `steps_b`.
//!
//! Every step carries `step` (1-based, `step_order.rs`), the same number `kura_get_trace` shows,
//! so `first_divergence_step + 1` and `alignment.first_divergence.index_a + 1` are steps there.
//! When both step lists do not fit, the answer shows steps `from_step..` of both runs side by side
//! and returns a cursor for the next window.

use serde::Deserialize;
use serde_json::{json, Value};

use crate::cursor::{self, CursorKind, CursorPos};
use crate::engine::Kura;
use crate::mcp_budget::{fit_keeping, fit_prefix, pick_nonce, too_small, Budget};
use crate::mcp_hints::parse_args;
use crate::model::TraceDiffRequest;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DiffArgs {
    trace_a: String,
    trace_b: String,
    #[serde(default)]
    align: bool,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    from_step: Option<u32>,
}

pub(crate) async fn diff(engine: &Kura, args: Value, b: Budget) -> Result<String, String> {
    let a: DiffArgs = parse_args("kura_diff_traces", args)?;
    let req = TraceDiffRequest { trace_a: a.trace_a, trace_b: a.trace_b, align: a.align };
    let query = cursor::query_hash(CursorKind::DiffSteps, &req).map_err(|e| e.to_string())?;
    let start = match (a.cursor.as_deref().filter(|c| !c.is_empty()), a.from_step) {
        (Some(_), Some(_)) => return Err("pass either cursor or from_step, not both".into()),
        (Some(c), None) => match cursor::decode(CursorKind::DiffSteps, query, c).map_err(|e| e.to_string())?.0 {
            CursorPos::Offset(o) => usize::try_from(o).unwrap_or(usize::MAX),
            _ => return Err(cursor::wrong_position().to_string()),
        },
        (None, Some(0)) => return Err("from_step is 1-based; example: \"from_step\": 1".into()),
        (None, Some(n)) => n as usize - 1,
        (None, None) => 0,
    };
    let resp = engine.diff_traces(&req).await.map_err(|e| e.to_string())?;
    let total = resp.steps_a.len().max(resp.steps_b.len());
    if start > 0 && start >= total {
        return Err(format!("from_step {} is past the last step ({total}); example: \"from_step\": 1", start.saturating_add(1)));
    }
    let mut summary = serde_json::to_value(&resp).map_err(|e| e.to_string())?;
    let (sa, sb) = (summary["steps_a"].take(), summary["steps_b"].take());
    let render_list = |v: &Value| -> Vec<String> { v.as_array().map(|a| a.iter().skip(start).map(Value::to_string).collect()).unwrap_or_default() };
    let (mut items_a, mut items_b) = (render_list(&sa), render_list(&sb));
    if let Some(o) = summary.as_object_mut() {
        o.remove("steps_a");
        o.remove("steps_b");
        o.insert("steps_a_total".into(), json!(resp.steps_a.len()));
        o.insert("steps_b_total".into(), json!(resp.steps_b.len()));
        o.insert("steps_from".into(), json!(start + 1));
    }
    let nonce = pick_nonce(|n| summary.to_string().contains(n) || items_a.iter().chain(&items_b).any(|s| s.contains(n)));
    summary["marker_nonce"] = json!(nonce);
    // The marker, the trace ids and every number (first_divergence_step, deltas, totals) stay
    // whole; only free text (`divergence_reason`, tool lists, `alignment`) is shortened.
    let numbers = summary.as_object().map(|o| o.iter().filter(|(_, v)| v.is_number() || v.is_null() || v.is_boolean()).map(|(k, _)| k.clone()).collect::<Vec<_>>()).unwrap_or_default();
    let keep: Vec<&str> = ["marker_nonce", "trace_a", "trace_b"].into_iter().chain(numbers.iter().map(String::as_str)).collect();
    let summary_text = fit_keeping(&summary, &keep, b.max_bytes / 2, &nonce).ok_or_else(|| too_small(b.max_bytes))?;
    let n = items_a.len().max(items_b.len());
    let next = |k: usize| (k < n && k > 0).then(|| cursor::encode(CursorKind::DiffSteps, query, 0, CursorPos::Offset((start + k) as u64)).unwrap_or_default());
    let render = |ia: &[String], ib: &[String], k: usize| {
        let mut s = summary_text.clone();
        s.pop();
        let take = |items: &[String]| items[..k.min(items.len())].join(",");
        let tail = json!({"steps_shown": k, "next_cursor": next(k)}).to_string();
        format!("{s},\"steps_a\":[{}],\"steps_b\":[{}],{}", take(ia), take(ib), &tail[1..])
    };
    if let Some((_, t)) = fit_prefix(b.max_bytes, n, |k| render(&items_a, &items_b, k)) {
        return Ok(t);
    }
    // One pair of steps is too large: shorten its strings (never `step` or `span_id`) so the
    // window still moves forward.
    let room = b.max_bytes.saturating_sub(render(&[], &[], 1).len()) / 2;
    for items in [&mut items_a, &mut items_b] {
        if let Some(first) = items.first_mut() {
            let v: Value = serde_json::from_str(first).unwrap_or(Value::Null);
            *first = fit_keeping(&v, &["step", "span_id"], room.saturating_sub(4), &nonce).ok_or_else(|| too_small(b.max_bytes))?;
        }
    }
    let one = render(&items_a, &items_b, 1);
    if one.len() <= b.max_bytes {
        return Ok(one);
    }
    Err(format!("max_bytes {} is too small to show one step of each trace; raise max_bytes", b.max_bytes))
}
