//! Plain in-memory reference for what a GDPR delete removes, shared by the stateful fuzz model
//! (`fuzz_tests.rs`) and the crash-after-every-write suite (`crash_tests.rs`). It is written
//! independently of the engine: no run layout, sidecars or bloom filters, just a list of spans.

use crate::model::{DeleteRequest, Span, TraceId};

/// Look up `path` in a span's attribute JSON: a literal flat key first (`{"user.id": ..}`),
/// then a dot-separated nested path (`{"customer": {"tier": ..}}`). Strings compare as-is.
fn attr_equals(attributes_json: &str, path: &str, expected: &str) -> bool {
    let Ok(root) = serde_json::from_str::<serde_json::Value>(attributes_json) else {
        return false;
    };
    let found = root.get(path).or_else(|| path.split('.').try_fold(&root, |cur, seg| cur.get(seg)));
    match found {
        Some(serde_json::Value::String(s)) => s == expected,
        Some(serde_json::Value::Number(n)) => n.to_string() == expected,
        Some(serde_json::Value::Bool(b)) => b.to_string() == expected,
        _ => false,
    }
}

/// Whether `delete_data(req)` must remove this span: every supplied selector must match.
pub(crate) fn delete_matches(s: &Span, req: &DeleteRequest) -> bool {
    let trace_ok = match req.trace_id.as_deref().filter(|t| !t.trim().is_empty()) {
        Some(t) => TraceId::parse(t).is_ok_and(|tid| tid == s.trace_id),
        None => true,
    };
    let thread_ok = match req.thread_id.as_deref().filter(|t| !t.trim().is_empty()) {
        Some(th) => s.thread_id.0 == th,
        None => true,
    };
    let attr_ok = match (req.attr_path.as_deref(), req.attr_value.as_deref()) {
        (Some(p), Some(v)) => attr_equals(&s.attributes_json, p.trim(), v),
        _ => true,
    };
    trace_ok && thread_ok && attr_ok
}

/// Apply an acknowledged delete to the reference spans; returns how many spans it removed.
pub(crate) fn apply_delete(spans: &mut Vec<Span>, req: &DeleteRequest) -> usize {
    let before = spans.len();
    spans.retain(|s| !delete_matches(s, req));
    before - spans.len()
}
