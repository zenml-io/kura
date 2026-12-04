//! Plain in-memory reference for what a GDPR delete removes, shared by the stateful fuzz model
//! (`fuzz_tests.rs`) and the crash-after-every-write suite (`crash_tests.rs`). It is written
//! independently of the engine: no run layout, sidecars or bloom filters, just a list of spans.
//! It also holds the reference search tokenizer that `fuzz_tests.rs` checks `search` against.

use std::collections::HashSet;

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

// ---------------------------------------------------------------------------------------------
// Search tokens, written independently of `index.rs` / `text_escape.rs` (used by `fuzz_tests.rs`)
// ---------------------------------------------------------------------------------------------

/// DuckDB-style lowercase: ASCII, then the first char of the Unicode lowercase mapping, with
/// `İ` -> `i` and `Σ` -> `σ` (no final sigma).
pub(crate) fn ref_lower(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii() {
                c.to_ascii_lowercase()
            } else if c == '\u{0130}' {
                'i'
            } else if c == '\u{03A3}' {
                '\u{03C3}'
            } else {
                c.to_lowercase().next().unwrap_or(c)
            }
        })
        .collect()
}

pub(crate) fn is_sep(b: u8) -> bool {
    matches!(b, b'_' | b'-' | b'.' | b'/' | b':')
}

/// Blank out the letter of every JSON whitespace escape: walking left to right, a backslash
/// swallows the next character, and if that character is `n`, `r` or `t` it becomes a space.
fn ref_blank_escapes(lower: &str) -> String {
    let mut out = String::with_capacity(lower.len());
    let mut chars = lower.chars();
    while let Some(c) = chars.next() {
        out.push(c);
        if c == '\\' {
            match chars.next() {
                Some('n' | 'r' | 't') => out.push(' '),
                Some(other) => out.push(other),
                None => {}
            }
        }
    }
    out
}

/// Every term an exact or prefix query can hit in one lowercased field.
pub(crate) fn ref_tokens(lower: &str) -> HashSet<String> {
    let blanked = ref_blank_escapes(lower);
    let lower = blanked.as_str();
    let mut out = HashSet::new();
    let b = lower.as_bytes();
    // Alphanumeric runs (with 128-byte windows, step 65, for very long runs).
    let mut i = 0;
    while i < b.len() {
        if !b[i].is_ascii_alphanumeric() {
            i += 1;
            continue;
        }
        let s = i;
        while i < b.len() && b[i].is_ascii_alphanumeric() {
            i += 1;
        }
        let run = &lower[s..i];
        if run.len() <= 128 {
            out.insert(run.to_string());
        } else {
            let mut p = 0;
            loop {
                let e = (p + 128).min(run.len());
                out.insert(run[p..e].to_string());
                if e == run.len() {
                    break;
                }
                p += 65;
            }
        }
    }
    // Compound identifiers and their `/`/`:` parts.
    let ok_ident = |t: &str| {
        t.len() >= 3 && t.bytes().any(is_sep) && t.bytes().any(|c| c.is_ascii_alphabetic())
    };
    let mut j = 0;
    while j < b.len() {
        if !(b[j].is_ascii_alphanumeric() || is_sep(b[j])) {
            j += 1;
            continue;
        }
        let s = j;
        while j < b.len() && (b[j].is_ascii_alphanumeric() || is_sep(b[j])) {
            j += 1;
        }
        let whole = lower[s..j].trim_matches(|c: char| c.is_ascii() && is_sep(c as u8));
        if whole.len() <= 64 && ok_ident(whole) {
            out.insert(whole.to_string());
            if whole.contains('/') || whole.contains(':') {
                for part in whole.split(['/', ':']) {
                    let p = part.trim_matches(|c: char| c.is_ascii() && is_sep(c as u8));
                    if p.len() < whole.len() && ok_ident(p) {
                        out.insert(p.to_string());
                    }
                }
            }
        }
    }
    out
}

