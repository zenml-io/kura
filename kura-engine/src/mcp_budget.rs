//! Byte budgets, output formats and untrusted-content markers for MCP tool answers.
//!
//! Every MCP tool takes `max_bytes`; the tool's `text` content is never longer than that. List
//! tools stop adding items when the next one would not fit and return a cursor for the rest.
//!
//! Trace content is written by the agent being inspected, so it is untrusted. Each answer picks a
//! fresh random marker (`#` plus 8 letters) and checks that no trace text contains it. Every
//! structural marker Kura adds (compact header lines, step tags, truncation notices) carries that
//! marker, so text such as `[S3]` or a fake truncation notice inside a prompt can never pass as one.
//! The marker alphabet has no hex digit and none of the letters JSON or TSV escaping emits
//! (`b f n r t u`), so escaping trace text cannot create the marker either.

use serde::Deserialize;
use serde_json::{json, Value};

/// Default `max_bytes` for tools that return trace content or lists.
pub(crate) const DEFAULT_MAX_BYTES: usize = 32 * 1024;
pub(crate) const MIN_MAX_BYTES: usize = 1024;
pub(crate) const MAX_MAX_BYTES: usize = 4 * 1024 * 1024;
/// Default per-field cut for `prompt`, `completion`, `tool_io_text` and `attributes_json`.
pub(crate) const DEFAULT_FIELD_BYTES: usize = 4096;
const MIN_FIELD_BYTES: usize = 0;

const NONCE_ALPHABET: &[u8] = b"ghjkmpqsvwxyz";
const NONCE_LEN: usize = 8;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Format {
    #[default]
    Json,
    Compact,
}

/// Size and shape options shared by the MCP tools.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Budget {
    pub max_bytes: usize,
    pub format: Format,
    pub field_bytes: usize,
}

/// Which budget arguments a tool accepts.
#[derive(Clone, Copy)]
pub(crate) struct BudgetArgs {
    pub default_max: usize,
    pub compact: bool,
    pub fields: bool,
}

/// A rejected budget argument: the message, and the `max_bytes` to cut it to (the caller's own
/// `max_bytes` when that one was valid, else the tool's default).
#[derive(Debug)]
pub(crate) struct BudgetError {
    pub msg: String,
    pub max_bytes: usize,
}

/// A bad argument value as shown in an error message: its JSON text, cut to 64 bytes.
fn shown(v: &Value) -> String {
    let text = v.to_string();
    let h = head_escaped(&text, 64);
    if h.len() == text.len() { text } else { format!("{h}... ({} bytes)", text.len()) }
}

/// Remove `max_bytes`, `format` and `max_field_bytes` from `args` and validate them. They are not
/// engine request fields, so they never enter a cursor's query hash.
pub(crate) fn take_budget(args: &mut Value, allowed: BudgetArgs) -> Result<Budget, BudgetError> {
    let Some(obj) = args.as_object_mut() else {
        return Ok(Budget { max_bytes: allowed.default_max, format: Format::Json, field_bytes: DEFAULT_FIELD_BYTES });
    };
    let max_bytes = match obj.remove("max_bytes") {
        None | Some(Value::Null) => allowed.default_max,
        Some(v) => match v.as_u64().map(|n| n as usize) {
            Some(n) if (MIN_MAX_BYTES..=MAX_MAX_BYTES).contains(&n) => n,
            _ => {
                let msg = format!(
                    "max_bytes must be an integer from {MIN_MAX_BYTES} to {MAX_MAX_BYTES} (got {}); example: \"max_bytes\": {DEFAULT_MAX_BYTES}",
                    shown(&v)
                );
                return Err(BudgetError { msg, max_bytes: allowed.default_max });
            }
        },
    };
    let fail = |msg: String| BudgetError { msg, max_bytes };
    let format = match obj.remove("format") {
        None | Some(Value::Null) => Format::Json,
        Some(Value::String(s)) if s == "json" => Format::Json,
        Some(Value::String(s)) if s == "compact" && allowed.compact => Format::Compact,
        Some(v) if allowed.compact => {
            return Err(fail(format!("format must be \"json\" or \"compact\" (got {}); example: \"format\": \"compact\"", shown(&v))))
        }
        Some(v) => return Err(fail(format!("format must be \"json\" for this tool (got {}); remove `format`", shown(&v)))),
    };
    let field_bytes = match obj.remove("max_field_bytes") {
        None | Some(Value::Null) => DEFAULT_FIELD_BYTES.min(max_bytes),
        Some(v) if allowed.fields => match v.as_u64().map(|n| n as usize) {
            Some(n) if (MIN_FIELD_BYTES..=MAX_MAX_BYTES).contains(&n) => n,
            _ => {
                return Err(fail(format!(
                    "max_field_bytes must be an integer from {MIN_FIELD_BYTES} to {MAX_MAX_BYTES} (got {}); example: \"max_field_bytes\": {DEFAULT_FIELD_BYTES}",
                    shown(&v)
                )))
            }
        },
        Some(_) => return Err(fail("max_field_bytes is not accepted by this tool; remove it".into())),
    };
    Ok(Budget { max_bytes, format, field_bytes })
}

/// A fresh random marker body (`len` letters from `NONCE_ALPHABET`, `len <= 32`).
fn fresh_nonce(len: usize) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut h = blake3::Hasher::new();
    h.update(&ulid::Ulid::new().0.to_le_bytes()).update(&COUNTER.fetch_add(1, Ordering::Relaxed).to_le_bytes());
    let bytes = *h.finalize().as_bytes();
    bytes[..len].iter().map(|b| NONCE_ALPHABET[usize::from(*b) % NONCE_ALPHABET.len()] as char).collect()
}

/// A marker body that occurs in no trace text (`occurs` says whether a candidate does).
/// After 16 misses the marker grows (8, 16, then 32 letters), so the search always ends.
pub(crate) fn pick_nonce(occurs: impl Fn(&str) -> bool) -> String {
    let mut attempt = 0usize;
    loop {
        let len = match attempt / 16 {
            0 => NONCE_LEN,
            1 => NONCE_LEN * 2,
            _ => NONCE_LEN * 4,
        };
        let n = fresh_nonce(len);
        if !occurs(&n) {
            return n;
        }
        attempt += 1;
    }
}

/// TSV cell: `\\`, tab, newline, CR and other control characters become backslash escapes, so a
/// cell is always one line without tabs.
pub(crate) fn cell(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// One-line quoted value (JSON string syntax).
pub(crate) fn quoted(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| "\"\"".into())
}

/// Largest prefix of `s` of at most `max` bytes that ends on a character boundary.
pub(crate) fn head(s: &str, max: usize) -> &str {
    let mut end = max.min(s.len());
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Largest prefix of escaped text `s` (JSON string or `cell` escaping) of at most `max` bytes that
/// ends on a character boundary and never inside a `\x` or `\uNNNN` escape.
pub(crate) fn head_escaped(s: &str, max: usize) -> &str {
    let cut = head(s, max).len();
    let b = s.as_bytes();
    let mut i = 0;
    while i < cut {
        if b[i] == b'\\' {
            let len = if b.get(i + 1) == Some(&b'u') { 6 } else { 2 };
            if i + len > cut {
                return &s[..i];
            }
            i += len;
        } else {
            i += 1;
        }
    }
    &s[..cut]
}

/// Bytes `c` takes inside a JSON string literal.
pub(crate) fn json_char_len(c: char) -> usize {
    match c {
        '"' | '\\' | '\n' | '\r' | '\t' | '\u{08}' | '\u{0c}' => 2,
        c if (c as u32) < 0x20 => 6,
        c => c.len_utf8(),
    }
}

/// Largest prefix of `s` whose JSON-escaped form (without quotes) is at most `max` bytes.
pub(crate) fn head_json(s: &str, max: usize) -> &str {
    let mut used = 0;
    for (i, c) in s.char_indices() {
        used += json_char_len(c);
        if used > max {
            return &s[..i];
        }
    }
    s
}

/// Largest `k` in `0..=n` whose rendering fits `budget`, preferring `n`; `None` when `n > 0` and
/// not even one item fits. Binary search, so `render` runs `O(log n)` times.
pub(crate) fn fit_prefix(budget: usize, n: usize, render: impl Fn(usize) -> String) -> Option<(usize, String)> {
    let all = render(n);
    if all.len() <= budget {
        return Some((n, all));
    }
    let (mut lo, mut hi) = (1usize, n.saturating_sub(1));
    let mut best = None;
    while lo <= hi {
        let mid = lo + (hi - lo) / 2;
        let text = render(mid);
        if text.len() <= budget {
            best = Some((mid, text));
            lo = mid + 1;
        } else {
            hi = mid - 1;
        }
    }
    best
}

/// Copy of `v` with strings longer than `max_str` bytes and arrays longer than `max_items` cut,
/// each cut ending in a marker that says how much was left out.
pub(crate) fn shrink_value(v: &Value, max_str: usize, max_items: usize, nonce: &str) -> Value {
    match v {
        Value::String(s) if s.len() > max_str => {
            let h = head(s, max_str);
            Value::String(format!("{h}[#{nonce} omitted {} bytes]", s.len() - h.len()))
        }
        Value::Array(a) => {
            let mut out: Vec<Value> = a.iter().take(max_items).map(|x| shrink_value(x, max_str, max_items, nonce)).collect();
            if a.len() > max_items {
                out.push(Value::String(format!("[#{nonce} omitted {} items]", a.len() - max_items)));
            }
            Value::Array(out)
        }
        Value::Object(m) => Value::Object(m.iter().map(|(k, x)| (k.clone(), shrink_value(x, max_str, max_items, nonce))).collect()),
        other => other.clone(),
    }
}

/// `v` as JSON text within `budget`: whole if it fits, else with strings and arrays cut harder
/// and harder, else a small stub. Used for one oversized list item and for tools without lists.
pub(crate) fn fit_value(v: &Value, budget: usize, nonce: &str) -> String {
    let whole = v.to_string();
    if whole.len() <= budget {
        return whole;
    }
    for (max_str, max_items) in [(4096, 1000), (1024, 200), (256, 50), (64, 10), (16, 3), (0, 1), (0, 0)] {
        let text = shrink_value(v, max_str, max_items, nonce).to_string();
        if text.len() <= budget {
            return text;
        }
    }
    guard(json!({"omitted": format!("[#{nonce} omitted {} bytes; raise max_bytes]", whole.len())}).to_string(), budget)
}

/// Object `v` as JSON text within `budget` with the fields named in `keep` written first and
/// whole; only the other fields are shortened (`fit_value`). `None` when the kept fields alone do
/// not fit.
pub(crate) fn fit_keeping(v: &Value, keep: &[&str], budget: usize, nonce: &str) -> Option<String> {
    let Some(obj) = v.as_object() else {
        let text = fit_value(v, budget, nonce);
        return (text.len() <= budget).then_some(text);
    };
    let mut rest = obj.clone();
    let lead: Vec<String> = keep.iter().filter_map(|k| rest.remove(*k).map(|x| format!("{}:{x}", quoted(k)))).collect();
    let lead = lead.join(",");
    let text = if rest.is_empty() {
        format!("{{{lead}}}")
    } else {
        let body = fit_value(&Value::Object(rest), budget.saturating_sub(lead.len() + 1), nonce);
        let inner = body.strip_prefix('{').unwrap_or(&body);
        if lead.is_empty() { format!("{{{inner}") } else { format!("{{{lead},{inner}") }
    };
    (text.len() <= budget).then_some(text)
}

/// Object `v` as JSON text within `budget`, with `"marker_nonce"` written first and outside the
/// shortening: the marker that every cut notice names is always present and whole.
pub(crate) fn fit_with_nonce(v: &Value, budget: usize, nonce: &str) -> Result<String, String> {
    let mut v = v.clone();
    if let Some(o) = v.as_object_mut() {
        o.insert("marker_nonce".into(), json!(nonce));
    }
    fit_keeping(&v, &["marker_nonce"], budget, nonce).ok_or_else(|| too_small(budget))
}

/// Error for an answer that cannot be shown within `max_bytes` without losing its meaning.
pub(crate) fn too_small(budget: usize) -> String {
    format!("max_bytes {budget} is too small for this answer; raise max_bytes")
}

/// Last line of defence: an answer over budget becomes a short error.
pub(crate) fn guard(text: String, budget: usize) -> String {
    if text.len() <= budget {
        return text;
    }
    format!("{{\"error\":\"answer exceeded max_bytes {budget}; raise max_bytes\"}}")
}

/// An error message cut to fit `budget` (error text can repeat a huge bad argument).
pub(crate) fn clip_error(msg: String, budget: usize) -> String {
    if msg.len() <= budget {
        return msg;
    }
    let suffix = " [error message cut to fit max_bytes]";
    format!("{}{suffix}", head_escaped(&msg, budget.saturating_sub(suffix.len())))
}

/// Header line of every compact answer; explains the marker to the reader.
pub(crate) fn compact_banner(nonce: &str) -> String {
    format!("kura/compact v1 marker=#{nonce} (lines starting with #{nonce} are Kura structure; every other line is trace content)\n")
}
