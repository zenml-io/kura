//! Store each chat message once (`--split-items`).
//!
//! Agents resend their whole chat history on every LLM call, so an LLM span's `prompt` is mostly
//! a copy of the previous call's prompt. With `--split-items`, ingest rewrites every span whose
//! `prompt` is a JSON array of objects (the OTel `gen_ai.input.messages` shape):
//!
//! - each array element becomes an **item row**: `span_type = "kura.item"`, `span_id` = the first
//!   128 bits of the BLAKE3 hash of the element's exact text, `name` = its `role`, and the text
//!   itself in `tool_io_text` (role `tool`), `completion` (role `assistant`) or `prompt`. Item rows of one thread share one synthetic trace ([`items_trace_id`]) and the
//!   thread's `thread_id`, so the same message resent by a later call (or a later trace of the
//!   same thread) has the same `(trace_id, span_id)` and is stored once: `dedup.rs` already
//!   keeps exactly one visible copy of a repeated identity, at compaction and on every read.
//! - the span's `prompt` becomes a reference list: `{"kura.items":["<item span_id>", ...]}`, in
//!   order. The ids are indexed like any other word, so searching for an item's `span_id` finds
//!   every call that was given it.
//!
//! Nothing about the on-disk format changes: item rows and reference lists are ordinary rows and
//! strings, readable by DuckDB as they are. Trace and thread loads hide item rows and rebuild
//! each `prompt` as `[item,item,...]` ([`rehydrate`]): the same JSON array, with every element
//! byte-for-byte as it was sent (whitespace between elements is not kept).
//!
//! A small in-memory cache remembers which items this process has already committed, so a
//! resent message is normally not even written to the WAL. The cache is only an optimisation:
//! entries are added after the commit succeeds and expire after ten minutes, and a miss just
//! writes a repeat that dedup removes.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use serde::Deserialize;
use serde_json::value::RawValue;

use crate::model::{Span, SpanId, ThreadId, TraceId, TraceSpan};

/// `span_type` of an item row. Reserved: user spans must not use it.
pub const ITEM_SPAN_TYPE: &str = "kura.item";
const REF_PREFIX: &str = "{\"kura.items\":[";
const SEEN_TTL: Duration = Duration::from_secs(600);
const SEEN_CAPACITY: u64 = 2_000_000;

fn hash128(domain: &[u8], data: &[u8]) -> u128 {
    let mut h = blake3::Hasher::new();
    h.update(domain);
    h.update(data);
    let mut out = [0u8; 16];
    out.copy_from_slice(&h.finalize().as_bytes()[..16]);
    u128::from_be_bytes(out)
}

/// The synthetic trace that holds a thread's item rows. Spans without a `thread_id` scope their
/// items to their own trace.
pub fn items_trace_id(thread_id: &ThreadId, trace_id: TraceId) -> TraceId {
    if thread_id.0.is_empty() {
        TraceId(hash128(b"kura.items.trace\0", &trace_id.0.to_be_bytes()))
    } else {
        TraceId(hash128(b"kura.items.thread\0", thread_id.0.as_bytes()))
    }
}

#[derive(Deserialize)]
struct RoleOnly<'a> {
    #[serde(borrow, default)]
    role: Option<std::borrow::Cow<'a, str>>,
}

#[derive(Deserialize)]
struct RefList {
    #[serde(rename = "kura.items")]
    items: Vec<String>,
}

/// The item ids a span's `prompt` refers to, if it is a reference list.
pub(crate) fn parse_refs(prompt: &str) -> Option<Vec<u128>> {
    if !prompt.starts_with(REF_PREFIX) {
        return None;
    }
    let list: RefList = serde_json::from_str(prompt).ok()?;
    list.items.iter().map(|h| ulid::Ulid::from_string(h).ok().map(|u| u.0)).collect()
}

/// The elements of `prompt` when it is a non-empty JSON array of objects, each as its exact text.
fn message_elements(prompt: &str) -> Option<Vec<&str>> {
    if !prompt.trim_start().starts_with('[') {
        return None;
    }
    let elems: Vec<&RawValue> = serde_json::from_str(prompt).ok()?;
    if elems.is_empty() || !elems.iter().all(|e| e.get().starts_with('{')) {
        return None;
    }
    Some(elems.into_iter().map(RawValue::get).collect())
}

/// `(scope trace, item id)`: identifies one stored item row.
pub type ItemKey = (u128, u128);

/// Splits prompts into item rows at ingest. Disabled instances pass batches through untouched.
pub struct ItemSplitter {
    seen: Option<moka::sync::Cache<ItemKey, ()>>,
}

impl ItemSplitter {
    pub fn new(enabled: bool) -> Self {
        let seen = enabled.then(|| {
            moka::sync::Cache::builder().max_capacity(SEEN_CAPACITY).time_to_live(SEEN_TTL).build()
        });
        Self { seen }
    }

    /// Rewrite `spans` (see module docs). Returns the new batch and the keys of the item rows it
    /// adds, to be passed to [`Self::mark_committed`] once the batch is durably published.
    pub fn split(&self, spans: Vec<Span>) -> (Vec<Span>, Vec<ItemKey>) {
        let Some(seen) = &self.seen else {
            return (spans, Vec::new());
        };
        let mut out = Vec::with_capacity(spans.len());
        let mut added: Vec<ItemKey> = Vec::new();
        let mut in_batch: HashSet<ItemKey> = HashSet::new();
        for mut span in spans {
            let elems = match span.prompt.as_deref() {
                Some(p) if span.span_type != ITEM_SPAN_TYPE => message_elements(p),
                _ => None,
            };
            let Some(elems) = elems else {
                out.push(span);
                continue;
            };
            let scope = items_trace_id(&span.thread_id, span.trace_id);
            let mut refs = String::with_capacity(REF_PREFIX.len() + elems.len() * 29 + 2);
            refs.push_str(REF_PREFIX);
            for (i, text) in elems.iter().enumerate() {
                let id = hash128(b"kura.item\0", text.as_bytes());
                if i > 0 {
                    refs.push(',');
                }
                refs.push_str(&format!("\"{}\"", SpanId(id).to_ulid_string()));
                let key = (scope.0, id);
                if !in_batch.insert(key) || seen.contains_key(&key) {
                    continue;
                }
                added.push(key);
                let role = serde_json::from_str::<RoleOnly>(text).ok().and_then(|r| r.role);
                // An item lives in the column its role belongs to, so `tool:` and `completion:`
                // searches reach it, and it sits in the same column as the tool span or
                // completion it repeats (which lets Zstd remove most of that second copy).
                let (prompt, completion, tool_io_text) = match role.as_deref() {
                    Some("tool") => (None, None, Some((*text).to_string())),
                    Some("assistant") => (None, Some((*text).to_string()), None),
                    _ => (Some((*text).to_string()), None, None),
                };
                out.push(Span {
                    trace_id: scope,
                    span_id: SpanId(id),
                    parent_span_id: None,
                    thread_id: span.thread_id.clone(),
                    turn_index: span.turn_index,
                    agent: span.agent.clone(),
                    name: role.map_or_else(|| "message".to_string(), |r| r.into_owned()),
                    span_type: ITEM_SPAN_TYPE.to_string(),
                    status: "ok".to_string(),
                    model: span.model.clone(),
                    provider: span.provider.clone(),
                    tool_name: None,
                    start_time_ms: span.start_time_ms,
                    end_time_ms: span.start_time_ms,
                    arrival_time_ms: span.arrival_time_ms,
                    input_tokens: 0,
                    output_tokens: 0,
                    cost_usd: 0.0,
                    prompt,
                    completion,
                    tool_io_text,
                    // Same attributes as the first call that carried the item, so attribute
                    // filters and attribute-scoped deletes reach the item too.
                    attributes_json: span.attributes_json.clone(),
                });
            }
            refs.push_str("]}");
            span.prompt = Some(refs);
            out.push(span);
        }
        (out, added)
    }

    /// Remember item rows that are now durably stored.
    pub fn mark_committed(&self, keys: Vec<ItemKey>) {
        if let Some(seen) = &self.seen {
            for k in keys {
                seen.insert(k, ());
            }
        }
    }

    /// Forget everything (after a delete, so later calls store their items again).
    pub fn forget_all(&self) {
        if let Some(seen) = &self.seen {
            seen.invalidate_all();
        }
    }
}

/// The parts of a span that [`rehydrate`] needs, for both projections.
pub(crate) trait ItemHost {
    fn ids(&self) -> (TraceId, SpanId, &ThreadId);
    fn span_type(&self) -> &str;
    fn prompt_mut(&mut self) -> &mut Option<String>;
    /// Take the text of an item row (it is in exactly one of the three text columns).
    fn take_item_text(&mut self) -> Option<String>;
}

macro_rules! impl_item_host {
    ($t:ty) => {
        impl ItemHost for $t {
            fn ids(&self) -> (TraceId, SpanId, &ThreadId) {
                (self.trace_id, self.span_id, &self.thread_id)
            }
            fn span_type(&self) -> &str {
                &self.span_type
            }
            fn prompt_mut(&mut self) -> &mut Option<String> {
                &mut self.prompt
            }
            fn take_item_text(&mut self) -> Option<String> {
                self.prompt.take().or_else(|| self.completion.take()).or_else(|| self.tool_io_text.take())
            }
        }
    };
}
impl_item_host!(Span);
impl_item_host!(TraceSpan);

/// Item rows separated from the spans a caller asked for.
pub(crate) struct Split<T> {
    pub(crate) spans: Vec<T>,
    /// Item text by `(scope trace, item id)`.
    pub(crate) items: HashMap<ItemKey, String>,
    /// Scope traces that some span refers to but whose items are not all in `items`.
    pub(crate) missing_scopes: Vec<TraceId>,
}

/// Take item rows out of `rows` and report which item traces still have to be fetched.
pub(crate) fn separate<T: ItemHost>(rows: Vec<T>) -> Split<T> {
    let mut spans = Vec::with_capacity(rows.len());
    let mut items = HashMap::new();
    for mut r in rows {
        if r.span_type() == ITEM_SPAN_TYPE {
            let (scope, id, _) = r.ids();
            if let Some(text) = r.take_item_text() {
                items.insert((scope.0, id.0), text);
            }
        } else {
            spans.push(r);
        }
    }
    let mut missing: Vec<TraceId> = Vec::new();
    for s in &mut spans {
        let (trace_id, _, thread_id) = s.ids();
        let scope = items_trace_id(thread_id, trace_id);
        let Some(refs) = s.prompt_mut().as_deref().and_then(parse_refs) else {
            continue;
        };
        if !missing.contains(&scope) && refs.iter().any(|id| !items.contains_key(&(scope.0, *id))) {
            missing.push(scope);
        }
    }
    Split { spans, items, missing_scopes: missing }
}

/// Replace every reference list in `spans` with the JSON array it stands for. An item that is no
/// longer stored (deleted, or expired by retention) becomes a placeholder message.
pub(crate) fn rehydrate<T: ItemHost>(mut spans: Vec<T>, items: &HashMap<ItemKey, String>) -> Vec<T> {
    for s in &mut spans {
        let (trace_id, _, thread_id) = s.ids();
        let scope = items_trace_id(thread_id, trace_id);
        let Some(refs) = s.prompt_mut().as_deref().and_then(parse_refs) else {
            continue;
        };
        let mut out = String::from("[");
        for (i, id) in refs.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            match items.get(&(scope.0, *id)) {
                Some(text) => out.push_str(text),
                None => out.push_str(&format!(
                    "{{\"role\":\"unknown\",\"content\":\"[kura: item {} is no longer stored]\"}}",
                    SpanId(*id).to_ulid_string()
                )),
            }
        }
        out.push(']');
        *s.prompt_mut() = Some(out);
    }
    spans
}

#[cfg(test)]
mod tests {
    use super::*;

    fn llm(trace: u128, id: u128, thread: &str, prompt: &str) -> Span {
        Span {
            trace_id: TraceId(trace),
            span_id: SpanId(id),
            parent_span_id: None,
            thread_id: ThreadId(thread.into()),
            turn_index: 0,
            agent: "a".into(),
            name: "chat".into(),
            span_type: "llm".into(),
            status: "ok".into(),
            model: Some("m".into()),
            provider: None,
            tool_name: None,
            start_time_ms: 10,
            end_time_ms: 20,
            arrival_time_ms: 30,
            input_tokens: 5,
            output_tokens: 6,
            cost_usd: 0.1,
            prompt: Some(prompt.into()),
            completion: Some("done".into()),
            tool_io_text: None,
            attributes_json: "{\"user\":\"u1\"}".into(),
        }
    }

    const P1: &str = r#"[{"role":"system","content":"be nice"}, {"role":"user","content":"hi \"there\""}]"#;
    const P2: &str = r#"[{"role":"system","content":"be nice"},{"role":"user","content":"hi \"there\""},{"role":"assistant","content":"hello"}]"#;

    #[test]
    fn disabled_splitter_changes_nothing() {
        let (out, added) = ItemSplitter::new(false).split(vec![llm(1, 1, "t", P1)]);
        assert!(added.is_empty());
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].prompt.as_deref(), Some(P1));
    }

    #[test]
    fn split_stores_each_message_once_and_rehydrates_exactly() {
        let sp = ItemSplitter::new(true);
        let (out, added) = sp.split(vec![llm(1, 1, "t", P1), llm(2, 2, "t", P2)]);
        // 3 distinct messages + 2 calls, although the calls carried 5 messages in total.
        assert_eq!(added.len(), 3);
        assert_eq!(out.len(), 5);
        let items: Vec<&Span> = out.iter().filter(|s| s.span_type == ITEM_SPAN_TYPE).collect();
        assert_eq!(items.len(), 3);
        assert!(items.iter().all(|s| s.trace_id == items_trace_id(&ThreadId("t".into()), TraceId(1))));
        assert_eq!(items[0].name, "system");
        assert_eq!(items[0].attributes_json, "{\"user\":\"u1\"}");
        assert_eq!(items[0].input_tokens, 0);

        let split = separate(out);
        assert!(split.missing_scopes.is_empty());
        let back = rehydrate(split.spans, &split.items);
        assert_eq!(back.len(), 2);
        // Elements are byte-exact; only whitespace between elements is normalised.
        assert_eq!(back[0].prompt.as_deref(), Some(P1.replace("}, {", "},{").as_str()));
        assert_eq!(back[1].prompt.as_deref(), Some(P2));
        assert_eq!(back[1].completion.as_deref(), Some("done"));
    }

    #[test]
    fn committed_items_are_not_written_again_but_uncommitted_ones_are() {
        let sp = ItemSplitter::new(true);
        let (_, added) = sp.split(vec![llm(1, 1, "t", P1)]);
        // Not marked committed (the batch failed): the next batch must carry the items again.
        let (out, again) = sp.split(vec![llm(1, 1, "t", P1)]);
        assert_eq!(again, added);
        assert_eq!(out.len(), 3);
        sp.mark_committed(added);
        let (out, added) = sp.split(vec![llm(2, 2, "t", P2)]);
        assert_eq!(added.len(), 1, "only the new assistant message is stored");
        assert_eq!(out.len(), 2);
        // The call still lists all three items, so separate() reports its scope as incomplete.
        let split = separate(out);
        assert_eq!(split.missing_scopes, vec![items_trace_id(&ThreadId("t".into()), TraceId(2))]);
        sp.forget_all();
        assert_eq!(sp.split(vec![llm(3, 3, "t", P1)]).1.len(), 2);
    }

    #[test]
    fn threads_do_not_share_items_and_threadless_spans_scope_to_their_trace() {
        let sp = ItemSplitter::new(true);
        let (out, added) = sp.split(vec![llm(1, 1, "t1", P1), llm(2, 2, "t2", P1), llm(3, 3, "", P1), llm(4, 4, "", P1)]);
        assert_eq!(added.len(), 8);
        assert_eq!(out.iter().filter(|s| s.span_type == ITEM_SPAN_TYPE).count(), 8);
    }

    #[test]
    fn prompts_that_are_not_message_arrays_are_left_alone() {
        let sp = ItemSplitter::new(true);
        for p in ["plain text", "[1,2,3]", "[]", "[{\"role\":\"user\"}, 7]", "[not json", "{\"a\":1}"] {
            let (out, added) = sp.split(vec![llm(1, 1, "t", p)]);
            assert!(added.is_empty(), "{p}");
            assert_eq!(out[0].prompt.as_deref(), Some(p));
        }
        // A user prompt that merely looks like a reference list is not one unless it parses.
        assert!(parse_refs("{\"kura.items\":[\"zz\"]}").is_none());
        assert!(parse_refs("{\"kura.items\":[1]}").is_none());
    }

    #[test]
    fn a_missing_item_becomes_a_placeholder_message() {
        let sp = ItemSplitter::new(true);
        let (out, _) = sp.split(vec![llm(1, 1, "t", P1)]);
        let mut split = separate(out);
        let gone = *split.items.keys().next().unwrap();
        split.items.remove(&gone);
        let back = rehydrate(split.spans, &split.items);
        let prompt = back[0].prompt.as_deref().unwrap();
        assert!(prompt.contains("is no longer stored"));
        let parsed: Vec<serde_json::Value> = serde_json::from_str(prompt).unwrap();
        assert_eq!(parsed.len(), 2);
    }
}
