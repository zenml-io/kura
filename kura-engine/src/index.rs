//! Split-fetch full-text & attribute search sidecar (`KRFT` v3):
//!   `[ dict_zstd_bytes (dict_len bytes) | postings_blob (raw RoaringBitmap bytes) ]`
//!
//! Inside `dict_zstd_bytes`:
//! - One sorted `fst::Map` keyed by `[field_prefix_byte][term_bytes]`:
//!   - `b'p'` (`prompt`), `b'c'` (`completion`), `b't'` (`tool_io_text`):
//!     lowercase alphanumeric tokens (with 128B/65B sliding windows for exact DuckDB substring
//!     parity) PLUS whole compound identifiers (`rate_limit_exceeded`, `claude-opus-4-6`, etc.,
//!     skipping pure numbers/floats).
//!   - `b'a'` (`attributes_json`): flattened `path=value` leaf equality terms (`customer.tier=enterprise`).
//! - `posting_offsets: Vec<(u32, u32)>` pointing into `postings_blob` so cold queries fetch ONLY
//!   the compact dictionary + the few matching Roaring bitmaps (instead of all 56+ MB of postings).
//! - Parallel `row_agents` and `row_start_ms` arrays for instant `GROUP BY agent` and newest-first
//!   ranking before touching a single Parquet row group.
//!
//! Transparently decodes legacy v1 and v2 FTS sidecars as well.

use std::collections::{BTreeMap, HashMap, HashSet};

use fst::{IntoStreamer, Map, MapBuilder, Streamer};
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::model::{AgentCount, KuraError, Result, Span};
use crate::run::RunRef;
use crate::store::RunIo;

const MAX_WINDOW_BYTES: usize = 128;
const WINDOW_STEP_BYTES: usize = 65; // 63-byte overlap guarantees every <=64-byte substring fits
const MAX_FAST_NEEDLE_BYTES: usize = 64;
const MAX_IDENT_BYTES: usize = 64;
const MAX_ATTR_TERMS_PER_SPAN: usize = 64;
const MAX_ATTR_TERM_BYTES: usize = 128;

const FTS_V2_MAGIC: &[u8; 8] = b"KRFT\x00\x02\x00\x00";
const FTS_V3_MAGIC: &[u8; 8] = b"KRFT\x00\x03\x00\x00";

pub(crate) const FIELD_PROMPT: u8 = b'p';
pub(crate) const FIELD_COMPLETION: u8 = b'c';
pub(crate) const FIELD_TOOL: u8 = b't';
pub(crate) const FIELD_ATTR: u8 = b'a';
pub(crate) const ALL_TEXT_FIELDS: [u8; 3] = [FIELD_PROMPT, FIELD_COMPLETION, FIELD_TOOL];

#[derive(Serialize, Deserialize)]
struct FtsWireV1 {
    fst_bytes: Vec<u8>,
    postings: Vec<Vec<u8>>,
    agent_dict: Vec<String>,
    row_agents: Vec<u32>,
}

#[derive(Serialize, Deserialize)]
struct FtsWireV2 {
    fst_bytes: Vec<u8>,
    postings: Vec<Vec<u8>>,
    agent_dict: Vec<String>,
    row_agents: Vec<u32>,
    row_start_ms: Vec<i64>,
}

#[derive(Serialize, Deserialize)]
struct FtsDictWireV3 {
    fst_bytes: Vec<u8>,
    posting_offsets: Vec<(u32, u32)>,
    agent_dict: Vec<String>,
    row_agents: Vec<u32>,
    row_start_ms: Vec<i64>,
}

pub(crate) struct BuiltFts {
    pub bytes: Vec<u8>,
    pub dict_len: u32,
}

/// Decoded FTS dictionary & row metadata cached in `decoded_cache`.
/// For v3 runs (`inline_postings == None`), matching bitmaps are fetched on demand from the
/// trailing `postings_blob` via `RunIo::get_range_cached`. For legacy v1/v2 runs, bitmaps live
/// inline in `inline_postings`.
pub(crate) struct FtsIndex {
    terms: Map<Vec<u8>>,
    /// True for v3 (`[field_byte][term]`), false for legacy v1/v2 (`[term]` across all text fields).
    field_prefixed: bool,
    /// Present for v3 split-fetch runs: byte `(offset, len)` inside `postings_blob`.
    posting_offsets: Vec<(u32, u32)>,
    /// Present for legacy v1/v2 or in-memory full decodes.
    inline_postings: Option<Vec<Vec<u8>>>,
    agent_dict: Vec<String>,
    row_agents: Vec<u32>,
    row_start_ms: Vec<i64>,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum PostingRef {
    Inline(usize),
    Remote { offset: u32, len: u32 },
}

/// Simple 1:1 codepoint lowercasing matching DuckDB's `utf8proc` `lower()`:
/// - U+0130 ('İ') -> 'i' (not "i\u{0307}")
/// - U+03A3 ('Σ') -> 'σ' everywhere (no contextual final 'ς')
/// - Otherwise first char of simple lowercase mapping.
pub(crate) fn lower_like_duckdb(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        if ch.is_ascii() {
            out.push(ch.to_ascii_lowercase());
        } else if ch == '\u{0130}' {
            out.push('i');
        } else if ch == '\u{03A3}' {
            out.push('\u{03C3}');
        } else {
            let mut it = ch.to_lowercase();
            let first = it.next().unwrap_or(ch);
            out.push(first);
        }
    }
    out
}

#[inline]
fn is_ident_sep(b: u8) -> bool {
    matches!(b, b'_' | b'-' | b'.' | b'/' | b':')
}

#[inline]
fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || is_ident_sep(b)
}

fn insert_prefixed_term(
    field: u8,
    term: &str,
    row_ord: u32,
    map: &mut HashMap<Vec<u8>, RoaringBitmap>,
) {
    // Repeat terms are found with a stack key, so only a new term allocates.
    let mut stack = [0u8; 1 + MAX_WINDOW_BYTES];
    let len = 1 + term.len();
    if len <= stack.len() {
        stack[0] = field;
        stack[1..len].copy_from_slice(term.as_bytes());
        if let Some(bm) = map.get_mut(&stack[..len]) {
            bm.insert(row_ord);
            return;
        }
    }
    let mut key = Vec::with_capacity(len);
    key.push(field);
    key.extend_from_slice(term.as_bytes());
    map.entry(key).or_default().insert(row_ord);
}

fn index_field_tokens(
    field: u8,
    text: &str,
    row_ord: u32,
    map: &mut HashMap<Vec<u8>, RoaringBitmap>,
) {
    let lower = lower_like_duckdb(text);
    const MIN_DEDUP_BYTES: usize = 1024;
    if lower.len() < MIN_DEDUP_BYTES {
        visit_index_terms(&lower, |term| {
            insert_prefixed_term(field, term, row_ord, map)
        });
        return;
    }

    let mut terms = HashSet::new();
    visit_index_terms(&lower, |term| {
        terms.insert(term);
    });
    for term in terms {
        insert_prefixed_term(field, term, row_ord, map);
    }
}

fn visit_index_terms<'a>(lower: &'a str, mut emit: impl FnMut(&'a str)) {
    let bytes = lower.as_bytes();
    // 1. Standard ASCII alphanumeric tokens (with 128B/65B sliding windows for substring parity).
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && !bytes[i].is_ascii_alphanumeric() {
            i += 1;
        }
        let start = i;
        while i < bytes.len() && bytes[i].is_ascii_alphanumeric() {
            i += 1;
        }
        if i > start {
            let tok = &lower[start..i];
            if tok.len() <= MAX_WINDOW_BYTES {
                emit(tok);
            } else {
                let mut pos = 0;
                while pos < tok.len() {
                    let end = (pos + MAX_WINDOW_BYTES).min(tok.len());
                    emit(&tok[pos..end]);
                    if end == tok.len() {
                        break;
                    }
                    pos += WINDOW_STEP_BYTES;
                }
            }
        }
    }

    // 2. Compound identifiers containing `_`, `-`, `.`, `/`, `:` alongside ASCII letters
    //    (e.g. `rate_limit_exceeded`, `claude-opus-4-6`, `http.status_code`), skipping pure
    //    numbers/floats/dates so numeric noise never bloats the dictionary.
    let mut j = 0;
    while j < bytes.len() {
        while j < bytes.len() && !is_ident_char(bytes[j]) {
            j += 1;
        }
        let mut start = j;
        while j < bytes.len() && is_ident_char(bytes[j]) {
            j += 1;
        }
        let mut end = j;
        while start < end && is_ident_sep(bytes[start]) {
            start += 1;
        }
        while end > start && is_ident_sep(bytes[end - 1]) {
            end -= 1;
        }
        let len = end.saturating_sub(start);
        if len >= 3 && len <= MAX_IDENT_BYTES {
            let slice = &bytes[start..end];
            let has_sep = slice.iter().any(|&b| is_ident_sep(b));
            let has_alpha = slice.iter().any(|&b| b.is_ascii_alphabetic());
            if has_sep && has_alpha {
                let whole = &lower[start..end];
                emit(whole);
                // Also index sub-identifiers split on `/` and `:` so e.g. `claude-opus-4-6` inside
                // `anthropic/claude-opus-4-6` or `rate_limit_exceeded` inside `error.code:rate_limit_exceeded`
                // matches directly in O(len)!
                if whole.contains('/') || whole.contains(':') {
                    for part in whole.split(|c| c == '/' || c == ':') {
                        let p = part.trim_matches(|c: char| is_ident_sep(c as u8));
                        if p.len() >= 3
                            && p.len() < whole.len()
                            && p.bytes().any(is_ident_sep)
                            && p.bytes().any(|b| b.is_ascii_alphabetic())
                        {
                            emit(p);
                        }
                    }
                }
            }
        }
    }
}

fn index_json_value(
    prefix: &str,
    val: &Value,
    depth: usize,
    row_ord: u32,
    count: &mut usize,
    map: &mut HashMap<Vec<u8>, RoaringBitmap>,
) {
    if depth > 5 || *count >= MAX_ATTR_TERMS_PER_SPAN {
        return;
    }
    match val {
        Value::Object(obj) => {
            for (k, v) in obj {
                if *count >= MAX_ATTR_TERMS_PER_SPAN {
                    break;
                }
                if k == "_events" {
                    continue;
                }
                let next_prefix = if prefix.is_empty() {
                    k.to_ascii_lowercase()
                } else {
                    format!("{prefix}.{}", k.to_ascii_lowercase())
                };
                index_json_value(&next_prefix, v, depth + 1, row_ord, count, map);
            }
        }
        Value::Array(arr) => {
            for item in arr.iter().take(16) {
                if *count >= MAX_ATTR_TERMS_PER_SPAN {
                    break;
                }
                if !matches!(item, Value::Object(_) | Value::Array(_)) {
                    index_json_value(prefix, item, depth + 1, row_ord, count, map);
                }
            }
        }
        Value::String(s) if !prefix.is_empty() && !s.is_empty() => {
            let term = format!("{prefix}={}", lower_like_duckdb(s));
            if term.len() <= MAX_ATTR_TERM_BYTES {
                insert_prefixed_term(FIELD_ATTR, &term, row_ord, map);
                *count += 1;
            }
        }
        Value::Bool(b) if !prefix.is_empty() => {
            let term = format!("{prefix}={b}");
            if term.len() <= MAX_ATTR_TERM_BYTES {
                insert_prefixed_term(FIELD_ATTR, &term, row_ord, map);
                *count += 1;
            }
        }
        Value::Number(n) if !prefix.is_empty() => {
            let term = format!("{prefix}={n}");
            if term.len() <= MAX_ATTR_TERM_BYTES {
                insert_prefixed_term(FIELD_ATTR, &term, row_ord, map);
                *count += 1;
            }
        }
        _ => {}
    }
}

fn index_json_attributes(
    attrs_json: &str,
    row_ord: u32,
    map: &mut HashMap<Vec<u8>, RoaringBitmap>,
) {
    let trimmed = attrs_json.trim();
    if trimmed.len() <= 2 || trimmed == "{}" {
        return;
    }
    let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
        return;
    };
    let mut count = 0usize;
    index_json_value("", &val, 0, row_ord, &mut count, map);
}

/// Build the split-fetch FTS v3 sidecar (`[dict_zstd | postings_blob]`) from spans in physical order.
pub(crate) fn build_fts_v3(spans: &[Span], zstd_level: i32) -> Result<BuiltFts> {
    let mut term_postings: HashMap<Vec<u8>, RoaringBitmap> = HashMap::new();
    let mut agent_to_id: BTreeMap<String, u32> = BTreeMap::new();
    let mut agent_dict: Vec<String> = Vec::new();
    let mut row_agents: Vec<u32> = Vec::with_capacity(spans.len());
    let mut row_start_ms: Vec<i64> = Vec::with_capacity(spans.len());

    for (idx, span) in spans.iter().enumerate() {
        let row_ord = u32::try_from(idx)
            .map_err(|_| KuraError::Internal("run row count exceeds u32".into()))?;
        let agent_id = match agent_to_id.get(&span.agent) {
            Some(&id) => id,
            None => {
                let id = u32::try_from(agent_dict.len())
                    .map_err(|_| KuraError::Internal("agent dictionary exceeds u32".into()))?;
                agent_dict.push(span.agent.clone());
                agent_to_id.insert(span.agent.clone(), id);
                id
            }
        };
        row_agents.push(agent_id);
        row_start_ms.push(span.start_time_ms);

        if let Some(p) = span.prompt.as_deref() {
            index_field_tokens(FIELD_PROMPT, p, row_ord, &mut term_postings);
        }
        if let Some(c) = span.completion.as_deref() {
            index_field_tokens(FIELD_COMPLETION, c, row_ord, &mut term_postings);
        }
        if let Some(t) = span.tool_io_text.as_deref() {
            index_field_tokens(FIELD_TOOL, t, row_ord, &mut term_postings);
        }
        index_json_attributes(&span.attributes_json, row_ord, &mut term_postings);
    }

    // The FST and postings blob are written in key order.
    let mut term_postings: Vec<_> = term_postings.into_iter().collect();
    term_postings.sort_unstable_by(|a, b| a.0.cmp(&b.0));

    let mut fst_builder = MapBuilder::memory();
    let mut posting_offsets: Vec<(u32, u32)> = Vec::with_capacity(term_postings.len());
    let mut postings_blob: Vec<u8> = Vec::new();

    for (idx, (term_key, bm)) in term_postings.into_iter().enumerate() {
        fst_builder
            .insert(&term_key, idx as u64)
            .map_err(|e| KuraError::Internal(format!("fst insert: {e}")))?;
        let off = u32::try_from(postings_blob.len())
            .map_err(|_| KuraError::Internal("fts postings blob exceeds u32".into()))?;
        let ser_len = bm.serialized_size();
        bm.serialize_into(&mut postings_blob)
            .map_err(|e| KuraError::Internal(format!("roaring serialize: {e}")))?;
        let len = u32::try_from(ser_len)
            .map_err(|_| KuraError::Internal("roaring bitmap exceeds u32".into()))?;
        posting_offsets.push((off, len));
    }
    let fst_bytes = fst_builder
        .into_inner()
        .map_err(|e| KuraError::Internal(format!("fst finish: {e}")))?;

    let wire = FtsDictWireV3 {
        fst_bytes,
        posting_offsets,
        agent_dict,
        row_agents,
        row_start_ms,
    };
    let payload = bincode::serialize(&wire)
        .map_err(|e| KuraError::Internal(format!("fts v3 bincode encode: {e}")))?;
    let mut framed = Vec::with_capacity(FTS_V3_MAGIC.len() + payload.len());
    framed.extend_from_slice(FTS_V3_MAGIC);
    framed.extend_from_slice(&payload);
    let dict_zstd = zstd::bulk::compress(&framed, zstd_level)
        .map_err(|e| KuraError::Internal(format!("fts v3 dict zstd: {e}")))?;
    let dict_len = u32::try_from(dict_zstd.len())
        .map_err(|_| KuraError::Internal("fts v3 dict exceeds u32".into()))?;

    let mut bytes = Vec::with_capacity(dict_zstd.len() + postings_blob.len());
    bytes.extend_from_slice(&dict_zstd);
    bytes.extend_from_slice(&postings_blob);
    Ok(BuiltFts { bytes, dict_len })
}

/// Decode the compressed FTS v3 dictionary slice (`[0..dict_len]`) without downloading postings.
pub(crate) fn decode_fts_v3_dict(dict_compressed: &[u8]) -> Result<FtsIndex> {
    let raw = zstd::stream::decode_all(dict_compressed)
        .map_err(|e| KuraError::CorruptData(format!("fts v3 dict zstd decode: {e}")))?;
    let body = raw
        .strip_prefix(FTS_V3_MAGIC)
        .ok_or_else(|| KuraError::CorruptData("fts v3 dict missing KRFT v3 magic".into()))?;
    let wire: FtsDictWireV3 = bincode::deserialize(body)
        .map_err(|e| KuraError::CorruptData(format!("fts v3 dict bincode decode: {e}")))?;
    if wire.row_start_ms.len() != wire.row_agents.len() {
        return Err(KuraError::CorruptData(format!(
            "fts v3 row_start_ms len {} != row_agents len {}",
            wire.row_start_ms.len(),
            wire.row_agents.len()
        )));
    }
    let dict_len = wire.agent_dict.len();
    for &aid in &wire.row_agents {
        if (aid as usize) >= dict_len {
            return Err(KuraError::CorruptData(format!(
                "fts v3 row_agent id {aid} out of bounds for dict len {dict_len}"
            )));
        }
    }
    let terms = Map::new(wire.fst_bytes)
        .map_err(|e| KuraError::CorruptData(format!("fst v3 open: {e}")))?;
    Ok(FtsIndex {
        terms,
        field_prefixed: true,
        posting_offsets: wire.posting_offsets,
        inline_postings: None,
        agent_dict: wire.agent_dict,
        row_agents: wire.row_agents,
        row_start_ms: wire.row_start_ms,
    })
}

/// Decode a full legacy v1/v2 FTS blob (or a full v3 blob in unit tests).
pub(crate) fn decode_fts_bytes(compressed: &[u8]) -> Result<FtsIndex> {
    let raw = zstd::stream::decode_all(compressed)
        .map_err(|e| KuraError::CorruptData(format!("fts zstd decode: {e}")))?;
    let (fst_bytes, postings, agent_dict, row_agents, row_start_ms) =
        if let Some(body) = raw.strip_prefix(FTS_V2_MAGIC) {
            let wire: FtsWireV2 = bincode::deserialize(body)
                .map_err(|e| KuraError::CorruptData(format!("fts v2 bincode decode: {e}")))?;
            if wire.row_start_ms.len() != wire.row_agents.len() {
                return Err(KuraError::CorruptData(format!(
                    "fts v2 row_start_ms len {} != row_agents len {}",
                    wire.row_start_ms.len(),
                    wire.row_agents.len()
                )));
            }
            (
                wire.fst_bytes,
                wire.postings,
                wire.agent_dict,
                wire.row_agents,
                wire.row_start_ms,
            )
        } else {
            let wire: FtsWireV1 = bincode::deserialize(&raw)
                .map_err(|e| KuraError::CorruptData(format!("fts v1 bincode decode: {e}")))?;
            (
                wire.fst_bytes,
                wire.postings,
                wire.agent_dict,
                wire.row_agents,
                Vec::new(),
            )
        };
    let dict_len = agent_dict.len();
    for &aid in &row_agents {
        if (aid as usize) >= dict_len {
            return Err(KuraError::CorruptData(format!(
                "fts row_agent id {aid} out of bounds for dict len {dict_len}"
            )));
        }
    }
    let terms = Map::new(fst_bytes)
        .map_err(|e| KuraError::CorruptData(format!("fst open: {e}")))?;
    Ok(FtsIndex {
        terms,
        field_prefixed: false,
        posting_offsets: Vec::new(),
        inline_postings: Some(postings),
        agent_dict,
        row_agents,
        row_start_ms,
    })
}

pub(crate) fn can_use_fast_fts(needle: &str) -> bool {
    needle.is_empty()
        || (needle.len() <= MAX_FAST_NEEDLE_BYTES
            && needle.bytes().all(|b| b.is_ascii_alphanumeric()))
}

/// Extract ASCII alphanumeric fragments from a phrase/punctuation needle (e.g. `"rate limit!"`
/// -> `["rate", "limit"]`, `"err_timeout_123"` -> `["err", "timeout", "123"]`).
pub(crate) fn extract_alnum_fragments(needle: &str) -> Vec<String> {
    let lower = lower_like_duckdb(needle);
    let bytes = lower.as_bytes();
    let mut frags: Vec<String> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && !bytes[i].is_ascii_alphanumeric() {
            i += 1;
        }
        let start = i;
        while i < bytes.len() && bytes[i].is_ascii_alphanumeric() {
            i += 1;
        }
        if i > start {
            let tok = &lower[start..i];
            if tok.len() <= MAX_FAST_NEEDLE_BYTES {
                frags.push(tok.to_string());
            } else {
                frags.push(tok[..MAX_FAST_NEEDLE_BYTES].to_string());
                frags.push(tok[tok.len() - MAX_FAST_NEEDLE_BYTES..].to_string());
            }
        }
    }
    frags.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    frags.dedup();
    if frags.iter().any(|f| f.len() >= 2) {
        frags.retain(|f| f.len() >= 2);
    }
    frags
}

impl FtsIndex {
    pub(crate) fn row_count(&self) -> u32 {
        self.row_agents.len() as u32
    }

    pub(crate) fn is_field_prefixed(&self) -> bool {
        self.field_prefixed
    }

    fn resolve_posting_ref(&self, posting_idx: u64) -> Result<PostingRef> {
        let idx = posting_idx as usize;
        if let Some(ref inline) = self.inline_postings {
            if idx >= inline.len() {
                return Err(KuraError::CorruptData(format!(
                    "fts inline posting_idx {idx} out of bounds (len {})",
                    inline.len()
                )));
            }
            Ok(PostingRef::Inline(idx))
        } else {
            let &(offset, len) = self.posting_offsets.get(idx).ok_or_else(|| {
                KuraError::CorruptData(format!(
                    "fts v3 posting_idx {idx} out of bounds (len {})",
                    self.posting_offsets.len()
                ))
            })?;
            Ok(PostingRef::Remote { offset, len })
        }
    }

    /// O(len) exact lookup in the FST for `term_lower` across `fields`.
    pub(crate) fn lookup_exact_refs(
        &self,
        fields: &[u8],
        term_lower: &str,
    ) -> Result<Vec<PostingRef>> {
        let mut refs = Vec::new();
        if self.field_prefixed {
            let mut key = Vec::with_capacity(1 + term_lower.len());
            for &f in fields {
                key.clear();
                key.push(f);
                key.extend_from_slice(term_lower.as_bytes());
                if let Some(idx) = self.terms.get(&key) {
                    refs.push(self.resolve_posting_ref(idx)?);
                }
            }
        } else if let Some(idx) = self.terms.get(term_lower.as_bytes()) {
            refs.push(self.resolve_posting_ref(idx)?);
        }
        Ok(refs)
    }

    /// O(matching terms) prefix range scan in the sorted FST (`prefix*`).
    pub(crate) fn lookup_prefix_refs(
        &self,
        fields: &[u8],
        prefix_lower: &str,
    ) -> Result<Vec<PostingRef>> {
        let mut refs = Vec::new();
        if self.field_prefixed {
            let mut key = Vec::with_capacity(1 + prefix_lower.len());
            for &f in fields {
                key.clear();
                key.push(f);
                key.extend_from_slice(prefix_lower.as_bytes());
                let mut stream = self.terms.range().ge(&key).into_stream();
                while let Some((term_bytes, idx)) = stream.next() {
                    if !term_bytes.starts_with(&key) {
                        break;
                    }
                    refs.push(self.resolve_posting_ref(idx)?);
                }
            }
        } else {
            let key = prefix_lower.as_bytes();
            let mut stream = self.terms.range().ge(key).into_stream();
            while let Some((term_bytes, idx)) = stream.next() {
                if !term_bytes.starts_with(key) {
                    break;
                }
                refs.push(self.resolve_posting_ref(idx)?);
            }
        }
        Ok(refs)
    }

    /// Enumerate distinct indexed scalar values for a JSON attribute path (`a<path_lower>=<val>`)
    /// directly from the sorted FST dictionary with ZERO Parquet reads (used by `POST /v1/aggregate`
    /// `group_by: ["attr.<path>"]`).
    pub(crate) fn lookup_attr_value_refs(
        &self,
        path_lower: &str,
        max_distinct: usize,
    ) -> Result<Vec<(String, PostingRef)>> {
        if !self.field_prefixed {
            return Err(KuraError::InvalidInput(
                "legacy v1/v2 FTS runs require POST /v1/compact before grouping by attr.*".into(),
            ));
        }
        let mut prefix = Vec::with_capacity(1 + path_lower.len() + 1);
        prefix.push(FIELD_ATTR);
        prefix.extend_from_slice(path_lower.as_bytes());
        prefix.push(b'=');

        let mut out = Vec::new();
        let mut stream = self.terms.range().ge(&prefix).into_stream();
        while let Some((term_bytes, idx)) = stream.next() {
            if !term_bytes.starts_with(&prefix) {
                break;
            }
            if out.len() >= max_distinct {
                return Err(KuraError::InvalidInput(format!(
                    "attr.{path_lower} exceeds {max_distinct} distinct dictionary values in one run; use a lower-cardinality dimension or DuckDB"
                )));
            }
            let val_bytes = &term_bytes[prefix.len()..];
            if let Ok(val_str) = std::str::from_utf8(val_bytes) {
                out.push((val_str.to_string(), self.resolve_posting_ref(idx)?));
            }
        }
        Ok(out)
    }

    /// Exact substring (infix) scan over the specified fields (`*needle*` or legacy count-by-agent).
    pub(crate) fn lookup_infix_refs(
        &self,
        fields: &[u8],
        needle_lower: &str,
    ) -> Result<Vec<PostingRef>> {
        let needle_bytes = needle_lower.as_bytes();
        let mut refs = Vec::new();
        if self.field_prefixed {
            for &f in fields {
                let lo = [f];
                let hi = [f.wrapping_add(1)];
                let mut stream = self.terms.range().ge(&lo).lt(&hi).into_stream();
                while let Some((term_bytes, idx)) = stream.next() {
                    if term_bytes.len() > 1 && contains_bytes(&term_bytes[1..], needle_bytes) {
                        refs.push(self.resolve_posting_ref(idx)?);
                    }
                }
            }
        } else {
            let mut stream = self.terms.stream();
            while let Some((term_bytes, idx)) = stream.next() {
                if contains_bytes(term_bytes, needle_bytes) {
                    refs.push(self.resolve_posting_ref(idx)?);
                }
            }
        }
        Ok(refs)
    }

    pub(crate) fn count_all_by_agent(&self) -> Vec<AgentCount> {
        let mut counts = vec![0u64; self.agent_dict.len()];
        for &agent_id in &self.row_agents {
            counts[agent_id as usize] += 1;
        }
        counts
            .into_iter()
            .enumerate()
            .filter(|(_, c)| *c > 0)
            .map(|(idx, match_count)| AgentCount {
                agent: self.agent_dict[idx].clone(),
                match_count,
            })
            .collect()
    }

    pub(crate) fn counts_by_agent_for_bitmap(&self, bm: &RoaringBitmap) -> Result<Vec<AgentCount>> {
        let mut counts = vec![0u64; self.agent_dict.len()];
        for row_ord in bm.iter() {
            let agent_id = *self.row_agents.get(row_ord as usize).ok_or_else(|| {
                KuraError::CorruptData(format!(
                    "fts row ordinal {row_ord} out of bounds for row_agents len {}",
                    self.row_agents.len()
                ))
            })?;
            counts[agent_id as usize] += 1;
        }
        let mut out = Vec::new();
        for (idx, count) in counts.into_iter().enumerate() {
            if count > 0 {
                out.push(AgentCount {
                    agent: self.agent_dict[idx].clone(),
                    match_count: count,
                });
            }
        }
        Ok(out)
    }

    pub(crate) fn top_k_newest_ordinals(&self, bm: &RoaringBitmap, limit: usize) -> Vec<(i64, u32)> {
        if bm.is_empty() || limit == 0 {
            return Vec::new();
        }
        if self.row_start_ms.is_empty() {
            return bm.iter().take(limit).map(|ord| (0i64, ord)).collect();
        }
        let mut pairs: Vec<(i64, u32)> = bm
            .iter()
            .filter_map(|ord| self.row_start_ms.get(ord as usize).map(|&ts| (ts, ord)))
            .collect();
        if pairs.len() > limit {
            pairs.select_nth_unstable_by(limit, |a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
            pairs.truncate(limit);
        }
        pairs.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        pairs
    }

    pub(crate) fn decode_inline_refs(&self, refs: &[PostingRef]) -> Result<RoaringBitmap> {
        let inline = self.inline_postings.as_ref().ok_or_else(|| {
            KuraError::Internal("decode_inline_refs called on split-fetch v3 index".into())
        })?;
        let mut acc = RoaringBitmap::new();
        for &r in refs {
            let PostingRef::Inline(idx) = r else {
                return Err(KuraError::Internal("unexpected remote ref on inline index".into()));
            };
            let raw_bm = inline.get(idx).ok_or_else(|| {
                KuraError::CorruptData(format!("fts posting {idx} out of bounds"))
            })?;
            let bm = RoaringBitmap::deserialize_from(raw_bm.as_slice()).map_err(|e| {
                KuraError::CorruptData(format!("fts roaring bitmap decode failed at {idx}: {e}"))
            })?;
            acc |= bm;
        }
        self.validate_bitmap_bounds(&acc)?;
        Ok(acc)
    }

    fn validate_bitmap_bounds(&self, bm: &RoaringBitmap) -> Result<()> {
        if let Some(max_ord) = bm.max() {
            if (max_ord as usize) >= self.row_agents.len() {
                return Err(KuraError::CorruptData(format!(
                    "fts row ordinal {max_ord} out of bounds for run row count {}",
                    self.row_agents.len()
                )));
            }
        }
        Ok(())
    }
}

/// Resolve a list of `PostingRef`s into one unioned `RoaringBitmap`.
/// For split-fetch FTS v3, coalesces nearby remote byte ranges (up to 4 KiB gap / 2 MiB window)
/// and downloads ONLY the matching bitmaps through `RunIo`'s RAM + NVMe cache!
pub(crate) async fn fetch_postings_union(
    io: &RunIo,
    run: &RunRef,
    fts: &FtsIndex,
    refs: &[PostingRef],
) -> Result<RoaringBitmap> {
    if refs.is_empty() {
        return Ok(RoaringBitmap::new());
    }
    if fts.inline_postings.is_some() {
        return fts.decode_inline_refs(refs);
    }

    let mut spans: Vec<(u32, u32)> = Vec::with_capacity(refs.len());
    for &r in refs {
        if let PostingRef::Remote { offset, len } = r {
            if len > 0 {
                spans.push((offset, len));
            }
        }
    }
    if spans.is_empty() {
        return Ok(RoaringBitmap::new());
    }
    spans.sort_unstable();
    spans.dedup();

    // Coalesce nearby bitmap byte spans so cold S3 fetches minimize round-trips while keeping
    // downloaded bytes tiny (a few KB for rare terms instead of the whole 56 MB postings blob!).
    const MAX_GAP: u32 = 4_096;
    const MAX_WIN: u32 = 2 * 1024 * 1024;
    let mut windows: Vec<(u32, u32, Vec<(u32, u32)>)> = Vec::new();
    for (off, len) in spans {
        let end = off.checked_add(len).ok_or_else(|| {
            KuraError::CorruptData("fts posting byte range overflow".into())
        })?;
        if let Some(last) = windows.last_mut() {
            if off >= last.1
                && off.saturating_sub(last.1) <= MAX_GAP
                && end.saturating_sub(last.0) <= MAX_WIN
            {
                last.1 = end;
                last.2.push((off, len));
                continue;
            }
        }
        windows.push((off, end, vec![(off, len)]));
    }

    let blob_base = run.fts.offset + u64::from(run.fts_dict_len);
    let mut acc = RoaringBitmap::new();
    for (win_start, win_end, items) in windows {
        let win_len = u64::from(win_end - win_start);
        let bytes = io
            .get_range_cached(&run.object_key, blob_base + u64::from(win_start), win_len)
            .await?;
        for (off, len) in items {
            let s = (off - win_start) as usize;
            let e = s + (len as usize);
            if e > bytes.len() {
                return Err(KuraError::CorruptData(format!(
                    "fts posting slice [{s}..{e}) out of bounds for window {}",
                    bytes.len()
                )));
            }
            let bm = RoaringBitmap::deserialize_from(&bytes[s..e]).map_err(|err| {
                KuraError::CorruptData(format!("fts v3 roaring decode failed: {err}"))
            })?;
            acc |= bm;
        }
    }
    fts.validate_bitmap_bounds(&acc)?;
    Ok(acc)
}

/// Resolve a slice of `PostingRef`s into individual `RoaringBitmap`s (one per ref) using
/// coalesced remote byte windows so high-fanout lookups like `group_by: ["attr.<path>"]`
/// execute in 1–2 S3 range reads instead of N sequential requests.
pub(crate) async fn fetch_postings_batch(
    io: &RunIo,
    run: &RunRef,
    fts: &FtsIndex,
    refs: &[PostingRef],
) -> Result<Vec<RoaringBitmap>> {
    if refs.is_empty() {
        return Ok(Vec::new());
    }
    if fts.inline_postings.is_some() {
        let mut out = Vec::with_capacity(refs.len());
        for &r in refs {
            out.push(fts.decode_inline_refs(&[r])?);
        }
        return Ok(out);
    }

    let mut out = vec![RoaringBitmap::new(); refs.len()];
    let mut items: Vec<(u32, u32, usize)> = Vec::with_capacity(refs.len());
    for (idx, &r) in refs.iter().enumerate() {
        if let PostingRef::Remote { offset, len } = r {
            if len > 0 {
                items.push((offset, len, idx));
            }
        }
    }
    if items.is_empty() {
        return Ok(out);
    }
    items.sort_unstable_by_key(|&(off, len, _)| (off, len));

    const MAX_GAP: u32 = 4_096;
    const MAX_WIN: u32 = 2 * 1024 * 1024;
    let mut windows: Vec<(u32, u32, Vec<(u32, u32, usize)>)> = Vec::new();
    for (off, len, idx) in items {
        let end = off
            .checked_add(len)
            .ok_or_else(|| KuraError::CorruptData("fts posting byte range overflow".into()))?;
        if let Some(last) = windows.last_mut() {
            if off >= last.1
                && off.saturating_sub(last.1) <= MAX_GAP
                && end.saturating_sub(last.0) <= MAX_WIN
            {
                last.1 = end;
                last.2.push((off, len, idx));
                continue;
            }
        }
        windows.push((off, end, vec![(off, len, idx)]));
    }

    let blob_base = run.fts.offset + u64::from(run.fts_dict_len);
    for (win_start, win_end, win_items) in windows {
        let win_len = u64::from(win_end - win_start);
        let bytes = io
            .get_range_cached(&run.object_key, blob_base + u64::from(win_start), win_len)
            .await?;
        for (off, len, idx) in win_items {
            let s = (off - win_start) as usize;
            let e = s + (len as usize);
            if e > bytes.len() {
                return Err(KuraError::CorruptData(format!(
                    "fts posting slice [{s}..{e}) out of bounds for window {}",
                    bytes.len()
                )));
            }
            let bm = RoaringBitmap::deserialize_from(&bytes[s..e]).map_err(|err| {
                KuraError::CorruptData(format!("fts v3 roaring decode failed: {err}"))
            })?;
            fts.validate_bitmap_bounds(&bm)?;
            out[idx] = bm;
        }
    }
    Ok(out)
}

/// Evaluate an exact substring match (`can_use_fast_fts`) against an `FtsIndex`, fetching only
/// matching postings from storage for split-fetch v3 runs.
pub(crate) async fn match_substring_rows_and_counts(
    io: &RunIo,
    run: &RunRef,
    fts: &FtsIndex,
    needle: &str,
) -> Result<Option<(RoaringBitmap, Vec<AgentCount>)>> {
    if needle.is_empty() {
        let mut all = RoaringBitmap::new();
        all.insert_range(0..fts.row_count());
        return Ok(Some((all, fts.count_all_by_agent())));
    }
    if !can_use_fast_fts(needle) {
        return Ok(None);
    }
    let needle_lower = needle.to_ascii_lowercase();
    let refs = fts.lookup_infix_refs(&ALL_TEXT_FIELDS, &needle_lower)?;
    let bm = fetch_postings_union(io, run, fts, &refs).await?;
    let counts = fts.counts_by_agent_for_bitmap(&bm)?;
    Ok(Some((bm, counts)))
}

/// Intersect FTS postings for all alphanumeric fragments of a phrase/punctuation needle.
pub(crate) async fn candidate_rows_for_fragments_async(
    io: &RunIo,
    run: &RunRef,
    fts: &FtsIndex,
    fragments: &[String],
) -> Result<RoaringBitmap> {
    let mut iter = fragments.iter();
    let Some(first) = iter.next() else {
        let mut all = RoaringBitmap::new();
        all.insert_range(0..fts.row_count());
        return Ok(all);
    };
    let refs = fts.lookup_infix_refs(&ALL_TEXT_FIELDS, first)?;
    let mut acc = fetch_postings_union(io, run, fts, &refs).await?;
    for frag in iter {
        if acc.is_empty() {
            break;
        }
        let next_refs = fts.lookup_infix_refs(&ALL_TEXT_FIELDS, frag)?;
        let next = fetch_postings_union(io, run, fts, &next_refs).await?;
        acc &= next;
    }
    Ok(acc)
}

#[inline]
fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.len() > haystack.len() {
        return false;
    }
    haystack.windows(needle.len()).any(|w| w == needle)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{SpanId, ThreadId, TraceId};

    fn dummy_span(agent: &str, prompt: Option<&str>, tool: Option<&str>, attrs: &str) -> Span {
        Span {
            trace_id: TraceId(1),
            span_id: SpanId(1),
            parent_span_id: None,
            thread_id: ThreadId("t1".into()),
            turn_index: 0,
            agent: agent.into(),
            name: "llm.chat".into(),
            span_type: "llm".into(),
            status: "ok".into(),
            model: None,
            provider: None,
            tool_name: None,
            start_time_ms: 100,
            end_time_ms: 200,
            arrival_time_ms: 200,
            input_tokens: 0,
            output_tokens: 0,
            cost_usd: 0.0,
            prompt: prompt.map(str::to_string),
            completion: None,
            tool_io_text: tool.map(str::to_string),
            attributes_json: attrs.into(),
        }
    }

    #[test]
    fn fts_v3_split_fetch_identifiers_field_scoping_and_json_attrs() {
        let spans = vec![
            dummy_span(
                "a1",
                Some("prefix ErrWatchdogX rate_limit_exceeded 0.4521"),
                Some("tool_out claude-opus-4-6"),
                r#"{"customer":{"tier":"enterprise"},"env":"prod"}"#,
            ),
            dummy_span("a2", Some("fooerrwatchdogxbar"), None, "{}"),
            dummy_span(
                "a2",
                Some(&format!("{}errwatchdogx{}", "a".repeat(150), "b".repeat(150))),
                None,
                "{}",
            ),
            dummy_span("a3", Some("İstanbul ΟΔΟΣ"), None, "{}"),
            dummy_span("a3", None, None, "{}"),
        ];
        let built = build_fts_v3(&spans, 3).unwrap();
        let dict = decode_fts_v3_dict(&built.bytes[..built.dict_len as usize]).unwrap();

        // Exact compound identifier lookup in O(len)
        let id_refs = dict
            .lookup_exact_refs(&[FIELD_PROMPT], "rate_limit_exceeded")
            .unwrap();
        assert_eq!(id_refs.len(), 1);
        // Pure float `0.4521` must NOT be indexed as a compound identifier
        assert!(dict
            .lookup_exact_refs(&[FIELD_PROMPT], "0.4521")
            .unwrap()
            .is_empty());
        // Field scoping: `claude-opus-4-6` is in tool, NOT in prompt!
        assert_eq!(
            dict.lookup_exact_refs(&[FIELD_TOOL], "claude-opus-4-6")
                .unwrap()
                .len(),
            1
        );
        assert!(dict
            .lookup_exact_refs(&[FIELD_PROMPT], "claude-opus-4-6")
            .unwrap()
            .is_empty());
        // Prefix scan `rate_limit*`
        assert_eq!(
            dict.lookup_prefix_refs(&[FIELD_PROMPT], "rate_limit")
                .unwrap()
                .len(),
            1
        );
        // JSON attr equality `customer.tier=enterprise`
        assert_eq!(
            dict.lookup_exact_refs(&[FIELD_ATTR], "customer.tier=enterprise")
                .unwrap()
                .len(),
            1
        );
        // Greek Σ & Turkish İ parity
        assert_eq!(lower_like_duckdb("ΟΔΟΣ"), "οδοσ");
        assert_eq!(
            dict.lookup_exact_refs(&[FIELD_PROMPT], "istanbul")
                .unwrap()
                .len(),
            1
        );
    }
    #[test]
    fn repeated_terms_keep_identical_postings_per_row_and_field() {
        let long = format!("{}{}", "x".repeat(100), "y".repeat(100));
        let once = format!("anthropic/claude-opus-4-6 error.code:rate_limit_exceeded {long}");
        let repeated = vec![once.as_str(); 5].join(" ");
        let build = |text: &str| {
            let spans = vec![
                dummy_span("a1", Some(text), Some(text), "{}"),
                dummy_span("a1", Some(text), None, "{}"),
            ];
            build_fts_v3(&spans, 3).unwrap()
        };
        let built = build(&repeated);
        let baseline = build(&once);
        assert_eq!(built.dict_len, baseline.dict_len);
        assert_eq!(built.bytes, baseline.bytes);

        let dict_len = built.dict_len as usize;
        let dict = decode_fts_v3_dict(&built.bytes[..dict_len]).unwrap();
        for term in [
            "claude",
            "anthropic/claude-opus-4-6",
            "claude-opus-4-6",
            "error.code:rate_limit_exceeded",
            "rate_limit_exceeded",
            &long[..128],
            &long[65..193],
            &long[130..],
        ] {
            for (field, rows) in [(FIELD_PROMPT, vec![0, 1]), (FIELD_TOOL, vec![0])] {
                let refs = dict.lookup_exact_refs(&[field], term).unwrap();
                let [PostingRef::Remote { offset, len }] = refs[..] else {
                    panic!("expected one posting for {term}, got {refs:?}");
                };
                let start = dict_len + offset as usize;
                let bm = RoaringBitmap::deserialize_from(&built.bytes[start..start + len as usize])
                    .unwrap();
                assert_eq!(bm.iter().collect::<Vec<u32>>(), rows, "{term}");
            }
        }
    }
}
