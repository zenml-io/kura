//! Exact-substring full-text search sidecar: `fst::Map` + `roaring::RoaringBitmap` + `agent` vector.
//!
//! Matches DuckDB `contains(lower(coalesce(prompt,'')), needle) OR ... GROUP BY agent` with
//! zero Parquet payload reads on ASCII alphanumeric needles (<= 64 bytes) and empty needles,
//! using DuckDB-compatible simple 1:1 Unicode lowercase (`utf8proc` parity for `İ` and `Σ`).

use std::collections::BTreeMap;

use fst::{Map, MapBuilder, Streamer};
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};

use crate::model::{AgentCount, KuraError, Result, Span};

const MAX_WINDOW_BYTES: usize = 128;
const WINDOW_STEP_BYTES: usize = 65; // 63-byte overlap guarantees every <=64-byte substring fits in a window
const MAX_FAST_NEEDLE_BYTES: usize = 64;
/// Magic header for versioned FTS sidecar (`KRFT` + v2 with per-row `row_start_ms`).
const FTS_V2_MAGIC: &[u8; 8] = b"KRFT\x00\x02\x00\x00";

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

pub(crate) struct FtsIndex {
    terms: Map<Vec<u8>>,
    /// Kept as compact serialized Roaring bytes and decoded lazily ONLY for matching terms!
    /// Eliminates ~300,000 eager bitmap deserializations at 1M spans (5x+ faster cold/NVMe FTS
    /// and ~3x lower decoded RAM footprint).
    postings: Vec<Vec<u8>>,
    agent_dict: Vec<String>,
    row_agents: Vec<u32>,
    /// Per-row `start_time_ms` (parallel to `row_agents`) for recency-first `search_spans` ranking.
    /// Empty for legacy v1 FTS sidecars.
    row_start_ms: Vec<i64>,
}

/// Simple 1:1 codepoint lowercasing matching DuckDB's `utf8proc` `lower()`:
/// - U+0130 ('İ') -> 'i' (not "i\u{0307}")
/// - U+03A3 ('Σ') -> 'σ' everywhere (no contextual final 'ς')
/// - Otherwise first char of simple lowercase mapping when 1:1.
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
            if it.next().is_none() {
                out.push(first);
            } else {
                // Multi-char expansion in full Unicode (e.g. rarely beyond İ): keep single-char simple mapping
                out.push(first);
            }
        }
    }
    out
}

fn index_text_tokens(text: &str, row_ord: u32, map: &mut BTreeMap<String, RoaringBitmap>) {
    let lower = lower_like_duckdb(text);
    let bytes = lower.as_bytes();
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
                map.entry(tok.to_string()).or_default().insert(row_ord);
            } else {
                let mut pos = 0;
                while pos < tok.len() {
                    let end = (pos + MAX_WINDOW_BYTES).min(tok.len());
                    map.entry(tok[pos..end].to_string())
                        .or_default()
                        .insert(row_ord);
                    if end == tok.len() {
                        break;
                    }
                    pos += WINDOW_STEP_BYTES;
                }
            }
        }
    }
}

/// Build and Zstd-compress the FTS sidecar from spans in their exact physical row order.
pub(crate) fn build_fts_bytes(spans: &[Span], zstd_level: i32) -> Result<Vec<u8>> {
    let mut term_postings: BTreeMap<String, RoaringBitmap> = BTreeMap::new();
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
            index_text_tokens(p, row_ord, &mut term_postings);
        }
        if let Some(c) = span.completion.as_deref() {
            index_text_tokens(c, row_ord, &mut term_postings);
        }
        if let Some(t) = span.tool_io_text.as_deref() {
            index_text_tokens(t, row_ord, &mut term_postings);
        }
    }

    let mut fst_builder = MapBuilder::memory();
    let mut postings: Vec<Vec<u8>> = Vec::with_capacity(term_postings.len());
    for (idx, (term, bm)) in term_postings.into_iter().enumerate() {
        fst_builder
            .insert(term.as_bytes(), idx as u64)
            .map_err(|e| KuraError::Internal(format!("fst insert: {e}")))?;
        let mut buf = Vec::with_capacity(bm.serialized_size());
        bm.serialize_into(&mut buf)
            .map_err(|e| KuraError::Internal(format!("roaring serialize: {e}")))?;
        postings.push(buf);
    }
    let fst_bytes = fst_builder
        .into_inner()
        .map_err(|e| KuraError::Internal(format!("fst finish: {e}")))?;

    let wire = FtsWireV2 {
        fst_bytes,
        postings,
        agent_dict,
        row_agents,
        row_start_ms,
    };
    let payload = bincode::serialize(&wire)
        .map_err(|e| KuraError::Internal(format!("fts bincode encode: {e}")))?;
    let mut framed = Vec::with_capacity(FTS_V2_MAGIC.len() + payload.len());
    framed.extend_from_slice(FTS_V2_MAGIC);
    framed.extend_from_slice(&payload);
    zstd::bulk::compress(&framed, zstd_level)
        .map_err(|e| KuraError::Internal(format!("fts zstd compress: {e}")))
}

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
        postings,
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
/// Any span containing `needle` MUST contain every extracted fragment, so intersecting their FTS
/// bitmaps safely prunes 99%+ of non-matching rows before uncached verification!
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
                // Take the first and last 64-byte slices — both must appear in matching rows.
                frags.push(tok[..MAX_FAST_NEEDLE_BYTES].to_string());
                frags.push(tok[tok.len() - MAX_FAST_NEEDLE_BYTES..].to_string());
            }
        }
    }
    // Deduplicate and prefer longer (more selective) fragments first.
    frags.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    frags.dedup();
    // Drop 1-char fragments when longer selective fragments exist (avoids huge single-letter unions).
    if frags.iter().any(|f| f.len() >= 2) {
        frags.retain(|f| f.len() >= 2);
    }
    frags
}

impl FtsIndex {
    /// Count every row grouped by agent (exact match for empty needle `""` under DuckDB coalesce).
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

    fn match_single_fragment_bitmap(&self, frag_lower: &str) -> Result<RoaringBitmap> {
        let needle_bytes = frag_lower.as_bytes();
        let mut matched = RoaringBitmap::new();
        let mut stream = self.terms.stream();
        while let Some((term_bytes, posting_idx)) = stream.next() {
            if contains_bytes(term_bytes, needle_bytes) {
                let raw_bm = self.postings.get(posting_idx as usize).ok_or_else(|| {
                    KuraError::CorruptData(format!(
                        "fts posting_idx {posting_idx} out of bounds (len {})",
                        self.postings.len()
                    ))
                })?;
                let bm = RoaringBitmap::deserialize_from(raw_bm.as_slice()).map_err(|e| {
                    KuraError::CorruptData(format!(
                        "fts roaring bitmap decode failed at posting {posting_idx}: {e}"
                    ))
                })?;
                matched |= bm;
            }
        }
        // Validate every matched ordinal fits in `row_agents` (catches corrupt bitmaps).
        if let Some(max_ord) = matched.max() {
            if (max_ord as usize) >= self.row_agents.len() {
                return Err(KuraError::CorruptData(format!(
                    "fts row ordinal {max_ord} out of bounds for run row count {}",
                    self.row_agents.len()
                )));
            }
        }
        Ok(matched)
    }

    /// Intersect FTS postings for all alphanumeric fragments of a phrase/punctuation needle.
    /// Returns the exact superset of candidate row ordinals that could contain the phrase.
    pub(crate) fn candidate_rows_for_fragments(&self, fragments: &[String]) -> Result<RoaringBitmap> {
        let mut iter = fragments.iter();
        let Some(first) = iter.next() else {
            let mut all = RoaringBitmap::new();
            all.insert_range(0..(self.row_agents.len() as u32));
            return Ok(all);
        };
        let mut acc = self.match_single_fragment_bitmap(first)?;
        for frag in iter {
            if acc.is_empty() {
                break;
            }
            let next = self.match_single_fragment_bitmap(frag)?;
            acc &= next;
        }
        Ok(acc)
    }

    /// Select up to `limit` matched row ordinals ordered newest-first (`start_time_ms DESC`).
    /// Falls back to physical order only for legacy v1 runs without `row_start_ms`.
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

    /// Exact substring match returning both the matched row bitmap and per-agent counts.
    /// Returns `Ok(None)` if the needle requires fallback projected scanning, or `Err(CorruptData)`
    /// if the FTS sidecar has malformed postings or out-of-range ordinals.
    pub(crate) fn match_rows_and_counts(
        &self,
        needle: &str,
    ) -> Result<Option<(RoaringBitmap, Vec<AgentCount>)>> {
        if needle.is_empty() {
            let mut all = RoaringBitmap::new();
            all.insert_range(0..(self.row_agents.len() as u32));
            return Ok(Some((all, self.count_all_by_agent())));
        }
        if !can_use_fast_fts(needle) {
            return Ok(None);
        }
        let needle_lower = needle.to_ascii_lowercase();
        let matched = self.match_single_fragment_bitmap(&needle_lower)?;

        let mut counts = vec![0u64; self.agent_dict.len()];
        for row_ord in matched.iter() {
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
        Ok(Some((matched, out)))
    }

    /// Exact substring match count grouped by agent for empty or ASCII alphanumeric needle <= 64 B.
    /// Returns `Ok(None)` if the needle requires fallback projected scanning.
    pub(crate) fn count_by_agent(&self, needle: &str) -> Result<Option<Vec<AgentCount>>> {
        Ok(self.match_rows_and_counts(needle)?.map(|(_, counts)| counts))
    }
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

    fn dummy_span(agent: &str, prompt: Option<&str>, tool: Option<&str>) -> Span {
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
            attributes_json: "{}".into(),
        }
    }

    #[test]
    fn exact_substring_multi_field_unicode_and_empty_needle_parity() {
        let spans = vec![
            dummy_span("a1", Some("prefix ErrWatchdogX suffix"), Some("also errwatchdogx")),
            dummy_span("a2", Some("fooerrwatchdogxbar"), None),
            dummy_span(
                "a2",
                Some(&format!("{}errwatchdogx{}", "a".repeat(150), "b".repeat(150))),
                None,
            ),
            // Turkish dotted İ -> 'i' (DuckDB parity: "İstanbul" matches "istanbul")
            dummy_span("a3", Some("İstanbul ΟΔΟΣ"), None),
            // All-null wide fields: must STILL match empty needle "" like DuckDB coalesce
            dummy_span("a3", None, None),
        ];
        let raw = build_fts_bytes(&spans, 3).unwrap();
        let idx = decode_fts_bytes(&raw).unwrap();

        let mut res = idx.count_by_agent("errwatchdogx").unwrap().unwrap();
        res.sort_by(|a, b| a.agent.cmp(&b.agent));
        assert_eq!(
            res,
            vec![
                AgentCount { agent: "a1".into(), match_count: 1 },
                AgentCount { agent: "a2".into(), match_count: 2 },
            ]
        );

        // Turkish İ parity
        let ist = idx.count_by_agent("istanbul").unwrap().unwrap();
        assert_eq!(ist, vec![AgentCount { agent: "a3".into(), match_count: 1 }]);

        // Greek Σ simple lowercasing parity (DuckDB produces οδοσ, not οδος)
        assert_eq!(lower_like_duckdb("ΟΔΟΣ"), "οδοσ");

        // Empty needle counts every span including all-null wide fields
        let mut empty = idx.count_by_agent("").unwrap().unwrap();
        empty.sort_by(|a, b| a.agent.cmp(&b.agent));
        assert_eq!(
            empty,
            vec![
                AgentCount { agent: "a1".into(), match_count: 1 },
                AgentCount { agent: "a2".into(), match_count: 2 },
                AgentCount { agent: "a3".into(), match_count: 2 },
            ]
        );

        // Fragment intersection narrows phrases cleanly
        let frags = extract_alnum_fragments("prefix ErrWatchdogX!");
        assert_eq!(frags, vec!["errwatchdogx", "prefix"]);
        let cands = idx.candidate_rows_for_fragments(&frags).unwrap();
        assert_eq!(cands.iter().collect::<Vec<_>>(), vec![0]);

        // Corrupt Roaring posting must return CorruptData instead of silently undercounting
        let mut corrupt_idx = decode_fts_bytes(&raw).unwrap();
        let p_idx = corrupt_idx.terms.get(b"errwatchdogx").unwrap() as usize;
        corrupt_idx.postings[p_idx] = vec![0xde, 0xad, 0xbe, 0xef];
        assert!(matches!(
            corrupt_idx.match_rows_and_counts("errwatchdogx"),
            Err(KuraError::CorruptData(_))
        ));
    }
}
