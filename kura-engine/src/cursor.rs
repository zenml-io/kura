//! Opaque paging cursors for `POST /v1/search`, `/v1/traces/query`, `/v1/threads/query` and
//! `/v1/export`, plus the seeded sample hash.
//!
//! A cursor records a position in the response's sort order (never a run, file or row offset),
//! so it keeps working when compaction rewrites files between two pages. It also carries a
//! BLAKE3 hash of the canonical request minus `cursor` and `limit`: a cursor sent with a
//! different query is rejected with `400`, and so is a cursor whose position does not belong to
//! the endpoint's ordering. It records the `now` the first page evaluated relative times against
//! (`start:>now-1h`), so every later page sees the same window.
//!
//! Wire format: `kc1` + lowercase hex of a size-limited bincode body.

use bincode::Options;
use serde::{Deserialize, Serialize};

use crate::model::{KuraError, Result};

const CURSOR_PREFIX: &str = "kc1";
const CURSOR_VERSION: u8 = 1;
/// Upper bound on a decoded cursor body (a page-1 boundary set is at most 500 keys of 32 bytes).
const MAX_CURSOR_BYTES: u64 = 64 * 1024;
/// Largest `sample.n` accepted.
pub(crate) const MAX_SAMPLE_N: usize = 100_000;

/// Which endpoint and ordering a cursor belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum CursorKind {
    SearchSpans,
    SearchTraces,
    SearchSample,
    TraceQuery,
    ThreadQuery,
    ExportSearch,
    ExportIds,
    ExportSample,
    /// MCP `kura_get_trace` pages (step order).
    TraceSteps,
    /// MCP `kura_get_thread` pages (turn order).
    ThreadSpans,
    /// MCP `kura_aggregate` row offset.
    AggregateRows,
    /// MCP `kura_diff_traces` step window.
    DiffSteps,
    /// `POST /v1/sql` / MCP `kura_sql` row offset.
    #[cfg(feature = "sql")]
    SqlRows,
}

impl CursorKind {
    fn label(self) -> &'static [u8] {
        match self {
            CursorKind::SearchSpans => b"search.spans",
            CursorKind::SearchTraces => b"search.traces",
            CursorKind::SearchSample => b"search.sample",
            CursorKind::TraceQuery => b"traces.query",
            CursorKind::ThreadQuery => b"threads.query",
            CursorKind::ExportSearch => b"export.search",
            CursorKind::ExportIds => b"export.ids",
            CursorKind::ExportSample => b"export.sample",
            CursorKind::TraceSteps => b"mcp.trace.steps",
            CursorKind::ThreadSpans => b"mcp.thread.spans",
            CursorKind::AggregateRows => b"mcp.aggregate.rows",
            CursorKind::DiffSteps => b"mcp.diff.steps",
            #[cfg(feature = "sql")]
            CursorKind::SqlRows => b"sql.rows",
        }
    }
}

/// Row key inside one `start_time_ms` millisecond: `(span_id, trace_id)` for span hits and
/// `(0, trace_id)` for trace hits. Ordered ascending.
pub(crate) type TieKey = (u128, u128);

/// Position in a newest-first (`start_time_ms` DESC) search or export ordering.
///
/// Everything with `start_time_ms > start_ms` was already returned. Inside `start_ms`, a row is
/// still pending only if its key is greater than `after` (when set) and not listed in `seen`.
/// Page 1 comes from the unchanged search executor, which may return an arbitrary subset of the
/// last millisecond, so it records that subset in `seen`. Later pages order each millisecond
/// fully and advance `after`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Boundary {
    pub start_ms: i64,
    pub after: Option<TieKey>,
    pub seen: Vec<TieKey>,
}

impl Boundary {
    /// True if a row at `(start_ms, key)` has not been returned yet.
    pub(crate) fn is_pending(&self, start_ms: i64, key: TieKey) -> bool {
        if start_ms != self.start_ms {
            return start_ms < self.start_ms;
        }
        self.after.is_none_or(|a| key > a) && !self.seen.contains(&key)
    }

    /// Cursor after a strictly ordered page whose last returned row is `(start_ms, key)`.
    pub(crate) fn strict_next(prev: Option<&Boundary>, start_ms: i64, key: TieKey) -> Boundary {
        let seen = match prev {
            Some(p) if p.start_ms == start_ms => p.seen.iter().copied().filter(|k| *k > key).collect(),
            _ => Vec::new(),
        };
        Boundary { start_ms, after: Some(key), seen }
    }

    /// Cursor after a page-1 executor result (newest first, ties in arbitrary order).
    pub(crate) fn subset_next(rows: &[(i64, TieKey)]) -> Option<Boundary> {
        let &(start_ms, _) = rows.last()?;
        let seen = rows.iter().filter(|(t, _)| *t == start_ms).map(|&(_, k)| k).collect();
        Some(Boundary { start_ms, after: None, seen })
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) enum CursorPos {
    Boundary(Boundary),
    /// Hits strictly after `(key_ms DESC, id ASC)` (pattern queries).
    Sorted { key_ms: i64, id: String },
    /// Sampled traces strictly after `(hash, trace_id)` ASC.
    Sample { hash: u64, trace: u128 },
    /// Number of `trace_ids` entries already exported (or rows / steps already returned).
    Offset(u64),
    /// Spans strictly after this key: `(start_ms, depth, span_hash, span, 0)` in a trace's step
    /// order, `(turn_index, start_ms, 0, span, trace)` in a thread's turn order.
    Span { a: i64, b: i64, c: u64, span: u128, trace: u128 },
}

#[derive(Serialize, Deserialize)]
struct CursorWire {
    v: u8,
    kind: CursorKind,
    query: [u8; 16],
    /// Clock reading page 1 used for relative times; every later page reuses it.
    now_ms: i64,
    pos: CursorPos,
}

fn wire_opts() -> impl Options {
    bincode::DefaultOptions::new().with_limit(MAX_CURSOR_BYTES).reject_trailing_bytes()
}

fn malformed() -> KuraError {
    KuraError::InvalidInput("malformed cursor".into())
}

/// A well-formed cursor for this query whose position belongs to another ordering.
pub(crate) fn wrong_position() -> KuraError {
    KuraError::InvalidInput("cursor position does not belong to this endpoint's ordering".into())
}

/// BLAKE3 hash of `req` as canonical JSON (sorted keys) without `cursor` and `limit`.
pub(crate) fn query_hash(kind: CursorKind, req: &impl Serialize) -> Result<[u8; 16]> {
    let mut v = serde_json::to_value(req)
        .map_err(|e| KuraError::Internal(format!("cursor query encode: {e}")))?;
    if let Some(obj) = v.as_object_mut() {
        obj.remove("cursor");
        obj.remove("limit");
    }
    let body = serde_json::to_vec(&v)
        .map_err(|e| KuraError::Internal(format!("cursor query encode: {e}")))?;
    let mut h = blake3::Hasher::new();
    h.update(kind.label()).update(&[0]).update(&body);
    let mut out = [0u8; 16];
    out.copy_from_slice(&h.finalize().as_bytes()[..16]);
    Ok(out)
}

pub(crate) fn encode(kind: CursorKind, query: [u8; 16], now_ms: i64, pos: CursorPos) -> Result<String> {
    let wire = CursorWire { v: CURSOR_VERSION, kind, query, now_ms, pos };
    let bytes = wire_opts().serialize(&wire).map_err(|e| KuraError::Internal(format!("cursor encode: {e}")))?;
    let mut s = String::with_capacity(CURSOR_PREFIX.len() + bytes.len() * 2);
    s.push_str(CURSOR_PREFIX);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    Ok(s)
}

/// Decode `cursor` and check it was issued for this endpoint ordering and this exact query.
/// Returns the position and page 1's `now_ms`.
pub(crate) fn decode(kind: CursorKind, query: [u8; 16], cursor: &str) -> Result<(CursorPos, i64)> {
    let hex = cursor.strip_prefix(CURSOR_PREFIX).ok_or_else(malformed)?;
    if hex.len() % 2 != 0 || hex.len() as u64 > MAX_CURSOR_BYTES * 2 {
        return Err(malformed());
    }
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(hex.get(i..i + 2).ok_or_else(malformed)?, 16).map_err(|_| malformed()))
        .collect::<Result<Vec<u8>>>()?;
    let wire: CursorWire = wire_opts().deserialize(&bytes).map_err(|_| malformed())?;
    if wire.v != CURSOR_VERSION {
        return Err(malformed());
    }
    if wire.kind != kind || wire.query != query {
        return Err(KuraError::InvalidInput(
            "cursor was issued for a different query; resend the original request body with this cursor".into(),
        ));
    }
    Ok((wire.pos, wire.now_ms))
}

/// Cursor state for responses sorted by `(key_ms DESC, id ASC)` with unique ids
/// (`/v1/traces/query` by `(start_time_ms, trace_id)`, `/v1/threads/query` by
/// `(last_start_ms, thread_id)`).
pub(crate) struct SortedPager {
    kind: CursorKind,
    query: [u8; 16],
    after: Option<(i64, String)>,
    /// `now` for relative rules on this page: `now_ms` on page 1, the cursor's value after.
    pub now_ms: i64,
}

impl SortedPager {
    pub(crate) fn new(kind: CursorKind, req: &impl Serialize, cursor: Option<&str>, now_ms: i64) -> Result<Self> {
        let query = query_hash(kind, req)?;
        let (after, now_ms) = match cursor {
            None | Some("") => (None, now_ms),
            Some(c) => match decode(kind, query, c)? {
                (CursorPos::Sorted { key_ms, id }, now) => (Some((key_ms, id)), now),
                _ => return Err(wrong_position()),
            },
        };
        Ok(Self { kind, query, after, now_ms })
    }

    /// `hits` must already be sorted by `(key_ms DESC, id ASC)`. Keeps the first `limit` hits
    /// after the cursor and returns the next cursor when more remain.
    pub(crate) fn page<T>(&self, hits: &mut Vec<T>, limit: usize, key: impl Fn(&T) -> (i64, &str)) -> Result<Option<String>> {
        if let Some((ms, ref id)) = self.after {
            hits.retain(|h| {
                let (k, i) = key(h);
                k < ms || (k == ms && i > id.as_str())
            });
        }
        if hits.len() <= limit {
            return Ok(None);
        }
        hits.truncate(limit);
        let Some(last) = hits.last() else { return Ok(None) };
        let (key_ms, id) = key(last);
        encode(self.kind, self.query, self.now_ms, CursorPos::Sorted { key_ms, id: id.to_owned() }).map(Some)
    }
}

/// Cursor in `(key_ms DESC, id ASC)` order right after `(key_ms, id)`, for a page that was cut
/// short (by a byte budget) before its own `next_cursor`. `cursor` is the request's cursor (whose
/// clock is reused) and `now_ms` the clock a first page used.
pub(crate) fn sorted_after(kind: CursorKind, req: &impl Serialize, cursor: Option<&str>, now_ms: i64, key_ms: i64, id: &str) -> Result<String> {
    let pager = SortedPager::new(kind, req, cursor, now_ms)?;
    encode(kind, pager.query, pager.now_ms, CursorPos::Sorted { key_ms, id: id.to_owned() })
}

/// `"sample": {"n": 500, "seed": 42}`: keep the `n` matching traces whose
/// `BLAKE3(seed, trace_id)` is lowest. Depends only on the data and the seed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SampleSpec {
    pub n: usize,
    #[serde(default)]
    pub seed: u64,
}

impl SampleSpec {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.n == 0 || self.n > MAX_SAMPLE_N {
            return Err(KuraError::InvalidInput(format!(
                "sample.n must be between 1 and {MAX_SAMPLE_N}"
            )));
        }
        Ok(())
    }

    pub(crate) fn hash(&self, trace: u128) -> u64 {
        let mut h = blake3::Hasher::new();
        h.update(b"kura.sample.v1").update(&self.seed.to_le_bytes()).update(&trace.to_be_bytes());
        let mut b = [0u8; 8];
        b.copy_from_slice(&h.finalize().as_bytes()[..8]);
        u64::from_le_bytes(b)
    }

    /// The sampled traces in `(hash, trace)` order, at most `n`.
    pub(crate) fn select(&self, traces: impl IntoIterator<Item = u128>) -> Vec<(u64, u128)> {
        let mut all: Vec<(u64, u128)> = traces.into_iter().map(|t| (self.hash(t), t)).collect();
        all.sort_unstable();
        all.dedup();
        all.truncate(self.n);
        all
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_round_trips_and_rejects_other_queries() {
        let q1 = query_hash(CursorKind::SearchSpans, &serde_json::json!({"q": "a", "limit": 5, "cursor": "x"})).unwrap();
        let q1b = query_hash(CursorKind::SearchSpans, &serde_json::json!({"q": "a", "limit": 9})).unwrap();
        let q2 = query_hash(CursorKind::SearchSpans, &serde_json::json!({"q": "b"})).unwrap();
        assert_eq!(q1, q1b, "cursor and limit are not part of the query hash");
        let pos = CursorPos::Boundary(Boundary { start_ms: -5, after: Some((7, 9)), seen: vec![(1, 2)] });
        let c = encode(CursorKind::SearchSpans, q1, 1234, pos.clone()).unwrap();
        assert_eq!(decode(CursorKind::SearchSpans, q1, &c).unwrap(), (pos, 1234));
        assert!(decode(CursorKind::SearchSpans, q2, &c).is_err());
        assert!(decode(CursorKind::SearchTraces, q1, &c).is_err());
        for bad in ["", "kc1", "kc1zz", "kc10", "abc", &c[..c.len() - 2], &format!("{c}00")] {
            assert!(decode(CursorKind::SearchSpans, q1, bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn sample_hash_is_seeded_and_deterministic() {
        let a = SampleSpec { n: 3, seed: 1 };
        let b = SampleSpec { n: 3, seed: 2 };
        let ids: Vec<u128> = (1..200).collect();
        assert_eq!(a.select(ids.clone()), a.select(ids.iter().rev().copied()));
        assert_ne!(a.select(ids.clone()), b.select(ids));
        assert!(SampleSpec { n: 0, seed: 0 }.validate().is_err());
    }
}
