//! Adaptive Parquet data-page layout for compacted runs, guarded by a measured storage budget.
//!
//! Zstd compresses each Parquet data page independently. Two kinds of trace data pull the page
//! size in opposite directions:
//!
//! - Prompts that repeat long shared context across spans (system prompts, conversation history)
//!   need *large* pages so Zstd can deduplicate across rows. On the Phase 1 50k dataset, 512 KiB
//!   pages made Parquet 2.5x larger and 2 MiB pages 1.5x larger than 8 MiB pages.
//! - High-entropy text (logs, code, tool output with little repetition) compresses the same either
//!   way, and *small* pages let search hits decompress only the pages that hold the hit rows: on
//!   Bench v2, 256 KiB pages cost 1.1% storage and make count + newest-20 hits 4-17x faster.
//!
//! No fixed page size is right for both, so each compacted run decides from its own data: the
//! first row group is encoded with both layouts and small pages are used only when they cost at
//! most [`SMALL_PAGE_MAX_GROWTH_PCT`] percent more Parquet bytes. WAL runs are short-lived and
//! always use the large layout, so ingest pays nothing for the trial.

use crate::model::Span;
use crate::run::{encode_spans_parquet, RunKind, MAX_ROW_GROUP_RAW_BYTES, MAX_ROW_GROUP_ROWS};

/// Data-page size limit and write mini-batch size (the page limit is checked between mini-batches).
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) struct PageLayout {
    pub page_bytes: usize,
    pub batch_rows: usize,
}

impl PageLayout {
    /// Default: maximizes cross-row Zstd deduplication.
    pub(crate) const LARGE: Self = Self { page_bytes: 8 * 1024 * 1024, batch_rows: 1024 };
    /// Row-addressable: page skipping decompresses ~256 KiB per hit instead of a column chunk.
    pub(crate) const SMALL: Self = Self { page_bytes: 256 * 1024, batch_rows: 64 };
}

/// Small pages are accepted only if the trial row group's Parquet bytes grow by at most this many
/// percent. Parquet is roughly half of a run (the rest is sidecars), so this bounds total object
/// growth at about 2%.
const SMALL_PAGE_MAX_GROWTH_PCT: usize = 4;
/// Below this many rows a trial is noise and page skipping has little to skip.
const MIN_TRIAL_ROWS: usize = 256;

/// Pick the page layout for a run from a trial encode of its first row group.
///
/// `spans` must already be in physical (thread-major) order. Any trial failure falls back to
/// [`PageLayout::LARGE`]; the real encode reports the error.
pub(crate) fn choose_page_layout(spans: &[Span], kind: RunKind, zstd_level: i32) -> PageLayout {
    if kind != RunKind::Compacted || spans.len() < MIN_TRIAL_ROWS {
        return PageLayout::LARGE;
    }
    let mut end = 0usize;
    let mut raw = 0usize;
    while end < spans.len() && end < MAX_ROW_GROUP_ROWS {
        let b = spans[end].approx_raw_bytes();
        if end > 0 && raw + b > MAX_ROW_GROUP_RAW_BYTES {
            break;
        }
        raw += b;
        end += 1;
    }
    let sample = &spans[..end];
    if sample.len() < MIN_TRIAL_ROWS {
        // Rows this wide (>125 KiB average) leave at most a few rows per small page anyway.
        return PageLayout::LARGE;
    }
    let (Ok(large), Ok(small)) = (
        encode_spans_parquet(sample, zstd_level, PageLayout::LARGE),
        encode_spans_parquet(sample, zstd_level, PageLayout::SMALL),
    ) else {
        return PageLayout::LARGE;
    };
    if small.len() * 100 <= large.len() * (100 + SMALL_PAGE_MAX_GROWTH_PCT) {
        PageLayout::SMALL
    } else {
        PageLayout::LARGE
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{SpanId, ThreadId, TraceId};

    fn span(i: u64, prompt: String) -> Span {
        Span {
            trace_id: TraceId(u128::from(i / 4) + 1),
            span_id: SpanId(u128::from(i) + 1),
            parent_span_id: None,
            thread_id: ThreadId(format!("t{}", i / 16)),
            turn_index: (i % 16) as i32,
            agent: "a".into(),
            name: "n".into(),
            span_type: "llm".into(),
            status: "ok".into(),
            model: None,
            provider: None,
            tool_name: None,
            start_time_ms: i as i64,
            end_time_ms: i as i64 + 1,
            arrival_time_ms: i as i64 + 2,
            input_tokens: 0,
            output_tokens: 0,
            cost_usd: 0.0,
            prompt: Some(prompt),
            completion: None,
            tool_io_text: None,
            attributes_json: "{}".into(),
            feed_ms: None,
        }
    }

    /// Deterministic high-entropy text: nothing for Zstd to share between rows.
    fn noise(seed: u64, len: usize) -> String {
        let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                char::from(b'a' + (x % 26) as u8)
            })
            .collect()
    }

    #[test]
    fn unique_text_gets_small_pages() {
        let spans: Vec<Span> = (0..1024).map(|i| span(i, noise(i + 1, 1500))).collect();
        assert_eq!(choose_page_layout(&spans, RunKind::Compacted, 3), PageLayout::SMALL);
    }

    #[test]
    fn shared_context_keeps_large_pages() {
        // Every prompt repeats one of 8 long shared contexts spaced further apart than a small page.
        let contexts: Vec<String> = (0..8).map(|c| noise(1000 + c, 60_000)).collect();
        let spans: Vec<Span> = (0..1024)
            .map(|i| span(i, format!("{}{}", contexts[(i % 8) as usize], noise(i + 1, 200))))
            .collect();
        assert_eq!(choose_page_layout(&spans, RunKind::Compacted, 3), PageLayout::LARGE);
    }

    #[test]
    fn wal_and_tiny_runs_skip_the_trial() {
        let spans: Vec<Span> = (0..1024).map(|i| span(i, noise(i + 1, 1500))).collect();
        assert_eq!(choose_page_layout(&spans, RunKind::Wal, 3), PageLayout::LARGE);
        assert_eq!(choose_page_layout(&spans[..100], RunKind::Compacted, 3), PageLayout::LARGE);
    }
}
