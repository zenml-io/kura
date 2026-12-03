//! Materialize the rows behind search hits (`POST /v1/search` newest-N spans).
//!
//! A hit list needs a handful of rows that are usually scattered over several row groups. This
//! reader decodes the touched row groups in parallel and, for runs whose wide text columns were
//! written as many small data pages (see `pagesize`), uses the Parquet offset index so only the
//! pages holding hit rows are decompressed.

use std::sync::Arc;

use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::ParquetMetaData;

use crate::model::{KuraError, Result, TraceSpan};
use crate::run::{
    build_row_selection, decode_footer_metadata, load_page_skip_metadata,
    record_batch_to_trace_spans, RoutesSidecar, RowGroupRange, RunRef, SingleRowGroupReader,
    QUERY_COL_INDICES,
};
use crate::store::RunIo;

/// Wide text columns (`prompt`, `completion`, `tool_io_text`) in the 22-column schema.
const TEXT_COLS: [usize; 3] = [18, 19, 20];
/// A single-page column chunk has an offset index of ~10-20 bytes; anything larger means the
/// chunk was split into several pages and page skipping can pay for the offset-index fetch.
const MULTI_PAGE_OFFSET_INDEX_BYTES: i32 = 48;
const MAX_COALESCED_BYTES: u64 = 32 * 1024 * 1024;
const MAX_GAP_BYTES: u64 = 64 * 1024;
const MAX_CONCURRENT_WINDOW_FETCHES: usize = 8;
const MAX_CONCURRENT_RG_DECODES: usize = 8;

fn decode_concurrency() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .clamp(1, MAX_CONCURRENT_RG_DECODES)
}

async fn fetch_window_chunk(
    io: &RunIo,
    run: &RunRef,
    chunk: &[(u64, u64, Vec<RowGroupRange>)],
) -> Result<Vec<Bytes>> {
    let fetches = chunk.iter().map(|(win_start, win_end, _)| async move {
        let abs_off = run
            .parquet
            .offset
            .checked_add(*win_start)
            .ok_or_else(|| KuraError::CorruptData("parquet window offset overflow".into()))?;
        io.get_range_cached(&run.object_key, abs_off, win_end - win_start).await
    });
    futures::future::try_join_all(fetches).await
}

/// True when any wide text column of the given row groups spans several data pages.
fn has_multi_page_text(md: &ParquetMetaData, rgs: &[&RowGroupRange]) -> bool {
    rgs.iter().any(|rg| {
        md.row_groups().get(rg.rg_index).is_some_and(|m| {
            TEXT_COLS.iter().any(|&c| {
                m.columns()
                    .get(c)
                    .and_then(|col| col.offset_index_length())
                    .is_some_and(|len| len >= MULTI_PAGE_OFFSET_INDEX_BYTES)
            })
        })
    })
}

/// Decode exactly the rows at `ords` (run-local row ordinals) as `TraceSpan`s.
///
/// Row groups are fetched as coalesced cached windows (same I/O shape as trace loads) and decoded
/// concurrently on the blocking pool. Output order is ascending row ordinal.
pub(crate) async fn read_hit_spans(
    io: &RunIo,
    run: &RunRef,
    routes: &RoutesSidecar,
    ords: &[u32],
) -> Result<Vec<TraceSpan>> {
    let mut sorted = ords.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    if sorted.is_empty() {
        return Ok(Vec::new());
    }
    let mut intervals: Vec<(u32, u32)> = Vec::new();
    for &o in &sorted {
        match intervals.last_mut() {
            Some(last) if last.1 == o => last.1 = o + 1,
            _ => intervals.push((o, o + 1)),
        }
    }
    let rgs: Vec<&RowGroupRange> = routes
        .row_groups
        .iter()
        .filter(|rg| {
            let lo = sorted.partition_point(|&o| o < rg.row_start);
            lo < sorted.len() && sorted[lo] < rg.row_end
        })
        .collect();
    if rgs.is_empty() {
        return Ok(Vec::new());
    }

    let footer_md = Arc::new(decode_footer_metadata(&routes.parquet_footer_bytes)?);
    let want_page_index = has_multi_page_text(&footer_md, &rgs);

    // Coalesce adjacent row groups into fetch windows.
    let mut windows: Vec<(u64, u64, Vec<RowGroupRange>)> = Vec::new();
    for &rg in &rgs {
        let rg_start = rg.byte_offset;
        let rg_end = rg.byte_offset.checked_add(rg.byte_len).ok_or_else(|| {
            KuraError::CorruptData(format!("row group {} byte range overflow", rg.rg_index))
        })?;
        if let Some(last) = windows.last_mut() {
            let gap = rg_start.saturating_sub(last.1);
            let new_len = rg_end.saturating_sub(last.0);
            if rg_start >= last.1 && gap <= MAX_GAP_BYTES && new_len <= MAX_COALESCED_BYTES {
                last.1 = rg_end;
                last.2.push(rg.clone());
                continue;
            }
        }
        windows.push((rg_start, rg_end, vec![rg.clone()]));
    }

    let first_end = windows.len().min(MAX_CONCURRENT_WINDOW_FETCHES);
    let (page_meta, first_bytes) = if want_page_index {
        let (meta, bytes) = tokio::join!(
            load_page_skip_metadata(io, run, routes),
            fetch_window_chunk(io, run, &windows[..first_end])
        );
        (meta?, bytes?)
    } else {
        (None, fetch_window_chunk(io, run, &windows[..first_end]).await?)
    };
    let reader_meta = match page_meta {
        Some(meta) => meta,
        None => ArrowReaderMetadata::try_new(footer_md, ArrowReaderOptions::default())
            .map_err(|e| KuraError::CorruptData(format!("parquet hit footer: {e}")))?,
    };

    let footer_bytes = Bytes::copy_from_slice(&routes.parquet_footer_bytes);
    let intervals = Arc::new(intervals);
    let max_decodes = decode_concurrency();
    let mut out = Vec::with_capacity(sorted.len());

    let mut chunk_start = 0usize;
    let mut pending_bytes = Some(first_bytes);
    while chunk_start < windows.len() {
        let chunk_end = (chunk_start + MAX_CONCURRENT_WINDOW_FETCHES).min(windows.len());
        let chunk_bytes = match pending_bytes.take() {
            Some(bytes) => bytes,
            None => fetch_window_chunk(io, run, &windows[chunk_start..chunk_end]).await?,
        };
        let mut rg_jobs = Vec::new();
        for ((win_start, _, win_rgs), win_bytes) in
            windows[chunk_start..chunk_end].iter().zip(chunk_bytes)
        {
            for rg in win_rgs {
                let rel_s = (rg.byte_offset - win_start) as usize;
                let rel_e = rel_s
                    .checked_add(rg.byte_len as usize)
                    .filter(|&e| e <= win_bytes.len())
                    .ok_or_else(|| {
                        KuraError::CorruptData(format!(
                            "row group {} slice exceeds fetched window {}",
                            rg.rg_index,
                            win_bytes.len()
                        ))
                    })?;
                let reader = SingleRowGroupReader {
                    parquet_len: routes.parquet_len,
                    rg_offset: rg.byte_offset,
                    rg_bytes: win_bytes.slice(rel_s..rel_e),
                    footer_offset: routes.parquet_footer_offset,
                    footer_bytes: footer_bytes.clone(),
                };
                rg_jobs.push((reader, rg.clone()));
            }
        }
        let decoded_groups: Vec<Vec<TraceSpan>> = stream::iter(rg_jobs)
            .map(|(reader, rg_owned)| {
                let meta = reader_meta.clone();
                let intervals = intervals.clone();
                async move {
                    tokio::task::spawn_blocking(move || {
                        decode_hit_row_group(reader, meta, &rg_owned, &intervals)
                    })
                    .await
                    .map_err(|e| KuraError::Internal(format!("parquet hit decode join: {e}")))?
                }
            })
            .buffered(max_decodes)
            .try_collect()
            .await?;
        for spans in decoded_groups {
            out.extend(spans);
        }
        chunk_start = chunk_end;
    }
    Ok(out)
}

fn decode_hit_row_group(
    reader: SingleRowGroupReader,
    meta: ArrowReaderMetadata,
    rg: &RowGroupRange,
    intervals: &[(u32, u32)],
) -> Result<Vec<TraceSpan>> {
    if rg.rg_index >= meta.metadata().num_row_groups() {
        return Err(KuraError::CorruptData(format!(
            "routes rg_index {} >= parquet num_row_groups {}",
            rg.rg_index,
            meta.metadata().num_row_groups()
        )));
    }
    let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(reader, meta);
    let mask = ProjectionMask::roots(builder.parquet_schema(), QUERY_COL_INDICES);
    let mut builder = builder.with_projection(mask);
    if let Some(sel) = build_row_selection(rg, intervals) {
        builder = builder.with_row_selection(sel);
    }
    let batch_reader = builder
        .with_row_groups(vec![rg.rg_index])
        .with_batch_size(2048)
        .build()
        .map_err(|e| KuraError::CorruptData(format!("parquet hit reader: {e}")))?;
    let mut out = Vec::new();
    for batch in batch_reader {
        let batch = batch.map_err(|e| KuraError::CorruptData(format!("parquet hit batch: {e}")))?;
        out.extend(record_batch_to_trace_spans(&batch)?);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::Metrics;
    use crate::model::{Span, SpanId, ThreadId, TraceId};
    use crate::pagesize::{choose_page_layout, PageLayout};
    use crate::run::{build_run, load_routes, read_all_run_spans_uncached, RunKind};

    /// Deterministic high-entropy text so the adaptive layout picks small pages.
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

    fn span(i: u64, wide: bool) -> Span {
        let text = |tag: u64| if wide { noise(i * 4 + tag, 900) } else { format!("t{tag} {i}") };
        Span {
            trace_id: TraceId(u128::from(i / 4) + 1),
            span_id: SpanId(u128::from(i) + 1),
            parent_span_id: None,
            thread_id: ThreadId(format!("t{:05}", i / 16)),
            turn_index: (i % 16) as i32,
            agent: "a".into(),
            name: format!("n{i}"),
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
            prompt: Some(text(1)),
            completion: (i % 3 != 0).then(|| text(2)),
            tool_io_text: (i % 2 != 0).then(|| text(3)),
            attributes_json: "{}".into(),
            feed_ms: None,
        }
    }

    /// Hit reads must equal a full decode for multi-page and single-page text chunks, across
    /// row-group boundaries.
    #[tokio::test]
    async fn hit_reads_match_full_decode_for_small_and_large_pages() {
        for wide in [true, false] {
            let rows = 2 * 2_048 + 77;
            let spans: Vec<Span> = (0..rows).map(|i| span(i, wide)).collect();
            if wide {
                let mut sorted = spans.clone();
                sorted.sort_by(|a, b| a.physical_sort_key().cmp(&b.physical_sort_key()));
                assert_eq!(choose_page_layout(&sorted, RunKind::Compacted, 3), PageLayout::SMALL);
            }

            let built =
                build_run(spans, RunKind::Compacted, |id| format!("runs/{id}.krun"), 3).unwrap();
            let run = &built.run_ref;
            let io = RunIo::in_memory("", 64 * 1024 * 1024, None, 0, Arc::new(Metrics::default()))
                .unwrap();
            io.put_if_absent(&run.object_key, built.object_bytes.clone()).await.unwrap();
            let routes = load_routes(&io, run).await.unwrap();
            assert_eq!(routes.row_groups.len(), 3);
            let md = decode_footer_metadata(&routes.parquet_footer_bytes).unwrap();
            let all_rgs: Vec<&RowGroupRange> = routes.row_groups.iter().collect();
            assert_eq!(has_multi_page_text(&md, &all_rgs), wide);

            let expected = read_all_run_spans_uncached(&io, run).await.unwrap();
            let last = rows as u32 - 1;
            for ords in [
                vec![0u32],
                vec![last],
                vec![5, 6, 7, 2_047, 2_048, 4_095, 4_096, last],
                vec![3_000, 17, 17, 1_500],
                (0..rows as u32).step_by(97).collect(),
            ] {
                let got = read_hit_spans(&io, run, &routes, &ords).await.unwrap();
                let mut want_ords = ords.clone();
                want_ords.sort_unstable();
                want_ords.dedup();
                assert_eq!(got.len(), want_ords.len());
                for (g, &o) in got.iter().zip(&want_ords) {
                    let w = &expected[o as usize];
                    assert_eq!(g.span_id, w.span_id, "ord {o}");
                    assert_eq!(g.prompt, w.prompt, "ord {o}");
                    assert_eq!(g.completion, w.completion, "ord {o}");
                    assert_eq!(g.tool_io_text, w.tool_io_text, "ord {o}");
                }
            }
            assert!(read_hit_spans(&io, run, &routes, &[]).await.unwrap().is_empty());
        }
    }
}
