//! Parallel column decode for trace and thread loads.
//!
//! A trace or thread read projects 14 columns, but nearly all of the CPU time goes to the three
//! large text columns (`prompt`, `completion`, `tool_io_text`): with shared-context prompts each
//! is one multi-megabyte Zstd page per row group that must be decompressed in full to read a
//! handful of rows. Parquet decodes projected columns one after another, so the three text
//! columns are decoded here on their own threads, next to the eleven small columns, and the
//! resulting arrays are stitched back into one batch. The bytes read and the rows returned are
//! unchanged. Under concurrent load the decode stays on one thread (see [`ActiveDecode`]).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::compute::concat;
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::{RecordBatch, RecordBatchReader};
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;

use crate::model::{KuraError, Result, TraceSpan};
use crate::run::{
    build_row_selection, record_batch_to_trace_spans, RowGroupRange, SingleRowGroupReader,
    QUERY_COL_INDICES,
};

/// Parquet root column indexes of the large text columns, each decoded on its own thread.
const TEXT_COLS: [usize; 3] = [18, 19, 20];
/// Below this many compressed bytes a row group decodes faster on one thread than threads start.
const MIN_PARALLEL_BYTES: usize = 256 * 1024;

/// Row-group decodes currently running in this process.
static ACTIVE_DECODES: AtomicUsize = AtomicUsize::new(0);

/// Counts one running decode for as long as it lives.
struct ActiveDecode;

impl ActiveDecode {
    /// Registers a decode and reports whether it may fan out. Each parallel decode occupies four
    /// cores, so fanning out while other decodes are running only adds contention: measured with
    /// 8 concurrent clients on 4 cores, unconditional fan-out cost 14% throughput.
    fn enter() -> (Self, bool) {
        let active = ACTIVE_DECODES.fetch_add(1, Ordering::Relaxed) + 1;
        let cores = std::thread::available_parallelism().map_or(1, usize::from);
        (Self, active * (TEXT_COLS.len() + 1) <= cores)
    }
}

impl Drop for ActiveDecode {
    fn drop(&mut self) {
        ACTIVE_DECODES.fetch_sub(1, Ordering::Relaxed);
    }
}

type Columns = Vec<(Arc<Field>, ArrayRef)>;

/// Decode the given root columns of one row group (restricted to `row_intervals`) into one array
/// per column, in ascending column order.
fn decode_columns(
    reader: SingleRowGroupReader,
    rg: &RowGroupRange,
    row_intervals: &[(u32, u32)],
    cols: &[usize],
) -> Result<Columns> {
    // `parquet` panics on some corrupt page bytes (`range end out of bounds` slicing a page).
    crate::sidecar_guard::catch_decoder_panic("parquet row group decode", || decode_columns_unguarded(reader, rg, row_intervals, cols))
}

fn decode_columns_unguarded(
    reader: SingleRowGroupReader,
    rg: &RowGroupRange,
    row_intervals: &[(u32, u32)],
    cols: &[usize],
) -> Result<Columns> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(reader)
        .map_err(|e| KuraError::CorruptData(format!("parquet open rg {}: {e}", rg.rg_index)))?;
    if rg.rg_index >= builder.metadata().num_row_groups() {
        return Err(KuraError::CorruptData(format!(
            "routes rg_index {} >= parquet num_row_groups {}",
            rg.rg_index,
            builder.metadata().num_row_groups()
        )));
    }
    let mask = ProjectionMask::roots(builder.parquet_schema(), cols.iter().copied());
    let mut builder = builder.with_projection(mask);
    if let Some(sel) = build_row_selection(rg, row_intervals) {
        builder = builder.with_row_selection(sel);
    }
    let batch_reader = builder
        .with_row_groups(vec![rg.rg_index])
        .with_batch_size(2048)
        .build()
        .map_err(|e| KuraError::CorruptData(format!("parquet build reader: {e}")))?;
    let schema = batch_reader.schema();
    let mut batches: Vec<RecordBatch> = Vec::new();
    for batch in batch_reader {
        batches.push(batch.map_err(|e| KuraError::CorruptData(format!("parquet read batch: {e}")))?);
    }
    let mut out = Vec::with_capacity(schema.fields().len());
    for (i, field) in schema.fields().iter().enumerate() {
        let array = if batches.is_empty() {
            arrow::array::new_empty_array(field.data_type())
        } else if batches.len() == 1 {
            batches[0].column(i).clone()
        } else {
            let parts: Vec<&dyn arrow::array::Array> =
                batches.iter().map(|b| b.column(i).as_ref()).collect();
            concat(&parts).map_err(|e| KuraError::Internal(format!("concat column: {e}")))?
        };
        out.push((field.clone(), array));
    }
    Ok(out)
}

/// Decode one row group's trace/thread projection, restricted to `row_intervals`.
///
/// Runs on a blocking thread. Large row groups decode their text columns on scoped threads when
/// enough cores are idle; otherwise everything decodes on the calling thread as before.
pub(crate) fn decode_row_group_trace_spans(
    parquet_len: u64,
    footer_offset: u64,
    footer_bytes: Bytes,
    rg: &RowGroupRange,
    rg_bytes: Bytes,
    row_intervals: &[(u32, u32)],
) -> Result<Vec<TraceSpan>> {
    let (_active, idle_cores) = ActiveDecode::enter();
    let parallel = idle_cores && rg_bytes.len() >= MIN_PARALLEL_BYTES;
    decode_row_group_trace_spans_mode(
        parquet_len,
        footer_offset,
        footer_bytes,
        rg,
        rg_bytes,
        row_intervals,
        parallel,
    )
}

fn decode_row_group_trace_spans_mode(
    parquet_len: u64,
    footer_offset: u64,
    footer_bytes: Bytes,
    rg: &RowGroupRange,
    rg_bytes: Bytes,
    row_intervals: &[(u32, u32)],
    parallel: bool,
) -> Result<Vec<TraceSpan>> {
    let reader = SingleRowGroupReader {
        parquet_len,
        rg_offset: rg.byte_offset,
        rg_bytes,
        footer_offset,
        footer_bytes,
    };
    let columns: Columns = if parallel {
        let small: Vec<usize> =
            QUERY_COL_INDICES.iter().copied().filter(|c| !TEXT_COLS.contains(c)).collect();
        let (small_cols, text_cols) = std::thread::scope(|scope| {
            let handles: Vec<_> = TEXT_COLS
                .iter()
                .map(|&col| {
                    let reader = reader.clone();
                    scope.spawn(move || decode_columns(reader, rg, row_intervals, &[col]))
                })
                .collect();
            let small_cols = decode_columns(reader.clone(), rg, row_intervals, &small);
            let text_cols: Vec<Result<Columns>> = handles
                .into_iter()
                .map(|h| {
                    h.join().unwrap_or_else(|_| {
                        Err(KuraError::Internal("parquet text column decode panicked".into()))
                    })
                })
                .collect();
            (small_cols, text_cols)
        });
        // The small columns all precede the text columns in `QUERY_COL_INDICES`, and the text
        // columns were spawned in ascending order, so appending restores projection order.
        let mut all = small_cols?;
        for cols in text_cols {
            all.extend(cols?);
        }
        all
    } else {
        decode_columns(reader, rg, row_intervals, &QUERY_COL_INDICES)?
    };

    let rows = columns.first().map_or(0, |(_, a)| a.len());
    if columns.len() != QUERY_COL_INDICES.len() || columns.iter().any(|(_, a)| a.len() != rows) {
        return Err(KuraError::CorruptData(format!(
            "row group {}: projected columns disagree on shape",
            rg.rg_index
        )));
    }
    let (fields, arrays): (Vec<Arc<Field>>, Vec<ArrayRef>) = columns.into_iter().unzip();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
        .map_err(|e| KuraError::Internal(format!("assemble trace batch: {e}")))?;
    record_batch_to_trace_spans(&batch)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fan_out_is_refused_while_other_decodes_run() {
        // Hold more registrations than any machine has cores / 4: nothing may fan out.
        let cores = std::thread::available_parallelism().map_or(1, usize::from);
        let held: Vec<_> = (0..cores).map(|_| ActiveDecode::enter().0).collect();
        let (guard, idle) = ActiveDecode::enter();
        assert!(!idle);
        drop(guard);
        drop(held);
    }

    #[test]
    fn parallel_and_serial_decode_match_exactly() {
        use crate::model::{Span, SpanId, ThreadId, TraceId};
        use crate::run::{build_run, decode_routes_sidecar, RunKind};

        let spans: Vec<Span> = (0..6)
            .map(|i| Span {
                trace_id: TraceId(100 + (i / 2) as u128),
                span_id: SpanId(200 + i as u128),
                parent_span_id: if i % 2 == 1 {
                    Some(SpanId(200 + (i - 1) as u128))
                } else {
                    None
                },
                thread_id: ThreadId(format!("thread-{}", i / 3)),
                turn_index: i as i32,
                agent: format!("agent-{}", i % 2),
                name: format!("step-{i}"),
                span_type: "llm".to_string(),
                status: if i == 4 { "error" } else { "ok" }.to_string(),
                model: Some("gpt-5".to_string()),
                provider: Some("openai".to_string()),
                tool_name: None,
                start_time_ms: 1_700_000_000_000 + i as i64 * 100,
                end_time_ms: 1_700_000_000_050 + i as i64 * 100,
                arrival_time_ms: 1_700_000_000_100 + i as i64 * 100,
                input_tokens: 100,
                output_tokens: 50,
                cost_usd: 0.01,
                prompt: (i != 2).then(|| format!("prompt payload {i}")),
                completion: (i != 3).then(|| format!("completion payload {i}")),
                tool_io_text: (i % 2 == 0).then(|| format!("tool io {i}")),
                attributes_json: "{}".to_string(),
                feed_ms: None,
            })
            .collect();

        let built = build_run(spans, RunKind::Wal, |id| format!("runs/{id}.krun"), 1).unwrap();
        let routes_off = built.run_ref.routes.offset as usize;
        let routes_end = routes_off + built.run_ref.routes.len as usize;
        let (routes, _) = decode_routes_sidecar(&built.object_bytes[routes_off..routes_end]).unwrap();
        let rg = &routes.row_groups[0];
        let pq_off = built.run_ref.parquet.offset as usize;
        let rg_start = pq_off + rg.byte_offset as usize;
        let rg_end = rg_start + rg.byte_len as usize;
        let rg_bytes = built.object_bytes.slice(rg_start..rg_end);
        let footer_bytes = Bytes::copy_from_slice(&routes.parquet_footer_bytes);

        for intervals in [vec![(0u32, 6u32)], vec![(1, 3), (4, 5)], vec![]] {
            let serial = decode_row_group_trace_spans_mode(
                routes.parquet_len,
                routes.parquet_footer_offset,
                footer_bytes.clone(),
                rg,
                rg_bytes.clone(),
                &intervals,
                false,
            )
            .unwrap();
            let parallel = decode_row_group_trace_spans_mode(
                routes.parquet_len,
                routes.parquet_footer_offset,
                footer_bytes.clone(),
                rg,
                rg_bytes.clone(),
                &intervals,
                true,
            )
            .unwrap();
            assert_eq!(
                serde_json::to_string(&serial).unwrap(),
                serde_json::to_string(&parallel).unwrap()
            );
        }
    }
}
