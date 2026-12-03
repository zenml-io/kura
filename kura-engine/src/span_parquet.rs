//! Arrow/Parquet encoding of spans: the 22-column span schema, `Span` <-> `RecordBatch`
//! conversion, and the Parquet writer used by `build_run` and `POST /v1/export`.
//!
//! Promoted attributes (`promoted_attrs.rs`) become extra nullable columns named `attr.<path>`
//! after the 22 fixed columns, so every reader that addresses columns by index (0..=21) keeps
//! working on runs with and without them.

use std::ops::Range;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, LargeStringArray, StringArray,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;

use crate::model::{KuraError, Result, Span, SpanId, ThreadId, TraceId};
use crate::pagesize::PageLayout;
use crate::promoted_attrs::{Extracted, PromotedType, Scalar};
use crate::run::{MAX_ROW_GROUP_RAW_BYTES, MAX_ROW_GROUP_ROWS};

/// Canonical Arrow schema matching `src/kura_bench/generator.py::SPAN_ARROW_SCHEMA`.
pub fn span_arrow_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("trace_id", DataType::Utf8, false),
        Field::new("span_id", DataType::Utf8, false),
        Field::new("parent_span_id", DataType::Utf8, true),
        Field::new("thread_id", DataType::Utf8, false),
        Field::new("turn_index", DataType::Int32, false),
        Field::new("agent", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("span_type", DataType::Utf8, false),
        Field::new("status", DataType::Utf8, false),
        Field::new("model", DataType::Utf8, true),
        Field::new("provider", DataType::Utf8, true),
        Field::new("tool_name", DataType::Utf8, true),
        Field::new("start_time_ms", DataType::Int64, false),
        Field::new("end_time_ms", DataType::Int64, false),
        Field::new("arrival_time_ms", DataType::Int64, false),
        Field::new("input_tokens", DataType::Int32, false),
        Field::new("output_tokens", DataType::Int32, false),
        Field::new("cost_usd", DataType::Float64, false),
        Field::new("prompt", DataType::LargeUtf8, true),
        Field::new("completion", DataType::LargeUtf8, true),
        Field::new("tool_io_text", DataType::LargeUtf8, true),
        Field::new("attributes_json", DataType::LargeUtf8, false),
    ]))
}

/// The span schema plus one nullable `attr.<path>` column per promoted attribute.
fn schema_with_promoted(promoted: Option<&Extracted>) -> Arc<Schema> {
    let Some(ex) = promoted.filter(|ex| !ex.attrs.is_empty()) else {
        return span_arrow_schema();
    };
    let mut fields: Vec<Field> = span_arrow_schema().fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.extend(ex.attrs.iter().map(|a| {
        let dt = match a.ty {
            PromotedType::F64 => DataType::Float64,
            PromotedType::I64 => DataType::Int64,
            PromotedType::Bool => DataType::Boolean,
            PromotedType::String => DataType::Utf8,
        };
        Field::new(a.column_name(), dt, true)
    }));
    Arc::new(Schema::new(fields))
}

/// Typed Arrow arrays for rows `range` of every promoted column. A row holds a value only when
/// the JSON value has the declared type (`i64` also needs an integer that fits in 64 bits).
fn promoted_arrays(ex: &Extracted, range: Range<usize>) -> Vec<ArrayRef> {
    ex.attrs
        .iter()
        .zip(&ex.cols)
        .map(|(a, col)| {
            let vals = &col[range.clone()];
            let arr: ArrayRef = match a.ty {
                PromotedType::F64 => Arc::new(Float64Array::from_iter(
                    vals.iter().map(|v| match v { Some(Scalar::Num(f, _)) => Some(*f), _ => None }),
                )),
                PromotedType::I64 => Arc::new(Int64Array::from_iter(
                    vals.iter().map(|v| match v { Some(Scalar::Num(_, i)) => *i, _ => None }),
                )),
                PromotedType::Bool => Arc::new(BooleanArray::from_iter(
                    vals.iter().map(|v| match v { Some(Scalar::Bool(b)) => Some(*b), _ => None }),
                )),
                PromotedType::String => Arc::new(StringArray::from_iter(
                    vals.iter().map(|v| match v { Some(Scalar::Str(s)) => Some(s.as_str()), _ => None }),
                )),
            };
            arr
        })
        .collect()
}

fn spans_to_record_batch(spans: &[Span], schema: Arc<Schema>, promoted: Vec<ArrayRef>) -> Result<RecordBatch> {
    let trace_ids: Vec<String> = spans.iter().map(|s| s.trace_id.to_ulid_string()).collect();
    let span_ids: Vec<String> = spans.iter().map(|s| s.span_id.to_ulid_string()).collect();
    let parent_ids: Vec<Option<String>> = spans
        .iter()
        .map(|s| s.parent_span_id.map(SpanId::to_ulid_string))
        .collect();
    let thread_ids: Vec<&str> = spans.iter().map(|s| s.thread_id.0.as_str()).collect();
    let turn_indices: Vec<i32> = spans.iter().map(|s| s.turn_index).collect();
    let agents: Vec<&str> = spans.iter().map(|s| s.agent.as_str()).collect();
    let names: Vec<&str> = spans.iter().map(|s| s.name.as_str()).collect();
    let span_types: Vec<&str> = spans.iter().map(|s| s.span_type.as_str()).collect();
    let statuses: Vec<&str> = spans.iter().map(|s| s.status.as_str()).collect();
    let models: Vec<Option<&str>> = spans.iter().map(|s| s.model.as_deref()).collect();
    let providers: Vec<Option<&str>> = spans.iter().map(|s| s.provider.as_deref()).collect();
    let tool_names: Vec<Option<&str>> = spans.iter().map(|s| s.tool_name.as_deref()).collect();
    let start_ms: Vec<i64> = spans.iter().map(|s| s.start_time_ms).collect();
    let end_ms: Vec<i64> = spans.iter().map(|s| s.end_time_ms).collect();
    let arrival_ms: Vec<i64> = spans.iter().map(|s| s.arrival_time_ms).collect();
    let in_toks: Vec<i32> = spans.iter().map(|s| s.input_tokens).collect();
    let out_toks: Vec<i32> = spans.iter().map(|s| s.output_tokens).collect();
    let costs: Vec<f64> = spans.iter().map(|s| s.cost_usd).collect();
    let prompts: Vec<Option<&str>> = spans.iter().map(|s| s.prompt.as_deref()).collect();
    let completions: Vec<Option<&str>> = spans.iter().map(|s| s.completion.as_deref()).collect();
    let tool_ios: Vec<Option<&str>> = spans.iter().map(|s| s.tool_io_text.as_deref()).collect();
    let attrs: Vec<&str> = spans.iter().map(|s| s.attributes_json.as_str()).collect();

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(trace_ids)) as ArrayRef,
            Arc::new(StringArray::from(span_ids)),
            Arc::new(StringArray::from(parent_ids)),
            Arc::new(StringArray::from(thread_ids)),
            Arc::new(Int32Array::from(turn_indices)),
            Arc::new(StringArray::from(agents)),
            Arc::new(StringArray::from(names)),
            Arc::new(StringArray::from(span_types)),
            Arc::new(StringArray::from(statuses)),
            Arc::new(StringArray::from(models)),
            Arc::new(StringArray::from(providers)),
            Arc::new(StringArray::from(tool_names)),
            Arc::new(Int64Array::from(start_ms)),
            Arc::new(Int64Array::from(end_ms)),
            Arc::new(Int64Array::from(arrival_ms)),
            Arc::new(Int32Array::from(in_toks)),
            Arc::new(Int32Array::from(out_toks)),
            Arc::new(Float64Array::from(costs)),
            Arc::new(LargeStringArray::from(prompts)),
            Arc::new(LargeStringArray::from(completions)),
            Arc::new(LargeStringArray::from(tool_ios)),
            Arc::new(LargeStringArray::from(attrs)),
        ]
        .into_iter()
        .chain(promoted)
        .collect(),
    )
    .map_err(|e| KuraError::Internal(format!("arrow RecordBatch build: {e}")))
}

pub(crate) fn record_batch_to_spans(batch: &RecordBatch) -> Result<Vec<Span>> {
    let n = batch.num_rows();
    let col_str = |idx: usize| -> &StringArray {
        batch
            .column(idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray column")
    };
    let col_lstr = |idx: usize| -> &LargeStringArray {
        batch
            .column(idx)
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .expect("LargeStringArray column")
    };
    let col_i32 = |idx: usize| -> &Int32Array {
        batch
            .column(idx)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("Int32Array column")
    };
    let col_i64 = |idx: usize| -> &Int64Array {
        batch
            .column(idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64Array column")
    };
    let col_f64 = |idx: usize| -> &Float64Array {
        batch
            .column(idx)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("Float64Array column")
    };

    let c_trace = col_str(0);
    let c_span = col_str(1);
    let c_parent = col_str(2);
    let c_thread = col_str(3);
    let c_turn = col_i32(4);
    let c_agent = col_str(5);
    let c_name = col_str(6);
    let c_stype = col_str(7);
    let c_status = col_str(8);
    let c_model = col_str(9);
    let c_prov = col_str(10);
    let c_tool = col_str(11);
    let c_start = col_i64(12);
    let c_end = col_i64(13);
    let c_arr = col_i64(14);
    let c_in = col_i32(15);
    let c_out = col_i32(16);
    let c_cost = col_f64(17);
    let c_prompt = col_lstr(18);
    let c_comp = col_lstr(19);
    let c_tio = col_lstr(20);
    let c_attrs = col_lstr(21);

    let mut spans = Vec::with_capacity(n);
    for i in 0..n {
        let parent_span_id = if c_parent.is_null(i) {
            None
        } else {
            Some(SpanId::parse(c_parent.value(i))?)
        };
        spans.push(Span {
            trace_id: TraceId::parse(c_trace.value(i))?,
            span_id: SpanId::parse(c_span.value(i))?,
            parent_span_id,
            thread_id: ThreadId(c_thread.value(i).to_string()),
            turn_index: c_turn.value(i),
            agent: c_agent.value(i).to_string(),
            name: c_name.value(i).to_string(),
            span_type: c_stype.value(i).to_string(),
            status: c_status.value(i).to_string(),
            model: (!c_model.is_null(i)).then(|| c_model.value(i).to_string()),
            provider: (!c_prov.is_null(i)).then(|| c_prov.value(i).to_string()),
            tool_name: (!c_tool.is_null(i)).then(|| c_tool.value(i).to_string()),
            start_time_ms: c_start.value(i),
            end_time_ms: c_end.value(i),
            arrival_time_ms: c_arr.value(i),
            input_tokens: c_in.value(i),
            output_tokens: c_out.value(i),
            cost_usd: c_cost.value(i),
            prompt: (!c_prompt.is_null(i)).then(|| c_prompt.value(i).to_string()),
            completion: (!c_comp.is_null(i)).then(|| c_comp.value(i).to_string()),
            tool_io_text: (!c_tio.is_null(i)).then(|| c_tio.value(i).to_string()),
            attributes_json: c_attrs.value(i).to_string(),
            feed_ms: None,
        });
    }
    Ok(spans)
}

/// Encode canonical spans into a standard Parquet byte buffer (shared by `build_run` and `POST /v1/export`).
pub(crate) fn encode_spans_parquet(spans: &[Span], zstd_level: i32, layout: PageLayout) -> Result<Vec<u8>> {
    encode_spans_parquet_with(spans, zstd_level, layout, None)
}

/// [`encode_spans_parquet`] plus the promoted `attr.<path>` columns of `promoted` (row-aligned
/// with `spans`). `None` (or an empty list) writes exactly the 22-column layout.
pub(crate) fn encode_spans_parquet_with(
    spans: &[Span],
    zstd_level: i32,
    layout: PageLayout,
    promoted: Option<&Extracted>,
) -> Result<Vec<u8>> {
    let schema = schema_with_promoted(promoted);
    let mut props_builder = WriterProperties::builder()
        .set_compression(Compression::ZSTD(
            ZstdLevel::try_new(zstd_level).unwrap_or_default(),
        ))
        .set_max_row_group_size(MAX_ROW_GROUP_ROWS)
        .set_data_page_size_limit(layout.page_bytes)
        .set_write_batch_size(layout.batch_rows);
    for wide_col in ["prompt", "completion", "tool_io_text", "attributes_json"] {
        let path = ColumnPath::new(vec![wide_col.to_string()]);
        props_builder = props_builder
            .set_column_statistics_enabled(path.clone(), EnabledStatistics::None)
            .set_column_dictionary_enabled(path, false);
    }
    let props = props_builder.build();

    let mut parquet_buf: Vec<u8> = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut parquet_buf, schema.clone(), Some(props))
        .map_err(|e| KuraError::Internal(format!("parquet writer init: {e}")))?;
    let mut start_idx = 0;
    while start_idx < spans.len() {
        let mut end_idx = start_idx;
        let mut raw_acc = 0usize;
        while end_idx < spans.len() && (end_idx - start_idx) < MAX_ROW_GROUP_ROWS {
            let b = spans[end_idx].approx_raw_bytes();
            if end_idx > start_idx && raw_acc + b > MAX_ROW_GROUP_RAW_BYTES {
                break;
            }
            raw_acc += b;
            end_idx += 1;
        }
        let extra = promoted.map_or_else(Vec::new, |ex| promoted_arrays(ex, start_idx..end_idx));
        let batch = spans_to_record_batch(&spans[start_idx..end_idx], schema.clone(), extra)?;
        writer
            .write(&batch)
            .map_err(|e| KuraError::Internal(format!("parquet write batch: {e}")))?;
        writer
            .flush()
            .map_err(|e| KuraError::Internal(format!("parquet flush row group: {e}")))?;
        start_idx = end_idx;
    }
    writer
        .close()
        .map_err(|e| KuraError::Internal(format!("parquet close: {e}")))?;
    Ok(parquet_buf)
}

