//! Number comparisons on custom attributes (`attr.retrieval.latency_ms:>500`) and the per-run
//! numeric attribute reader shared with `POST /v1/aggregate` `attr_metrics`.
//!
//! A run that promoted the attribute as `f64` or `i64` answers from the numbers in its `cols`
//! sidecar (zero Parquet reads). Any other run (written before promotion, with a different
//! promoted list, or by a legacy writer) reads its `attributes_json` Parquet column and applies
//! the same [`lookup`](crate::promoted_attrs::lookup), so both paths return the same rows.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arrow::array::{Array, LargeStringArray};
use bytes::Bytes;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ProjectionMask;
use roaring::RoaringBitmap;

use crate::index::lower_like_duckdb;
use crate::model::{KuraError, Result};
use crate::promoted_attrs::lookup_numbers;
use crate::run::{
    build_row_selection, column_chunk_window, decode_footer_metadata, load_cols, load_routes, ColsSidecar,
    RoutesSidecar, RunRef, SingleRowGroupReader,
};
use crate::search::Expr;
use crate::sidecar_guard::{catch_decoder_panic, checked_offset};
use crate::store::RunIo;

/// Parquet column index of `attributes_json` in the span schema.
const ATTRIBUTES_JSON_COL: usize = 21;

/// Comparison operator of `attr.<path>:<op><number>` (the `duration:` / `cost:` operators plus `!=`).
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum NumCmp {
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
}

impl NumCmp {
    /// Split a leading operator off `raw` (`>=500` -> `(Gte, "500")`); `None` without one.
    fn split(raw: &str) -> Option<(Self, &str)> {
        [(">=", Self::Gte), ("<=", Self::Lte), ("!=", Self::Ne), (">", Self::Gt), ("<", Self::Lt), ("=", Self::Eq)]
            .into_iter()
            .find_map(|(p, op)| raw.strip_prefix(p).map(|rest| (op, rest)))
    }

    /// Exact `f64` comparison (`=` is bit-for-bit equality of the parsed numbers, like DuckDB).
    #[inline]
    pub(crate) fn eval(self, lhs: f64, rhs: f64) -> bool {
        match self {
            Self::Eq => lhs == rhs,
            Self::Ne => lhs != rhs,
            Self::Gt => lhs > rhs,
            Self::Gte => lhs >= rhs,
            Self::Lt => lhs < rhs,
            Self::Lte => lhs <= rhs,
        }
    }
}

/// Parse the value side of an `attr.<path>:<value>` clause. An unquoted value that starts with a
/// comparison operator followed by a finite number becomes a numeric comparison; anything else
/// keeps the existing exact text match on the FTS `path=value` term (`attr.x:">500"` still
/// matches the literal string `>500`).
pub(crate) fn parse_attr_clause(path_lower: &str, val: &str, was_quoted: bool) -> Expr {
    let cmp = (!was_quoted)
        .then(|| NumCmp::split(val))
        .flatten()
        .and_then(|(op, num)| parse_literal(num.trim()).filter(|v| v.is_finite()).map(|v| (op, v)));
    match cmp {
        Some((op, value)) => Expr::AttrCmp { path_lower: path_lower.to_string(), op, value },
        None => Expr::AttrEq { path_lower: path_lower.to_string(), val_lower: lower_like_duckdb(val) },
    }
}

/// The number a query literal stands for. Stored values are parsed by `serde_json`, whose float
/// parser can differ from `str::parse` by one ULP (`1e-23`), so a literal in JSON number syntax
/// goes through the same parser and `attr.x:=1e-23` matches a stored `1e-23`. Other spellings
/// (`.5`, `+5`) still parse with `str::parse`.
fn parse_literal(num: &str) -> Option<f64> {
    serde_json::from_str::<f64>(num).ok().or_else(|| num.parse::<f64>().ok())
}

/// Rows of `run` (out of `row_count`) whose attribute `path_lower` is a JSON number `n` with
/// `op.eval(n, value)`. Rows without a number at that path never match (not even `!=`).
pub(crate) async fn eval_attr_cmp(
    io: &RunIo,
    run: &RunRef,
    cols: Option<&ColsSidecar>,
    routes: Option<&RoutesSidecar>,
    row_count: u32,
    path_lower: &str,
    op: NumCmp,
    value: f64,
) -> Result<RoaringBitmap> {
    let mut all = RoaringBitmap::new();
    all.insert_range(0..row_count);
    let nums = numbers_for_ordinals(io, run, cols, routes, path_lower, &all).await?;
    Ok(nums.into_iter().filter(|&(_, n)| op.eval(n, value)).map(|(ord, _)| ord).collect())
}

/// `(ordinal, number)` for every row in `ords` whose attribute `path_lower` is a JSON number, in
/// ascending ordinal order. Uses the run's promoted numbers when it has them, else the JSON.
pub(crate) async fn numbers_for_ordinals(
    io: &RunIo,
    run: &RunRef,
    cols: Option<&ColsSidecar>,
    routes: Option<&RoutesSidecar>,
    path_lower: &str,
    ords: &RoaringBitmap,
) -> Result<Vec<(u32, f64)>> {
    let loaded = match cols {
        Some(_) => None,
        None if ords.is_empty() => return Ok(Vec::new()),
        None => load_cols(io, run).await?,
    };
    let paths = [path_lower.to_string()];
    let mut out = numbers_for_paths(io, run, cols.or(loaded.as_deref()), routes, &paths, ords, None).await?;
    Ok(out.pop().unwrap_or_default())
}

/// [`numbers_for_ordinals`] for several paths at once: one `Vec<(ordinal, number)>` per path, in
/// `paths` order. Paths the run promoted read the `cols` numbers; all the others share ONE
/// `attributes_json` pass (each row's JSON parsed at most once), checking `cancelled` between
/// row groups.
pub(crate) async fn numbers_for_paths(
    io: &RunIo,
    run: &RunRef,
    cols: Option<&ColsSidecar>,
    routes: Option<&RoutesSidecar>,
    paths: &[String],
    ords: &RoaringBitmap,
    cancelled: Option<&AtomicBool>,
) -> Result<Vec<Vec<(u32, f64)>>> {
    let mut out: Vec<Vec<(u32, f64)>> = vec![Vec::new(); paths.len()];
    if ords.is_empty() {
        return Ok(out);
    }
    let mut json_paths: Vec<(usize, String)> = Vec::new();
    for (i, p) in paths.iter().enumerate() {
        match cols.and_then(|c| c.promoted.numbers(p)) {
            Some(nums) => {
                let n = nums.len();
                out[i] = ords.iter().take_while(|&o| (o as usize) < n).filter_map(|o| nums[o as usize].map(|v| (o, v))).collect();
            }
            None => json_paths.push((i, p.clone())),
        }
    }
    if json_paths.is_empty() {
        return Ok(out);
    }
    let routes_arc;
    let routes = match routes {
        Some(r) => r,
        None => {
            routes_arc = load_routes(io, run).await?;
            &routes_arc
        }
    };
    let wanted: Arc<Vec<String>> = Arc::new(json_paths.iter().map(|(_, p)| p.clone()).collect());
    let rows = read_attributes_json(io, run, routes, ords, cancelled, move |ord, json| {
        let nums: Vec<Option<f64>> = lookup_numbers(json, &wanted);
        nums.iter().any(Option::is_some).then_some((ord, nums))
    })
    .await?;
    for (ord, nums) in rows {
        for ((i, _), v) in json_paths.iter().zip(nums) {
            if let Some(v) = v {
                out[*i].push((ord, v));
            }
        }
    }
    Ok(out)
}

/// Decode `attributes_json` for the rows in `ords` (one column window per touched row group,
/// uncached so a fallback scan never evicts warm sidecars) and keep what `map_row` returns.
async fn read_attributes_json<T, F>(
    io: &RunIo,
    run: &RunRef,
    routes: &RoutesSidecar,
    ords: &RoaringBitmap,
    cancelled: Option<&AtomicBool>,
    map_row: F,
) -> Result<Vec<T>>
where
    T: Send + 'static,
    F: Fn(u32, &str) -> Option<T> + Clone + Send + 'static,
{
    let md = Arc::new(decode_footer_metadata(&routes.parquet_footer_bytes)?);
    let meta = ArrowReaderMetadata::try_new(md, ArrowReaderOptions::default())
        .map_err(|e| KuraError::CorruptData(format!("parquet attributes footer: {e}")))?;
    let footer_bytes = Bytes::copy_from_slice(&routes.parquet_footer_bytes);
    let mut out = Vec::new();
    for rg in &routes.row_groups {
        let rg_ords: Vec<u32> = ords.range(rg.row_start..rg.row_end.max(rg.row_start)).collect();
        if rg_ords.is_empty() {
            continue;
        }
        if cancelled.is_some_and(|c| c.load(Ordering::Relaxed)) {
            return Err(KuraError::QueryTimeout("aggregate query cancelled after exceeding timeout".into()));
        }
        let mut intervals: Vec<(u32, u32)> = Vec::new();
        for &o in &rg_ords {
            match intervals.last_mut() {
                Some(last) if last.1 == o => last.1 = o + 1,
                _ => intervals.push((o, o + 1)),
            }
        }
        let (win_start, win_len) = column_chunk_window(meta.metadata(), rg, &[ATTRIBUTES_JSON_COL])?;
        let abs = checked_offset(run.parquet.offset, win_start, "attributes window")?;
        let win_bytes = io.get_range_uncached(&run.object_key, abs, win_len).await?;
        let reader = SingleRowGroupReader {
            parquet_len: routes.parquet_len,
            rg_offset: win_start,
            rg_bytes: win_bytes,
            footer_offset: routes.parquet_footer_offset,
            footer_bytes: footer_bytes.clone(),
        };
        let (meta, rg, map_row) = (meta.clone(), rg.clone(), map_row.clone());
        let kept = tokio::task::spawn_blocking(move || {
            catch_decoder_panic("parquet attributes decode", || {
                let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(reader, meta);
                let mask = ProjectionMask::roots(builder.parquet_schema(), [ATTRIBUTES_JSON_COL]);
                let mut builder = builder.with_projection(mask).with_row_groups(vec![rg.rg_index]);
                if let Some(sel) = build_row_selection(&rg, &intervals) {
                    builder = builder.with_row_selection(sel);
                }
                let batches = builder
                    .with_batch_size(2048)
                    .build()
                    .map_err(|e| KuraError::CorruptData(format!("parquet attributes reader: {e}")))?;
                let mut kept = Vec::new();
                let mut next = rg_ords.iter();
                for batch in batches {
                    let batch = batch.map_err(|e| KuraError::CorruptData(format!("parquet attributes batch: {e}")))?;
                    let col = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<LargeStringArray>()
                        .ok_or_else(|| KuraError::CorruptData("attributes_json is not a LargeUtf8 column".into()))?;
                    for i in 0..batch.num_rows() {
                        let ord = *next
                            .next()
                            .ok_or_else(|| KuraError::CorruptData("parquet attributes row count mismatch".into()))?;
                        if !col.is_null(i) {
                            kept.extend(map_row(ord, col.value(i)));
                        }
                    }
                }
                Ok(kept)
            })
        })
        .await
        .map_err(|e| KuraError::Internal(format!("parquet attributes join: {e}")))??;
        out.extend(kept);
    }
    Ok(out)
}
