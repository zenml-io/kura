//! Embedded read-only SQL: `POST /v1/sql` and MCP `kura_sql` (`--features sql`, issue #14).
//!
//! One query runs like this:
//! 1. `sql_guard::check_select` parses the text and rejects anything but one read-only `SELECT`
//!    (`400`), and the page size and cursor are checked.
//! 2. The query enters `Kura::run_guarded_query`: past `--max-concurrent-queries` it is a `429`,
//!    past `--query-timeout-secs` a `504`. Every plan node also checks the same deadline before
//!    each batch (`sql_cancel.rs`), so a CPU-bound query stops within one batch of work instead
//!    of running on after the timeout.
//! 3. It pins ONE `Manifest` snapshot and builds a fresh session over it (`sql_views.rs`): every
//!    table reads that snapshot only, through the pinned store (`sql_store.rs`).
//! 4. DataFusion plans the query with DDL, DML and statements disabled (a second lock behind the
//!    guard), then Kura wraps it in `OFFSET <cursor offset> LIMIT <limit + 1>` and streams rows,
//!    stopping at the page size or at the response byte cap.
//!
//! Paging: `next_cursor` is an opaque `kc1` cursor holding the row offset and a hash of the SQL
//! text, so it only works with the same query. Each page runs the query again on the snapshot
//! current at that moment, so pages are only stable when the query has a total `ORDER BY` and no
//! ingest happened in between; `manifest_generation` says which snapshot answered. Offsets end at
//! `MAX_SQL_OFFSET` rows.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{
    Array, ArrayRef, BooleanArray, Float16Array, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array,
    LargeStringArray, StringArray, StringViewArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow::datatypes::DataType;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::error::DataFusionError;
use datafusion::execution::context::SQLOptions;
use datafusion::physical_plan::execute_stream;
use futures::StreamExt;
use serde::Serialize;
use serde_json::{json, Value};

use crate::cursor::{self, CursorKind, CursorPos};
use crate::engine::Kura;
use crate::model::{KuraError, Result};
use crate::catalog::Catalog;
use crate::promoted_attrs::PromotedAttrs;
use crate::sql_cancel::{run_on_sql_runtime, with_deadline, Deadline, DEADLINE_MARKER};
use crate::store::RunIo;
use crate::sql_guard::check_select;
use crate::sql_http::SqlRequest;

pub(crate) const DEFAULT_SQL_LIMIT: usize = 100;
pub(crate) const MAX_SQL_LIMIT: usize = 1000;
/// Rows a cursor may skip; past this, narrow the query with a `WHERE` on its sort key.
pub(crate) const MAX_SQL_OFFSET: usize = 100_000;
/// Cap on the `rows` JSON of one HTTP page; a page that would pass it ends early.
pub(crate) const MAX_SQL_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone, Debug, Serialize)]
pub struct SqlColumn {
    pub name: String,
    pub data_type: String,
}

/// `POST /v1/sql` answer. `rows` hold one JSON array per row in `columns` order: integers,
/// floats and booleans as JSON numbers / booleans, text as strings, NULL as `null`, non-finite
/// floats as `"NaN"` / `"inf"` / `"-inf"`, and every other type (timestamps, decimals, lists,
/// structs) as its text form.
#[derive(Clone, Debug, Serialize)]
pub struct SqlResponse {
    pub columns: Vec<SqlColumn>,
    pub rows: Vec<Vec<Value>>,
    pub row_count: usize,
    /// Rows after this page exist (fetch them with `next_cursor`).
    pub has_more: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    /// True when the response byte cap, not `limit`, ended this page.
    pub truncated: bool,
    /// Rows skipped before this page (the cursor's offset).
    pub row_offset: usize,
    /// `CURRENT` generation of the snapshot every table of this page read.
    pub manifest_generation: u64,
    pub elapsed_ms: u64,
}

fn bad(msg: impl Into<String>) -> KuraError {
    KuraError::InvalidInput(msg.into())
}

/// Map a DataFusion error to Kura's: query mistakes are `400`, storage failures `503`.
fn map_df(e: DataFusionError, memory_mb: u64, timeout_secs: u64) -> KuraError {
    let msg = e.to_string();
    if msg.contains(DEADLINE_MARKER) {
        return KuraError::QueryTimeout(format!(
            "SQL query exceeded the {timeout_secs}s query timeout (--query-timeout-secs); filter on start_time_ms or trace_id, or aggregate less"
        ));
    }
    match e.find_root() {
        DataFusionError::ResourcesExhausted(_) => bad(format!(
            "SQL query needs more than the {memory_mb} MiB SQL memory limit (--sql-memory-limit-mb); filter or aggregate earlier, or add LIMIT: {msg}"
        )),
        DataFusionError::ObjectStore(_) | DataFusionError::IoError(_) | DataFusionError::ParquetError(_) | DataFusionError::External(_) => {
            KuraError::StorageUnavailable(format!("SQL storage read failed: {msg}"))
        }
        _ => bad(format!("SQL error: {msg}")),
    }
}

fn sql_query_hash(sql: &str) -> Result<[u8; 16]> {
    cursor::query_hash(CursorKind::SqlRows, &json!({ "sql": sql }))
}

/// Cursor for the page of `sql` that starts after `offset` rows.
pub(crate) fn sql_cursor(sql: &str, offset: usize) -> Result<String> {
    cursor::encode(CursorKind::SqlRows, sql_query_hash(sql)?, 0, CursorPos::Offset(offset as u64))
}

impl Kura {
    /// Run one read-only SQL query (see the module docs) with the HTTP byte cap.
    pub async fn sql(&self, req: &SqlRequest) -> Result<SqlResponse> {
        self.sql_with_cap(req, MAX_SQL_RESPONSE_BYTES, false).await
    }

    /// [`Kura::sql`] with an explicit cap on the serialized `rows`. A first row larger than the cap
    /// is an error, unless `keep_oversized_first` (MCP, which shortens that row to fit) is set.
    pub(crate) async fn sql_with_cap(&self, req: &SqlRequest, max_row_bytes: usize, keep_oversized_first: bool) -> Result<SqlResponse> {
        let started = Instant::now();
        let limit = req.limit.unwrap_or(DEFAULT_SQL_LIMIT);
        if !(1..=MAX_SQL_LIMIT).contains(&limit) {
            return Err(bad(format!("limit must be from 1 to {MAX_SQL_LIMIT} (got {limit})")));
        }
        check_select(&req.sql)?;
        let query = sql_query_hash(&req.sql)?;
        let offset = match req.cursor.as_deref().filter(|c| !c.is_empty()) {
            None => 0,
            Some(c) => match cursor::decode(CursorKind::SqlRows, query, c)? {
                (CursorPos::Offset(o), _) => usize::try_from(o).unwrap_or(usize::MAX),
                _ => return Err(cursor::wrong_position()),
            },
        };
        if offset > MAX_SQL_OFFSET {
            return Err(bad(format!(
                "SQL paging ends after {MAX_SQL_OFFSET} rows; add a WHERE on the ORDER BY key to start past them"
            )));
        }
        let env = SqlEnv {
            io: self.io.clone(),
            catalog: self.catalog.clone(),
            promoted_attrs: self.cfg.promoted_attrs.clone(),
            memory_mb: self.cfg.sql_memory_limit_mb,
            timeout_secs: self.cfg.query_timeout_secs.clamp(1, 3_600),
        };
        let page = Page { offset, limit, max_row_bytes, keep_oversized_first };
        let sql = req.sql.clone();
        let mut resp = self.run_guarded_query(run_on_sql_runtime(move |cancelled| sql_page(env, sql, page, cancelled))).await?;
        resp.next_cursor = if resp.has_more { Some(sql_cursor(&req.sql, offset + resp.row_count)?) } else { None };
        resp.elapsed_ms = started.elapsed().as_millis() as u64;
        Ok(resp)
    }

}

/// What a SQL session needs from the engine (owned, so the query can run on the SQL runtime).
#[derive(Clone)]
pub(crate) struct SqlEnv {
    pub io: Arc<RunIo>,
    pub catalog: Arc<Catalog>,
    pub promoted_attrs: PromotedAttrs,
    pub memory_mb: u64,
    pub timeout_secs: u64,
}

#[derive(Clone, Copy)]
struct Page {
    offset: usize,
    limit: usize,
    max_row_bytes: usize,
    keep_oversized_first: bool,
}

/// One page of `sql` (steps 3 and 4 of the module docs). `cancelled` trips when the request is
/// dropped; the deadline is the same as the tokio timeout around the request.
async fn sql_page(env: SqlEnv, sql: String, page: Page, cancelled: Arc<AtomicBool>) -> Result<SqlResponse> {
    let Page { offset, limit, max_row_bytes, keep_oversized_first } = page;
    let (memory_mb, timeout_secs) = (env.memory_mb, env.timeout_secs);
    let fail = |e: DataFusionError| map_df(e, memory_mb, timeout_secs);
    let deadline = Deadline { at: Instant::now() + Duration::from_secs(timeout_secs), cancelled };
    let snap = env.catalog.pin();
    let ctx = crate::sql_views::session(&env, &snap).await?;
    let opts = SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
    let df = ctx.sql_with_options(&sql, opts).await.map_err(fail)?;
    let columns: Vec<SqlColumn> =
        df.schema().fields().iter().map(|f| SqlColumn { name: f.name().clone(), data_type: f.data_type().to_string() }).collect();
    let df = df.limit(offset, Some(limit + 1)).map_err(fail)?;
    let task_ctx = df.task_ctx();
    let plan = with_deadline(df.create_physical_plan().await.map_err(fail)?, &deadline).map_err(fail)?;
    let mut stream = execute_stream(plan, Arc::new(task_ctx)).map_err(fail)?;
    let (mut rows, mut used, mut more, mut truncated) = (Vec::new(), 0usize, false, false);
    'batches: while let Some(batch) = stream.next().await {
        let batch = batch.map_err(fail)?;
        let fmts: Vec<ArrayFormatter> = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()))
            .collect::<std::result::Result<_, _>>()
            .map_err(|e| KuraError::Internal(format!("SQL result format: {e}")))?;
        for i in 0..batch.num_rows() {
            if rows.len() == limit {
                more = true;
                break 'batches;
            }
            let row: Vec<Value> = batch.columns().iter().zip(&fmts).map(|(c, f)| cell_value(c, f, i)).collect();
            let size = serde_json::to_string(&row).map_or(0, |s| s.len()) + 1;
            if used + size > max_row_bytes && !(rows.is_empty() && keep_oversized_first) {
                if rows.is_empty() {
                    return Err(bad(format!(
                        "one result row is {size} bytes, more than the {max_row_bytes}-byte response cap; select fewer or shorter columns (e.g. substr(prompt, 1, 2000))"
                    )));
                }
                (more, truncated) = (true, true);
                break 'batches;
            }
            used += size;
            rows.push(row);
        }
    }
    // Stop early: dropping the stream cancels any work still running.
    drop(stream);
    Ok(SqlResponse {
        columns,
        row_count: rows.len(),
        rows,
        has_more: more,
        next_cursor: None,
        truncated,
        row_offset: offset,
        manifest_generation: snap.generation,
        elapsed_ms: 0,
    })
}

fn float(f: f64) -> Value {
    if f.is_finite() {
        json!(f)
    } else if f.is_nan() {
        json!("NaN")
    } else if f > 0.0 {
        json!("inf")
    } else {
        json!("-inf")
    }
}

/// One cell as JSON (see [`SqlResponse`]).
fn cell_value(col: &ArrayRef, fmt: &ArrayFormatter, i: usize) -> Value {
    // `logical_nulls`, not `is_null`: a `NullArray` (`SELECT NULL`) has no validity buffer.
    if col.logical_nulls().is_some_and(|n| n.is_null(i)) {
        return Value::Null;
    }
    macro_rules! get {
        ($t:ty) => {
            col.as_any().downcast_ref::<$t>().map(|a| a.value(i))
        };
    }
    let v = match col.data_type() {
        DataType::Boolean => get!(BooleanArray).map(Value::Bool),
        DataType::Int8 => get!(Int8Array).map(|x| json!(x)),
        DataType::Int16 => get!(Int16Array).map(|x| json!(x)),
        DataType::Int32 => get!(Int32Array).map(|x| json!(x)),
        DataType::Int64 => get!(Int64Array).map(|x| json!(x)),
        DataType::UInt8 => get!(UInt8Array).map(|x| json!(x)),
        DataType::UInt16 => get!(UInt16Array).map(|x| json!(x)),
        DataType::UInt32 => get!(UInt32Array).map(|x| json!(x)),
        DataType::UInt64 => get!(UInt64Array).map(|x| json!(x)),
        DataType::Float16 => get!(Float16Array).map(|x| float(f64::from(x))),
        DataType::Float32 => get!(Float32Array).map(|x| float(f64::from(x))),
        DataType::Float64 => get!(Float64Array).map(float),
        DataType::Utf8 => get!(StringArray).map(|s| json!(s)),
        DataType::LargeUtf8 => get!(LargeStringArray).map(|s| json!(s)),
        DataType::Utf8View => get!(StringViewArray).map(|s| json!(s)),
        _ => None,
    };
    v.unwrap_or_else(|| Value::String(fmt.value(i).to_string()))
}
