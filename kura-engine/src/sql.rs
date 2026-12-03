//! Embedded read-only SQL: `POST /v1/sql` and MCP `kura_sql` (`--features sql`, issue #14).
//!
//! One query runs like this:
//! 1. The page size and cursor are checked, and the query takes one `--max-concurrent-queries`
//!    slot (`429` when none is free). The slot moves into the query's task on the `kura-sql`
//!    threads and is freed only when that task ends, so a query that is still stopping after its
//!    caller got a `504` keeps counting against the limit.
//! 2. On those threads, `sql_guard::check_select` parses the text and rejects anything but one
//!    read-only `SELECT`, and anything too large to plan safely (`400`).
//! 3. It pins ONE `Manifest` snapshot and builds a fresh session over it (`sql_views.rs`): every
//!    table reads that snapshot only, through the pinned store (`sql_store.rs`).
//! 4. DataFusion plans the query with DDL, DML and statements disabled (a second lock behind the
//!    guard), then Kura wraps it in `OFFSET <cursor offset> LIMIT <limit + 1>` and streams rows,
//!    stopping at the page size or at the response byte cap. Every plan node checks the deadline
//!    (`--query-timeout-secs`) before each batch (`sql_cancel.rs`) and answers `504` once it has
//!    passed; a tokio timeout slightly later is the backstop.
//! 5. Before answering, it reads the catalog's current manifest once more: if a GDPR delete
//!    revoked a run the snapshot read, or (when the query read `kura_annotations`) replaced an
//!    annotation object the snapshot read, the answer could hold erased rows, so it is a `503`
//!    asking the client to retry instead (`still_visible`). This works on replicas too, because
//!    both facts are in the manifest.
//!
//! Size: the whole JSON answer (columns, rows, cursor, every field) stays within
//! `MAX_SQL_RESPONSE_BYTES`; MCP's `max_bytes` budget only ever narrows that.
//!
//! Paging: `next_cursor` is an opaque `kc1` cursor holding the row offset and a hash of the SQL
//! text, so it only works with the same query. Each page runs the query again on the snapshot
//! current at that moment, so pages are only stable when the query has a total `ORDER BY` and no
//! ingest happened in between; `manifest_generation` says which snapshot answered. Offsets end at
//! `MAX_SQL_OFFSET` rows: a page whose next offset would pass it has no `next_cursor`, but still
//! says `has_more` and carries a `notice`.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Float16Array, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array,
    LargeStringArray, StringArray, StringViewArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::error::DataFusionError;
use datafusion::execution::context::SQLOptions;
use datafusion::physical_plan::execute_stream;
use futures::StreamExt;
use serde::Serialize;
use serde_json::{json, Value};

use crate::catalog::{Catalog, Manifest};
use crate::cursor::{self, CursorKind, CursorPos};
use crate::engine::Kura;
use crate::model::{KuraError, Result};
use crate::promoted_attrs::PromotedAttrs;
use crate::sql_cancel::{run_on_sql_runtime, with_deadline, Deadline, DEADLINE_MARKER};
use crate::sql_guard::check_select;
use crate::sql_http::SqlRequest;
use crate::store::RunIo;

pub(crate) const DEFAULT_SQL_LIMIT: usize = 100;
pub(crate) const MAX_SQL_LIMIT: usize = 1000;
/// Rows a cursor may skip; past this, narrow the query with a `WHERE` on its sort key.
pub(crate) const MAX_SQL_OFFSET: usize = 100_000;
/// Cap on one whole serialized answer (HTTP body, and the most MCP will ever materialize).
pub(crate) const MAX_SQL_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
/// How long after the query deadline the tokio timeout fires. The plan's own deadline check
/// normally ends the query first, from inside its task, so the task (and its concurrency slot)
/// is already gone when the caller sees the `504`.
const TIMEOUT_GRACE: Duration = Duration::from_millis(500);
/// `notice` of a page whose `next_cursor` was left out because it would pass `MAX_SQL_OFFSET`.
pub(crate) const PAGING_CAP_NOTICE: &str = "SQL paging ends after 100000 rows, so this page has no next_cursor; to read further, add a WHERE on the ORDER BY key (e.g. WHERE start_time_ms > <last value>) and start again";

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
    /// Rows after this page exist (fetch them with `next_cursor`, when it is given).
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
    /// Set when `has_more` is true but no `next_cursor` can be given (`PAGING_CAP_NOTICE`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub notice: Option<String>,
}

fn bad(msg: impl Into<String>) -> KuraError {
    KuraError::InvalidInput(msg.into())
}

fn timeout_err(timeout_secs: u64) -> KuraError {
    KuraError::QueryTimeout(format!(
        "SQL query exceeded the {timeout_secs}s query timeout (--query-timeout-secs); filter on start_time_ms or trace_id, or aggregate less"
    ))
}

/// Map a DataFusion error to Kura's: query mistakes are `400`, storage failures `503`, and a
/// deadline error `504`, but only when the deadline really passed (query text can put the
/// marker into an error message: `SELECT CAST('kura SQL query passed its deadline' AS INT)`).
fn map_df(e: DataFusionError, memory_mb: u64, timeout_secs: u64, deadline_passed: bool) -> KuraError {
    let msg = e.to_string();
    if deadline_passed && msg.contains(DEADLINE_MARKER) {
        return timeout_err(timeout_secs);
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

/// [`sql_cursor`], or `None` when `offset` is past `MAX_SQL_OFFSET` (such a cursor would only be
/// refused).
pub(crate) fn page_cursor(sql: &str, offset: usize) -> Option<String> {
    if offset > MAX_SQL_OFFSET { None } else { sql_cursor(sql, offset).ok() }
}

impl Kura {
    /// Run one read-only SQL query (see the module docs) with the HTTP byte cap.
    pub async fn sql(&self, req: &SqlRequest) -> Result<SqlResponse> {
        self.sql_with_cap(req, MAX_SQL_RESPONSE_BYTES, false).await
    }

    /// [`Kura::sql`] with an explicit cap on the serialized `rows`. A first row larger than the cap
    /// is an error, unless `keep_oversized_first` (MCP, which shortens that row to fit) is set; a
    /// row that would push the whole answer past `MAX_SQL_RESPONSE_BYTES` is an error either way.
    pub(crate) async fn sql_with_cap(&self, req: &SqlRequest, max_row_bytes: usize, keep_oversized_first: bool) -> Result<SqlResponse> {
        let started = Instant::now();
        let limit = req.limit.unwrap_or(DEFAULT_SQL_LIMIT);
        if !(1..=MAX_SQL_LIMIT).contains(&limit) {
            return Err(bad(format!("limit must be from 1 to {MAX_SQL_LIMIT} (got {limit})")));
        }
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
        let timeout_secs = self.cfg.query_timeout_secs.clamp(1, 3_600);
        let env = SqlEnv {
            io: self.io.clone(),
            catalog: self.catalog.clone(),
            promoted_attrs: self.cfg.promoted_attrs.clone(),
            memory_mb: self.cfg.sql_memory_limit_mb,
            timeout_secs,
        };
        let page = Page { offset, limit, max_row_bytes, keep_oversized_first };
        let sql = req.sql.clone();
        let permit = self.try_query_permit()?;
        let task = run_on_sql_runtime(move |cancelled| async move {
            let _permit = permit;
            check_select(&sql)?;
            sql_page(env, sql, page, cancelled).await
        });
        let res = match tokio::time::timeout(Duration::from_secs(timeout_secs) + TIMEOUT_GRACE, task).await {
            Ok(res) => res,
            Err(_) => Err(timeout_err(timeout_secs)),
        };
        if matches!(res, Err(KuraError::QueryTimeout(_))) {
            self.metrics.query_timeouts.fetch_add(1, Ordering::Relaxed);
        }
        let mut resp = res?;
        let next = offset + resp.row_count;
        resp.next_cursor = if resp.has_more { page_cursor(&req.sql, next) } else { None };
        resp.notice = (resp.has_more && resp.next_cursor.is_none()).then(|| PAGING_CAP_NOTICE.to_string());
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

/// Bytes of a serialized answer with no rows, at its largest: the columns, the longest cursor,
/// the notice and the widest numbers. Rows get what is left of `MAX_SQL_RESPONSE_BYTES`.
fn envelope_bytes(columns: &[SqlColumn], sql: &str, generation: u64) -> Result<usize> {
    let worst = SqlResponse {
        columns: columns.to_vec(),
        rows: Vec::new(),
        row_count: MAX_SQL_LIMIT,
        has_more: true,
        next_cursor: Some(sql_cursor(sql, MAX_SQL_OFFSET)?),
        truncated: false,
        row_offset: MAX_SQL_OFFSET,
        manifest_generation: generation,
        elapsed_ms: u64::MAX,
        notice: Some(PAGING_CAP_NOTICE.into()),
    };
    serde_json::to_vec(&worst).map(|v| v.len()).map_err(|e| KuraError::Internal(format!("SQL response size: {e}")))
}

/// Text bytes row `i` of `batch` holds, counted from the arrays before any JSON is built, so a
/// huge cell is refused without first being copied.
fn row_text_bytes(batch: &RecordBatch, i: usize) -> usize {
    batch
        .columns()
        .iter()
        .map(|c| match c.data_type() {
            _ if c.is_null(i) => 0,
            DataType::Utf8 => c.as_string::<i32>().value(i).len(),
            DataType::LargeUtf8 => c.as_string::<i64>().value(i).len(),
            DataType::Utf8View => c.as_string_view().value(i).len(),
            _ => 0,
        })
        .sum()
}

/// Step 5 of the module docs: `Ok` when nothing the query read from `snap` was erased by the
/// time of `cur`.
pub(crate) fn still_visible(snap: &Manifest, cur: &Manifest, annotations_read: bool) -> Result<()> {
    let revoked: HashSet<&str> = cur.revoked_run_ids.iter().map(String::as_str).collect();
    if snap.live_runs.iter().any(|r| revoked.contains(r.id.as_str())) {
        return Err(KuraError::StorageUnavailable(
            "a GDPR delete committed while this SQL query ran and erased rows it read; retry the query".into(),
        ));
    }
    if annotations_read {
        let now: HashSet<&str> = cur.annotation_runs.iter().map(|a| a.id.as_str()).collect();
        if snap.annotation_runs.iter().any(|a| !now.contains(a.id.as_str())) {
            return Err(KuraError::StorageUnavailable(
                "annotations were rewritten (a delete or a compaction) while this SQL query ran; retry the query".into(),
            ));
        }
    }
    Ok(())
}

/// Test hooks: stop a query with exactly this SQL text right before its final check, either
/// waiting on a channel (`pause_before_check`) or blocking its `kura-sql` thread without
/// yielding, like a CPU-bound operator (`block_before_check`).
#[cfg(test)]
pub(crate) mod test_hook {
    use std::sync::Mutex;
    use std::time::Duration;
    use tokio::sync::oneshot;

    enum Action {
        Pause(oneshot::Sender<()>, oneshot::Receiver<()>),
        Block(Duration),
    }
    static HOOKS: Mutex<Vec<(String, Action)>> = Mutex::new(Vec::new());

    /// Returns (reached, resume): `reached` fires when the query pauses, `resume` lets it go on.
    pub(crate) fn pause_before_check(sql: &str) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached_tx, reached_rx) = oneshot::channel();
        let (resume_tx, resume_rx) = oneshot::channel();
        HOOKS.lock().unwrap().push((sql.to_string(), Action::Pause(reached_tx, resume_rx)));
        (reached_rx, resume_tx)
    }

    pub(crate) fn block_before_check(sql: &str, d: Duration) {
        HOOKS.lock().unwrap().push((sql.to_string(), Action::Block(d)));
    }

    pub(super) async fn maybe_pause(sql: &str) {
        let found = {
            let mut v = HOOKS.lock().unwrap();
            v.iter().position(|(s, _)| s == sql).map(|i| v.remove(i).1)
        };
        match found {
            Some(Action::Pause(reached, resume)) => {
                let _ = reached.send(());
                let _ = resume.await;
            }
            Some(Action::Block(d)) => std::thread::sleep(d),
            None => {}
        }
    }
}

/// One page of `sql` (steps 3 to 5 of the module docs). `cancelled` trips when the request is
/// dropped; the deadline is `--query-timeout-secs` from now.
async fn sql_page(env: SqlEnv, sql: String, page: Page, cancelled: Arc<AtomicBool>) -> Result<SqlResponse> {
    let Page { offset, limit, max_row_bytes, keep_oversized_first } = page;
    let (memory_mb, timeout_secs) = (env.memory_mb, env.timeout_secs);
    let deadline = Deadline { at: Instant::now() + Duration::from_secs(timeout_secs), cancelled };
    let fail = |e: DataFusionError| map_df(e, memory_mb, timeout_secs, deadline.passed());
    let snap = env.catalog.pin();
    let session = crate::sql_views::session(&env, &snap).await?;
    let opts = SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
    let df = session.ctx.sql_with_options(&sql, opts).await.map_err(fail)?;
    let columns: Vec<SqlColumn> =
        df.schema().fields().iter().map(|f| SqlColumn { name: f.name().clone(), data_type: f.data_type().to_string() }).collect();
    // Room for rows in the whole answer; MCP's smaller budget narrows it further.
    let room = MAX_SQL_RESPONSE_BYTES.saturating_sub(envelope_bytes(&columns, &sql, snap.generation)?);
    let cap = max_row_bytes.min(room);
    let too_big = |size: usize, limit: usize| {
        bad(format!(
            "one result row is {size} bytes, more than the {limit}-byte response cap; select fewer or shorter columns (e.g. substr(prompt, 1, 2000))"
        ))
    };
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
            let hint = row_text_bytes(&batch, i);
            if hint > room {
                return Err(too_big(hint, room));
            }
            let row: Vec<Value> = batch.columns().iter().zip(&fmts).map(|(c, f)| cell_value(c, f, i)).collect();
            let size = serde_json::to_string(&row).map_or(0, |s| s.len()) + 1;
            if size > room {
                return Err(too_big(size, room));
            }
            if used + size > cap && !(rows.is_empty() && keep_oversized_first) {
                if rows.is_empty() {
                    return Err(too_big(size, cap));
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
    #[cfg(test)]
    test_hook::maybe_pause(&sql).await;
    still_visible(&snap, &env.catalog.pin(), session.annotations_read.load(Ordering::SeqCst))?;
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
        notice: None,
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
