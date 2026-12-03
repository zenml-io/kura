//! Where SQL queries run, and how they stop on time (`--features sql`).
//!
//! **Own threads.** DataFusion work is CPU-bound and often does not return to tokio for a long
//! time. Run on the caller's runtime, one heavy query occupied every worker thread: in a test with
//! two workers, a second request sent 300 ms into a heavy query waited until that query ended.
//! So every SQL query runs on a separate runtime ([`run_on_sql_runtime`], at most
//! `MAX_SQL_THREADS` threads named `kura-sql`), and HTTP, ingest and the native read paths keep
//! their threads. The request task only waits for the result, so its timeout fires on time.
//!
//! **Stopping.**
//! `Kura::run_guarded_query` puts a tokio timeout around the query, and dropping a DataFusion
//! stream aborts its tasks, but both only take effect when the running code yields to tokio.
//! Many DataFusion operators pull their input in a tight loop: an aggregate over a `CROSS JOIN`
//! keeps asking the join for the next batch, the join always has one ready, and neither returns
//! to tokio until the whole join is done. Measured on this branch before this module (debug build,
//! single-threaded test runtime): a 1 s timeout on `SELECT sum(x * y)` over a 200,000 x 200,000
//! cross join answered only after the full 5-minute join finished.
//!
//! So [`with_deadline`] wraps every node of the physical plan in a [`DeadlineExec`]. Each time a
//! parent asks a wrapped node for its next batch, the wrapper first checks the deadline and the
//! query's cancel flag (set when the request is dropped: timeout or client disconnect). Once
//! either trips, it returns an error instead of the batch, so every loop that pulls batches stops
//! within one batch of work, including loops inside DataFusion's own spawned tasks.

use std::any::Any;
use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::LazyLock;
use std::time::Instant;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};
use tokio::runtime::Runtime;
use tokio::task::JoinHandle;

use crate::model::{KuraError, Result};

/// Most threads (and DataFusion partitions) all SQL queries together may use.
const MAX_SQL_THREADS: usize = 8;
/// Stack of each `kura-sql` thread. Checking, planning and evaluating a query walk its syntax tree
/// recursively; `sql_guard.rs` caps how deep that tree can be, and this leaves a wide margin above
/// what the deepest accepted query needs (a 2 MiB default stack was what overflowed before the
/// caps). Only the pages a thread touches are ever committed.
const SQL_THREAD_STACK_BYTES: usize = 16 * 1024 * 1024;

/// Worker threads of the SQL runtime; also each query's DataFusion `target_partitions`.
pub(crate) fn sql_threads() -> usize {
    std::thread::available_parallelism().map_or(4, NonZeroUsize::get).clamp(1, MAX_SQL_THREADS)
}

static SQL_RUNTIME: LazyLock<std::io::Result<Runtime>> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(sql_threads())
        .thread_name("kura-sql")
        .thread_stack_size(SQL_THREAD_STACK_BYTES)
        .enable_all()
        .build()
});

/// Aborts the task when the waiting request is dropped.
struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Run the future `make` builds on the SQL runtime and wait for it. `make` receives the cancel
/// flag that trips when this call is dropped (timeout or client disconnect); the task is also
/// aborted then. Whatever the future owns (such as the query's concurrency permit) is dropped
/// only when the task itself ends, not when this call returns early.
pub(crate) async fn run_on_sql_runtime<T, F, Fut>(make: F) -> Result<T>
where
    F: FnOnce(Arc<AtomicBool>) -> Fut,
    Fut: Future<Output = Result<T>> + Send + 'static,
    T: Send + 'static,
{
    let cancelled = Arc::new(AtomicBool::new(false));
    let _cancel = CancelOnDrop(cancelled.clone());
    let rt = SQL_RUNTIME.as_ref().map_err(|e| KuraError::Internal(format!("SQL runtime failed to start: {e}")))?;
    let mut task = AbortOnDrop(rt.spawn(make(cancelled)));
    (&mut task.0).await.unwrap_or_else(|e| Err(KuraError::Internal(format!("SQL task ended: {e}"))))
}

/// Text every deadline error carries, so `sql.rs` can map it to `504` wherever DataFusion
/// wrapped it (errors crossing task boundaries get re-wrapped).
pub(crate) const DEADLINE_MARKER: &str = "kura SQL query passed its deadline";

/// When a query must stop: a wall-clock deadline and a flag flipped on cancellation.
#[derive(Clone, Debug)]
pub(crate) struct Deadline {
    pub at: Instant,
    pub cancelled: Arc<AtomicBool>,
}

impl Deadline {
    /// The deadline is past or the query was cancelled.
    pub(crate) fn passed(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed) || Instant::now() >= self.at
    }
}

/// Sets the flag when dropped (the query future was dropped: timeout or disconnect).
struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// `plan` with every node wrapped in a [`DeadlineExec`].
pub(crate) fn with_deadline(plan: Arc<dyn ExecutionPlan>, d: &Deadline) -> DfResult<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| Ok(Transformed::yes(Arc::new(DeadlineExec { input: node, deadline: d.clone() }) as Arc<dyn ExecutionPlan>)))
        .map(|t| t.data)
}

/// Pass-through plan node that checks the [`Deadline`] before every batch (see the module docs).
#[derive(Debug)]
struct DeadlineExec {
    input: Arc<dyn ExecutionPlan>,
    deadline: Deadline,
}

impl DisplayAs for DeadlineExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "DeadlineExec")
    }
}

impl ExecutionPlan for DeadlineExec {
    fn name(&self) -> &str {
        "DeadlineExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn properties(&self) -> &PlanProperties {
        self.input.properties()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn ExecutionPlan>>) -> DfResult<Arc<dyn ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            (Some(input), true) => Ok(Arc::new(DeadlineExec { input, deadline: self.deadline.clone() })),
            _ => Err(DataFusionError::Internal("DeadlineExec takes exactly one child".into())),
        }
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> DfResult<SendableRecordBatchStream> {
        let inner = self.input.execute(partition, context)?;
        Ok(Box::pin(DeadlineStream { schema: inner.schema(), inner, deadline: self.deadline.clone(), done: false }))
    }
}

struct DeadlineStream {
    schema: SchemaRef,
    inner: SendableRecordBatchStream,
    deadline: Deadline,
    done: bool,
}

impl Stream for DeadlineStream {
    type Item = DfResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        if self.deadline.passed() {
            self.done = true;
            return Poll::Ready(Some(Err(DataFusionError::Execution(DEADLINE_MARKER.into()))));
        }
        self.inner.poll_next_unpin(cx)
    }
}

impl RecordBatchStream for DeadlineStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}
