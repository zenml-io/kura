//! The per-query DataFusion session behind `POST /v1/sql` (`--features sql`) and its four tables,
//! all built from one pinned `Manifest` snapshot.
//!
//! - `kura_spans`: the snapshot's live `.krun` files read as Parquet through the pinned store
//!   (`sql_store.rs`). Losing copies of repeated spans are skipped at the Parquet scan with a
//!   per-file access plan built from `dedup::superseded` (the exact masks every native read path
//!   subtracts), so each `(trace_id, span_id)` appears once, as the same winning copy that
//!   `GET /v1/traces/{id}` and the DuckDB view return. After the 22 span columns comes one typed
//!   `attr.<path>` column per promoted attribute (`promoted_view::view_attrs`): the stored
//!   Parquet column when the run has it, else the value read out of `attributes_json` with the
//!   same lookup that promotion uses (`kura_attr_*` functions below).
//! - `kura_traces` / `kura_threads`: rollups over `kura_spans` with the same columns as the
//!   DuckDB view SQL (`arg_min` becomes `first_value(... ORDER BY ...)`).
//! - `kura_annotations`: the snapshot's effective (latest-wins) annotations, with the exact schema
//!   of `/v1/annotations.parquet`. Nothing is loaded until a query actually scans the table, and
//!   the table then records that it was read ([`SqlSession::annotations_read`]), so `sql.rs` can
//!   check before answering that no annotation delete committed while the query ran.
//!
//! The session is closed by construction: DuckDB parser dialect, no `information_schema`, no
//! URL tables, an object store registry that knows only the pinned store, a bounded memory pool
//! and no spill directory (a query that needs more memory fails instead of growing the process).
//! The functions that build large values from small inputs (`repeat`, `lpad`, `range`, ...) are
//! replaced by capped wrappers (`sql_limits.rs`), because the memory pool never sees their output.

use std::any::Any;
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Float64Builder, Int64Array, Int64Builder, LargeStringArray, StringArray, StringBuilder,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::config::TableParquetOptions;
use datafusion::common::Column;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::ParquetAccessPlan;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{GreedyMemoryPool, TrackConsumersPool};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::{create_udf, when, ColumnarValue, Expr, ScalarUDF, Volatility};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::{project_schema, ExecutionPlan};
use datafusion::prelude::{lit, SessionConfig, SessionContext};
use parquet::arrow::arrow_reader::RowSelection;
use serde_json::Value;

use crate::catalog::{effective_annotations, load_all_annotations, Manifest};
use crate::dedup::{live_intervals, superseded};
use crate::model::{Annotation, KuraError, Result};
use crate::promoted_attrs::{lookup, PromotedType};
use crate::promoted_view::view_attrs;
use crate::run::{load_routes, RunRef};
use crate::span_parquet::span_arrow_schema;
use crate::sql::SqlEnv;
use crate::sql_store::{run_key, PinnedRegistry, PinnedRunStore, STORE_URL};
use crate::store::RunIo;

fn df_internal(e: impl std::fmt::Display) -> KuraError {
    KuraError::Internal(format!("SQL session: {e}"))
}

/// A query's session and what it learned while planning.
pub(crate) struct SqlSession {
    pub ctx: SessionContext,
    /// Set once a plan scans `kura_annotations`.
    pub annotations_read: Arc<AtomicBool>,
}

/// A fresh, closed session over `snap` (see the module docs).
pub(crate) async fn session(env: &SqlEnv, snap: &Arc<Manifest>) -> Result<SqlSession> {
    let store = Arc::new(PinnedRunStore::new(env.io.clone(), env.catalog.clone(), snap.clone()));
    let limit_bytes = usize::try_from(env.memory_mb.clamp(16, 65_536) * 1024 * 1024).unwrap_or(usize::MAX);
    let top = NonZeroUsize::new(3).unwrap_or(NonZeroUsize::MIN);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(TrackConsumersPool::new(GreedyMemoryPool::new(limit_bytes), top)))
        .with_disk_manager_builder(DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled))
        .with_object_store_registry(Arc::new(PinnedRegistry::new(store)))
        .build_arc()
        .map_err(df_internal)?;
    let parts = crate::sql_cancel::sql_threads();
    let mut config = SessionConfig::new().with_target_partitions(parts).with_information_schema(false);
    config.options_mut().sql_parser.dialect = "duckdb".into();
    let state = SessionStateBuilder::new().with_config(config).with_runtime_env(runtime).with_default_features().build();
    let ctx = SessionContext::new_with_state(state);
    crate::sql_limits::register_bounded(&ctx, limit_bytes).map_err(df_internal)?;
    for ty in [PromotedType::F64, PromotedType::I64, PromotedType::Bool, PromotedType::String] {
        ctx.register_udf(attr_udf(ty));
    }
    register_spans(env, snap, &ctx).await?;
    for (name, sql) in [("kura_traces", TRACES_SQL), ("kura_threads", THREADS_SQL)] {
        let view = ctx.sql(sql).await.map_err(df_internal)?.into_view();
        ctx.register_table(name, view).map_err(df_internal)?;
    }
    let annotations_read = Arc::new(AtomicBool::new(false));
    let annotations = AnnotationsTable { io: env.io.clone(), snap: snap.clone(), read: annotations_read.clone() };
    ctx.register_table("kura_annotations", Arc::new(annotations)).map_err(df_internal)?;
    Ok(SqlSession { ctx, annotations_read })
}

/// Same columns as the DuckDB `kura_traces` view; ties on `start_time_ms` break by `span_id`.
const TRACES_SQL: &str = "SELECT
  trace_id,
  first_value(thread_id ORDER BY start_time_ms, span_id) AS thread_id,
  first_value(agent ORDER BY start_time_ms, span_id) AS root_agent,
  first_value(status ORDER BY start_time_ms, span_id) AS root_status,
  min(start_time_ms) AS start_time_ms,
  max(end_time_ms) AS end_time_ms,
  max(end_time_ms) - min(start_time_ms) AS duration_ms,
  count(*) AS span_count,
  count(*) FILTER (WHERE lower(status) IN ('error', 'timeout')) AS error_span_count,
  bool_or(lower(status) IN ('error', 'timeout')) AS has_error,
  sum(input_tokens) AS total_input_tokens,
  sum(output_tokens) AS total_output_tokens,
  sum(cost_usd) AS total_cost_usd
FROM kura_spans
GROUP BY trace_id";

/// Same columns as the DuckDB `kura_threads` view.
const THREADS_SQL: &str = "SELECT
  thread_id,
  first_value(agent ORDER BY start_time_ms, span_id) AS agent,
  count(DISTINCT trace_id) AS trace_count,
  count(*) AS span_count,
  min(start_time_ms) AS first_start_ms,
  max(end_time_ms) AS last_end_ms,
  max(end_time_ms) - min(start_time_ms) AS duration_ms,
  count(*) FILTER (WHERE lower(status) IN ('error', 'timeout')) AS error_span_count,
  bool_or(lower(status) IN ('error', 'timeout')) AS has_error,
  sum(input_tokens) AS total_input_tokens,
  sum(output_tokens) AS total_output_tokens,
  sum(cost_usd) AS total_cost_usd
FROM kura_spans
WHERE thread_id <> ''
GROUP BY thread_id";

/// SQL name of the JSON fallback function for one promoted type.
pub(crate) fn attr_fn_name(ty: PromotedType) -> &'static str {
    match ty {
        PromotedType::F64 => "kura_attr_f64",
        PromotedType::I64 => "kura_attr_i64",
        PromotedType::Bool => "kura_attr_bool",
        PromotedType::String => "kura_attr_str",
    }
}

fn arrow_type(ty: PromotedType) -> DataType {
    match ty {
        PromotedType::F64 => DataType::Float64,
        PromotedType::I64 => DataType::Int64,
        PromotedType::Bool => DataType::Boolean,
        PromotedType::String => DataType::Utf8,
    }
}

/// `kura_attr_<type>(attributes_json, 'path')`: the value `promoted_attrs::lookup` finds at the
/// path (ASCII case-insensitive, flat or nested keys), NULL when absent, invalid JSON, or not of
/// the type. Exactly the rule that fills a promoted Parquet column, so a run with the column and a
/// run without it answer identically.
fn attr_udf(ty: PromotedType) -> ScalarUDF {
    let fun = Arc::new(move |args: &[ColumnarValue]| -> DfResult<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(args)?;
        let (Some(json), Some(path)) = (arrays.first(), arrays.get(1)) else {
            return Err(DataFusionError::Execution(format!("{} takes (attributes_json, 'path')", attr_fn_name(ty))));
        };
        let json = json.as_any().downcast_ref::<LargeStringArray>().ok_or_else(|| DataFusionError::Execution("attributes_json must be text".into()))?;
        let path = path.as_any().downcast_ref::<StringArray>().ok_or_else(|| DataFusionError::Execution("path must be text".into()))?;
        let values: Vec<Option<Value>> = (0..json.len())
            .map(|i| {
                if json.is_null(i) || path.is_null(i) {
                    return None;
                }
                let root: Value = serde_json::from_str(json.value(i)).ok()?;
                lookup(&root, &path.value(i).to_ascii_lowercase()).cloned()
            })
            .collect();
        let out: ArrayRef = match ty {
            PromotedType::F64 => Arc::new(Float64Array::from_iter(values.iter().map(|v| v.as_ref().and_then(Value::as_f64)))),
            PromotedType::I64 => Arc::new(Int64Array::from_iter(values.iter().map(|v| v.as_ref().and_then(Value::as_i64)))),
            PromotedType::Bool => Arc::new(BooleanArray::from_iter(values.iter().map(|v| v.as_ref().and_then(Value::as_bool)))),
            PromotedType::String => Arc::new(StringArray::from_iter(values.iter().map(|v| v.as_ref().and_then(Value::as_str)))),
        };
        Ok(ColumnarValue::Array(out))
    });
    create_udf(attr_fn_name(ty), vec![DataType::LargeUtf8, DataType::Utf8], arrow_type(ty), Volatility::Immutable, fun)
}

/// Register `kura_spans`: a scan over the snapshot's runs (never registered by name) wrapped in a
/// view that appends the promoted columns.
async fn register_spans(env: &SqlEnv, snap: &Arc<Manifest>, ctx: &SessionContext) -> Result<()> {
    let attrs = view_attrs(&env.io, &snap.live_runs, &env.promoted_attrs).await?;
    let mut fields: Vec<Field> = span_arrow_schema().fields().iter().map(|f| f.as_ref().clone()).collect();
    let base = fields.len();
    fields.extend(attrs.iter().filter(|a| a.use_stored).map(|a| Field::new(a.attr.column_name(), arrow_type(a.attr.ty), true)));
    let schema = Arc::new(Schema::new(fields));
    let files = run_files(env, snap).await?;
    let df = ctx.read_table(Arc::new(SpanRuns { schema: schema.clone(), files })).map_err(df_internal)?;
    let mut exprs: Vec<Expr> = schema.fields().iter().take(base).map(|f| Expr::Column(Column::from_name(f.name()))).collect();
    for a in &attrs {
        let name = a.attr.column_name();
        let json = Expr::Column(Column::from_name("attributes_json"));
        let fallback = attr_udf(a.attr.ty).call(vec![json, lit(a.attr.path.clone())]);
        // CASE, not COALESCE: a row whose stored column is set never parses its JSON.
        let e = if a.use_stored {
            let stored = Expr::Column(Column::from_name(&name));
            when(stored.clone().is_not_null(), stored).otherwise(fallback).map_err(df_internal)?
        } else {
            fallback
        };
        exprs.push(e.alias(name));
    }
    let view = df.select(exprs).map_err(df_internal)?.into_view();
    ctx.register_table("kura_spans", view).map_err(df_internal)?;
    Ok(())
}

/// One `PartitionedFile` per live, unrevoked run (the same runs `PinnedRunStore::new` allows),
/// oldest commit first, with an access plan that skips the run's losing copies when it holds any.
async fn run_files(env: &SqlEnv, snap: &Arc<Manifest>) -> Result<Vec<PartitionedFile>> {
    let dd = superseded(&env.io, snap).await?;
    let revoked: std::collections::HashSet<&str> = snap.revoked_run_ids.iter().map(String::as_str).collect();
    let mut files = Vec::with_capacity(snap.live_runs.len());
    for r in crate::dedup::runs_by_commit_order(&snap.live_runs).into_iter().filter(|r| !revoked.contains(r.id.as_str())) {
        let file = PartitionedFile::new(run_key(&r.id), r.parquet_http_len());
        files.push(match dd.mask(r) {
            Some(mask) if !mask.is_empty() => file.with_extensions(Arc::new(access_plan(env, r, mask).await?)),
            _ => file,
        });
    }
    Ok(files)
}

/// Row groups of `run` minus the rows in `mask` (row ordinals over the whole run).
async fn access_plan(env: &SqlEnv, run: &RunRef, mask: &roaring::RoaringBitmap) -> Result<ParquetAccessPlan> {
    let routes = load_routes(&env.io, run).await?;
    let groups = &routes.row_groups;
    if groups.iter().enumerate().any(|(i, g)| g.rg_index != i || g.row_end < g.row_start) {
        return Err(KuraError::CorruptData(format!("run {}: routes row groups out of order", run.id)));
    }
    let mut plan = ParquetAccessPlan::new_all(groups.len());
    for g in groups {
        let live = live_intervals(&[(g.row_start, g.row_end)], Some(mask));
        if live.is_empty() {
            plan.skip(g.rg_index);
        } else if live != [(g.row_start, g.row_end)] {
            let ranges = live.iter().map(|&(a, b)| (a - g.row_start) as usize..(b - g.row_start) as usize);
            plan.scan_selection(g.rg_index, RowSelection::from_consecutive_ranges(ranges, (g.row_end - g.row_start) as usize));
        }
    }
    Ok(plan)
}

/// The snapshot's run files as one Parquet table (Kura's 22 span columns plus readable promoted
/// columns; a run without a column reads it as NULL).
#[derive(Debug)]
struct SpanRuns {
    schema: SchemaRef,
    files: Vec<PartitionedFile>,
}

#[async_trait]
impl TableProvider for SpanRuns {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(&self, state: &dyn Session, projection: Option<&Vec<usize>>, _filters: &[Expr], limit: Option<usize>) -> DfResult<Arc<dyn ExecutionPlan>> {
        if self.files.is_empty() {
            return Ok(Arc::new(EmptyExec::new(project_schema(&self.schema, projection)?)));
        }
        let mut opts = TableParquetOptions::default();
        opts.global = state.config_options().execution.parquet.clone();
        let source = Arc::new(ParquetSource::new(opts));
        let config = FileScanConfigBuilder::new(ObjectStoreUrl::parse(STORE_URL)?, self.schema.clone(), source)
            .with_file_group(FileGroup::new(self.files.clone()))
            .with_projection(projection.cloned())
            .with_limit(limit)
            .build();
        Ok(DataSourceExec::from_data_source(config))
    }
}

/// Schema of `kura_annotations`, identical to `/v1/annotations.parquet`
/// (`catalog::encode_annotations_parquet`; `sql_tests.rs` checks they match).
fn annotations_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("trace_id", DataType::Utf8, true),
        Field::new("span_id", DataType::Utf8, true),
        Field::new("thread_id", DataType::Utf8, true),
        Field::new("key", DataType::Utf8, false),
        Field::new("score", DataType::Float64, true),
        Field::new("label", DataType::Utf8, true),
        Field::new("comment", DataType::Utf8, true),
        Field::new("source", DataType::Utf8, false),
        Field::new("created_at_ms", DataType::Int64, false),
    ]))
}

/// `anns` as one Arrow batch with [`annotations_schema`].
fn annotations_batch(anns: &[Annotation]) -> DfResult<RecordBatch> {
    let n = anns.len();
    let text = |f: &dyn Fn(&Annotation) -> Option<&str>| -> ArrayRef {
        let mut b = StringBuilder::with_capacity(n, n * 16);
        anns.iter().for_each(|a| b.append_option(f(a)));
        Arc::new(b.finish())
    };
    let mut score = Float64Builder::with_capacity(n);
    let mut created = Int64Builder::with_capacity(n);
    for a in anns {
        score.append_option(a.score);
        created.append_value(a.created_at_ms);
    }
    let cols: Vec<ArrayRef> = vec![
        text(&|a| Some(a.id.as_str())),
        text(&|a| a.trace_id.as_deref()),
        text(&|a| a.span_id.as_deref()),
        text(&|a| a.thread_id.as_deref()),
        text(&|a| Some(a.key.as_str())),
        Arc::new(score.finish()),
        text(&|a| a.label.as_deref()),
        text(&|a| a.comment.as_deref()),
        text(&|a| Some(a.source.as_str())),
        Arc::new(created.finish()),
    ];
    Ok(RecordBatch::try_new(annotations_schema(), cols)?)
}

/// `kura_annotations`: the snapshot's effective annotations, read from its own `annotation_runs`
/// only when a plan scans the table.
struct AnnotationsTable {
    io: Arc<RunIo>,
    snap: Arc<Manifest>,
    read: Arc<AtomicBool>,
}

impl fmt::Debug for AnnotationsTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "AnnotationsTable(generation {})", self.snap.generation)
    }
}

#[async_trait]
impl TableProvider for AnnotationsTable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        annotations_schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(&self, _state: &dyn Session, projection: Option<&Vec<usize>>, _filters: &[Expr], _limit: Option<usize>) -> DfResult<Arc<dyn ExecutionPlan>> {
        self.read.store(true, Ordering::SeqCst);
        let raw = load_all_annotations(&self.io, &self.snap).await.map_err(|e| DataFusionError::External(Box::new(e)))?;
        let batch = annotations_batch(&effective_annotations(&raw))?;
        Ok(MemorySourceConfig::try_new_exec(&[vec![batch]], annotations_schema(), projection.cloned())?)
    }
}
