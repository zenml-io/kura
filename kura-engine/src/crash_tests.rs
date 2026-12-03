//! Crash after every single storage write, for seven workloads, in S3 mode and `--data-dir` mode.
//!
//! For each workload the suite runs it once on a fresh store and counts its N mutating storage
//! calls (`put_if_absent`, `put_if_match` on `CURRENT`, `delete`). Then for every i in 1..=N and
//! every crash state that write can leave (`crash_harness::outcomes_for`), it replays the
//! workload from scratch (`--data-dir`: from a copy of the data dir its setup left), kills the
//! writer at write i without any cleanup, reopens a fresh `Kura`
//! on what is left in storage (and, in S3 mode, on the NVMe disk cache exactly as it was at the
//! moment of death) and checks against a plain in-memory reference:
//!
//! 1. every object listed in `CURRENT` (`live_runs`, `annotation_runs`) exists;
//! 2. queries (search, every trace, every thread, annotations) return exactly the acknowledged
//!    state, or that state plus the one unacknowledged call fully applied, never part of it;
//!    so acknowledged writes are present and acknowledged deletes stay deleted, cache included,
//!    and no NVMe cache file holds bytes of an object an acknowledged GDPR delete erased;
//! 3. after GC (with the grace windows elapsed) storage holds exactly the objects `CURRENT`
//!    references, queries are unchanged, `<data-dir>/.tmp` is empty, and the disk cache holds no
//!    bytes of any object `CURRENT` no longer references;
//! 4. the reopened writer is not wedged: a new ingest commits and reads back.
//!
//!   `CARGO_BUILD_JOBS=6 cargo test --manifest-path kura-engine/Cargo.toml --locked crash_`
//!
//! Reproduce one crash point (names come from the failure message):
//!   `KURA_CRASH_OP=3 KURA_CRASH_MODE=applied cargo test --manifest-path kura-engine/Cargo.toml --locked crash_s3_gdpr_delete -- --nocapture`
//!
//! `KURA_CRASH_ITERS=<n>` (default 1) makes every workload n times larger (more batches, runs and
//! subjects), so N and the number of crash points grow. `KURA_CRASH_WORKLOAD=<name>` and
//! `KURA_CRASH_BACKEND=s3|local` skip the other tests.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, PutMode, PutOptions, PutPayload};
use ulid::Ulid;

use crate::catalog::Clock;
use crate::crash_harness::{outcomes_for, CrashStore, OpRecord, Outcome};
use crate::dst::FakeClock;
use crate::engine::{Config, Kura};
use crate::local_store::LocalCasStore;
use crate::model::{
    AnnotationInput, DeleteRequest, KuraError, Result, RetentionRequest, SearchCountMode,
    SearchRequest, SearchReturnMode, Span, SpanBatch, SpanId, ThreadId, TraceId,
};
use crate::ref_model::{apply_delete, delete_matches};

const PREFIX: &str = "crash";
const GRACE_SECS: u64 = 30;
const GRACE_MS: i64 = (GRACE_SECS as i64) * 1_000;
const DAY_MS: i64 = 86_400_000;
const PROBE_TRACE: u128 = 999_999;

fn env_usize(name: &str) -> Option<usize> {
    std::env::var(name).ok().and_then(|v| v.trim().parse().ok())
}

fn scale() -> usize {
    env_usize("KURA_CRASH_ITERS").unwrap_or(1).max(1)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Backend {
    S3,
    Local,
}

impl Backend {
    fn name(self) -> &'static str {
        match self {
            Backend::S3 => "s3",
            Backend::Local => "local",
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Workloads and the reference model
// ---------------------------------------------------------------------------------------------

/// A span template; `stamp` fills in the times from the clock when the batch is sent.
fn sp(trace: u128, id: u128, thread: &str, status: &str) -> Span {
    Span {
        trace_id: TraceId(trace),
        span_id: SpanId(id),
        parent_span_id: None,
        thread_id: ThreadId(thread.into()),
        turn_index: 0,
        agent: "crash-agent".into(),
        name: "llm.chat".into(),
        span_type: "llm".into(),
        status: status.into(),
        model: Some("claude-sonnet-4-6".into()),
        provider: Some("anthropic".into()),
        tool_name: None,
        start_time_ms: 0,
        end_time_ms: 0,
        arrival_time_ms: 0,
        input_tokens: 10,
        output_tokens: 5,
        cost_usd: 0.001,
        prompt: Some(format!("crash prompt {id}")),
        completion: Some(format!("crash reply {id}")),
        tool_io_text: None,
        attributes_json: r#"{"crash":true}"#.into(),
    }
}

fn stamp(spans: &[Span], now_ms: i64) -> Vec<Span> {
    spans
        .iter()
        .map(|s| Span { start_time_ms: now_ms, end_time_ms: now_ms + 50, arrival_time_ms: now_ms, ..s.clone() })
        .collect()
}

fn ann(key: &str, trace: Option<u128>, thread: Option<&str>) -> AnnotationInput {
    AnnotationInput {
        trace_id: trace.map(|t| TraceId(t).to_ulid_string()),
        thread_id: thread.map(str::to_string),
        key: key.into(),
        score: Some(0.5),
        source: "evaluator".into(),
        idempotency_key: Some(format!("idem-{key}")),
        ..Default::default()
    }
}

enum Action {
    Ingest(String, Vec<Span>),
    Annotate(AnnotationInput),
    Compact,
    Retention(RetentionRequest),
    Delete(DeleteRequest),
    Gc,
}

enum Setup {
    Act(Action),
    Advance(i64),
    /// An unpublished upload left by some earlier crash, for orphan GC to find.
    PlantOrphan(&'static str, &'static str),
    /// Stop the engine at a quiet moment (no `shutdown()`, so nothing is reclaimed early) and
    /// reopen it, then read everything once. The new engine has cold RAM, so the reads put every
    /// live object (including those the workload will delete) into the NVMe disk cache. The last
    /// `Restart` is also where `--data-dir` cases start from a copy of the setup's data dir.
    Restart,
}

struct Plan {
    name: &'static str,
    retention_days: Option<u32>,
    setup: Vec<Setup>,
    actions: Vec<Action>,
}

fn ingest(tag: impl Into<String>, spans: Vec<Span>) -> Action {
    Action::Ingest(tag.into(), spans)
}

fn plan(name: &'static str, s: usize) -> Plan {
    use Setup::{Act, Advance, PlantOrphan, Restart};
    let n = s as u128;
    let mut setup = Vec::new();
    let mut actions = Vec::new();
    let mut retention_days = None;
    match name {
        "ingest" => {
            setup.push(Act(ingest("base", vec![sp(1, 11, "th-a", "ok"), sp(1, 12, "th-a", "ok")])));
            for k in 1..=n {
                let spans = vec![sp(10 + k, 100 * k + 1, "th-b", "ok"), sp(10 + k, 100 * k + 2, "th-b", "ok"), sp(50 + k, 100 * k + 3, "th-c", "ok")];
                actions.push(ingest(format!("new-{k}"), spans));
            }
        }
        "annotate" => {
            setup.push(Act(ingest("base", vec![sp(1, 11, "th-a", "ok"), sp(2, 21, "th-b", "ok")])));
            for k in 1..=s {
                actions.push(Action::Annotate(ann(&format!("eval-{k}"), Some(1), None)));
                actions.push(Action::Annotate(ann(&format!("thread-eval-{k}"), None, Some("th-b"))));
            }
        }
        "compact" => {
            setup.push(Act(ingest("w0", vec![sp(1, 11, "th-a", "ok"), sp(2, 21, "th-b", "ok")])));
            setup.push(Act(Action::Compact));
            for k in 1..=n + 2 {
                setup.push(Act(ingest(format!("w{k}"), vec![sp(k % 3 + 1, 100 * k, "th-a", "ok"), sp(10 + k, 100 * k + 1, "th-c", "error")])));
            }
            actions.push(Action::Compact);
        }
        "compact_annotations" => {
            setup.push(Act(ingest("base", vec![sp(1, 11, "th-a", "ok"), sp(2, 21, "th-b", "ok")])));
            setup.push(Act(Action::Compact));
            for k in 1..=s + 2 {
                let a = if k % 3 == 0 { ann(&format!("a{k}"), None, Some("th-b")) } else { ann(&format!("a{k}"), Some(1 + k as u128 % 2), None) };
                setup.push(Act(Action::Annotate(a)));
            }
            actions.push(Action::Compact);
        }
        "content_retention" => {
            // Old runs: one rewritten (trace 1 annotated), one rewritten (trace 3 has an error),
            // and `s` dropped outright; one fresh run that must survive untouched.
            setup.push(Act(ingest("old-mixed", vec![sp(1, 11, "th-1", "ok"), sp(2, 21, "th-2", "ok")])));
            setup.push(Act(ingest("old-err", vec![sp(3, 31, "th-3", "error"), sp(3, 32, "th-3", "ok"), sp(4, 41, "th-4", "ok")])));
            for k in 0..n {
                setup.push(Act(ingest(format!("old-drop-{k}"), vec![sp(50 + k, 500 + k, "th-5", "ok")])));
            }
            setup.push(Act(Action::Annotate(ann("keep-me", Some(1), None))));
            setup.push(Advance(2 * DAY_MS));
            setup.push(Act(ingest("fresh", vec![sp(6, 61, "th-6", "ok")])));
            actions.push(Action::Retention(RetentionRequest { retention_days: 1, keep_errors: true, keep_annotated: true }));
        }
        "gdpr_delete" => {
            // Victim trace 1 lives in a compacted run and a WAL run next to bystanders; then a
            // whole thread (`th-x`, trace 3) is erased, taking its thread annotation with it.
            setup.push(Act(ingest("b1", vec![sp(1, 11, "th-v", "ok"), sp(1, 12, "th-v", "ok"), sp(2, 21, "th-o", "ok"), sp(3, 31, "th-x", "ok")])));
            setup.push(Act(ingest("b2", vec![sp(2, 22, "th-o", "ok"), sp(3, 32, "th-x", "ok")])));
            setup.push(Act(Action::Compact));
            for k in 0..n {
                setup.push(Act(ingest(format!("b3-{k}"), vec![sp(1, 13 + 100 * k, "th-v", "ok"), sp(3, 33 + 100 * k, "th-x", "ok")])));
            }
            setup.push(Act(Action::Annotate(ann("ann-v", Some(1), None))));
            setup.push(Act(Action::Annotate(ann("ann-o", Some(2), None))));
            setup.push(Act(Action::Annotate(ann("ann-x-thread", None, Some("th-x")))));
            actions.push(Action::Delete(DeleteRequest { trace_id: Some(TraceId(1).to_ulid_string()), ..Default::default() }));
            actions.push(Action::Delete(DeleteRequest { thread_id: Some("th-x".into()), ..Default::default() }));
        }
        "gc" => {
            // Retention expiry (whole runs), reclaim of runs retired by an old compaction, and
            // orphan GC of unpublished uploads under `runs/` and `annotations/`.
            retention_days = Some(1);
            setup.push(Act(ingest("old1", vec![sp(1, 11, "th-1", "ok"), sp(1, 12, "th-1", "ok")])));
            setup.push(Act(ingest("old2", vec![sp(2, 21, "th-2", "ok")])));
            setup.push(Act(Action::Compact));
            for k in 0..n {
                setup.push(Act(ingest(format!("old-wal-{k}"), vec![sp(30 + k, 300 + k, "th-3", "ok")])));
            }
            setup.push(PlantOrphan("runs", "krun"));
            setup.push(PlantOrphan("annotations", "kannot"));
            setup.push(Advance(2 * DAY_MS));
            setup.push(Act(ingest("fresh", vec![sp(9, 91, "th-9", "ok")])));
            // The restarted writer gives retired runs a fresh grace window; let it run out so the
            // GC under test reclaims the runs the old compaction retired.
            setup.push(Restart);
            setup.push(Advance(GRACE_MS + 5_000));
            actions.push(Action::Gc);
        }
        other => panic!("unknown crash workload {other}"),
    }
    if !setup.iter().any(|st| matches!(st, Restart)) {
        setup.push(Restart);
    }
    Plan { name, retention_days, setup, actions }
}

/// What the store must contain: the reference spans plus annotations by key -> (trace, thread).
#[derive(Clone, Default)]
struct RefState {
    spans: Vec<Span>,
    anns: BTreeMap<String, (Option<u128>, Option<String>)>,
}

/// Content-aware retention as documented: rows older than the cutoff go, unless their trace has
/// an error (`keep_errors`) or their trace or thread carries an annotation (`keep_annotated`).
fn expire(st: &mut RefState, cutoff_ms: i64, keep_errors: bool, keep_annotated: bool) {
    let err: BTreeSet<u128> = st.spans.iter().filter(|s| keep_errors && s.status == "error").map(|s| s.trace_id.0).collect();
    let ann_traces: BTreeSet<u128> = st.anns.values().filter_map(|(t, _)| t.filter(|_| keep_annotated)).collect();
    let ann_threads: BTreeSet<String> = st.anns.values().filter_map(|(_, h)| h.clone().filter(|_| keep_annotated)).collect();
    st.spans.retain(|s| {
        s.arrival_time_ms >= cutoff_ms
            || err.contains(&s.trace_id.0)
            || ann_traces.contains(&s.trace_id.0)
            || ann_threads.contains(&s.thread_id.0)
    });
}

fn apply(st: &mut RefState, a: &Action, now_ms: i64, gc_retention_days: Option<u32>) {
    match a {
        Action::Ingest(_, spans) => st.spans.extend(stamp(spans, now_ms)),
        Action::Annotate(i) => {
            let trace = i.trace_id.as_deref().map(|t| TraceId::parse(t).unwrap().0);
            st.anns.insert(i.key.clone(), (trace, i.thread_id.clone()));
        }
        Action::Compact => {}
        Action::Retention(r) => expire(st, now_ms - i64::from(r.retention_days) * DAY_MS, r.keep_errors, r.keep_annotated),
        Action::Gc => {
            if let Some(d) = gc_retention_days {
                expire(st, now_ms - i64::from(d) * DAY_MS, false, false);
            }
        }
        Action::Delete(r) => {
            let touched: Vec<Span> = st.spans.iter().filter(|s| delete_matches(s, r)).cloned().collect();
            apply_delete(&mut st.spans, r);
            let mut traces: BTreeSet<u128> = touched.iter().map(|s| s.trace_id.0).collect();
            let mut threads: BTreeSet<String> = touched.iter().map(|s| s.thread_id.0.clone()).collect();
            if let Some(t) = r.trace_id.as_deref() {
                traces.insert(TraceId::parse(t).unwrap().0);
            }
            if let Some(h) = r.thread_id.as_deref() {
                threads.insert(h.to_string());
            }
            // Trace-level annotations go with a completely deleted trace; thread-level ones with a
            // completely deleted thread.
            traces.retain(|t| !st.spans.iter().any(|s| s.trace_id.0 == *t));
            threads.retain(|h| !st.spans.iter().any(|s| s.thread_id.0 == *h));
            st.anns.retain(|_, (t, h)| match t {
                Some(t) => !traces.contains(t),
                None => !h.as_ref().is_some_and(|h| threads.contains(h)),
            });
        }
    }
}

async fn run_action(k: &Kura, a: &Action, now_ms: i64) -> Result<()> {
    match a {
        Action::Ingest(tag, spans) => {
            k.ingest(SpanBatch { batch_id: Some(tag.clone()), spans: stamp(spans, now_ms) }).await.map(drop)
        }
        Action::Annotate(i) => k.add_annotations(vec![i.clone()]).await.map(drop),
        Action::Compact => k.compact_all().await.map(drop),
        Action::Retention(r) => k.apply_retention(r).await.map(drop),
        Action::Delete(r) => k.delete_data(r).await.map(drop),
        Action::Gc => k.gc_and_retention().await.map(drop),
    }
}

// ---------------------------------------------------------------------------------------------
// Observation: what queries return, compared field by field with the reference
// ---------------------------------------------------------------------------------------------

#[derive(Default)]
struct Universe {
    traces: BTreeSet<u128>,
    threads: BTreeSet<String>,
}

fn universe(p: &Plan) -> Universe {
    let mut u = Universe::default();
    let setup_actions = p.setup.iter().filter_map(|s| match s {
        Setup::Act(a) => Some(a),
        _ => None,
    });
    for a in setup_actions.chain(p.actions.iter()) {
        if let Action::Ingest(_, spans) = a {
            u.traces.extend(spans.iter().map(|s| s.trace_id.0));
            u.threads.extend(spans.iter().map(|s| s.thread_id.0.clone()));
        }
    }
    u
}

#[derive(Debug, PartialEq, Eq)]
struct Obs {
    search_total: u64,
    search_ids: Vec<u128>,
    traces: BTreeMap<u128, Vec<u128>>,
    threads: BTreeMap<String, Vec<u128>>,
    ann_keys: Vec<String>,
}

fn sorted(mut v: Vec<u128>) -> Vec<u128> {
    v.sort_unstable();
    v
}

fn expected(st: &RefState, u: &Universe) -> Obs {
    let ids = |f: &dyn Fn(&Span) -> bool| sorted(st.spans.iter().filter(|s| f(s)).map(|s| s.span_id.0).collect());
    Obs {
        search_total: st.spans.len() as u64,
        search_ids: ids(&|_| true),
        traces: u.traces.iter().map(|&t| (t, ids(&|s| s.trace_id.0 == t))).collect(),
        threads: u.threads.iter().map(|h| (h.clone(), ids(&|s| s.thread_id.0 == *h))).collect(),
        ann_keys: st.anns.keys().cloned().collect(),
    }
}

async fn observe(k: &Kura, u: &Universe) -> Obs {
    let req = SearchRequest {
        q: String::new(),
        limit: 1_000,
        count: SearchCountMode::Exact,
        group_by: None,
        return_mode: SearchReturnMode::Spans,
    };
    let resp = k.search(&req).await.expect("search");
    let mut traces = BTreeMap::new();
    for &t in &u.traces {
        let rows = k.query_trace(TraceId(t)).await.expect("query_trace");
        traces.insert(t, sorted(rows.iter().map(|r| r.span_id.0).collect()));
    }
    let mut threads = BTreeMap::new();
    for h in &u.threads {
        let rows = k.query_thread(&ThreadId(h.clone())).await.expect("query_thread");
        threads.insert(h.clone(), sorted(rows.iter().map(|r| r.span_id.0).collect()));
    }
    let mut ann_keys: Vec<String> = k.list_annotations(None, None, None).await.expect("annotations").into_iter().map(|a| a.key).collect();
    ann_keys.sort();
    Obs {
        search_total: resp.total_matches,
        search_ids: sorted(resp.hits.iter().map(|h| SpanId::parse(&h.span_id).unwrap().0).collect()),
        traces,
        threads,
        ann_keys,
    }
}

// ---------------------------------------------------------------------------------------------
// Storage-level checks
// ---------------------------------------------------------------------------------------------

/// Every object key under `runs/` and `annotations/`.
async fn stored_keys(store: &Arc<dyn ObjectStore>) -> BTreeSet<String> {
    use futures::TryStreamExt;
    let metas: Vec<_> = store.list(Some(&ObjPath::from(PREFIX))).try_collect().await.expect("list store");
    metas
        .into_iter()
        .map(|m| m.location.to_string())
        .filter(|k| k.starts_with(&format!("{PREFIX}/runs/")) || k.starts_with(&format!("{PREFIX}/annotations/")))
        .collect()
}

fn referenced_keys(k: &Kura) -> BTreeSet<String> {
    let m = k.pin_manifest();
    m.live_runs.iter().map(|r| r.object_key.clone()).chain(m.annotation_runs.iter().map(|a| a.object_key.clone())).collect()
}

fn files_in(dir: &Path) -> usize {
    std::fs::read_dir(dir).map_or(0, |rd| rd.flatten().count())
}

/// The object-key tags (first 16 hex chars of blake3(key), as `DiskRangeCache` names its files)
/// of every cached range on disk.
fn disk_cache_tags(dir: &Path) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for shard in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        if shard.file_name() == "tmp" || !shard.path().is_dir() {
            continue;
        }
        for f in std::fs::read_dir(shard.path()).into_iter().flatten().flatten() {
            let p = f.path();
            if p.extension().and_then(|e| e.to_str()) == Some("rng") {
                let stem = p.file_stem().and_then(|s| s.to_str()).unwrap_or_default();
                out.insert(stem.split('_').next().unwrap_or_default().to_string());
            }
        }
    }
    out
}

fn key_tag(key: &str) -> String {
    blake3::hash(key.as_bytes()).to_hex().as_str()[..16].to_string()
}

fn config(retention_days: Option<u32>, disk_cache_dir: Option<PathBuf>) -> Config {
    let base = Config::default();
    Config {
        s3: crate::store::S3Config { prefix: PREFIX.into(), ..base.s3.clone() },
        cache_max_bytes: 8 * 1024 * 1024,
        wal_zstd_level: 1,
        compact_zstd_level: 1,
        // Tiny batches so one `compact_all` commits several times (crash points between batches).
        compact_batch_max_rows: 4,
        max_spans_per_compacted_run: 4,
        auto_compact_wal_runs: 0,
        auto_compact_wal_rows: 0,
        retention_days,
        orphan_gc_grace_secs: 0,
        retired_deletion_grace_secs: GRACE_SECS,
        disk_cache_dir,
        disk_cache_max_bytes: 64 * 1024 * 1024,
        ..base
    }
}

/// Reopen `--data-dir` after the crash. The dead engine's last tasks may take a moment to drop
/// their handles; a killed process releases `.kura.lock` at once, so wait for that, nothing else.
async fn open_local_after_crash(root: &Path, ctx: &str) -> LocalCasStore {
    for _ in 0..500 {
        match LocalCasStore::open(root.to_path_buf(), false) {
            Ok(s) => return s,
            Err(KuraError::ManifestConflict(_)) => tokio::time::sleep(Duration::from_millis(10)).await,
            Err(e) => panic!("{ctx} reopen --data-dir failed: {e}"),
        }
    }
    panic!("{ctx} .kura.lock still held 5s after the crashed engine was dropped");
}

// ---------------------------------------------------------------------------------------------
// One run: setup, (crash at write i), reopen, check everything
// ---------------------------------------------------------------------------------------------

fn start_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64 + 2_000
}

struct Opener {
    cfg: Config,
    store: Arc<CrashStore>,
    clock: Arc<FakeClock>,
}

impl Opener {
    async fn open(&self) -> Kura {
        Kura::open_with_store_and_clock(self.cfg.clone(), self.store.clone(), self.clock.clone()).await.unwrap()
    }
}

fn last_restart(p: &Plan) -> usize {
    p.setup.iter().rposition(|s| matches!(s, Setup::Restart)).expect("every plan has a Restart")
}

async fn run_steps(steps: &[Setup], engine: &mut Kura, model: &mut RefState, opener: &Opener, ctx: &str, u: &Universe) {
    let days = opener.cfg.retention_days;
    for step in steps {
        match step {
            Setup::Act(a) => {
                let now = opener.clock.now_ms();
                run_action(engine, a, now).await.unwrap_or_else(|e| panic!("{ctx} setup failed: {e}"));
                apply(model, a, now, days);
            }
            Setup::Advance(ms) => opener.clock.advance_ms(*ms),
            Setup::PlantOrphan(dir, ext) => {
                let key = ObjPath::from(format!("{PREFIX}/{dir}/{}.{ext}", Ulid::new()));
                let opts = PutOptions { mode: PutMode::Create, ..Default::default() };
                opener.store.put_opts(&key, PutPayload::from_static(b"unpublished upload"), opts).await.unwrap();
            }
            Setup::Restart => {
                *engine = opener.open().await;
                assert_eq!(observe(engine, u).await, expected(model, u), "{ctx} state differs after restart");
            }
        }
    }
}

/// The `--data-dir` as the setup (up to its last `Restart`) left it. Every `--data-dir` case
/// starts from a copy instead of replaying the setup's ~20 fsync'd writes.
struct Template {
    _tmp: tempfile::TempDir,
    data_dir: PathBuf,
    clock_ms: i64,
    made_at_ms: i64,
    model: RefState,
}

async fn local_template(p: &Plan) -> Template {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let local = Arc::new(LocalCasStore::open(data_dir.clone(), false).unwrap());
    let opener = Opener {
        cfg: config(p.retention_days, None),
        store: CrashStore::new(local, Some(data_dir.clone())),
        clock: Arc::new(FakeClock::new(start_ms())),
    };
    let mut engine = opener.open().await;
    let mut model = RefState::default();
    let ctx = format!("[crash workload={} backend=local template]", p.name);
    run_steps(&p.setup[..last_restart(p)], &mut engine, &mut model, &opener, &ctx, &universe(p)).await;
    drop(engine);
    Template { _tmp: tmp, data_dir, clock_ms: opener.clock.now_ms(), made_at_ms: start_ms(), model }
}

async fn run_case(p: &Plan, backend: Backend, tpl: Option<&Template>, crash: Option<(usize, Outcome, OpRecord)>, n_ops: usize) -> Vec<OpRecord> {
    let ctx = match &crash {
        None => format!("[crash workload={} backend={} clean run]", p.name, backend.name()),
        Some((i, o, rec)) => format!(
            "[crash workload={} backend={} op={i}/{n_ops} ({}) outcome={}] reproduce: KURA_CRASH_OP={i} KURA_CRASH_MODE={} cargo test --locked crash_{}_{} -- --nocapture",
            p.name,
            backend.name(),
            rec.class(),
            o.name(),
            o.name(),
            backend.name(),
            p.name
        ),
    };
    let tmp = tempfile::tempdir().unwrap();
    let data_root = tmp.path().join("data");
    let cache_dir = tmp.path().join("nvme");
    let frozen_cache = tmp.path().join("nvme-at-crash");
    let mem = Arc::new(InMemory::new());
    let s3_cache = (backend == Backend::S3).then(|| cache_dir.clone());
    let days = p.retention_days;
    let u = universe(p);
    let restart = last_restart(p);

    let (crash_store, clock, mut model) = match backend {
        Backend::S3 => {
            let opener = Opener {
                cfg: config(days, s3_cache.clone()),
                store: CrashStore::new(mem.clone(), None),
                clock: Arc::new(FakeClock::new(start_ms())),
            };
            let mut engine = opener.open().await;
            let mut model = RefState::default();
            run_steps(&p.setup[..restart], &mut engine, &mut model, &opener, &ctx, &u).await;
            (opener.store, opener.clock, model)
        }
        Backend::Local => {
            let t = tpl.expect("--data-dir cases start from a template");
            crate::crash_harness::copy_dir_all(&t.data_dir, &data_root).unwrap();
            let local = Arc::new(LocalCasStore::open(data_root.clone(), false).unwrap());
            // Move the fake clock on by the real time since the template was made, so ULIDs minted
            // now (fresh uploads) never look newer than the engine's clock to orphan GC.
            let clock = Arc::new(FakeClock::new(t.clock_ms + (start_ms() - t.made_at_ms)));
            (CrashStore::new(local, Some(data_root.clone())), clock, t.model.clone())
        }
    };
    // The last `Restart`: reopen, then run whatever setup follows it.
    let opener = Opener { cfg: config(days, s3_cache), store: crash_store.clone(), clock: clock.clone() };
    let mut engine = opener.open().await;
    run_steps(&p.setup[restart + 1..], &mut engine, &mut model, &opener, &ctx, &u).await;
    drop(opener);
    // Sanity before the crash; in S3 mode the restart has put the live objects on NVMe.
    assert_eq!(observe(&engine, &u).await, expected(&model, &u), "{ctx} setup state differs from reference");
    if backend == Backend::S3 {
        assert!(!disk_cache_tags(&cache_dir).is_empty(), "{ctx} disk cache was not warmed");
    }

    if let Some((i, o, rec)) = &crash {
        crash_store.set_crash(*i, *o, rec.class());
        if backend == Backend::S3 {
            crash_store.freeze_dir_on_crash(cache_dir.clone(), frozen_cache.clone());
        }
    }
    crash_store.arm();
    let now = clock.now_ms();
    let mut acked = model.clone();
    let mut unacked: Option<RefState> = None;
    // Objects an acknowledged GDPR delete took out of CURRENT: their bytes must leave the cache.
    let mut erased: BTreeSet<String> = BTreeSet::new();
    for a in &p.actions {
        let before = referenced_keys(&engine);
        match run_action(&engine, a, now).await {
            Ok(()) => {
                apply(&mut acked, a, now, days);
                if matches!(a, Action::Delete(_)) {
                    erased.extend(before.difference(&referenced_keys(&engine)).cloned());
                }
            }
            Err(e) => {
                assert!(crash.is_some(), "{ctx} workload failed without a crash: {e}");
                let mut alt = acked.clone();
                apply(&mut alt, a, now, days);
                unacked = Some(alt);
                break;
            }
        }
        if crash_store.crashed() {
            break;
        }
    }
    let ops = crash_store.ops();
    if let Some((i, _, _)) = &crash {
        assert!(crash_store.crashed(), "{ctx} only {} writes happened; crash point {i} never reached", ops.len());
    }
    // SIGKILL: no shutdown(), no cleanup. Drop every handle on the dead engine's store.
    drop(engine);
    drop(crash_store);

    let reopen_store: Arc<dyn ObjectStore> = match backend {
        Backend::S3 => mem.clone(),
        Backend::Local => {
            let tmp_dir = data_root.join(".tmp");
            if crash.as_ref().is_some_and(|(_, o, _)| o.leaves_tmp()) {
                assert!(files_in(&tmp_dir) > 0, "{ctx} harness did not leave the temp file behind");
            }
            let store = open_local_after_crash(&data_root, &ctx).await;
            assert_eq!(files_in(&tmp_dir), 0, "{ctx} reopen did not sweep leftover temp files");
            Arc::new(store)
        }
    };
    let reopen_cache = match backend {
        Backend::S3 if crash.is_some() => Some(frozen_cache.clone()),
        Backend::S3 => Some(cache_dir.clone()),
        Backend::Local => None,
    };
    let engine = Kura::open_with_store_and_clock(config(None, reopen_cache.clone()), reopen_store.clone(), clock.clone())
        .await
        .unwrap_or_else(|e| panic!("{ctx} reopen failed: {e}"));

    // 1. Every object CURRENT lists exists.
    let keys = stored_keys(&reopen_store).await;
    for k in referenced_keys(&engine) {
        assert!(keys.contains(&k), "{ctx} DANGLING CURRENT REF after reopen: {k}");
    }
    // 2. Acknowledged state, or acknowledged state plus the unacknowledged call fully applied.
    let got = observe(&engine, &u).await;
    let want = expected(&acked, &u);
    let alt = unacked.as_ref().map(|st| expected(st, &u));
    assert!(
        got == want || alt.as_ref() == Some(&got),
        "{ctx} reopened state is neither the acknowledged state nor that plus the unacknowledged call\n got: {got:?}\n acked: {want:?}\n with unacked call: {alt:?}"
    );
    let survived = if got == want { acked } else { unacked.unwrap() };
    if let Some(dir) = &reopen_cache {
        let erased_tags: BTreeSet<String> = erased.iter().map(|k| key_tag(k)).collect();
        let left: Vec<String> = disk_cache_tags(dir).intersection(&erased_tags).cloned().collect();
        assert!(left.is_empty(), "{ctx} NVMe cache still holds ranges of GDPR-erased objects (tags {left:?})");
    }

    // 3. GC after both grace windows removes every leftover and nothing live.
    clock.advance_ms(GRACE_MS + 5_000);
    engine.gc_and_retention().await.unwrap_or_else(|e| panic!("{ctx} GC after reopen failed: {e}"));
    engine.reclaim_retired_now().await;
    let referenced = referenced_keys(&engine);
    assert_eq!(stored_keys(&reopen_store).await, referenced, "{ctx} after GC, storage != objects CURRENT references");
    assert_eq!(observe(&engine, &u).await, expected(&survived, &u), "{ctx} GC after reopen changed query results");
    if let Some(dir) = &reopen_cache {
        let live_tags: BTreeSet<String> = referenced.iter().map(|k| key_tag(k)).collect();
        let stale: Vec<String> = disk_cache_tags(dir).difference(&live_tags).cloned().collect();
        assert!(stale.is_empty(), "{ctx} disk cache still holds ranges of unreferenced objects (tags {stale:?})");
    }

    // 4. The reopened writer still commits.
    let probe = sp(PROBE_TRACE, PROBE_TRACE, "probe", "ok");
    engine.ingest(SpanBatch { batch_id: Some("probe".into()), spans: stamp(&[probe], clock.now_ms()) }).await
        .unwrap_or_else(|e| panic!("{ctx} writer wedged after reopen: {e}"));
    assert_eq!(engine.query_trace(TraceId(PROBE_TRACE)).await.unwrap().len(), 1, "{ctx} probe not readable");
    engine.shutdown().await;
    ops
}

async fn crash_every_write(name: &'static str, backend: Backend) {
    if std::env::var("KURA_CRASH_WORKLOAD").is_ok_and(|w| w.trim() != name)
        || std::env::var("KURA_CRASH_BACKEND").is_ok_and(|b| b.trim() != backend.name())
    {
        return;
    }
    let only_op = env_usize("KURA_CRASH_OP");
    let only_mode = std::env::var("KURA_CRASH_MODE").ok();
    let p = plan(name, scale());
    let tpl = match backend {
        Backend::Local => Some(local_template(&p).await),
        Backend::S3 => None,
    };
    let ops = run_case(&p, backend, tpl.as_ref(), None, 0).await;
    assert!(!ops.is_empty(), "workload {name} made no storage writes");
    let mut cases = Vec::new();
    for (idx, rec) in ops.iter().enumerate() {
        let i = idx + 1;
        if only_op.is_some_and(|o| o != i) {
            continue;
        }
        for o in outcomes_for(rec.kind, backend == Backend::Local) {
            if only_mode.as_deref().is_none_or(|m| m.trim() == o.name()) {
                cases.push((i, o, rec.clone()));
            }
        }
    }
    let points = cases.len();
    // Every case has its own store, disk cache and engine, so they can overlap: `--data-dir`
    // cases spend most of their time in fsync. Four at a time keeps the laptop responsive.
    futures::stream::iter(cases.into_iter().map(|c| run_case(&p, backend, tpl.as_ref(), Some(c), ops.len())))
        .buffer_unordered(4)
        .collect::<Vec<_>>()
        .await;
    if only_op.is_none() && only_mode.is_none() {
        assert!(points >= 2 * ops.len(), "{name}: fewer than two crash states per write");
    }
    let classes: Vec<String> = ops.iter().map(OpRecord::class).collect();
    eprintln!("[crash] workload={name} backend={} writes={} crash_points={points}: {classes:?}", backend.name(), ops.len());
}

macro_rules! crash_suite {
    ($($s3:ident, $local:ident => $name:literal;)*) => {$(
        #[tokio::test]
        async fn $s3() {
            crash_every_write($name, Backend::S3).await;
        }

        #[tokio::test]
        async fn $local() {
            crash_every_write($name, Backend::Local).await;
        }
    )*};
}

crash_suite! {
    crash_s3_ingest, crash_local_ingest => "ingest";
    crash_s3_annotate, crash_local_annotate => "annotate";
    crash_s3_compact, crash_local_compact => "compact";
    crash_s3_compact_annotations, crash_local_compact_annotations => "compact_annotations";
    crash_s3_content_retention, crash_local_content_retention => "content_retention";
    crash_s3_gdpr_delete, crash_local_gdpr_delete => "gdpr_delete";
    crash_s3_gc, crash_local_gc => "gc";
}
