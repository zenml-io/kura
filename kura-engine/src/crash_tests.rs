//! Crash after every single storage write, for seven workloads, in S3 mode and `--data-dir` mode.
//!
//! For each workload the suite runs it once on a fresh store and counts its N mutating storage
//! calls (`put_if_absent`, `put_if_match` on `CURRENT`, `delete`). Then for every i in 1..=N and
//! every crash state that write can leave (`crash_harness::outcomes_for`), it replays the
//! workload from scratch (`--data-dir`: from a copy of the data dir its setup left), kills the
//! writer at write i without any cleanup, reopens a fresh `Kura` on what is left in storage
//! (and, in S3 mode, on the NVMe disk cache exactly as it was at the moment of death) and checks
//! against a plain in-memory reference (`crash_checks.rs`):
//!
//! 1. every object listed in `CURRENT` (`live_runs`, `annotation_runs`) exists;
//! 2. queries (search count and hits, every trace and thread with every span field, every
//!    annotation field) return exactly the acknowledged state if `CURRENT` did not move during
//!    the interrupted call, or exactly that state plus the call fully applied if it did;
//!    `CURRENT` holds one row per reference span (no publication kept both its inputs and their
//!    replacement); every compaction publication kept its inputs or installed all its outputs;
//! 3. after a GDPR delete committed, the run range API refuses every run it revoked even though
//!    the frozen NVMe cache may still hold its bytes, and no NVMe cache file holds bytes of an
//!    object an acknowledged GDPR delete erased;
//! 4. every live `CURRENT` reference, and every grace-retained run the range API still serves,
//!    exists before GC; after GC (grace windows elapsed) every live reference is still there,
//!    storage holds exactly the objects `CURRENT` references, queries are unchanged,
//!    `<data-dir>/.tmp` is empty, and the disk cache holds no bytes of unreferenced objects;
//! 5. the reopened writer is not wedged: a new ingest commits and reads back.
//!
//!   `CARGO_BUILD_JOBS=6 cargo test --manifest-path kura-engine/Cargo.toml --locked crash_`
//!
//! Reproduce one crash point (the failure message prints this command):
//!   `KURA_CRASH_ITERS=1 KURA_CRASH_OP=3 KURA_CRASH_MODE=applied cargo test --manifest-path kura-engine/Cargo.toml --locked crash_s3_gdpr_delete -- --nocapture`
//!
//! `KURA_CRASH_ITERS=<n>` (default 1) makes every workload larger (more batches, runs and
//! subjects), so N and the number of crash points grow. `KURA_CRASH_WORKLOAD=<name>` and
//! `KURA_CRASH_BACKEND=s3|local` skip the other tests. Bad values, `KURA_CRASH_OP=0`, and filters
//! that select no crash point fail the test instead of passing silently.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, PutMode, PutOptions, PutPayload};
use ulid::Ulid;

use crate::catalog::Clock;
use crate::crash_checks::{
    census, check_compaction_atomic, check_revoked_ranges, check_row_accounting, check_search_hits,
    disk_cache_tags, expected, files_in, key_tag, observe, referenced_keys, serveable_retired,
    stored_keys, warm_run_ranges, RefAnn, RefState, Universe, PREFIX,
};
use crate::crash_harness::{outcomes_for, CrashStore, OpRecord, Outcome};
use crate::dst::FakeClock;
use crate::engine::{Config, Kura};
use crate::local_store::LocalCasStore;
use crate::model::{
    AnnotationInput, DeleteRequest, KuraError, Result, RetentionRequest, Span, SpanBatch, SpanId,
    ThreadId, TraceId,
};
use crate::ref_model::{apply_delete, delete_matches};

const WORKLOADS: [&str; 7] = ["ingest", "annotate", "compact", "compact_annotations", "content_retention", "gdpr_delete", "gc"];
const GRACE_SECS: u64 = 30;
const GRACE_MS: i64 = (GRACE_SECS as i64) * 1_000;
const DAY_MS: i64 = 86_400_000;
const PROBE_TRACE: u128 = 999_999;

/// A numeric env var; set but not a whole number fails loudly instead of being ignored.
fn env_num(name: &str) -> Option<usize> {
    let v = std::env::var(name).ok()?;
    Some(v.trim().parse().unwrap_or_else(|_| panic!("{name}={v:?} is not a whole number")))
}

fn scale() -> usize {
    let n = env_num("KURA_CRASH_ITERS").unwrap_or(1);
    assert!(n >= 1, "KURA_CRASH_ITERS must be at least 1");
    n
}

fn env_choice(name: &str, allowed: &[&str]) -> Option<String> {
    let v = std::env::var(name).ok()?.trim().to_string();
    assert!(allowed.contains(&v.as_str()), "{name}={v:?} is not one of {allowed:?}");
    Some(v)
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
        model: Some("test-model".into()),
        provider: Some("test-provider".into()),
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
        feed_ms: None,
    }
}

fn stamp(spans: &[Span], now_ms: i64) -> Vec<Span> {
    spans
        .iter()
        .map(|s| Span { start_time_ms: now_ms, end_time_ms: now_ms + 50, arrival_time_ms: now_ms, ..s.clone() })
        .collect()
}

/// An annotation whose score, label and comment all differ per key, so a mix-up shows.
fn ann(key: &str, trace: Option<u128>, thread: Option<&str>) -> AnnotationInput {
    let n = key.bytes().map(u32::from).sum::<u32>();
    AnnotationInput {
        trace_id: trace.map(|t| TraceId(t).to_ulid_string()),
        thread_id: thread.map(str::to_string),
        key: key.into(),
        score: Some(f64::from(n % 97) / 8.0),
        label: Some(format!("label-{key}")),
        comment: Some(format!("comment on {key}")),
        source: if n % 2 == 0 { "evaluator".into() } else { "human".into() },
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
            for k in 1..=2 * n + 1 {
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

/// Content-aware retention as documented: rows older than the cutoff go, unless their trace has
/// an error (`keep_errors`) or their trace or thread carries an annotation (`keep_annotated`).
fn expire(st: &mut RefState, cutoff_ms: i64, keep_errors: bool, keep_annotated: bool) {
    let err: BTreeSet<u128> = st.spans.iter().filter(|s| keep_errors && s.status == "error").map(|s| s.trace_id.0).collect();
    let ann_traces: BTreeSet<u128> = st.anns.values().filter_map(|a| a.trace.filter(|_| keep_annotated)).collect();
    let ann_threads: BTreeSet<String> = st.anns.values().filter_map(|a| a.thread.clone().filter(|_| keep_annotated)).collect();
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
            let a = RefAnn { trace, thread: i.thread_id.clone(), score: i.score, label: i.label.clone(), comment: i.comment.clone(), source: i.source.clone() };
            st.anns.insert(i.key.clone(), a);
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
            st.anns.retain(|_, a| match a.trace {
                Some(t) => !traces.contains(&t),
                None => !a.thread.as_ref().is_some_and(|h| threads.contains(h)),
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
// Engine config and reopen
// ---------------------------------------------------------------------------------------------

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
        store: CrashStore::local(local),
        clock: Arc::new(FakeClock::new(start_ms())),
    };
    let mut engine = opener.open().await;
    let mut model = RefState::default();
    let ctx = format!("[crash workload={} backend=local template]", p.name);
    run_steps(&p.setup[..last_restart(p)], &mut engine, &mut model, &opener, &ctx, &universe(p)).await;
    drop(engine);
    Template { _tmp: tmp, data_dir, clock_ms: opener.clock.now_ms(), made_at_ms: start_ms(), model }
}

/// How the action the crash interrupted ended, from the reference's point of view.
struct Interrupted {
    /// The acknowledged state plus the interrupted call fully applied.
    applied: RefState,
    /// A `CURRENT` CAS landed during the call, so its effect must be visible after the reopen.
    current_moved: bool,
    delete: bool,
}

async fn run_case(p: &Plan, backend: Backend, tpl: Option<&Template>, crash: Option<(usize, Outcome, OpRecord)>, n_ops: usize) -> Vec<OpRecord> {
    let ctx = match &crash {
        None => format!("[crash workload={} backend={} clean run]", p.name, backend.name()),
        Some((i, o, rec)) => format!(
            "[crash workload={name} backend={b} op={i}/{n_ops} ({class}) outcome={o}] reproduce: KURA_CRASH_ITERS={iters} KURA_CRASH_OP={i} KURA_CRASH_MODE={o} cargo test --manifest-path kura-engine/Cargo.toml --locked crash_{b}_{name} -- --nocapture",
            name = p.name,
            b = backend.name(),
            class = rec.class(),
            o = o.name(),
            iters = scale(),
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
                store: CrashStore::s3(mem.clone()),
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
            (CrashStore::local(local), clock, t.model.clone())
        }
    };
    // The last `Restart`: reopen, then run whatever setup follows it.
    let opener = Opener { cfg: config(days, s3_cache), store: crash_store.clone(), clock: clock.clone() };
    let mut engine = opener.open().await;
    run_steps(&p.setup[restart + 1..], &mut engine, &mut model, &opener, &ctx, &u).await;
    drop(opener);
    // Sanity before the crash; in S3 mode the restart has put the live objects on NVMe.
    assert_eq!(observe(&engine, &u).await, expected(&model, &u), "{ctx} setup state differs from reference");
    // GDPR workloads read a range of every live run first, so the cache holds bytes of the runs
    // the delete will revoke.
    let has_delete = p.actions.iter().any(|a| matches!(a, Action::Delete(_)));
    let pre_live = if has_delete { warm_run_ranges(&engine, &ctx).await } else { BTreeSet::new() };
    if backend == Backend::S3 {
        assert!(!disk_cache_tags(&cache_dir).is_empty(), "{ctx} disk cache was not warmed");
    }
    let pre_census = census(&engine);

    if let Some((i, o, rec)) = &crash {
        crash_store.set_crash(*i, *o, rec.class());
        if backend == Backend::S3 {
            crash_store.freeze_dir_on_crash(cache_dir.clone(), frozen_cache.clone());
        }
    }
    crash_store.arm();
    let now = clock.now_ms();
    let mut acked = model.clone();
    let mut interrupted: Option<Interrupted> = None;
    let mut acked_delete = false;
    // Objects an acknowledged GDPR delete took out of CURRENT: their bytes must leave the cache.
    let mut erased: BTreeSet<String> = BTreeSet::new();
    for a in &p.actions {
        let before = referenced_keys(&engine);
        let updates_before = crash_store.updates_landed();
        let res = run_action(&engine, a, now).await;
        // A call during which the store died is unacknowledged even if the engine returned
        // `Ok` (e.g. `delete_data` swallowing a failed best-effort purge after its commit).
        if res.is_ok() && !crash_store.crashed() {
            apply(&mut acked, a, now, days);
            if matches!(a, Action::Delete(_)) {
                acked_delete = true;
                erased.extend(before.difference(&referenced_keys(&engine)).cloned());
            }
            continue;
        }
        assert!(crash.is_some() && crash_store.crashed(), "{ctx} workload failed without a crash: {:?}", res.err());
        let mut applied = acked.clone();
        apply(&mut applied, a, now, days);
        let current_moved = crash_store.updates_landed() > updates_before;
        interrupted = Some(Interrupted { applied, current_moved, delete: matches!(a, Action::Delete(_)) });
        break;
    }
    let ops = crash_store.ops();
    if let Some((i, _, _)) = &crash {
        assert!(crash_store.crashed(), "{ctx} only {} writes happened; crash point {i} never reached", ops.len());
    }
    let harness_errors = crash_store.errors();
    assert!(harness_errors.is_empty(), "{ctx} the harness could not build the crash state: {harness_errors:?}");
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
    let live_refs = referenced_keys(&engine);
    for k in &live_refs {
        assert!(keys.contains(k), "{ctx} DANGLING CURRENT REF after reopen: {k}");
    }
    // 2. Exactly the acknowledged state, plus the interrupted call iff CURRENT moved during it.
    let delete_committed = acked_delete || interrupted.as_ref().is_some_and(|i| i.delete && i.current_moved);
    let (survived, which) = match interrupted {
        Some(Interrupted { applied, current_moved: true, .. }) => (applied, "acknowledged state plus the interrupted call (CURRENT moved during it)"),
        Some(_) => (acked, "acknowledged state (CURRENT did not move during the interrupted call)"),
        None => (acked, "acknowledged state"),
    };
    let got = observe(&engine, &u).await;
    let want = expected(&survived, &u);
    assert!(got == want, "{ctx} reopened state is not the {which}\n got: {got:?}\n want: {want:?}");
    check_search_hits(&engine, &survived, &ctx).await;
    let post_census = census(&engine);
    check_row_accounting(&post_census, &survived, &ctx);
    if p.actions.iter().all(|a| matches!(a, Action::Compact)) {
        check_compaction_atomic(&pre_census, &post_census, &ctx);
    }
    // 3. A committed GDPR delete is enforced by the range API before any GC runs.
    if delete_committed {
        check_revoked_ranges(&engine, &pre_live, &ctx).await;
    }
    if let Some(dir) = &reopen_cache {
        let erased_tags: BTreeSet<String> = erased.iter().map(|k| key_tag(k)).collect();
        let left: Vec<String> = disk_cache_tags(dir).intersection(&erased_tags).cloned().collect();
        assert!(left.is_empty(), "{ctx} NVMe cache still holds ranges of GDPR-erased objects (tags {left:?})");
    }

    // 4. Live references (and grace-retained runs the range API serves) exist before GC; GC after
    // both grace windows removes every leftover and nothing live.
    // A retired run the range API advertises is served from its object while that exists. Kura
    // deletes reclaimed retired objects before a later commit prunes them from
    // `CURRENT.retired_runs` (and `reclaim_revoked_immediately` purges retired copies after a
    // GDPR delete without pruning them), so a reopen can advertise a run whose object is gone;
    // the range API must then serve no bytes of it, stale NVMe cache files included.
    for (id, key) in serveable_retired(&engine) {
        let got = engine.read_run_range(&id, 0, 1).await;
        if keys.contains(&key) {
            let got = got.unwrap_or_else(|e| panic!("{ctx} range read of retired run {id}: {e}"));
            assert!(got.is_some(), "{ctx} retired run {id} vanished from the range API before GC");
        } else {
            assert!(!matches!(got, Ok(Some(_))), "{ctx} range API serves bytes of retired run {id} whose object is gone");
        }
    }
    clock.advance_ms(GRACE_MS + 5_000);
    engine.gc_and_retention().await.unwrap_or_else(|e| panic!("{ctx} GC after reopen failed: {e}"));
    engine.reclaim_retired_now().await;
    let referenced = referenced_keys(&engine);
    let stored = stored_keys(&reopen_store).await;
    for k in &live_refs {
        assert!(referenced.contains(k) && stored.contains(k), "{ctx} GC after reopen dropped live reference {k}");
    }
    assert_eq!(stored, referenced, "{ctx} after GC, storage != objects CURRENT references");
    assert_eq!(observe(&engine, &u).await, want, "{ctx} GC after reopen changed query results");
    if let Some(dir) = &reopen_cache {
        let live_tags: BTreeSet<String> = referenced.iter().map(|k| key_tag(k)).collect();
        let stale: Vec<String> = disk_cache_tags(dir).difference(&live_tags).cloned().collect();
        assert!(stale.is_empty(), "{ctx} disk cache still holds ranges of unreferenced objects (tags {stale:?})");
    }

    // 5. The reopened writer still commits.
    let probe = sp(PROBE_TRACE, PROBE_TRACE, "probe", "ok");
    engine.ingest(SpanBatch { batch_id: Some("probe".into()), spans: stamp(&[probe], clock.now_ms()) }).await
        .unwrap_or_else(|e| panic!("{ctx} writer wedged after reopen: {e}"));
    assert_eq!(engine.query_trace(TraceId(PROBE_TRACE)).await.unwrap().len(), 1, "{ctx} probe not readable");
    engine.shutdown().await;
    ops
}

async fn crash_every_write(name: &'static str, backend: Backend) {
    let only_workload = env_choice("KURA_CRASH_WORKLOAD", &WORKLOADS);
    let only_backend = env_choice("KURA_CRASH_BACKEND", &["s3", "local"]);
    let only_op = env_num("KURA_CRASH_OP");
    assert_ne!(only_op, Some(0), "KURA_CRASH_OP counts writes from 1");
    let modes: Vec<&str> = Outcome::ALL.iter().map(|o| o.name()).collect();
    let only_mode = env_choice("KURA_CRASH_MODE", &modes).map(|m| Outcome::parse(&m).unwrap());
    let iters = scale();
    if only_workload.is_some_and(|w| w != name) || only_backend.is_some_and(|b| b != backend.name()) {
        return;
    }
    let p = plan(name, iters);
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
            if only_mode.is_none_or(|m| m == o) {
                cases.push((i, o, rec.clone()));
            }
        }
    }
    let points = cases.len();
    assert!(
        points > 0,
        "KURA_CRASH_OP={only_op:?} KURA_CRASH_MODE={only_mode:?} select no crash point: workload {name} ({}) has {} writes",
        backend.name(),
        ops.len()
    );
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
    eprintln!("[crash] workload={name} backend={} iters={iters} writes={} crash_points={points}: {classes:?}", backend.name(), ops.len());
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
