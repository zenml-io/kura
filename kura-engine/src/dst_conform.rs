//! `everystate conform` trace exporters for `formal/KuraManifestProtocol.tla`.
//!
//! Each scenario drives the real `Kura` + `Catalog` code over `FaultyCasStore` deterministically
//! and records, after each step, the spec variables it can observe (object store, `CURRENT`,
//! writer views, replica view, ghost history). `everystate conform` then checks that the
//! recorded run is a behaviour of the spec. Two scenarios, two traces:
//!   - `dst_export_conform_trace` (`$KURA_DST_TRACE`, `KuraManifestProtocol.conform.cfg`):
//!     annotations, compaction, GDPR delete, takeover, retention, GC, zero-match delete.
//!   - `dst_export_conform_trace_pin_gc` (`$KURA_DST_TRACE_PIN_GC`,
//!     `KuraManifestProtocol.conform_pin_gc.cfg`): the original scenario, an active writer's
//!     reader pin and replica grace across takeover, and the fenced writer's WAL orphan swept by GC.
//!
//!   `KURA_DST_TRACE=/tmp/kura_dst_trace.jsonl KURA_DST_TRACE_PIN_GC=/tmp/kura_dst_trace_pin_gc.jsonl cargo test --manifest-path kura-engine/Cargo.toml --locked dst_export_conform_trace`
//!   `everystate conform -config formal/KuraManifestProtocol.conform.cfg -hidden 4 -trace /tmp/kura_dst_trace.jsonl formal/KuraManifestProtocol.tla`
//!   `everystate conform -config formal/KuraManifestProtocol.conform_pin_gc.cfg -hidden 4 -trace /tmp/kura_dst_trace_pin_gc.jsonl formal/KuraManifestProtocol.tla`
//!
//! Every run and annotation ID the tracer observes must map to a spec symbol: an unknown ID
//! panics instead of being dropped from the trace, so a trace can never pass conform by omission.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::catalog::{Clock, Manifest};
use crate::dst::{dst_config, make_dst_span, FakeClock, FaultAction, FaultyCasStore, GRACE_MS};
use crate::engine::Kura;
use crate::model::{
    AnnotationInput, DeleteRequest, RetentionRequest, SpanBatch, TraceId,
};
use crate::run::RunKind;

/// Spec ghost variables the scenario knows from the API results it received.
#[derive(Default)]
struct Ghosts {
    acked_payloads: BTreeSet<&'static str>,
    expired_payloads: BTreeSet<&'static str>,
    acked_anns: BTreeSet<&'static str>,
    gdpr_acked: BTreeSet<&'static str>,
    /// Rewrite op ids (`rewrite:{ulid}`) consumed so far, as spec tokens `t1..`.
    rewrites: usize,
    /// Client WAL + annotation uploads so far (spec `uploads`).
    uploads: usize,
    /// Injected lost `CURRENT` responses so far (spec `lost_resp_count`).
    lost: usize,
    /// Generation pinned by Writer A's local reader, or -1.
    pin_a: i64,
    /// Newest retirement generation whose deletion grace has elapsed on the fake clock, or -1.
    grace_gen: i64,
}

/// Maps real ULIDs and fence nonces onto the spec's finite symbols (`w1..`, `c1..`, `a1..`,
/// `"A"`, `"B"`). The spec allocates compaction / rewrite / annotation IDs in order with CHOOSE,
/// so symbols here are handed out in creation order too; `reserve_ann` accounts for an upload
/// that was created and deleted inside one step (an idempotent retry). Run IDs are named when
/// they first appear in `CURRENT`; a `runs/` object that never did (a fenced writer's WAL upload)
/// must be announced with `expect_orphan_wal`, otherwise `record` panics.
struct ConformTracer {
    sym: HashMap<String, String>,
    nonce_sym: HashMap<String, String>,
    next_wal: usize,
    next_compact: usize,
    next_ann: usize,
    orphan_wals: usize,
    lines: Vec<String>,
}

fn stem<'a>(key: &'a str, suffix: &str) -> Option<&'a str> {
    key.rsplit('/').next()?.strip_suffix(suffix)
}

impl ConformTracer {
    fn new() -> Self {
        Self {
            sym: HashMap::new(),
            nonce_sym: HashMap::new(),
            next_wal: 1,
            next_compact: 1,
            next_ann: 1,
            orphan_wals: 0,
            lines: Vec::new(),
        }
    }

    fn map_nonce(&mut self, nonce: &str, writer: &str) {
        self.nonce_sym.insert(nonce.to_string(), writer.to_string());
    }

    fn name_run(&mut self, id: &str, kind: RunKind) -> String {
        if let Some(s) = self.sym.get(id) {
            return s.clone();
        }
        let s = match kind {
            RunKind::Wal => {
                self.next_wal += 1;
                format!("w{}", self.next_wal - 1)
            }
            RunKind::Compacted => {
                self.next_compact += 1;
                format!("c{}", self.next_compact - 1)
            }
        };
        self.sym.insert(id.to_string(), s.clone());
        s
    }

    fn name_ann(&mut self, id: &str) -> String {
        if let Some(s) = self.sym.get(id) {
            return s.clone();
        }
        self.next_ann += 1;
        let s = format!("a{}", self.next_ann - 1);
        self.sym.insert(id.to_string(), s.clone());
        s
    }

    fn reserve_ann(&mut self) {
        self.next_ann += 1;
    }

    /// The next unnamed `runs/` object is a WAL a fenced writer uploaded but never published.
    fn expect_orphan_wal(&mut self) {
        self.orphan_wals += 1;
    }

    /// Spec symbols for `ids`. Panics on an ID with no symbol instead of silently dropping it.
    fn syms<'a>(&self, what: &str, ids: impl Iterator<Item = &'a str>) -> Vec<String> {
        let mut out: Vec<String> = ids
            .map(|id| {
                self.sym
                    .get(id)
                    .cloned()
                    .unwrap_or_else(|| panic!("conform tracer: {what} id {id} has no spec symbol"))
            })
            .collect();
        out.sort();
        out
    }

    fn view(&self, m: &Manifest) -> (Vec<String>, Vec<String>) {
        (
            self.syms("live run", m.live_runs.iter().map(|r| r.id.as_str())),
            self.syms("annotation batch", m.annotation_runs.iter().map(|a| a.id.as_str())),
        )
    }

    /// Spec symbol for a stored object key's ULID stem; panics if the key has no such stem.
    fn key_stem<'a>(key: &'a str, suffix: &str) -> &'a str {
        stem(key, suffix).unwrap_or_else(|| panic!("conform tracer: unexpected object key {key}"))
    }

    async fn record(
        &mut self,
        action: Option<&str>,
        store: &FaultyCasStore,
        writer_a: &Kura,
        writer_b: Option<&Kura>,
        replica: &Kura,
        g: &Ghosts,
    ) {
        let (cur, _) = store.read_current_manifest().await.unwrap();
        for r in &cur.live_runs {
            self.name_run(&r.id, r.kind);
        }
        for a in &cur.annotation_runs {
            self.name_ann(&a.id);
        }
        let run_keys = store.keys_under("runs").await;
        let ann_keys = store.keys_under("annotations").await;
        for k in &ann_keys {
            self.name_ann(Self::key_stem(k, ".kannot"));
        }
        for k in &run_keys {
            let id = Self::key_stem(k, ".krun");
            if !self.sym.contains_key(id) {
                assert!(self.orphan_wals > 0, "conform tracer: run object {k} never appeared in CURRENT");
                self.orphan_wals -= 1;
                self.name_run(id, RunKind::Wal);
            }
        }
        let s3_runs = self.syms("stored run", run_keys.iter().map(|k| Self::key_stem(k, ".krun")));
        let s3_anns = self.syms("stored annotation", ann_keys.iter().map(|k| Self::key_stem(k, ".kannot")));
        let (cur_live, cur_anns) = self.view(&cur);
        let cur_revoked = self.syms("revoked run", cur.revoked_run_ids.iter().map(String::as_str));
        let cur_nonce = self
            .nonce_sym
            .get(&cur.fence_nonce)
            .cloned()
            .unwrap_or_else(|| panic!("conform tracer: fence nonce {} has no writer symbol", cur.fence_nonce));

        let rep = replica.pin_manifest();
        let (rep_live, rep_anns) = self.view(&rep);
        let snap_a = writer_a.pin_manifest();
        let (live_a, anns_a) = self.view(&snap_a);
        let state_a = if writer_a.is_fenced_out() { "fenced" } else { "active" };
        let (state_b, gen_b, live_b, anns_b) = match writer_b {
            None => ("unstarted", -1i64, Vec::new(), Vec::new()),
            Some(b) => {
                let sb = b.pin_manifest();
                let (lb, ab) = self.view(&sb);
                let st = if b.is_fenced_out() { "fenced" } else { "active" };
                (st, sb.generation as i64, lb, ab)
            }
        };

        let mut used: Vec<String> = self.sym.values().cloned().collect();
        used.extend((1..self.next_ann).map(|i| format!("a{i}")));
        used.extend((1..=g.rewrites).map(|i| format!("t{i}")));
        used.sort();
        used.dedup();

        let mut obj = serde_json::Map::new();
        if let Some(act) = action {
            obj.insert("action".into(), serde_json::Value::String(act.to_string()));
        }
        obj.insert(
            "state".into(),
            serde_json::json!({
                "s3_runs": s3_runs,
                "s3_anns": s3_anns,
                "s3_current": {
                    "gen": cur.generation,
                    "nonce": cur_nonce,
                    "live": cur_live,
                    "anns": cur_anns,
                    "revoked": cur_revoked,
                    "...": 0
                },
                "w_state": { "A": state_a, "B": state_b },
                "w_pc": { "A": "idle", "B": "idle" },
                "w_gen": { "A": snap_a.generation as i64, "B": gen_b },
                "w_live": { "A": live_a, "B": live_b },
                "w_anns": { "A": anns_a, "B": anns_b },
                "reader_pin_gen": { "A": g.pin_a, "B": -1 },
                "w_inflight": { "A": [], "B": [] },
                "w_cur_run": { "A": "none", "B": "none" },
                "w_gc_candidates": { "A": [], "B": [] },
                "delayed_puts": [],
                "used_runs": used,
                "uploads": g.uploads,
                "grace_gen": g.grace_gen,
                "lost_resp_count": g.lost,
                "fenced_mutated_cur": false,
                "fenced_deleted_obj": false,
                "replica_gen": rep.generation,
                "replica_live": rep_live,
                "replica_anns": rep_anns,
                "acked_payloads": g.acked_payloads,
                "expired_payloads": g.expired_payloads,
                "acked_anns": g.acked_anns,
                "gdpr_acked": g.gdpr_acked
            }),
        );
        self.lines.push(serde_json::Value::Object(obj).to_string());
    }
}

fn annotation(trace: u128, key: &str, idem: &str) -> Vec<AnnotationInput> {
    vec![AnnotationInput {
        trace_id: Some(TraceId(trace).to_ulid_string()),
        key: key.into(),
        score: Some(0.5),
        source: "evaluator".into(),
        idempotency_key: Some(idem.into()),
        ..Default::default()
    }]
}

/// Deterministic end-to-end scenario on real `Kura` + `FaultyCasStore` + `FakeClock` covering:
/// WAL ingest with a lost `CURRENT` response, annotation publish with a lost response, an
/// idempotent annotation retry, WAL + annotation compaction, a reader pin, a GDPR delete with a
/// lost response and immediate reclaim (blocked for the pinned objects), replica recovery after
/// revocation, Writer B takeover, a fenced annotation attempt, content-aware retention on B,
/// orphan GC over `annotations/`, grace-expiry reclamation, and a zero-match GDPR delete whose
/// fencing CAS loses its response. Writes JSONL observations to `$KURA_DST_TRACE` when set.
#[tokio::test]
async fn dst_export_conform_trace() {
    let store = FaultyCasStore::new(2026);
    let base_now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
        + 2_000;
    let clock = Arc::new(FakeClock::new(base_now_ms));
    let writer_a = Kura::open_with_store_and_clock(
        dst_config(false, None),
        store.for_actor("A"),
        clock.clone(),
    )
    .await
    .unwrap();
    store.mark_actor_read_only("replica");
    let replica = Kura::open_with_store_and_clock(
        dst_config(true, None),
        store.for_actor("replica"),
        clock.clone(),
    )
    .await
    .unwrap();

    let mut t = ConformTracer::new();
    let (cur0, _) = store.read_current_manifest().await.unwrap();
    t.map_nonce(&cur0.fence_nonce, "A");
    let mut g = Ghosts { pin_a: -1, grace_gen: -1, ..Default::default() };
    macro_rules! rec {
        ($act:expr, $b:expr) => {
            t.record($act, &store, &writer_a, $b, &replica, &g).await
        };
    }

    rec!(None, None);

    // w1 holds the GDPR subject (trace 1) and an unrelated trace 3; its CURRENT response is lost.
    store.force_next_current_fault(FaultAction::DropResponseAfterCommit);
    let now = clock.now_ms();
    let r1 = writer_a
        .ingest(SpanBatch {
            batch_id: Some("conform-b1".into()),
            spans: vec![make_dst_span(1, 101, now, "pii"), make_dst_span(3, 103, now, "w1")],
        })
        .await
        .unwrap();
    assert_eq!(r1.spans_accepted, 2);
    g.acked_payloads.extend(["w1", "pii"]);
    (g.uploads, g.lost) = (1, 1);
    rec!(None, None);
    assert!(replica.refresh_replica().await.unwrap());
    rec!(Some("ReplicaRefresh"), None);

    // Its WAL upload and its CURRENT CAS each first get 409 Conflict. RunIo re-sends the same
    // conditional PUT in place (store.rs `retry_conflicts`); a refused request changes no spec
    // variable, so the spec sees one plain WalUpload + WalPutSuccess.
    store.force_conflicts("dst/runs/", 1);
    store.force_next_current_fault(FaultAction::Conflict409);
    writer_a
        .ingest(SpanBatch {
            batch_id: Some("conform-b2".into()),
            spans: vec![make_dst_span(2, 102, clock.now_ms(), "w2")],
        })
        .await
        .unwrap();
    assert_eq!(store.conflicts_injected(), 2, "the WAL upload and the CURRENT CAS each got one 409");
    g.acked_payloads.insert("w2");
    g.uploads += 1;
    rec!(None, None);
    assert!(replica.refresh_replica().await.unwrap());
    rec!(Some("ReplicaRefresh"), None);

    // Annotation k1 on the GDPR subject; the CURRENT response is lost and reconciled.
    store.force_next_current_fault(FaultAction::DropResponseAfterCommit);
    let k1 = writer_a.add_annotations(annotation(1, "quality", "k1")).await.unwrap();
    assert_eq!(k1.annotations_added, 1);
    g.acked_anns.insert("k1");
    (g.uploads, g.lost) = (g.uploads + 1, g.lost + 1);
    rec!(None, None);
    // Client retries k1 with the same idempotency key: deduplicated, unused upload deleted.
    let retry = writer_a.add_annotations(annotation(1, "quality", "k1")).await.unwrap();
    assert_eq!(retry.annotations_added, 0);
    t.reserve_ann();
    g.uploads += 1;
    rec!(None, None);
    writer_a.add_annotations(annotation(2, "quality", "k2")).await.unwrap();
    g.acked_anns.insert("k2");
    g.uploads += 1;
    rec!(None, None);

    // WAL compaction {w1, w2} -> c1, then annotation compaction -> one merged batch.
    let rep = writer_a.compact_all().await.unwrap();
    assert_eq!(rep.output_runs, 1);
    assert_eq!(writer_a.pin_manifest().annotation_runs.len(), 1);
    g.rewrites += 1;
    rec!(None, None);
    assert!(replica.refresh_replica().await.unwrap());
    rec!(Some("ReplicaRefresh"), None);

    // A local reader pins the current snapshot; GDPR delete of trace 1 with a lost response.
    let pin_a = writer_a.pin_manifest();
    g.pin_a = pin_a.generation as i64;
    rec!(Some("ReaderPin"), None);
    store.force_next_current_fault(FaultAction::DropResponseAfterCommit);
    let del = writer_a
        .delete_data(&DeleteRequest {
            trace_id: Some(TraceId(1).to_ulid_string()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!((del.spans_deleted, del.annotations_deleted), (1, 1));
    // The pinned snapshot still references the replaced run and annotation batch.
    assert_eq!(del.pending_physical_purge, 2);
    g.gdpr_acked.extend(["pii", "k1"]);
    (g.rewrites, g.lost) = (g.rewrites + 1, g.lost + 1);
    rec!(None, None);
    assert!(replica.refresh_replica().await.unwrap());
    rec!(Some("ReplicaRefresh"), None);
    drop(pin_a);
    g.pin_a = -1;
    rec!(Some("ReaderUnpin"), None);

    let writer_b = Kura::open_with_store_and_clock(
        dst_config(false, None),
        store.for_actor("B"),
        clock.clone(),
    )
    .await
    .unwrap();
    let (cur_b, _) = store.read_current_manifest().await.unwrap();
    t.map_nonce(&cur_b.fence_nonce, "B");
    store.mark_actor_fenced("A");
    rec!(Some("WriterBOpen"), Some(&writer_b));

    // Fenced A tries to publish a new annotation batch: refused, upload left for B's GC.
    assert!(writer_a.add_annotations(annotation(2, "safety", "k3")).await.is_err());
    assert!(writer_a.is_fenced_out());
    g.uploads += 1;
    rec!(None, Some(&writer_b));

    // Two days later B runs content-aware retention keeping annotated traces (trace 2).
    clock.advance_ms(2 * 86_400_000);
    let ret = writer_b
        .apply_retention(&RetentionRequest {
            retention_days: 1,
            keep_errors: false,
            keep_annotated: true,
        })
        .await
        .unwrap();
    assert_eq!(ret.runs_rewritten, 1);
    g.expired_payloads.insert("w1");
    g.rewrites += 1;
    // The 2-day jump put every entry retired up to the GDPR delete (gen 7) past grace.
    g.grace_gen = 7;
    rec!(None, Some(&writer_b));

    let gc = writer_b.gc_and_retention().await.unwrap();
    assert_eq!(gc.orphans_deleted, 1);
    rec!(None, Some(&writer_b));
    assert!(replica.refresh_replica().await.unwrap());
    rec!(Some("ReplicaRefresh"), Some(&writer_b));

    clock.advance_ms(GRACE_MS + 5_000);
    writer_b.reclaim_retired_now().await;
    g.grace_gen = 8;
    rec!(None, Some(&writer_b));

    // Repeating the GDPR delete finds nothing; B still fences CURRENT (zero-match CAS, lost
    // response reconciled by matching generation + runs + annotations) before acking.
    let gen_before = writer_b.pin_manifest().generation;
    store.force_next_current_fault(FaultAction::DropResponseAfterCommit);
    let zero = writer_b
        .delete_data(&DeleteRequest {
            trace_id: Some(TraceId(1).to_ulid_string()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!((zero.spans_deleted, zero.annotations_deleted), (0, 0));
    assert_eq!(zero.generation, gen_before + 1);
    // The spec charges a zero-match delete one rewrite-budget token.
    (g.rewrites, g.lost) = (g.rewrites + 1, g.lost + 1);
    rec!(None, Some(&writer_b));

    assert!(writer_b.query_trace(TraceId(1)).await.unwrap().is_empty());
    assert!(writer_b.query_trace(TraceId(3)).await.unwrap().is_empty());
    assert_eq!(writer_b.query_trace(TraceId(2)).await.unwrap().len(), 1);
    let anns = writer_b.list_annotations(None, None, None).await.unwrap();
    assert_eq!(anns.len(), 1);
    assert_eq!(anns[0].trace_id.as_deref(), Some(TraceId(2).to_ulid_string().as_str()));
    let (bad_puts, bad_dels) = store.audit_violations();
    assert!(bad_puts.is_empty() && bad_dels.is_empty(), "{bad_puts:?} {bad_dels:?}");

    if let Ok(trace_path) = std::env::var("KURA_DST_TRACE") {
        let body = t.lines.join("\n") + "\n";
        std::fs::write(&trace_path, body).expect("write KURA_DST_TRACE");
    }
    assert!(t.lines.len() >= 20);

    replica.shutdown().await;
    writer_b.shutdown().await;
    writer_a.shutdown().await;
}

/// The original conform scenario (kept alongside the one above): WAL ingest with a lost `CURRENT`
/// response reconciled as committed, a reader pin on the active writer held across WAL compaction,
/// Writer B takeover inheriting the persisted retired runs, a fenced WAL ingest on A that must not
/// delete anything, B's orphan GC sweeping A's unpublished WAL inside the replica grace window
/// while keeping the in-grace retired runs, then replica catch-up, unpin, grace expiry and
/// reclamation. Writes JSONL observations to `$KURA_DST_TRACE_PIN_GC` when set.
#[tokio::test]
async fn dst_export_conform_trace_pin_gc() {
    let store = FaultyCasStore::new(2026);
    let base_now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
        + 2_000;
    let clock = Arc::new(FakeClock::new(base_now_ms));
    let writer_a = Kura::open_with_store_and_clock(
        dst_config(false, Some(1)),
        store.for_actor("A"),
        clock.clone(),
    )
    .await
    .unwrap();
    store.mark_actor_read_only("replica");
    let replica = Kura::open_with_store_and_clock(
        dst_config(true, None),
        store.for_actor("replica"),
        clock.clone(),
    )
    .await
    .unwrap();

    let mut t = ConformTracer::new();
    let (cur0, _) = store.read_current_manifest().await.unwrap();
    t.map_nonce(&cur0.fence_nonce, "A");
    let mut g = Ghosts { pin_a: -1, grace_gen: -1, ..Default::default() };
    macro_rules! rec {
        ($act:expr, $b:expr) => {
            t.record($act, &store, &writer_a, $b, &replica, &g).await
        };
    }

    rec!(None, None);

    // Writer A ingests w1; S3 commits but the CURRENT response is dropped. The catalog reconciles
    // via GET, adopts the new ETag and acknowledges w1.
    store.force_next_current_fault(FaultAction::DropResponseAfterCommit);
    let r1 = writer_a
        .ingest(SpanBatch {
            batch_id: Some("conform-b1".into()),
            spans: vec![make_dst_span(1, 101, clock.now_ms(), "w1")],
        })
        .await
        .unwrap();
    assert_eq!(t.name_run(&r1.run_id, RunKind::Wal), "w1");
    g.acked_payloads.insert("w1");
    (g.uploads, g.lost) = (1, 1);
    rec!(None, None);
    assert!(replica.refresh_replica().await.unwrap());
    rec!(Some("ReplicaRefresh"), None);

    // A single lost response never wedges A: w2 commits cleanly.
    let r2 = writer_a
        .ingest(SpanBatch {
            batch_id: Some("conform-b2".into()),
            spans: vec![make_dst_span(2, 102, clock.now_ms(), "w2")],
        })
        .await
        .unwrap();
    assert_eq!(t.name_run(&r2.run_id, RunKind::Wal), "w2");
    g.acked_payloads.insert("w2");
    g.uploads += 1;
    rec!(None, None);

    // A reader pins generation 2 on A; A compacts {w1, w2} -> c1 at generation 3.
    let pin_a = writer_a.pin_manifest();
    g.pin_a = pin_a.generation as i64;
    rec!(Some("ReaderPin"), None);
    let rep = writer_a.compact_all().await.unwrap();
    assert_eq!(rep.output_runs, 1);
    rec!(None, None);

    // Writer B takes over CURRENT, fencing A and inheriting the persisted retired {w1, w2}.
    let writer_b = Kura::open_with_store_and_clock(
        dst_config(false, Some(1)),
        store.for_actor("B"),
        clock.clone(),
    )
    .await
    .unwrap();
    let (cur_b, _) = store.read_current_manifest().await.unwrap();
    t.map_nonce(&cur_b.fence_nonce, "B");
    store.mark_actor_fenced("A");
    rec!(Some("WriterBOpen"), Some(&writer_b));

    // A tries to ingest w3: its CAS fails, it learns it is fenced, and it deletes nothing.
    let err = writer_a
        .ingest(SpanBatch {
            batch_id: Some("conform-b3-fenced".into()),
            spans: vec![make_dst_span(3, 103, clock.now_ms(), "w3")],
        })
        .await;
    assert!(err.is_err());
    assert!(writer_a.is_fenced_out());
    t.expect_orphan_wal();
    g.uploads += 1;
    rec!(None, Some(&writer_b));

    // B runs orphan GC inside the 30s grace window: it sweeps A's unpublished w3 after its fencing
    // CAS and keeps the in-grace retired w1 and w2 (still pinned by A's reader and the replica).
    clock.advance_ms(2_000);
    let gc = writer_b.gc_and_retention().await.unwrap();
    assert_eq!(gc.orphans_deleted, 1);
    rec!(None, Some(&writer_b));

    // The pin drops, the replica catches up, grace elapses and B reclaims w1 and w2.
    drop(pin_a);
    g.pin_a = -1;
    rec!(Some("ReaderUnpin"), Some(&writer_b));
    assert!(replica.refresh_replica().await.unwrap());
    rec!(Some("ReplicaRefresh"), Some(&writer_b));
    clock.advance_ms(GRACE_MS + 5_000);
    writer_b.reclaim_retired_now().await;
    // w1 and w2 were retired by the compaction at generation 3.
    g.grace_gen = 3;
    rec!(None, Some(&writer_b));

    assert_eq!(writer_b.query_trace(TraceId(1)).await.unwrap().len(), 1);
    assert_eq!(writer_b.query_trace(TraceId(2)).await.unwrap().len(), 1);
    assert_eq!(store.keys_under("runs").await.len(), 1, "only c1 should remain");
    let (bad_puts, bad_dels) = store.audit_violations();
    assert!(bad_puts.is_empty() && bad_dels.is_empty(), "{bad_puts:?} {bad_dels:?}");

    if let Ok(trace_path) = std::env::var("KURA_DST_TRACE_PIN_GC") {
        let body = t.lines.join("\n") + "\n";
        std::fs::write(&trace_path, body).expect("write KURA_DST_TRACE_PIN_GC");
    }
    assert!(t.lines.len() >= 12);

    replica.shutdown().await;
    writer_b.shutdown().await;
    writer_a.shutdown().await;
}
