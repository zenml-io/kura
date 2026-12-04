//! Which runs compaction merges, pinned down exactly (`compact_one_batch` in `engine.rs`), added
//! while triaging `cargo mutants` survivors (issue #21). Each scenario starts from hand-built
//! compacted runs plus WAL runs of given row counts, drains with `compact_all`, and checks the
//! report and the final run layout, so a flipped comparison or wrong arithmetic in the batching
//! rules changes at least one expected result.

use std::time::{Duration, Instant};

use crate::engine::{Config, Kura};
use crate::engine_mutants_tests::quiet_config;
use crate::gdpr_delete_tests::span;
use crate::model::{AnnotationInput, Span, SpanBatch};
use crate::run::{build_run, RunKind};

struct Ids(u128);

impl Ids {
    fn spans(&mut self, n: usize) -> Vec<Span> {
        (0..n)
            .map(|_| {
                self.0 += 1;
                span(self.0, self.0)
            })
            .collect()
    }
}

fn config(max_batch_rows: usize) -> Config {
    let mut cfg = quiet_config();
    cfg.compact_batch_max_rows = max_batch_rows;
    cfg.max_spans_per_compacted_run = max_batch_rows;
    cfg
}

async fn seed(kura: &Kura, ids: &mut Ids, compacted: &[usize], wal: &[usize]) {
    for &n in compacted {
        let built = build_run(ids.spans(n), RunKind::Compacted, |id| format!("mut/runs/{id}.krun"), 3).unwrap();
        kura.publish_built_run_for_test(built).await;
    }
    for &n in wal {
        let spans = ids.spans(n);
        kura.ingest(SpanBatch { batch_id: Some(format!("w{}", ids.0)), spans }).await.unwrap();
    }
}

fn layout(kura: &Kura) -> Vec<u32> {
    let mut rows: Vec<u32> = kura.pin_manifest().live_runs.iter().map(|r| r.row_count).collect();
    rows.sort_unstable();
    rows
}

/// `(runs_compacted, rows_compacted, sorted row counts of the live runs)` after one `compact_all`.
type Outcome = (usize, usize, Vec<u32>);

async fn drain(max_batch_rows: usize, compacted: &[usize], wal: &[usize]) -> Outcome {
    drain_with(config(max_batch_rows), compacted, wal).await
}

async fn drain_with(cfg: Config, compacted: &[usize], wal: &[usize]) -> Outcome {
    let kura = Kura::open_in_memory(cfg).await.unwrap();
    seed(&kura, &mut Ids(0), compacted, wal).await;
    let rep = kura.compact_all().await.unwrap();
    assert!(kura.pin_manifest().live_runs.iter().all(|r| r.kind == RunKind::Compacted));
    (rep.runs_compacted, rep.rows_compacted, layout(&kura))
}

/// Manual drain with a batch cap of 8 rows (so "small" for coalescing means under 6 rows).
#[tokio::test]
async fn drain_merges_exactly_the_runs_the_batching_rules_allow() {
    let cases: [(&[usize], &[usize], Outcome); 8] = [
        // WAL tail of 2 rows (< half the cap) folds in a 6-row compacted run: 2 + 6 fits.
        (&[6], &[1, 1], (3, 8, vec![8])),
        // Tail of 3 folds in the smaller runs first, while the sum still fits: 3 + 2 + 3 = 8.
        (&[2, 3], &[3], (3, 8, vec![8])),
        // Tail of 4 is not under half the cap: no fold; the next pass coalesces 4 + 2.
        (&[2], &[4], (3, 10, vec![6])),
        // No WAL: two small compacted runs whose sum fits are coalesced.
        (&[5, 3], &[], (2, 8, vec![8])),
        (&[3, 3], &[], (2, 6, vec![6])),
        // A 6-row run is not small (6 < 6 is false), so the 1-row run has no partner.
        (&[6, 1], &[], (0, 0, vec![1, 6])),
        // Coalescing takes small runs smallest first while the sum fits: 1 + 3 + 4 = 8 ...
        (&[1, 3, 4], &[], (3, 8, vec![8])),
        // ... and skips one that would overflow: 3 + 3 fit, the third 3 waits (and 6 is not small).
        (&[3, 3, 3], &[], (2, 6, vec![3, 6])),
    ];
    for (compacted, wal, want) in cases {
        assert_eq!(drain(8, compacted, wal).await, want, "compacted {compacted:?}, wal {wal:?}");
    }
}

/// A batch takes WAL runs in order until the next one would push it past the cap. (Output runs may
/// hold up to 100 rows here, so the layout shows the batches, not the output split.)
#[tokio::test]
async fn drain_stops_a_batch_before_it_exceeds_the_row_cap() {
    let mut cfg = config(2);
    cfg.max_spans_per_compacted_run = 100;
    assert_eq!(drain_with(cfg, &[], &[1, 1, 1]).await, (3, 3, vec![1, 2]));
}

/// Waits until the background compaction task has fully handled the runs ingested so far,
/// including any merge of compacted runs that follows in the same pass.
///
/// A pass compacts WAL runs and merges compacted runs until it finds no more work, and only then
/// compacts annotation batches (passes run one after another on one task). So: wait until no WAL
/// run is left (some pass that started after the ingest took it), then bring the live annotation
/// batches up to 8 (the 8th wakes a pass) and wait until they are merged into one. The pass that
/// merges them is that same pass or a later one, so its run work is complete. The time limits only
/// bound a broken run; correct code meets every condition in milliseconds.
async fn settle(kura: &Kura) {
    let no_wal = |k: &Kura| !k.pin_manifest().live_runs.iter().any(|r| r.kind == RunKind::Wal);
    wait_until(kura, Duration::from_secs(10), "background compaction never ran", no_wal).await;
    let have = kura.pin_manifest().annotation_runs.len();
    for i in have..8 {
        let ann = AnnotationInput { thread_id: Some("pass-barrier".into()), key: format!("pass-{i}"), source: "e".into(), ..Default::default() };
        kura.add_annotations(vec![ann]).await.unwrap();
    }
    let merged = |k: &Kura| k.pin_manifest().annotation_runs.len() == 1;
    wait_until(kura, Duration::from_secs(10), "background pass never merged the annotation batches", merged).await;
}

/// Polls `done` every 10 ms; fails with `what` after `limit`.
async fn wait_until(kura: &Kura, limit: Duration, what: &str, done: impl Fn(&Kura) -> bool) {
    let start = Instant::now();
    while !done(kura) {
        assert!(start.elapsed() < limit, "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Background compaction (cap 8) coalesces compacted runs only when at least 4 are under half the
/// cap: a 4-row run is not small, so 1 + 1 + 1 + 4 stays as it is.
#[tokio::test]
async fn background_coalesces_only_runs_under_half_the_cap() {
    let mut cfg = config(8);
    cfg.auto_compact_wal_runs = 1;
    let kura = Kura::open_in_memory(cfg).await.unwrap();
    let mut ids = Ids(0);
    for n in [4, 1, 1, 1] {
        seed(&kura, &mut ids, &[], &[n]).await;
        settle(&kura).await;
    }
    assert_eq!(layout(&kura), vec![1, 1, 1, 4]);
    seed(&kura, &mut ids, &[], &[1]).await;
    settle(&kura).await;
    assert_eq!(layout(&kura), vec![4, 4], "four 1-row runs under half the cap were not coalesced");
    kura.shutdown().await;
}

/// Woken for another reason (annotation compaction), background compaction leaves WAL runs alone
/// while both WAL thresholds are still unmet.
#[tokio::test]
async fn background_pass_leaves_wal_below_both_thresholds() {
    let mut cfg = config(1_000);
    cfg.auto_compact_wal_runs = 3;
    cfg.auto_compact_wal_rows = 1_000;
    let kura = Kura::open_in_memory(cfg).await.unwrap();
    seed(&kura, &mut Ids(0), &[], &[1, 1]).await;
    for i in 0..8 {
        let ann = AnnotationInput { thread_id: Some("t".into()), key: format!("k{i}"), source: "e".into(), ..Default::default() };
        kura.add_annotations(vec![ann]).await.unwrap();
    }
    wait_until(&kura, Duration::from_secs(10), "background pass never ran", |k| k.pin_manifest().annotation_runs.len() == 1).await;
    let wal = kura.pin_manifest().live_runs.iter().filter(|r| r.kind == RunKind::Wal).count();
    assert_eq!(wal, 2, "background compaction ran below both WAL thresholds");
    kura.shutdown().await;
}

/// An oversized batch is split into output runs of the per-run cap, but never in the middle of a
/// thread: the cut moves forward to the next thread boundary.
#[tokio::test]
async fn drain_splits_outputs_only_at_thread_boundaries() {
    let kura = Kura::open_in_memory(config(2)).await.unwrap();
    let spans: Vec<Span> = ["a", "a", "a", "b", "c"]
        .iter()
        .zip(1u128..)
        .map(|(th, n)| {
            let mut s = span(n, n);
            s.thread_id = crate::model::ThreadId((*th).into());
            s
        })
        .collect();
    kura.ingest(SpanBatch { batch_id: Some("big".into()), spans }).await.unwrap();
    let rep = kura.compact_all().await.unwrap();
    assert_eq!((rep.runs_compacted, rep.rows_compacted), (1, 5));
    let m = kura.pin_manifest();
    let mut runs: Vec<(String, String, u32)> =
        m.live_runs.iter().map(|r| (r.min_thread_id.clone(), r.max_thread_id.clone(), r.row_count)).collect();
    runs.sort();
    assert_eq!(runs, vec![("a".into(), "a".into(), 3), ("b".into(), "c".into(), 2)]);
}
