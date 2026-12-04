//! Termination tests for the loops in `catalog.rs` and `engine.rs` that a one-token mistake turns
//! into an infinite loop (issue #21): trimming the `recent_ops` / `recent_receipts` windows, and
//! the `compact_all` drain over `compact_one_batch` and `Catalog::publish_compaction`.
//!
//! Each test runs the work on its own thread and runtime and fails if it has not finished within
//! `LIMIT`, so a loop that never ends fails the test instead of hanging it, even a loop that never
//! yields to tokio (a spinning `while`). Normal runs finish in milliseconds. Under `cargo mutants`
//! the tests run with nextest (`.config/nextest.toml`), which ends the run at the first failure,
//! so the other tests that hang on the same mutant are killed instead of timing the run out.

use std::future::Future;
use std::sync::mpsc::{channel, RecvTimeoutError};
use std::time::Duration;

use crate::engine::{Config, Kura};
use crate::engine_mutants_tests::quiet_config;
use crate::gdpr_delete_tests::span;
use crate::model::{AnnotationInput, Span, SpanBatch, ThreadId};
use crate::run::RunKind;

const LIMIT: Duration = Duration::from_secs(5);

/// Runs the future `make` builds on a new thread with its own runtime and returns its output,
/// failing the test if it takes longer than `LIMIT`. A stuck thread is left behind: it ends with
/// the test process.
fn finishes<T, Fut>(what: &str, make: impl FnOnce() -> Fut + Send + 'static) -> T
where
    T: Send + 'static,
    Fut: Future<Output = T> + 'static,
{
    let (tx, rx) = channel();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let _ = tx.send(rt.block_on(make()));
    });
    match rx.recv_timeout(LIMIT) {
        Ok(out) => out,
        Err(RecvTimeoutError::Timeout) => panic!("{what} did not finish within {LIMIT:?}: it loops forever"),
        Err(RecvTimeoutError::Disconnected) => panic!("{what} panicked (see the message above)"),
    }
}

fn batch(id: &str, spans: Vec<Span>) -> SpanBatch {
    SpanBatch { batch_id: Some(id.into()), spans }
}

/// Every annotation publish records an op id, and every WAL publish with a batch id records a
/// receipt. Both windows are trimmed to their caps on each commit, which must end even while the
/// windows are still far below their caps (and once they pass them).
#[test]
fn op_and_receipt_windows_are_trimmed_without_looping() {
    let (ops, receipts) = finishes("recording op ids and batch receipts", || async {
        let kura = Kura::open_in_memory(quiet_config()).await.unwrap();
        for i in 0..3u128 {
            kura.ingest(batch(&format!("b{i}"), vec![span(i + 1, i + 1)])).await.unwrap();
            let ann = AnnotationInput { thread_id: Some("t".into()), key: format!("k{i}"), source: "e".into(), ..Default::default() };
            kura.add_annotations(vec![ann]).await.unwrap();
        }
        let m = kura.pin_manifest();
        (m.recent_ops.len(), m.recent_receipts.len())
    });
    assert_eq!((ops, receipts), (3, 3));
}

fn all_compacted(kura: &Kura) -> bool {
    kura.pin_manifest().live_runs.iter().all(|r| r.kind == RunKind::Compacted)
}

/// `compact_all` drains a few WAL runs and stops: once every run is compacted (and `CURRENT` says
/// so), the next batch is empty and the drain ends; a second drain finds nothing to do.
#[test]
fn compact_all_stops_once_every_run_is_compacted() {
    let (first, second, done) = finishes("compact_all over three WAL runs", || async {
        let kura = Kura::open_in_memory(quiet_config()).await.unwrap();
        for i in 0..3u128 {
            kura.ingest(batch(&format!("w{i}"), vec![span(i + 1, i + 1)])).await.unwrap();
        }
        let first = kura.compact_all().await.unwrap();
        let second = kura.compact_all().await.unwrap();
        (first.runs_compacted, second.runs_compacted, all_compacted(&kura))
    });
    assert_eq!((first, second, done), (3, 0, true));
}

/// An oversized batch is split into outputs at thread boundaries; the scan for the next boundary
/// must move forward, so the drain ends.
#[test]
fn compact_all_split_at_thread_boundaries_ends() {
    let (runs, done) = finishes("compact_all splitting a batch at thread boundaries", || async {
        let mut cfg: Config = quiet_config();
        cfg.compact_batch_max_rows = 2;
        cfg.max_spans_per_compacted_run = 2;
        let kura = Kura::open_in_memory(cfg).await.unwrap();
        let spans = ["a", "a", "a", "b", "c"]
            .iter()
            .zip(1u128..)
            .map(|(th, n)| Span { thread_id: ThreadId((*th).into()), ..span(n, n) })
            .collect();
        kura.ingest(batch("big", spans)).await.unwrap();
        kura.compact_all().await.unwrap();
        (kura.pin_manifest().live_runs.len(), all_compacted(&kura))
    });
    assert_eq!((runs, done), (2, true));
}
