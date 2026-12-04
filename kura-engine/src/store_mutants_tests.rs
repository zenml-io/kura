//! Object-store tests added while triaging `cargo mutants` survivors (issue #21): the
//! `--data-dir` backend (`LocalCasStore`) and the `RunIo` wrapper with its caches.

use std::sync::Arc;

use bytes::Bytes;
use futures::TryStreamExt;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, PutMode, PutOptions, PutPayload, UpdateVersion};

use crate::local_store::LocalCasStore;
use crate::metrics::Metrics;
use crate::store::RunIo;

fn update(etag: &str) -> PutOptions {
    PutOptions { mode: PutMode::Update(UpdateVersion { e_tag: Some(etag.into()), version: None }), ..Default::default() }
}

/// A read-only `--data-dir` replica never writes to disk, not even to create a missing directory.
#[test]
fn read_only_open_creates_nothing_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("absent");
    LocalCasStore::open(root.clone(), true).unwrap();
    assert!(!root.exists(), "read-only open created the data dir");
    LocalCasStore::open(root.clone(), false).unwrap();
    assert!(root.join(".tmp").is_dir() && root.join(".kura.lock").is_file());
}

/// Listing never shows the writer's lock file or half-written temp files, and every object path
/// (even one spelled with `..`) stays inside the data dir.
#[tokio::test]
async fn listing_hides_lock_and_temp_files_and_paths_stay_inside_the_data_dir() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("data");
    let store = LocalCasStore::open(root.clone(), false).unwrap();
    std::fs::write(root.join(".tmp").join("stale.tmp"), b"half").unwrap();
    store.put(&ObjPath::from("runs/a.krun"), PutPayload::from_static(b"a")).await.unwrap();
    store.put(&ObjPath::from("../escape"), PutPayload::from_static(b"e")).await.unwrap();
    assert!(!dir.path().join("escape").exists(), "object path escaped the data dir");
    let mut keys: Vec<String> = store.list(None).map_ok(|m| m.location.to_string()).try_collect().await.unwrap();
    keys.sort();
    assert_eq!(keys.len(), 2, "unexpected keys {keys:?}");
    assert!(keys.contains(&"runs/a.krun".to_string()));
    assert!(keys.iter().all(|k| !k.contains("kura.lock") && !k.contains("tmp")));
}

/// A path part holding a backslash is refused on every call. `ObjPath::from` would percent-encode
/// it, but `ObjPath::parse` keeps it as typed, so it does reach `LocalCasStore` (on Windows a `\`
/// would be a directory separator).
#[tokio::test]
async fn backslash_in_a_path_part_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalCasStore::open(dir.path().join("data"), false).unwrap();
    let path = ObjPath::parse("runs/a\\b.krun").unwrap();
    assert_eq!(path.parts().nth(1).unwrap().as_ref(), "a\\b.krun", "parse no longer keeps the backslash");
    let invalid = |e: &object_store::Error| matches!(e, object_store::Error::InvalidPath { .. });
    let put = store.put_opts(&path, PutPayload::from_static(b"x"), PutOptions::default()).await.unwrap_err();
    assert!(invalid(&put), "{put:?}");
    let get = store.get_opts(&path, Default::default()).await.unwrap_err();
    assert!(invalid(&get), "{get:?}");
    assert!(!dir.path().join("data").join("runs").exists(), "a refused path still created a directory");
    // The other parts `resolve_path` refuses (empty, ".", "..") cannot reach it at all, which is
    // why their checks are excused in `.cargo/mutants.toml`: `parse` refuses them, and
    // `ObjPath::from` percent-encodes them.
    for bad in ["runs//a", "runs/./a", "runs/../a"] {
        assert!(ObjPath::parse(bad).is_err(), "{bad} parsed");
        assert!(ObjPath::from(bad).parts().all(|p| !matches!(p.as_ref(), "" | "." | "..")), "{bad}");
    }
}

fn create() -> PutOptions {
    PutOptions { mode: PutMode::Create, ..Default::default() }
}

fn tmp_files(root: &std::path::Path) -> usize {
    std::fs::read_dir(root.join(".tmp")).unwrap().count()
}

/// Create-if-absent where the pre-check misses an existing entry (here a dangling symlink, which
/// `Path::exists` reports as absent, standing in for another process that creates the object
/// between the check and the link): the hard link fails with `AlreadyExists`, and the put must
/// fail the same way instead of falling back to a `rename` that would replace the entry.
#[cfg(unix)]
#[tokio::test]
async fn create_over_an_entry_the_precheck_missed_fails_and_keeps_it() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("data");
    let store = LocalCasStore::open(root.clone(), false).unwrap();
    std::fs::create_dir_all(root.join("runs")).unwrap();
    let link = root.join("runs").join("x.krun");
    std::os::unix::fs::symlink(dir.path().join("missing"), &link).unwrap();
    assert!(!link.exists(), "the pre-check must not see the entry for this test to mean anything");
    let err = store.put_opts(&ObjPath::from("runs/x.krun"), PutPayload::from_static(b"new"), create()).await.unwrap_err();
    assert!(matches!(err, object_store::Error::AlreadyExists { .. }), "{err:?}");
    assert!(std::fs::symlink_metadata(&link).unwrap().file_type().is_symlink(), "create replaced an existing entry");
    assert_eq!(tmp_files(&root), 0, "temp file left behind");
}

/// Create-if-absent whose hard link fails for another reason (the directory is not writable) is
/// that I/O error, never `AlreadyExists`: the catalog would read `AlreadyExists` as "the object
/// is already there" and skip an upload that never happened.
#[cfg(unix)]
#[tokio::test]
async fn create_that_cannot_link_reports_the_io_error_not_already_exists() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("data");
    let store = LocalCasStore::open(root.clone(), false).unwrap();
    let runs = root.join("runs");
    std::fs::create_dir_all(&runs).unwrap();
    std::fs::set_permissions(&runs, std::fs::Permissions::from_mode(0o555)).unwrap();
    let staged = std::fs::write(runs.join("probe"), b"p").is_err();
    let res = store.put_opts(&ObjPath::from("runs/y.krun"), PutPayload::from_static(b"y"), create()).await;
    std::fs::set_permissions(&runs, std::fs::Permissions::from_mode(0o755)).unwrap();
    if !staged {
        return; // running as root: directory permissions are not enforced, nothing to check
    }
    let err = res.unwrap_err();
    assert!(matches!(err, object_store::Error::Generic { .. }), "{err:?}");
    assert!(!runs.join("y.krun").exists());
    assert_eq!(tmp_files(&root), 0, "temp file left behind");
}

/// A conditional replace (`If-Match`) of an object that does not exist is a precondition failure,
/// not a storage error: the catalog treats the two very differently.
#[tokio::test]
async fn if_match_on_a_missing_object_is_a_precondition_failure() {
    let dir = tempfile::tempdir().unwrap();
    let io = RunIo::local_dir(dir.path().to_path_buf(), "p", false, 1 << 20, Arc::new(Metrics::default())).unwrap();
    let out = io.put_if_match("p/CURRENT", "some-etag", Bytes::from_static(b"x")).await.unwrap();
    assert!(matches!(out, crate::store::CasOutcome::PreconditionFailed));
    let store = LocalCasStore::open(dir.path().join("raw"), false).unwrap();
    let err = store.put_opts(&ObjPath::from("CURRENT"), PutPayload::from_static(b"x"), update("e")).await.unwrap_err();
    assert!(matches!(err, object_store::Error::Precondition { .. }), "{err:?}");
}

/// Range reads may end exactly at the end of the object; past the end, or with start after end,
/// they fail with a clear out-of-bounds error.
#[tokio::test]
async fn local_range_reads_may_end_at_the_object_end_but_not_past_it() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalCasStore::open(dir.path().to_path_buf(), false).unwrap();
    let path = ObjPath::from("runs/r.krun");
    store.put(&path, PutPayload::from_static(b"0123456789")).await.unwrap();
    assert_eq!(store.get_range(&path, 0..10).await.unwrap(), Bytes::from_static(b"0123456789"));
    assert_eq!(store.get_range(&path, 7..10).await.unwrap(), Bytes::from_static(b"789"));
    assert_eq!(store.get_range(&path, 10..10).await.unwrap(), Bytes::new());
    let start_after_end = std::ops::Range { start: 6, end: 5 };
    for bad in [5..11, 11..11, start_after_end] {
        let err = store.get_range(&path, bad.clone()).await.unwrap_err();
        assert!(err.to_string().contains("out of bounds"), "range {bad:?}: {err}");
    }
}

/// Cache sizing: the RAM cache never drops below 1 MiB, and one entry may use a quarter of the
/// cache but never less than 16 MiB.
#[tokio::test]
async fn ram_cache_sizes_follow_their_floors_and_fractions() {
    let metrics = || Arc::new(Metrics::default());
    let small = RunIo::in_memory("p", 8 << 20, None, 0, metrics()).unwrap();
    assert_eq!(small.max_cache_entry_bytes(), 16 << 20);
    let big = RunIo::in_memory("p", 1 << 30, None, 0, metrics()).unwrap();
    assert_eq!(big.max_cache_entry_bytes(), 256 << 20);

    // A 0-byte cache setting still gets the 1 MiB floor: a 64 KiB entry fits.
    let tiny = RunIo::in_memory("p", 0, None, 0, metrics()).unwrap();
    tiny.admit_range("p/runs/x.krun", 0, Bytes::from(vec![7u8; 64 << 10]));
    assert_eq!(tiny.cache_weighted_bytes(), 64 << 10);
}

/// The decoded-sidecar cache holds half of the RAM budget: a small decoded value is kept, one
/// heavier than half the budget is not.
#[tokio::test]
async fn decoded_cache_holds_half_the_ram_budget() {
    let io = RunIo::in_memory("p", 0, None, 0, Arc::new(Metrics::default())).unwrap();
    let key = "p/runs/d.krun";
    io.put_if_absent(key, Bytes::from(vec![1u8; 64])).await.unwrap();
    let decode = |weight: usize| move |raw: &[u8]| Ok((raw.len(), weight));
    io.get_decoded_cached(key, 0, 8, decode(1_000)).await.unwrap();
    let small_only = io.cache_entry_count();
    assert_eq!(small_only, 2, "raw range + decoded value");
    io.get_decoded_cached(key, 8, 8, decode(600 << 10)).await.unwrap();
    assert_eq!(io.cache_entry_count(), 3, "decoded value over half the 1 MiB budget was kept");
}

/// The NVMe range cache: a range fetched from the store is written through to disk (counted in
/// `disk_cache_stats` as bytes and entries), and `invalidate_key` removes it again.
#[tokio::test]
async fn disk_cache_stats_count_written_through_ranges_until_invalidated() {
    let dir = tempfile::tempdir().unwrap();
    let io = RunIo::in_memory("p", 1 << 20, Some(dir.path().to_path_buf()), 1 << 20, Arc::new(Metrics::default())).unwrap();
    let key = "p/runs/n.krun";
    io.put_if_absent(key, Bytes::from_static(b"0123456789abcdef")).await.unwrap();
    assert_eq!(io.disk_cache_stats(), (0, 0));
    assert_eq!(io.get_range_cached(key, 2, 10).await.unwrap(), Bytes::from_static(b"23456789ab"));
    let (bytes, entries) = io.disk_cache_stats();
    assert_eq!(entries, 1);
    assert!(bytes >= 10, "disk cache reports {bytes} bytes for a 10-byte range");
    io.invalidate_key(key);
    assert_eq!(io.disk_cache_stats(), (0, 0));
}

/// `put_if_absent` never overwrites: a second create of the same key is a precondition failure
/// and the first bytes stay, on the in-memory store and on `--data-dir` alike.
#[tokio::test]
async fn put_if_absent_never_overwrites_an_existing_object() {
    use crate::store::CasOutcome;
    let dir = tempfile::tempdir().unwrap();
    let ios = [
        RunIo::in_memory("p", 1 << 20, None, 0, Arc::new(Metrics::default())).unwrap(),
        RunIo::local_dir(dir.path().to_path_buf(), "p", false, 1 << 20, Arc::new(Metrics::default())).unwrap(),
    ];
    for io in ios {
        let key = "p/runs/once.krun";
        assert!(matches!(io.put_if_absent(key, Bytes::from_static(b"first")).await.unwrap(), CasOutcome::Stored { .. }));
        let again = io.put_if_absent(key, Bytes::from_static(b"second")).await.unwrap();
        assert!(matches!(again, CasOutcome::PreconditionFailed));
        assert_eq!(io.get_with_etag(key).await.unwrap().unwrap().0, Bytes::from_static(b"first"));
    }
}

/// `admit_range` (write-through of fresh WAL ranges) caches non-empty ranges up to the per-entry
/// limit, and nothing empty or larger.
#[tokio::test]
async fn admit_range_caches_only_non_empty_ranges_within_the_entry_limit() {
    let io = RunIo::in_memory("p", 64 << 20, None, 0, Arc::new(Metrics::default())).unwrap();
    let limit = io.max_cache_entry_bytes() as usize;
    assert_eq!(limit, 16 << 20);
    io.admit_range("p/runs/a.krun", 0, Bytes::new());
    assert_eq!(io.cache_entry_count(), 0, "empty range admitted");
    io.admit_range("p/runs/a.krun", 0, Bytes::from(vec![1u8; limit + 1]));
    assert_eq!(io.cache_entry_count(), 0, "range over the entry limit admitted");
    io.admit_range("p/runs/a.krun", 0, Bytes::from(vec![1u8; limit]));
    assert_eq!(io.cache_entry_count(), 1, "range at the entry limit not admitted");
}

/// `invalidate_key` evicts every RAM range and decoded value of that key, and nothing of any
/// other key.
#[tokio::test]
async fn invalidate_key_evicts_that_key_only() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let io = RunIo::in_memory("p", 8 << 20, None, 0, Arc::new(Metrics::default())).unwrap();
    let (a, b) = ("p/runs/a.krun", "p/runs/b.krun");
    for key in [a, b] {
        io.put_if_absent(key, Bytes::from_static(b"0123456789")).await.unwrap();
    }
    let decodes = Arc::new(AtomicUsize::new(0));
    let decode = |n: Arc<AtomicUsize>| {
        move |raw: &[u8]| {
            n.fetch_add(1, Ordering::SeqCst);
            Ok((raw.len(), 64))
        }
    };
    for key in [a, b] {
        io.get_range_cached(key, 0, 4).await.unwrap();
        io.get_decoded_cached(key, 4, 4, decode(decodes.clone())).await.unwrap();
    }
    let (gets, calls) = (io.s3_range_gets(), decodes.load(Ordering::SeqCst));
    io.invalidate_key(a);

    io.get_range_cached(b, 0, 4).await.unwrap();
    io.get_decoded_cached(b, 4, 4, decode(decodes.clone())).await.unwrap();
    assert_eq!((io.s3_range_gets(), decodes.load(Ordering::SeqCst)), (gets, calls), "other key evicted");
    io.get_range_cached(a, 0, 4).await.unwrap();
    assert_eq!(io.s3_range_gets(), gets + 1, "invalidated range still cached");
    io.get_decoded_cached(a, 4, 4, decode(decodes.clone())).await.unwrap();
    assert_eq!(decodes.load(Ordering::SeqCst), calls + 1, "invalidated decoded value still cached");
}

/// After a restart (empty RAM cache, same NVMe cache dir), a range served from disk is promoted to
/// RAM, so the next read of it is a RAM hit and touches neither disk nor the object store.
#[tokio::test]
async fn nvme_hit_is_promoted_to_the_ram_cache() {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let shared: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let open = |m: &Arc<Metrics>| {
        RunIo::with_shared_store(shared.clone(), "p", 1 << 20, Some(dir.path().to_path_buf()), 1 << 20, m.clone()).unwrap()
    };
    let key = "p/runs/n.krun";
    let first = open(&Arc::new(Metrics::default()));
    first.put_if_absent(key, Bytes::from_static(b"0123456789")).await.unwrap();
    first.get_range_cached(key, 1, 5).await.unwrap();
    drop(first);

    let metrics = Arc::new(Metrics::default());
    let restarted = open(&metrics);
    restarted.get_range_cached(key, 1, 5).await.unwrap();
    assert_eq!(metrics.cache_nvme_hits.load(Ordering::Relaxed), 1);
    assert_eq!(restarted.get_range_cached(key, 1, 5).await.unwrap(), Bytes::from_static(b"12345"));
    assert_eq!(metrics.cache_ram_hits.load(Ordering::Relaxed), 1, "NVMe hit was not promoted to RAM");
    assert_eq!(metrics.cache_nvme_hits.load(Ordering::Relaxed), 1);
    assert_eq!(metrics.s3_range_gets.load(Ordering::Relaxed), 0);
}

/// A mock S3 endpoint (`s3_mock.rs`, served on this test's runtime, so it stops with the test)
/// that answers every object GET with `503 Service Unavailable`, which the client retries.
async fn failing_s3() -> std::sync::Arc<crate::s3_mock::MockS3> {
    let mock = crate::s3_mock::MockS3::start(crate::s3_mock::PutBehavior::Compliant).await;
    mock.fail_gets(503);
    mock
}

/// The S3 client retries a failing request exactly `max_retries` times.
#[tokio::test]
async fn s3_client_retries_exactly_max_retries_times() {
    let mock = failing_s3().await;
    let io = mock.run_io(2);
    let res = tokio::time::timeout(std::time::Duration::from_secs(10), io.get_with_etag("mock/CURRENT")).await;
    assert!(matches!(res, Ok(Err(_))), "expected a storage error within 10 s: {res:?}");
    assert_eq!(mock.object_gets(), 3, "1 attempt + 2 retries");
}

/// However many retries are allowed, the S3 client gives up on a failing request once its 15 s
/// retry window has passed (plus at most one capped backoff), instead of the library's 3 minutes:
/// it stops long before `max_retries` and says the window is why.
#[tokio::test]
async fn s3_client_gives_up_after_its_retry_window() {
    let mock = failing_s3().await;
    let io = mock.run_io(10_000);
    let started = std::time::Instant::now();
    let res = tokio::time::timeout(std::time::Duration::from_secs(45), io.get_with_etag("mock/CURRENT")).await;
    let elapsed = started.elapsed();
    let err = match res {
        Ok(Err(e)) => e.to_string(),
        other => panic!("S3 client kept retrying past its retry window: {other:?}"),
    };
    assert!(elapsed >= std::time::Duration::from_secs(15), "gave up after {elapsed:?}, inside the 15 s window: {err}");
    assert!(err.contains("retry_timeout: 15s"), "error does not name the 15 s retry window: {err}");
    let retries: u64 = err.split("after ").nth(1).and_then(|r| r.split(' ').next()?.parse().ok()).expect("retry count");
    assert_eq!(mock.object_gets(), retries + 1, "the error's retry count is not what the server saw");
    assert!(retries < 1_000, "{retries} retries: the window, not max_retries, must end the retries");
}

/// A conditional write that gets `409 Conflict` on every attempt waits a doubling, jittered
/// backoff between attempts: 20, 40 and 80 ms plus up to the same again, so the 3 waits before
/// the 4th and last attempt add up to between 140 and 277 ms. Real time adds a little on top, so
/// each try must take at least 140 ms, and the fastest of 5 tries less than 280 ms.
#[tokio::test]
async fn conflict_retries_back_off_20_40_80_ms_plus_jitter() {
    use crate::store::CONFLICT_ATTEMPTS;
    let store = Arc::new(crate::mutants_hook_store::HookStore::new("p"));
    store.conflict_every_update();
    let shared: Arc<dyn ObjectStore> = store.clone();
    let io = RunIo::with_shared_store(shared, "p", 1 << 20, None, 0, Arc::new(Metrics::default())).unwrap();
    let mut fastest = u128::MAX;
    for _ in 0..5 {
        let (puts, started) = (store.put_count(), std::time::Instant::now());
        let res = tokio::time::timeout(std::time::Duration::from_secs(5), io.put_if_match("p/CURRENT", "e", Bytes::from_static(b"x"))).await;
        let waited = started.elapsed().as_millis();
        assert!(matches!(res, Ok(Err(_))), "a 409 on every attempt must fail within 5 s: {res:?}");
        assert_eq!(store.put_count() - puts, CONFLICT_ATTEMPTS as usize);
        assert!(waited >= 140, "waited only {waited} ms between {CONFLICT_ATTEMPTS} attempts");
        fastest = fastest.min(waited);
    }
    assert!(fastest < 280, "even the fastest of 5 tries waited {fastest} ms");
}

/// An NVMe hit served by `get_range_if_cached` (the Bloom frame path) is promoted to RAM, so the
/// next read of that range is a RAM hit.
#[tokio::test]
async fn get_range_if_cached_promotes_an_nvme_hit_to_ram() {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let shared: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let open = |m: &Arc<Metrics>| {
        RunIo::with_shared_store(shared.clone(), "p", 1 << 20, Some(dir.path().to_path_buf()), 1 << 20, m.clone()).unwrap()
    };
    let key = "p/runs/f.krun";
    let first = open(&Arc::new(Metrics::default()));
    first.put_if_absent(key, Bytes::from_static(b"0123456789")).await.unwrap();
    first.get_range_cached(key, 2, 6).await.unwrap();
    drop(first);

    let metrics = Arc::new(Metrics::default());
    let restarted = open(&metrics);
    assert_eq!(restarted.get_range_if_cached(key, 2, 6).await, Some(Bytes::from_static(b"234567")));
    assert_eq!(restarted.get_range_if_cached(key, 2, 6).await, Some(Bytes::from_static(b"234567")));
    assert_eq!(metrics.cache_nvme_hits.load(Ordering::Relaxed), 1, "NVMe hit was not promoted to RAM");
    assert_eq!(metrics.cache_ram_hits.load(Ordering::Relaxed), 1);
    assert_eq!(restarted.get_range_if_cached(key, 0, 3).await, None, "an uncached range must not be fetched");
    assert_eq!(metrics.s3_range_gets.load(Ordering::Relaxed), 0);
}

fn counting_decode(n: &Arc<std::sync::atomic::AtomicUsize>, weight: usize) -> impl FnOnce(&[u8]) -> crate::model::Result<(usize, usize)> + Send + 'static {
    let n = n.clone();
    move |raw: &[u8]| {
        n.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok((raw.len(), weight))
    }
}

/// `get_decoded_shared` caches a decoded value up to the per-entry limit and not one byte more
/// (here 256 MiB, a quarter of a 1 GiB cache, so a value just over it still fits the cache).
#[tokio::test]
async fn shared_decode_caches_values_up_to_the_entry_limit_only() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let io = RunIo::in_memory("p", 1 << 30, None, 0, Arc::new(Metrics::default())).unwrap();
    let limit = io.max_cache_entry_bytes() as usize;
    assert_eq!(limit, 256 << 20);
    let key = "p/runs/s.krun";
    io.put_if_absent(key, Bytes::from_static(b"0123456789")).await.unwrap();
    for (start, weight, decodes) in [(0, limit, 1), (4, limit + 1, 2)] {
        let n = Arc::new(AtomicUsize::new(0));
        for _ in 0..2 {
            let got = io.get_decoded_shared(key, start, 4, || true, counting_decode(&n, weight)).await.unwrap();
            assert_eq!(got.as_deref(), Some(&4));
        }
        assert_eq!(n.load(Ordering::SeqCst), decodes, "value of weight {weight} (limit {limit})");
    }
}

/// A finished shared read leaves nothing behind: after `invalidate_key` the next caller reads and
/// decodes again instead of getting the old value from the finished flight.
#[tokio::test]
async fn shared_decode_reads_again_after_its_key_is_invalidated() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let io = RunIo::in_memory("p", 8 << 20, None, 0, Arc::new(Metrics::default())).unwrap();
    let key = "p/runs/i.krun";
    io.put_if_absent(key, Bytes::from_static(b"0123456789")).await.unwrap();
    let n = Arc::new(AtomicUsize::new(0));
    io.get_decoded_shared(key, 0, 4, || true, counting_decode(&n, 64)).await.unwrap();
    io.get_decoded_shared(key, 0, 4, || true, counting_decode(&n, 64)).await.unwrap();
    assert_eq!(n.load(Ordering::SeqCst), 1, "the second read was not served from the cache");
    io.invalidate_key(key);
    let gets = io.s3_range_gets();
    io.get_decoded_shared(key, 0, 4, || true, counting_decode(&n, 64)).await.unwrap();
    assert_eq!(n.load(Ordering::SeqCst), 2, "an invalidated key was served from a finished flight");
    assert_eq!(io.s3_range_gets(), gets + 1);
}
