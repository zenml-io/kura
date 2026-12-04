//! `kura check-store` (`check_store.rs`): passes on stores that give Kura what it needs, and
//! fails with the right check marked FAIL on stores that break one guarantee each.

use std::collections::HashMap;
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::StreamExt;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions,
    PutPayload, PutResult, Result as OsResult,
};

use crate::check_store::{run, run_with_io, CheckReport, CheckStoreArgs};
use crate::metrics::Metrics;
use crate::s3_mock::{MockS3, PutBehavior, BUCKET};
use crate::store::RunIo;

const CHECKS: [&str; 6] = ["create-only", "cas-race", "create-race", "read-after-write", "list-after-write", "cleanup"];
/// The five store behaviours, without the `cleanup` row.
const STORE_CHECKS: &[&str] = CHECKS.split_at(5).0;
/// Probe keys besides the one `create-race` key per round.
const FIXED_KEYS: usize = 6;

fn passed(report: &CheckReport, id: &str) -> bool {
    report.checks.iter().find(|c| c.id == id).unwrap_or_else(|| panic!("no check {id}")).passed
}

fn assert_all_pass(report: &CheckReport) {
    assert!(report.passed(), "{}", report.render_table());
    assert_eq!(report.checks.iter().map(|c| c.id).collect::<Vec<_>>(), CHECKS);
    assert!(report.cleanup.ok(), "{:?}", report.cleanup);
    assert_eq!(report.cleanup.removed, FIXED_KEYS + report.create_race.rounds, "exactly the probe keys: {:?}", report.cleanup);
    assert!(report.race.winners_per_round.iter().all(|w| *w == 1));
    let cr = &report.create_race;
    assert!(cr.winners_per_round.len() == cr.rounds && cr.winners_per_round.iter().all(|w| *w == 1), "{cr:?}");
    assert_eq!(cr.recreate_refused as usize, cr.rounds, "{cr:?}");
    assert_eq!(cr.precondition_failed + cr.conflict_exhausted, ((cr.concurrency - 1) * cr.rounds) as u32, "every loser accounted for: {cr:?}");
    assert!(cr.errors.is_empty(), "{cr:?}");
}

fn args(concurrency: u16, rounds: u16) -> CheckStoreArgs {
    CheckStoreArgs {
        s3_endpoint: String::new(),
        s3_bucket: BUCKET.into(),
        s3_region: "us-east-1".into(),
        s3_access_key: "k".into(),
        s3_secret_key: "s".into(),
        s3_session_token: None,
        s3_prefix: "kura".into(),
        s3_max_retries: 0,
        data_dir: None,
        concurrency,
        rounds,
        json: false,
    }
}

async fn check(store: Arc<dyn ObjectStore>) -> CheckReport {
    let io = RunIo::with_shared_store(store, "kura", 1 << 20, None, 0, Arc::new(Metrics::default())).unwrap();
    run_with_io(&io, "test".into(), "_kura_check_store/T", 8, 3).await
}

#[tokio::test]
async fn local_data_dir_passes_and_leaves_no_probe_files() {
    let dir = tempfile::tempdir().unwrap();
    let report = run(&CheckStoreArgs { data_dir: Some(dir.path().to_path_buf()), ..args(16, 5) }).await.unwrap();
    assert_all_pass(&report);
    assert!(!dir.path().join("kura").exists(), "probe directories left behind");
    let table = report.render_table();
    assert!(table.contains("cas-race") && table.contains("result: PASS"), "{table}");
}

#[tokio::test]
async fn local_data_dir_keeps_directories_that_existed_before() {
    let dir = tempfile::tempdir().unwrap();
    let probe_root = dir.path().join("kura/_kura_check_store");
    std::fs::create_dir_all(&probe_root).unwrap();
    let report = run(&CheckStoreArgs { data_dir: Some(dir.path().to_path_buf()), ..args(4, 1) }).await.unwrap();
    assert_all_pass(&report);
    assert!(probe_root.is_dir(), "pre-existing prefix directories must survive");
    assert_eq!(std::fs::read_dir(&probe_root).unwrap().count(), 0, "this run's own probe directory is removed");
}

#[tokio::test]
async fn unreachable_endpoint_is_an_error_not_a_report() {
    let err = run(&CheckStoreArgs { s3_endpoint: "http://127.0.0.1:1".into(), ..args(2, 1) }).await.unwrap_err();
    assert!(err.to_string().contains("list"), "{err}");
}

#[tokio::test]
async fn in_memory_store_passes() {
    assert_all_pass(&check(Arc::new(InMemory::new())).await);
}

#[tokio::test]
async fn compliant_http_s3_passes_and_cleans_up() {
    let mock = MockS3::start(PutBehavior::Compliant).await;
    let report = run(&CheckStoreArgs { s3_endpoint: format!("http://{}", mock.addr), ..args(16, 5) }).await.unwrap();
    assert_all_pass(&report);
    assert_eq!(report.race.precondition_failed, 5 * 15);
    assert_eq!((report.create_race.precondition_failed, report.create_race.conflict_409), (5 * 15, 0));
    assert!(mock.keys().is_empty(), "probe objects left: {:?}", mock.keys());
}

#[tokio::test]
async fn http_s3_that_answers_409_to_racing_losers_passes_and_reports_the_409s() {
    let mock = MockS3::start(PutBehavior::Compliant).await;
    let io = mock.run_io(0);
    mock.set_behavior(PutBehavior::ConflictWhileBusy { hold_ms: 30 });
    let report = run_with_io(&io, "mock".into(), "_kura_check_store/C", 8, 2).await;
    assert_all_pass(&report);
    assert!(report.race.conflict_409 > 0, "{:?}", report.race);
    assert!(report.checks[1].detail.contains("x 409 retried"), "{}", report.checks[1].detail);
    assert!(report.create_race.conflict_409 > 0, "{:?}", report.create_race);
    assert!(report.checks[2].detail.contains("x 409 retried"), "{}", report.checks[2].detail);
    assert!(mock.keys().is_empty());
}

#[tokio::test]
async fn locked_http_bucket_fails_every_write_check_without_hanging() {
    let mock = MockS3::start(PutBehavior::FixedStatus(409)).await;
    let io = mock.run_io(0);
    let report = run_with_io(&io, "mock".into(), "_kura_check_store/L", 4, 1).await;
    assert!(!report.passed());
    for &id in STORE_CHECKS {
        assert!(!passed(&report, id), "{id} must fail on a locked bucket: {}", report.render_table());
    }
    assert!(report.checks[0].detail.contains("409 Conflict"), "{}", report.checks[0].detail);
}

#[tokio::test]
async fn store_that_ignores_if_none_match_fails_create_only() {
    let report = check(Flawed::new(Flaw::IgnoresCreateOnly)).await;
    assert!(!passed(&report, "create-only"), "{}", report.render_table());
    assert!(report.checks[0].detail.contains("If-None-Match"));
    assert!(!passed(&report, "create-race"), "{}", report.render_table());
    assert!(report.checks[2].detail.contains("split brain"), "{}", report.checks[2].detail);
    assert!(report.create_race.winners_per_round.iter().all(|w| *w == 8), "{:?}", report.create_race);
    assert!(passed(&report, "cas-race") && passed(&report, "list-after-write"), "{}", report.render_table());
    assert!(passed(&report, "cleanup"), "{}", report.render_table());
    assert!(!report.passed());
}

#[tokio::test]
async fn store_that_ignores_if_none_match_but_409s_concurrent_writers_fails_the_create_race() {
    // Racing creators get 409 until they give up (the winner holds the key longer than Kura's
    // whole 409 backoff), so each round has exactly one winner; only the quiet re-create after
    // the round shows that the store never evaluates `If-None-Match: *`.
    let mock = MockS3::start(PutBehavior::IgnoreIfNoneMatchConflictWhileBusy { hold_ms: 500 }).await;
    let report = run_with_io(&mock.run_io(0), "mock".into(), "_kura_check_store/N", 4, 1).await;
    let cr = &report.create_race;
    assert_eq!((cr.winners_per_round.as_slice(), cr.conflict_exhausted), ([1].as_slice(), 3), "{}", report.render_table());
    assert!(!passed(&report, "create-race"), "{}", report.render_table());
    assert!(report.checks[2].detail.contains("quiet re-create of the existing key was STORED"), "{}", report.checks[2].detail);
    assert_eq!(cr.recreate_refused, 0);
    assert!(passed(&report, "cas-race") && passed(&report, "cleanup"), "{}", report.render_table());
    assert!(mock.keys().is_empty(), "probe objects left: {:?}", mock.keys());
}

#[tokio::test]
async fn store_that_ignores_if_match_fails_the_race_with_split_brain() {
    let report = check(Flawed::new(Flaw::IgnoresIfMatch)).await;
    assert!(!passed(&report, "cas-race"), "{}", report.render_table());
    assert!(report.checks[1].detail.contains("split brain"), "{}", report.checks[1].detail);
    assert!(report.race.winners_per_round.iter().all(|w| *w == 8));
    assert!(passed(&report, "create-only") && passed(&report, "list-after-write"));
}

#[tokio::test]
async fn store_with_stale_reads_fails_read_after_write() {
    let report = check(Flawed::new(Flaw::StaleReadAfterUpdate)).await;
    assert!(!passed(&report, "read-after-write"), "{}", report.render_table());
    assert!(passed(&report, "create-only") && passed(&report, "list-after-write"), "{}", report.render_table());
}

#[tokio::test]
async fn store_whose_list_misses_new_keys_fails_list_after_write_and_is_still_cleaned() {
    let store = Flawed::new(Flaw::ListOmitsNewest);
    let report = check(store.clone()).await;
    assert!(!passed(&report, "list-after-write"), "{}", report.render_table());
    assert!(passed(&report, "create-only") && passed(&report, "cas-race") && passed(&report, "read-after-write"));
    let left: Vec<_> = store.inner.list(None).collect::<Vec<_>>().await;
    assert!(left.is_empty(), "cleanup must delete the keys it wrote even when LIST hides them: {left:?}");
}

#[tokio::test]
async fn store_that_ignores_if_match_but_409s_concurrent_writers_fails_the_race() {
    // Every racing loser gets 409 until it gives up (the winner holds the key longer than Kura's
    // whole 409 backoff), so each round has exactly one winner; only the stale-ETag PUT after the
    // round shows that the store never compares `If-Match`.
    let mock = MockS3::start(PutBehavior::IgnoreIfMatchConflictWhileBusy { hold_ms: 500 }).await;
    let report = run_with_io(&mock.run_io(0), "mock".into(), "_kura_check_store/I", 4, 1).await;
    assert_eq!(report.race.winners_per_round, [1], "{}", report.render_table());
    assert!(!passed(&report, "cas-race"), "{}", report.render_table());
    assert!(report.checks[1].detail.contains("stale pre-round ETag was STORED"), "{}", report.checks[1].detail);
    assert_eq!(report.race.stale_etag_refused, 0);
    assert!(!report.passed());
}

#[tokio::test]
async fn bucket_that_denies_delete_fails_cleanup_and_the_whole_run() {
    let mock = MockS3::start(PutBehavior::Compliant).await;
    mock.deny_deletes();
    let report = run(&CheckStoreArgs { s3_endpoint: format!("http://{}", mock.addr), ..args(4, 1) }).await.unwrap();
    for &id in STORE_CHECKS {
        assert!(passed(&report, id), "{id}: {}", report.render_table());
    }
    assert!(!passed(&report, "cleanup") && !report.passed(), "{}", report.render_table());
    let keys = FIXED_KEYS + 1; // one create-race round
    assert_eq!((report.cleanup.removed, report.cleanup.errors.len(), report.cleanup.leftover.len()), (0, keys, keys), "{:?}", report.cleanup);
    let table = report.render_table();
    assert!(table.contains("s3:DeleteObject") && table.contains("result: FAIL"), "{table}");
}

#[tokio::test]
async fn password_in_the_endpoint_url_never_reaches_any_output() {
    const PW: &str = "Sup3rS3cretPw";
    let err = run(&CheckStoreArgs { s3_endpoint: format!("http://kurauser:{PW}@127.0.0.1:1"), ..args(2, 1) }).await.unwrap_err();
    assert!(!err.contains(PW) && err.contains("list"), "{err}");
    // A store whose every PUT and DELETE fails puts request errors (with URLs) into the report.
    let mock = MockS3::start(PutBehavior::FixedStatus(500)).await;
    mock.deny_deletes();
    let report = run(&CheckStoreArgs { s3_endpoint: format!("http://kurauser:{PW}@{}", mock.addr), ..args(2, 1) }).await.unwrap();
    let (table, json) = (report.render_table(), serde_json::to_string(&report).unwrap());
    assert!(!report.passed() && table.contains("***@"), "{table}");
    assert!(!table.contains(PW) && !json.contains(PW), "{table}\n{json}");
}

#[test]
fn cli_parses_check_store_flags_and_defaults() {
    use clap::Parser;
    #[derive(Parser)]
    struct Cli {
        #[command(flatten)]
        a: CheckStoreArgs,
    }
    let cli = Cli::try_parse_from(["x", "--s3-bucket", "b", "--concurrency", "4", "--json"]).unwrap();
    assert_eq!((cli.a.s3_bucket.as_str(), cli.a.concurrency, cli.a.rounds, cli.a.json), ("b", 4, 5, true));
    assert!(Cli::try_parse_from(["x", "--concurrency", "1"]).is_err(), "a race needs 2+ writers");
}

// ---- Flawed stores ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum Flaw {
    /// Treats `If-None-Match: *` as a plain overwrite.
    IgnoresCreateOnly,
    /// Treats `If-Match` as a plain overwrite: every racer wins.
    IgnoresIfMatch,
    /// The first GET after a conditional update returns the previous version.
    StaleReadAfterUpdate,
    /// LIST leaves out the most recently written key.
    ListOmitsNewest,
}

#[derive(Debug)]
struct Flawed {
    inner: InMemory,
    flaw: Flaw,
    previous: Mutex<HashMap<String, Bytes>>,
    newest: Mutex<Option<String>>,
}

impl Flawed {
    fn new(flaw: Flaw) -> Arc<Self> {
        Arc::new(Self { inner: InMemory::new(), flaw, previous: Mutex::new(HashMap::new()), newest: Mutex::new(None) })
    }
}

impl fmt::Display for Flawed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Flawed({:?})", self.flaw)
    }
}

#[async_trait]
impl ObjectStore for Flawed {
    async fn put_opts(&self, location: &ObjPath, payload: PutPayload, mut opts: PutOptions) -> OsResult<PutResult> {
        let update = matches!(opts.mode, PutMode::Update(_));
        match (self.flaw, &opts.mode) {
            (Flaw::IgnoresCreateOnly, PutMode::Create) | (Flaw::IgnoresIfMatch, PutMode::Update(_)) => opts.mode = PutMode::Overwrite,
            _ => {}
        }
        let old = self.inner.get(location).await.ok();
        let res = self.inner.put_opts(location, payload, opts).await?;
        if let (Flaw::StaleReadAfterUpdate, true, Some(old)) = (self.flaw, update, old) {
            let old = old.bytes().await?;
            self.previous.lock().unwrap().insert(location.to_string(), old);
        }
        *self.newest.lock().unwrap() = Some(location.to_string());
        Ok(res)
    }

    async fn put_multipart_opts(&self, location: &ObjPath, opts: PutMultipartOptions) -> OsResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &ObjPath, options: GetOptions) -> OsResult<GetResult> {
        let stale = self.previous.lock().unwrap().remove(location.as_ref());
        match stale {
            // Serve the old bytes from a scratch store so the GetResult (and its ETag) is genuine.
            Some(old) => {
                let scratch = InMemory::new();
                scratch.put(location, PutPayload::from(old)).await?;
                scratch.get_opts(location, options).await
            }
            None => self.inner.get_opts(location, options).await,
        }
    }

    async fn get_range(&self, location: &ObjPath, range: Range<u64>) -> OsResult<Bytes> {
        self.inner.get_range(location, range).await
    }

    async fn delete(&self, location: &ObjPath) -> OsResult<()> {
        self.inner.delete(location).await
    }

    fn list(&self, prefix: Option<&ObjPath>) -> BoxStream<'static, OsResult<ObjectMeta>> {
        let hide = match self.flaw {
            Flaw::ListOmitsNewest => self.newest.lock().unwrap().clone(),
            _ => None,
        };
        self.inner.list(prefix).filter(move |m| futures::future::ready(!matches!((m, &hide), (Ok(m), Some(h)) if m.location.as_ref() == h))).boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&ObjPath>) -> OsResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &ObjPath, to: &ObjPath) -> OsResult<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &ObjPath, to: &ObjPath) -> OsResult<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}
