//! `kura check-store`: probe an object store for the five behaviours Kura's `CURRENT` protocol
//! depends on, before anyone deploys on it. Every probe object lives under
//! `<prefix>/_kura_check_store/<ulid>/`; afterwards exactly the keys the checks wrote are
//! deleted, pass or fail, and a sixth row (`cleanup`) fails if any of them could not be deleted.
//!
//! 1. `create-only`: `If-None-Match: *` refuses to overwrite (a second writer cannot re-create
//!    `CURRENT` or overwrite an immutable run).
//! 2. `cas-race`: N concurrent `If-Match` PUTs with the same ETag, several rounds; exactly one may
//!    win per round, and the stored bytes must be the winner's. Two winners is split brain. After
//!    each round, with no writer in flight, one more PUT names the pre-round (now stale) ETag and
//!    must get `412` and change nothing: a store that ignores `If-Match` but answers concurrent
//!    writers with `409` would otherwise pass the race.
//! 3. `create-race`: N concurrent `If-None-Match: *` PUTs of one fresh key per round; exactly one
//!    may be stored, the stored bytes must be the winner's, and a further create with no writer in
//!    flight must get `412` and change nothing (two Kura writers bootstrapping `CURRENT` at once,
//!    or a store that ignores `If-None-Match` but answers concurrent writers with `409`).
//! 4. `read-after-write`: a GET straight after a create and after a conditional update returns the
//!    new bytes and ETag (Kura's reconcile step reads `CURRENT` right after a failed CAS).
//! 5. `list-after-write`: a LIST straight after a create shows the new key (orphan GC lists).
//! 6. `cleanup`: every probe key was deleted and a HEAD and a LIST confirm it. Kura deletes
//!    objects for orphan GC, compaction reclaim and GDPR purge, so a key without
//!    `s3:DeleteObject` fails here.
//!
//! Every write goes through the same `RunIo` methods the engine uses, including the bounded
//! in-place retries on `409 Conflict` (`store.rs` `retry_conflicts`).

use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use serde::Serialize;

use crate::metrics::Metrics;
use crate::model::Result;
use crate::store::{CasOutcome, PutOutcome, RunIo, S3Config, CONFLICT_ATTEMPTS};

const PROBE_ROOT: &str = "_kura_check_store";
const LIST_OBJECTS: usize = 3;
const STALE_PROBE: &[u8] = b"stale-etag-probe";
const RECREATE_PROBE: &[u8] = b"quiet-recreate-probe";
/// First sleep of the create race's 409 backoff; doubles per retry, plus up to as much jitter
/// (same schedule as `store.rs` `retry_conflicts`).
const CREATE_BACKOFF_MS: u64 = 20;

#[derive(clap::Args, Debug, Clone)]
pub struct CheckStoreArgs {
    #[arg(long, env = "KURA_S3_ENDPOINT", default_value = "http://127.0.0.1:19000")]
    pub s3_endpoint: String,
    #[arg(long, env = "KURA_S3_BUCKET", default_value = "kura-engine")]
    pub s3_bucket: String,
    #[arg(long, env = "KURA_S3_REGION", default_value = "us-east-1")]
    pub s3_region: String,
    #[arg(long, env = "KURA_S3_ACCESS_KEY", default_value = "kuraadmin")]
    pub s3_access_key: String,
    #[arg(long, env = "KURA_S3_SECRET_KEY", default_value = "kurabenchpassword", hide_env_values = true)]
    pub s3_secret_key: String,
    /// Optional temporary AWS STS / SSO session token (`x-amz-security-token`).
    #[arg(long, env = "KURA_S3_SESSION_TOKEN", hide_env_values = true)]
    pub s3_session_token: Option<String>,
    #[arg(long, env = "KURA_S3_PREFIX", default_value = "kura")]
    pub s3_prefix: String,
    /// Retries object_store makes on its own (5xx, timeouts, and 409 on `If-Match`) before Kura's
    /// own 409 retries see an answer. 0 shows every raw 409 in the report.
    #[arg(long, default_value_t = 0)]
    pub s3_max_retries: usize,
    /// Check a local `--data-dir` instead of S3 (takes the directory's writer lock, so stop any
    /// Kura writer using it first).
    #[arg(long, env = "KURA_DATA_DIR")]
    pub data_dir: Option<PathBuf>,
    /// Concurrent conditional writers per race round (2..=256).
    #[arg(long, default_value_t = 16, value_parser = clap::value_parser!(u16).range(2..=256))]
    pub concurrency: u16,
    /// Race rounds (1..=100).
    #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u16).range(1..=100))]
    pub rounds: u16,
    /// Print the report as JSON instead of a table.
    #[arg(long, default_value_t = false)]
    pub json: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct CheckResult {
    pub id: &'static str,
    pub passed: bool,
    pub detail: String,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct RaceStats {
    pub rounds: usize,
    pub concurrency: usize,
    pub winners_per_round: Vec<usize>,
    /// Losers answered `412 Precondition Failed`.
    pub precondition_failed: u32,
    /// `409 Conflict` answers Kura retried past (counted per request).
    pub conflict_409: u32,
    /// Writers that got 409 on every attempt.
    pub conflict_exhausted: u32,
    /// Rounds whose stale-ETag PUT was refused with 412 and left the winner's bytes in place.
    pub stale_etag_refused: u32,
    pub errors: Vec<String>,
}

/// The `create-race` check's counts (one fresh key per round, created with `If-None-Match: *`).
#[derive(Debug, Clone, Default, Serialize)]
pub struct CreateRaceStats {
    pub rounds: usize,
    pub concurrency: usize,
    pub winners_per_round: Vec<usize>,
    /// Losers answered `412 Precondition Failed`.
    pub precondition_failed: u32,
    /// `409 Conflict` answers Kura retried past (counted per request).
    pub conflict_409: u32,
    /// Writers that got 409 on every attempt.
    pub conflict_exhausted: u32,
    /// Rounds whose quiet re-create (no writer in flight) was refused with 412 and left the
    /// winner's bytes in place.
    pub recreate_refused: u32,
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Cleanup {
    /// Probe keys whose DELETE succeeded.
    pub removed: usize,
    /// Probe keys still present after cleanup (HEAD or LIST still shows them).
    pub leftover: Vec<String>,
    /// DELETE, HEAD or LIST requests that failed during cleanup.
    pub errors: Vec<String>,
}

impl Cleanup {
    pub fn ok(&self) -> bool {
        self.leftover.is_empty() && self.errors.is_empty()
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct CheckReport {
    pub target: String,
    pub probe_prefix: String,
    pub checks: Vec<CheckResult>,
    pub race: RaceStats,
    pub create_race: CreateRaceStats,
    pub cleanup: Cleanup,
}

impl CheckReport {
    pub fn passed(&self) -> bool {
        self.checks.iter().all(|c| c.passed) && self.cleanup.ok()
    }

    pub fn render_table(&self) -> String {
        let mut out = format!("kura check-store: {}\nprobe prefix: {}\n\n", self.target, self.probe_prefix);
        out.push_str(&format!("{:<18} {:<6} detail\n", "check", "result"));
        for c in &self.checks {
            out.push_str(&format!("{:<18} {:<6} {}\n", c.id, if c.passed { "PASS" } else { "FAIL" }, c.detail));
        }
        out.push_str(&format!("\nresult: {}\n", if self.passed() { "PASS" } else { "FAIL" }));
        out
    }

    /// Run every human-readable string in the report through `f` (credential redaction).
    fn redact(&mut self, f: impl Fn(&str) -> String) {
        let each = |v: &mut Vec<String>| v.iter_mut().for_each(|s| *s = f(s));
        self.target = f(&self.target);
        self.probe_prefix = f(&self.probe_prefix);
        self.checks.iter_mut().for_each(|c| c.detail = f(&c.detail));
        each(&mut self.race.errors);
        each(&mut self.create_race.errors);
        each(&mut self.cleanup.leftover);
        each(&mut self.cleanup.errors);
    }
}

/// Open the store named by `args` and run every check. The error text (exit 2) and every string
/// in the report have any password embedded in `--s3-endpoint` removed.
pub async fn run(args: &CheckStoreArgs) -> std::result::Result<CheckReport, String> {
    let redact = |s: &str| redact_secrets(s, &args.s3_endpoint);
    match run_unredacted(args).await {
        Ok(mut report) => {
            report.redact(redact);
            Ok(report)
        }
        Err(e) => Err(redact(&e.to_string())),
    }
}

async fn run_unredacted(args: &CheckStoreArgs) -> Result<CheckReport> {
    let metrics = Arc::new(Metrics::default());
    let probe_rel = format!("{PROBE_ROOT}/{}", ulid::Ulid::new());
    let Some(dir) = &args.data_dir else {
        let cfg = S3Config {
            endpoint: args.s3_endpoint.clone(),
            bucket: args.s3_bucket.clone(),
            region: args.s3_region.clone(),
            access_key: args.s3_access_key.clone(),
            secret_key: args.s3_secret_key.clone(),
            session_token: args.s3_session_token.clone(),
            prefix: args.s3_prefix.clone(),
            allow_http: true,
            max_retries: args.s3_max_retries,
        };
        let io = RunIo::s3(&cfg, 1 << 20, None, 0, metrics)?;
        let target = format!("s3 {} bucket {}", redact_endpoint(&args.s3_endpoint), args.s3_bucket);
        return probe(&io, target, &probe_rel, args).await;
    };
    // LocalCasStore creates directories for every key and leaves them behind when the key is
    // deleted. Remove only the directories this run created: the `<ulid>` probe directories
    // always, `_kura_check_store` and the prefix directory only if they did not exist before.
    let base = dir.join(args.s3_prefix.trim_matches('/'));
    let shared = [base.join(PROBE_ROOT), base.clone()];
    let existed: Vec<bool> = shared.iter().map(|p| p.exists()).collect();
    let io = RunIo::local_dir(dir.clone(), &args.s3_prefix, false, 1 << 20, metrics)?;
    let report = probe(&io, format!("local data-dir {}", dir.display()), &probe_rel, args).await;
    let ours = [base.join(format!("{probe_rel}/list")), base.join(&probe_rel)];
    let created = shared.iter().zip(&existed).filter(|(_, e)| !**e).map(|(p, _)| p.clone());
    for path in ours.into_iter().chain(created) {
        let _ = std::fs::remove_dir(path); // only ever removes an empty directory
    }
    report
}

async fn probe(io: &RunIo, target: String, probe_rel: &str, args: &CheckStoreArgs) -> Result<CheckReport> {
    // Reachability and credentials: if even a LIST fails there is nothing to check (exit 2).
    io.list_direct_keys(probe_rel).await?;
    Ok(run_with_io(io, target, probe_rel, usize::from(args.concurrency), usize::from(args.rounds)).await)
}

/// Every key the checks may write, named in one place so cleanup deletes exactly these and never
/// anything else a LIST happens to return.
struct ProbeKeys {
    root_rel: String,
    list_rel: String,
    create: String,
    race: String,
    /// One fresh key per `create-race` round, directly under the probe root (so the root LIST in
    /// `cleanup` sees any that survive).
    create_race: Vec<String>,
    read: String,
    list: Vec<String>,
}

impl ProbeKeys {
    fn new(io: &RunIo, probe_rel: &str, rounds: usize) -> Self {
        let key = |name: &str| io.prefixed_key(&format!("{probe_rel}/{name}"));
        let list_rel = format!("{probe_rel}/list");
        let list = (0..LIST_OBJECTS).map(|i| io.prefixed_key(&format!("{list_rel}/obj-{i}"))).collect();
        let create_race = (0..rounds).map(|r| key(&format!("create-race-{r}"))).collect();
        Self { root_rel: probe_rel.to_string(), list_rel, create: key("create"), race: key("race"), create_race, read: key("read"), list }
    }

    fn all(&self) -> impl Iterator<Item = &String> {
        [&self.create, &self.race, &self.read].into_iter().chain(&self.create_race).chain(&self.list)
    }
}

/// Run all checks under `probe_rel` (relative to the store prefix), then delete every probe object.
pub(crate) async fn run_with_io(io: &RunIo, target: String, probe_rel: &str, concurrency: usize, rounds: usize) -> CheckReport {
    let keys = ProbeKeys::new(io, probe_rel, rounds);
    let mut race = RaceStats { rounds, concurrency, ..RaceStats::default() };
    let mut create_race = CreateRaceStats { rounds, concurrency, ..CreateRaceStats::default() };
    let mut checks = vec![
        outcome("create-only", check_create_only(io, &keys.create).await),
        outcome("cas-race", check_race(io, &keys.race, &mut race).await),
        outcome("create-race", check_create_race(io, &keys.create_race, &mut create_race).await),
        outcome("read-after-write", check_read_after_write(io, &keys.read).await),
        outcome("list-after-write", check_list_after_write(io, &keys.list_rel, &keys.list).await),
    ];
    let cleanup = cleanup(io, &keys).await;
    checks.push(cleanup_check(&cleanup, keys.all().count()));
    CheckReport { target, probe_prefix: io.prefixed_key(probe_rel), checks, race, create_race, cleanup }
}

/// A check either passes with a summary or fails with the reason; a storage error fails it too.
type CheckOut = std::result::Result<String, String>;

fn outcome(id: &'static str, res: Result<CheckOut>) -> CheckResult {
    match res {
        Ok(Ok(detail)) => CheckResult { id, passed: true, detail },
        Ok(Err(detail)) => CheckResult { id, passed: false, detail },
        Err(e) => CheckResult { id, passed: false, detail: format!("storage error: {e}") },
    }
}

async fn check_create_only(io: &RunIo, key: &str) -> Result<CheckOut> {
    if !matches!(io.put_if_absent(key, Bytes::from_static(b"first")).await?, CasOutcome::Stored { .. }) {
        return Ok(Err("first create-only PUT of a fresh key was refused".into()));
    }
    if let CasOutcome::Stored { .. } = io.put_if_absent(key, Bytes::from_static(b"second")).await? {
        return Ok(Err("second create-only PUT was stored: the store ignores `If-None-Match: *`, so two writers could both create CURRENT".into()));
    }
    match io.get_with_etag(key).await? {
        Some((b, _)) if b.as_ref() == b"first" => Ok(Ok("second create refused with 412; first payload intact".into())),
        Some(_) => Ok(Err("second create reported 412 but overwrote the first payload".into())),
        None => Ok(Err("object vanished after create".into())),
    }
}

async fn check_race(io: &RunIo, key: &str, stats: &mut RaceStats) -> Result<CheckOut> {
    io.put_if_absent(key, Bytes::from_static(b"seed")).await?;
    let mut failures = Vec::new();
    for round in 0..stats.rounds {
        let Some((_, etag)) = io.get_with_etag(key).await? else { return Ok(Err("race object vanished".into())) };
        let payloads: Vec<Bytes> = (0..stats.concurrency).map(|i| Bytes::from(format!("round-{round}-writer-{i}"))).collect();
        let results = futures::future::join_all(payloads.iter().map(|p| io.put_if_match_counting(key, &etag, p.clone()))).await;
        let mut winners = Vec::new();
        for (i, res) in results.into_iter().enumerate() {
            match res {
                Ok((PutOutcome::Stored { etag }, c)) => {
                    stats.conflict_409 += c;
                    winners.push((i, etag));
                }
                Ok((PutOutcome::PreconditionFailed, c)) => {
                    stats.conflict_409 += c;
                    stats.precondition_failed += 1;
                }
                Ok((PutOutcome::ConflictRetry, c)) => {
                    stats.conflict_409 += c;
                    stats.conflict_exhausted += 1;
                }
                Err(e) => stats.errors.push(e.to_string()),
            }
        }
        stats.winners_per_round.push(winners.len());
        match winners.as_slice() {
            [(i, won_etag)] => match verify_round(io, key, &etag, &payloads[*i], won_etag).await? {
                Ok(()) => stats.stale_etag_refused += 1,
                Err(why) => failures.push(format!("round {round}: {why}")),
            },
            [] => failures.push(format!("round {round}: no writer won")),
            many => failures.push(format!("round {round}: {} writers won (split brain)", many.len())),
        }
    }
    if !stats.errors.is_empty() {
        failures.push(format!("{} request error(s), first: {}", stats.errors.len(), stats.errors[0]));
    }
    let summary = format!(
        "{} rounds x {} writers; winners per round {:?}; losers: {} x 412, {} gave up after 409; {} x 409 retried; stale-ETag PUT refused with 412 in {}/{} rounds",
        stats.rounds,
        stats.concurrency,
        stats.winners_per_round,
        stats.precondition_failed,
        stats.conflict_exhausted,
        stats.conflict_409,
        stats.stale_etag_refused,
        stats.rounds
    );
    Ok(if failures.is_empty() { Ok(summary) } else { Err(format!("{}; {summary}", failures.join("; "))) })
}

/// After a round with one winner and no writer in flight: the stored bytes and ETag are the
/// winner's, and a PUT naming the pre-round ETag (`stale`) gets `412` and changes nothing. This is
/// the step that catches a store that never compares `If-Match` but answers every concurrent
/// writer with `409`: the race alone sees one winner there, yet a fenced-out Kura writer holding
/// an old ETag could still overwrite `CURRENT`.
async fn verify_round(io: &RunIo, key: &str, stale: &str, won: &Bytes, won_etag: &str) -> Result<std::result::Result<(), String>> {
    let intact = |got: Option<(Bytes, String)>| matches!(got, Some((b, e)) if b == *won && e == won_etag);
    if !intact(io.get_with_etag(key).await?) {
        return Ok(Err("stored value or ETag is not the single winner's".into()));
    }
    let why = match io.put_if_match(key, stale, Bytes::from_static(STALE_PROBE)).await {
        Ok(CasOutcome::PreconditionFailed) => None,
        Ok(CasOutcome::Stored { .. }) => Some(
            "a PUT naming the stale pre-round ETag was STORED: the store ignores `If-Match`, so a fenced-out writer could overwrite CURRENT".to_string(),
        ),
        Err(e) => Some(format!("a PUT naming the stale pre-round ETag got {e} instead of 412")),
    };
    if let Some(why) = why {
        return Ok(Err(why));
    }
    Ok(if intact(io.get_with_etag(key).await?) {
        Ok(())
    } else {
        Err("the stale-ETag PUT was refused but the winner's bytes or ETag changed".into())
    })
}

/// Each round, `concurrency` writers create the same fresh key with `If-None-Match: *` at once.
/// Exactly one may be stored and the stored bytes and ETag must be its; then, with no writer in
/// flight, one more create of that key must get `412` and change nothing. That last step catches
/// a store that never evaluates `If-None-Match` but answers concurrent writers with `409`: the
/// race alone sees one winner there, yet a second Kura writer bootstrapping later could still
/// overwrite `CURRENT`.
async fn check_create_race(io: &RunIo, keys: &[String], stats: &mut CreateRaceStats) -> Result<CheckOut> {
    let mut failures = Vec::new();
    for (round, key) in keys.iter().enumerate() {
        let payloads: Vec<Bytes> = (0..stats.concurrency).map(|i| Bytes::from(format!("create-round-{round}-writer-{i}"))).collect();
        let results = futures::future::join_all(payloads.iter().map(|p| put_if_absent_counting(io, key, p.clone()))).await;
        let mut winners = Vec::new();
        for (i, res) in results.into_iter().enumerate() {
            match res {
                Ok((PutOutcome::Stored { etag }, c)) => {
                    stats.conflict_409 += c;
                    winners.push((i, etag));
                }
                Ok((PutOutcome::PreconditionFailed, c)) => {
                    stats.conflict_409 += c;
                    stats.precondition_failed += 1;
                }
                Ok((PutOutcome::ConflictRetry, c)) => {
                    stats.conflict_409 += c;
                    stats.conflict_exhausted += 1;
                }
                Err(e) => stats.errors.push(e.to_string()),
            }
        }
        stats.winners_per_round.push(winners.len());
        match winners.as_slice() {
            [(i, won_etag)] => match verify_create_round(io, key, &payloads[*i], won_etag).await? {
                Ok(()) => stats.recreate_refused += 1,
                Err(why) => failures.push(format!("round {round}: {why}")),
            },
            [] => failures.push(format!("round {round}: no writer created the key")),
            many => failures.push(format!("round {round}: {} writers created the same key (split brain)", many.len())),
        }
    }
    if !stats.errors.is_empty() {
        failures.push(format!("{} request error(s), first: {}", stats.errors.len(), stats.errors[0]));
    }
    let summary = format!(
        "{} rounds x {} writers; winners per round {:?}; losers: {} x 412, {} gave up after 409; {} x 409 retried; quiet re-create refused with 412 in {}/{} rounds",
        stats.rounds,
        stats.concurrency,
        stats.winners_per_round,
        stats.precondition_failed,
        stats.conflict_exhausted,
        stats.conflict_409,
        stats.recreate_refused,
        stats.rounds
    );
    Ok(if failures.is_empty() { Ok(summary) } else { Err(format!("{}; {summary}", failures.join("; "))) })
}

/// After a create round with one winner: the stored bytes and ETag are the winner's, and one more
/// `If-None-Match: *` PUT gets `412` and changes nothing.
async fn verify_create_round(io: &RunIo, key: &str, won: &Bytes, won_etag: &str) -> Result<std::result::Result<(), String>> {
    let intact = |got: Option<(Bytes, String)>| matches!(got, Some((b, e)) if b == *won && e == won_etag);
    if !intact(io.get_with_etag(key).await?) {
        return Ok(Err("stored value or ETag is not the single winner's".into()));
    }
    let why = match io.put_if_absent(key, Bytes::from_static(RECREATE_PROBE)).await {
        Ok(CasOutcome::PreconditionFailed) => None,
        Ok(CasOutcome::Stored { .. }) => Some(
            "a quiet re-create of the existing key was STORED: the store ignores `If-None-Match: *`, so a second writer could overwrite CURRENT".to_string(),
        ),
        Err(e) => Some(format!("a quiet re-create of the existing key got {e} instead of 412")),
    };
    if let Some(why) = why {
        return Ok(Err(why));
    }
    Ok(if intact(io.get_with_etag(key).await?) {
        Ok(())
    } else {
        Err("the quiet re-create was refused but the winner's bytes or ETag changed".into())
    })
}

/// `RunIo::put_if_absent`, but reporting how many `409` answers it retried past and returning
/// `PutOutcome::ConflictRetry` (not an error) when all `CONFLICT_ATTEMPTS` got 409, like
/// `put_if_match_counting`. It sends the same single requests (`try_put_if_absent`) on the same
/// backoff schedule; it lives here so the report can count 409s without changing `store.rs`.
async fn put_if_absent_counting(io: &RunIo, key: &str, bytes: Bytes) -> Result<(PutOutcome, u32)> {
    let mut conflicts = 0;
    loop {
        let outcome = io.try_put_if_absent(key, bytes.clone()).await?;
        if outcome != PutOutcome::ConflictRetry {
            return Ok((outcome, conflicts));
        }
        conflicts += 1;
        if conflicts >= CONFLICT_ATTEMPTS {
            return Ok((PutOutcome::ConflictRetry, conflicts));
        }
        let base = CREATE_BACKOFF_MS << (conflicts - 1);
        let jitter = (ulid::Ulid::new().random() as u64) % base.max(1);
        tokio::time::sleep(std::time::Duration::from_millis(base + jitter)).await;
    }
}

async fn check_read_after_write(io: &RunIo, key: &str) -> Result<CheckOut> {
    let CasOutcome::Stored { etag: e1 } = io.put_if_absent(key, Bytes::from_static(b"version-1")).await? else {
        return Ok(Err("create of a fresh key was refused".into()));
    };
    match io.get_with_etag(key).await? {
        Some((b, e)) if b.as_ref() == b"version-1" && e == e1 => {}
        Some((_, e)) => return Ok(Err(format!("GET after create returned stale bytes or ETag ({e}, wrote {e1})"))),
        None => return Ok(Err("GET after create returned 404".into())),
    }
    let CasOutcome::Stored { etag: e2 } = io.put_if_match(key, &e1, Bytes::from_static(b"version-2")).await? else {
        return Ok(Err("conditional update with the current ETag was refused".into()));
    };
    if e2 == e1 {
        return Ok(Err("conditional update returned the old ETag".into()));
    }
    match (io.get_with_etag(key).await?, io.head_etag(key).await?) {
        (Some((b, e)), Some(h)) if b.as_ref() == b"version-2" && e == e2 && h == e2 => {
            Ok(Ok("GET and HEAD after create and after update return the new bytes and ETag".into()))
        }
        _ => Ok(Err("GET or HEAD after a conditional update returned the old version".into())),
    }
}

async fn check_list_after_write(io: &RunIo, dir_rel: &str, keys: &[String]) -> Result<CheckOut> {
    for (i, key) in keys.iter().enumerate() {
        io.put_if_absent(key, Bytes::from(format!("list-{i}"))).await?;
        if !io.list_direct_keys(dir_rel).await?.contains(key) {
            return Ok(Err(format!("LIST straight after writing {key} did not show it (orphan GC could miss or mis-time objects)")));
        }
    }
    Ok(Ok(format!("each of {} new keys was listed straight after its write", keys.len())))
}

/// Delete exactly the probe keys (so a store whose LIST misses them is still cleaned, and nothing
/// a LIST returns is ever deleted blind), then confirm with a HEAD per key and a LIST of the probe
/// prefix that none is left. Every failed request is recorded, never ignored.
async fn cleanup(io: &RunIo, keys: &ProbeKeys) -> Cleanup {
    let mut out = Cleanup::default();
    for key in keys.all() {
        match io.delete_object(key).await {
            Ok(true) => out.removed += 1,
            Ok(false) => {}
            Err(e) => out.errors.push(e.to_string()),
        }
    }
    for key in keys.all() {
        match io.head_etag(key).await {
            Ok(None) => {}
            Ok(Some(_)) => out.leftover.push(key.clone()),
            Err(e) => out.errors.push(e.to_string()),
        }
    }
    for dir in [&keys.list_rel, &keys.root_rel] {
        match io.list_direct_keys(dir).await {
            Ok(found) => {
                for key in found {
                    if !out.leftover.contains(&key) {
                        out.leftover.push(key);
                    }
                }
            }
            Err(e) => out.errors.push(e.to_string()),
        }
    }
    out
}

fn cleanup_check(c: &Cleanup, probe_keys: usize) -> CheckResult {
    if c.ok() {
        let detail = format!("deleted the {probe_keys} probe keys; HEAD and LIST confirm none is left");
        return CheckResult { id: "cleanup", passed: true, detail };
    }
    let mut detail = format!(
        "{} probe object(s) left, {} failed request(s); Kura must delete objects for orphan GC, compaction reclaim and GDPR purge (needs s3:DeleteObject)",
        c.leftover.len(),
        c.errors.len()
    );
    if let Some(first) = c.errors.first() {
        detail.push_str(&format!("; first error: {first}"));
    }
    if !c.leftover.is_empty() {
        detail.push_str(&format!("; delete by hand: {}", c.leftover.join(", ")));
    }
    CheckResult { id: "cleanup", passed: false, detail }
}

/// `scheme://user:pass@host/path` -> `scheme://***@host/path`; an endpoint without userinfo is
/// returned unchanged.
pub fn redact_endpoint(endpoint: &str) -> String {
    match split_userinfo(endpoint) {
        Some((scheme, _, rest)) => format!("{scheme}***@{rest}"),
        None => endpoint.to_string(),
    }
}

/// `(scheme_with_slashes, userinfo, host_and_rest)` when the URL's authority has an `@`.
fn split_userinfo(endpoint: &str) -> Option<(&str, &str, &str)> {
    let start = endpoint.find("://")? + 3;
    let authority_end = endpoint[start..].find(['/', '?', '#']).map_or(endpoint.len(), |i| start + i);
    let at = endpoint[start..authority_end].rfind('@')? + start;
    Some((&endpoint[..start], &endpoint[start..at], &endpoint[at + 1..]))
}

/// Remove the credentials embedded in `endpoint` from `text`: the raw endpoint becomes its
/// redacted form, then any remaining copy of the userinfo or the password becomes `***`.
fn redact_secrets(text: &str, endpoint: &str) -> String {
    let Some((_, userinfo, _)) = split_userinfo(endpoint) else { return text.to_string() };
    let mut out = text.replace(endpoint, &redact_endpoint(endpoint));
    let password = userinfo.split_once(':').map(|(_, p)| p).unwrap_or("");
    for secret in [userinfo, password] {
        if !secret.is_empty() {
            out = out.replace(secret, "***");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{redact_endpoint, redact_secrets};

    #[test]
    fn endpoint_userinfo_is_redacted() {
        assert_eq!(redact_endpoint("https://u:p@host:9000/x?y"), "https://***@host:9000/x?y");
        assert_eq!(redact_endpoint("https://host/a@b"), "https://host/a@b", "an @ in the path is not userinfo");
        assert_eq!(redact_endpoint("http://127.0.0.1:19000"), "http://127.0.0.1:19000");
        let ep = "http://user:s3cr3t@h";
        assert_eq!(redact_secrets(&format!("GET {ep}/b/k failed; pw s3cr3t"), ep), "GET http://***@h/b/k failed; pw ***");
    }
}
