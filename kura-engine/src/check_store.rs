//! `kura check-store`: probe an object store for the four behaviours Kura's `CURRENT` protocol
//! depends on, before anyone deploys on it. Every probe object lives under
//! `<prefix>/_kura_check_store/<ulid>/` and is deleted afterwards, pass or fail.
//!
//! 1. `create-only`: `If-None-Match: *` refuses to overwrite (a second writer cannot re-create
//!    `CURRENT` or overwrite an immutable run).
//! 2. `cas-race`: N concurrent `If-Match` PUTs with the same ETag, several rounds; exactly one may
//!    win per round, and the stored bytes must be the winner's. Two winners is split brain.
//! 3. `read-after-write`: a GET straight after a create and after a conditional update returns the
//!    new bytes and ETag (Kura's reconcile step reads `CURRENT` right after a failed CAS).
//! 4. `list-after-write`: a LIST straight after a create shows the new key (orphan GC lists).
//!
//! Every write goes through the same `RunIo` methods the engine uses, including the bounded
//! in-place retries on `409 Conflict` (`store.rs` `retry_conflicts`).

use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use serde::Serialize;

use crate::metrics::Metrics;
use crate::model::Result;
use crate::store::{CasOutcome, PutOutcome, RunIo, S3Config};

const PROBE_ROOT: &str = "_kura_check_store";
const LIST_OBJECTS: usize = 3;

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
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Cleanup {
    pub removed: usize,
    pub leftover: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CheckReport {
    pub target: String,
    pub probe_prefix: String,
    pub checks: Vec<CheckResult>,
    pub race: RaceStats,
    pub cleanup: Cleanup,
}

impl CheckReport {
    pub fn passed(&self) -> bool {
        self.checks.iter().all(|c| c.passed)
    }

    pub fn render_table(&self) -> String {
        let mut out = format!("kura check-store: {}\nprobe prefix: {}\n\n", self.target, self.probe_prefix);
        out.push_str(&format!("{:<18} {:<6} detail\n", "check", "result"));
        for c in &self.checks {
            out.push_str(&format!("{:<18} {:<6} {}\n", c.id, if c.passed { "PASS" } else { "FAIL" }, c.detail));
        }
        out.push_str(&format!("\ncleanup: removed {} probe object(s)", self.cleanup.removed));
        if !self.cleanup.leftover.is_empty() {
            out.push_str(&format!("; could not remove: {}", self.cleanup.leftover.join(", ")));
        }
        out.push_str(&format!("\nresult: {}\n", if self.passed() { "PASS" } else { "FAIL" }));
        out
    }
}

/// Open the store named by `args` and run every check.
pub async fn run(args: &CheckStoreArgs) -> Result<CheckReport> {
    let metrics = Arc::new(Metrics::default());
    let (io, target) = match &args.data_dir {
        Some(dir) => (RunIo::local_dir(dir.clone(), &args.s3_prefix, false, 1 << 20, metrics)?, format!("local data-dir {}", dir.display())),
        None => {
            let cfg = S3Config {
                endpoint: args.s3_endpoint.clone(),
                bucket: args.s3_bucket.clone(),
                region: args.s3_region.clone(),
                access_key: args.s3_access_key.clone(),
                secret_key: args.s3_secret_key.clone(),
                prefix: args.s3_prefix.clone(),
                allow_http: true,
                max_retries: args.s3_max_retries,
            };
            (RunIo::s3(&cfg, 1 << 20, None, 0, metrics)?, format!("s3 {} bucket {}", args.s3_endpoint, args.s3_bucket))
        }
    };
    let probe_rel = format!("{PROBE_ROOT}/{}", ulid::Ulid::new());
    // Reachability and credentials: if even a LIST fails there is nothing to check (exit 2).
    io.list_direct_keys(&probe_rel).await?;
    let report = run_with_io(&io, target, &probe_rel, usize::from(args.concurrency), usize::from(args.rounds)).await;
    if let Some(dir) = &args.data_dir {
        // LocalCasStore leaves empty directories behind; remove ours (innermost first).
        let base = dir.join(args.s3_prefix.trim_matches('/'));
        for rel in [format!("{probe_rel}/list"), probe_rel.clone(), PROBE_ROOT.to_string(), String::new()] {
            let _ = std::fs::remove_dir(base.join(rel)); // only ever removes an empty directory
        }
    }
    Ok(report)
}

/// Run all four checks under `probe_rel` (relative to the store prefix), then delete every probe object.
pub(crate) async fn run_with_io(io: &RunIo, target: String, probe_rel: &str, concurrency: usize, rounds: usize) -> CheckReport {
    let key = |name: &str| io.prefixed_key(&format!("{probe_rel}/{name}"));
    let mut race = RaceStats { rounds, concurrency, ..RaceStats::default() };
    let checks = vec![
        outcome("create-only", check_create_only(io, &key("create")).await),
        outcome("cas-race", check_race(io, &key("race"), &mut race).await),
        outcome("read-after-write", check_read_after_write(io, &key("read")).await),
        outcome("list-after-write", check_list_after_write(io, &format!("{probe_rel}/list")).await),
    ];
    let cleanup = cleanup(io, probe_rel).await;
    CheckReport { target, probe_prefix: io.prefixed_key(probe_rel), checks, race, cleanup }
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
            [(i, won_etag)] => match io.get_with_etag(key).await? {
                Some((b, e)) if b == payloads[*i] && e == *won_etag => {}
                _ => failures.push(format!("round {round}: stored value or ETag is not the single winner's")),
            },
            [] => failures.push(format!("round {round}: no writer won")),
            many => failures.push(format!("round {round}: {} writers won (split brain)", many.len())),
        }
    }
    if !stats.errors.is_empty() {
        failures.push(format!("{} request error(s), first: {}", stats.errors.len(), stats.errors[0]));
    }
    let summary = format!(
        "{} rounds x {} writers; winners per round {:?}; losers: {} x 412, {} gave up after 409; {} x 409 retried",
        stats.rounds, stats.concurrency, stats.winners_per_round, stats.precondition_failed, stats.conflict_exhausted, stats.conflict_409
    );
    Ok(if failures.is_empty() { Ok(summary) } else { Err(format!("{}; {summary}", failures.join("; "))) })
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

async fn check_list_after_write(io: &RunIo, dir_rel: &str) -> Result<CheckOut> {
    for i in 0..LIST_OBJECTS {
        let key = io.prefixed_key(&format!("{dir_rel}/obj-{i}"));
        io.put_if_absent(&key, Bytes::from(format!("list-{i}"))).await?;
        if !io.list_direct_keys(dir_rel).await?.contains(&key) {
            return Ok(Err(format!("LIST straight after writing {key} did not show it (orphan GC could miss or mis-time objects)")));
        }
    }
    Ok(Ok(format!("each of {LIST_OBJECTS} new keys was listed straight after its write")))
}

/// Delete every probe object: the keys the checks write (so a store whose LIST misses them is
/// still cleaned) plus anything LIST shows under the probe prefix; then list again for leftovers.
async fn cleanup(io: &RunIo, probe_rel: &str) -> Cleanup {
    let list_dir = format!("{probe_rel}/list");
    let mut keys: std::collections::BTreeSet<String> = ["create", "race", "read"].iter().map(|n| io.prefixed_key(&format!("{probe_rel}/{n}"))).collect();
    keys.extend((0..LIST_OBJECTS).map(|i| io.prefixed_key(&format!("{list_dir}/obj-{i}"))));
    for dir in [&list_dir, &probe_rel.to_string()] {
        keys.extend(io.list_direct_keys(dir).await.unwrap_or_default());
    }
    let mut out = Cleanup::default();
    for key in &keys {
        match io.delete_object(key).await {
            Ok(true) => out.removed += 1,
            Ok(false) => {}
            Err(e) => out.leftover.push(format!("{key} ({e})")),
        }
    }
    for dir in [&list_dir, &probe_rel.to_string()] {
        out.leftover.extend(io.list_direct_keys(dir).await.unwrap_or_default());
    }
    out
}
