//! `kura --check-store`: does this bucket give Kura the storage guarantees it depends on?
//!
//! Kura coordinates everything through conditional writes on one `CURRENT` object, create-only
//! writes for run objects, read-your-writes on `CURRENT`, and listing for orphan GC. Object
//! stores that call themselves S3-compatible differ on exactly these points, so this check runs
//! the real client (same configuration, retries and error mapping as the engine) against a
//! scratch prefix of the operator's bucket and reports each guarantee as pass or fail.
//!
//! It writes only under `<prefix>/check-store-<ulid>/` and deletes what it wrote.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use serde::Serialize;
use tokio::sync::Barrier;

use crate::engine::Config;
use crate::metrics::Metrics;
use crate::model::Result;
use crate::store::{PutOutcome, RunIo};

/// Outcome of one guarantee.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CheckStatus {
    Pass,
    Fail,
    /// Reported for information; not something Kura depends on.
    Info,
}

#[derive(Clone, Debug, Serialize)]
pub struct CheckResult {
    pub name: &'static str,
    pub status: CheckStatus,
    pub detail: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct StoreCheckReport {
    pub target: String,
    pub scratch_prefix: String,
    pub race_rounds: usize,
    pub race_writers: usize,
    pub elapsed_ms: u64,
    pub checks: Vec<CheckResult>,
}

impl StoreCheckReport {
    pub fn passed(&self) -> bool {
        self.checks.iter().all(|c| c.status != CheckStatus::Fail)
    }

    /// Plain-text report, one line per check.
    pub fn render(&self) -> String {
        let mut s = format!(
            "kura check-store: {}\nscratch prefix: {} ({} race rounds x {} writers, {} ms)\n\n",
            self.target, self.scratch_prefix, self.race_rounds, self.race_writers, self.elapsed_ms
        );
        for c in &self.checks {
            let tag = match c.status {
                CheckStatus::Pass => "PASS",
                CheckStatus::Fail => "FAIL",
                CheckStatus::Info => "INFO",
            };
            s.push_str(&format!("[{tag}] {:<34} {}\n", c.name, c.detail));
        }
        s.push_str(if self.passed() {
            "\nRESULT: PASS - this store gave every answer Kura relies on.\n"
        } else {
            "\nRESULT: FAIL - do not run a Kura writer against this store.\n"
        });
        s
    }
}

/// What a group of concurrent conditional writes reported.
#[derive(Default)]
struct RaceTally {
    stored: Vec<usize>,
    refused: usize,
    errors: Vec<String>,
}

fn describe_errors(errors: &[String]) -> String {
    let mut kinds: BTreeMap<String, usize> = BTreeMap::new();
    for e in errors {
        let short: String = e.chars().take(160).collect();
        *kinds.entry(short).or_default() += 1;
    }
    kinds.into_iter().map(|(k, n)| format!("{n}x {k}")).collect::<Vec<_>>().join("; ")
}

struct Checker {
    io: Arc<RunIo>,
    dir: String,
    checks: Vec<CheckResult>,
    written: Vec<String>,
}

impl Checker {
    fn key(&mut self, name: &str) -> String {
        let key = self.io.prefixed_key(&format!("{}/{name}", self.dir));
        self.written.push(key.clone());
        key
    }

    fn record(&mut self, name: &'static str, ok: bool, detail: impl Into<String>) {
        let status = if ok { CheckStatus::Pass } else { CheckStatus::Fail };
        self.checks.push(CheckResult { name, status, detail: detail.into() });
    }

    fn info(&mut self, name: &'static str, detail: impl Into<String>) {
        self.checks.push(CheckResult { name, status: CheckStatus::Info, detail: detail.into() });
    }

    /// Run a check body; a storage error becomes a failed check instead of aborting the report.
    async fn step<F>(&mut self, name: &'static str, body: F)
    where
        F: AsyncFnOnce(&mut Self) -> Result<(bool, String)>,
    {
        match body(self).await {
            Ok((ok, detail)) => self.record(name, ok, detail),
            Err(e) => self.record(name, false, format!("storage error: {e}")),
        }
    }

    async fn race<F, Fut>(&self, writers: usize, write: F) -> RaceTally
    where
        F: Fn(Arc<RunIo>, usize) -> Fut,
        Fut: std::future::Future<Output = Result<PutOutcome>> + Send + 'static,
    {
        let barrier = Arc::new(Barrier::new(writers));
        let mut handles = Vec::with_capacity(writers);
        for i in 0..writers {
            let fut = write(self.io.clone(), i);
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                fut.await
            }));
        }
        let mut tally = RaceTally::default();
        for (i, h) in handles.into_iter().enumerate() {
            match h.await {
                Ok(Ok(PutOutcome::Stored { .. })) => tally.stored.push(i),
                Ok(Ok(PutOutcome::PreconditionFailed)) => tally.refused += 1,
                Ok(Err(e)) => tally.errors.push(e.to_string()),
                Err(e) => tally.errors.push(format!("task failed: {e}")),
            }
        }
        tally
    }
}

fn payload(round: usize, writer: usize) -> Bytes {
    Bytes::from(format!("kura-check-store round={round} writer={writer}"))
}

/// Run every check against the store described by `cfg` (S3 flags, or `--data-dir`).
pub async fn check_store(cfg: &Config, race_rounds: usize, race_writers: usize) -> Result<StoreCheckReport> {
    let metrics = Arc::new(Metrics::default());
    let (io, target) = if let Some(dir) = &cfg.data_dir {
        let io = RunIo::local_dir(dir.clone(), &cfg.s3.prefix, false, 16 << 20, metrics)?;
        (io, format!("local directory {}", dir.display()))
    } else {
        let io = RunIo::s3(&cfg.s3, 16 << 20, None, 0, metrics)?;
        (io, format!("{} bucket {}", cfg.s3.endpoint, cfg.s3.bucket))
    };
    let started = Instant::now();
    let dir = format!("check-store-{}", ulid::Ulid::new().to_string().to_lowercase());
    let mut c = Checker { io: Arc::new(io), dir: dir.clone(), checks: Vec::new(), written: Vec::new() };

    // 1. Create-only writes and read-your-writes.
    let k = c.key("create");
    let mut etag_a = String::new();
    c.step("create-only write stores", async |c| {
        match c.io.put_if_absent(&k, Bytes::from_static(b"a")).await? {
            PutOutcome::Stored { etag } => {
                etag_a = etag;
                Ok((true, "first create-only write was stored".into()))
            }
            PutOutcome::PreconditionFailed => Ok((false, "a brand-new key was refused".into())),
        }
    })
    .await;
    c.step("create-only refuses overwrite", async |c| {
        let refused = matches!(c.io.put_if_absent(&k, Bytes::from_static(b"b")).await?, PutOutcome::PreconditionFailed);
        let body = c.io.get_with_etag(&k).await?.map(|(b, _)| b);
        let intact = body.as_deref() == Some(b"a".as_slice());
        Ok((refused && intact, format!("second write refused={refused}, original content intact={intact}")))
    })
    .await;
    c.step("read after write", async |c| {
        let got = c.io.get_with_etag(&k).await?;
        let ok = got.as_ref().is_some_and(|(b, e)| b.as_ref() == b"a" && *e == etag_a);
        let head = c.io.head_etag(&k).await?;
        let head_ok = head.as_deref() == Some(etag_a.as_str());
        Ok((ok && head_ok, format!("GET returned the new content and ETag={ok}, HEAD ETag matches={head_ok}")))
    })
    .await;

    // 2. Conditional replace.
    let mut etag_b = String::new();
    c.step("replace with current ETag", async |c| {
        match c.io.put_if_match(&k, &etag_a, Bytes::from_static(b"b")).await? {
            PutOutcome::Stored { etag } => {
                let changed = etag != etag_a;
                etag_b = etag;
                Ok((changed, format!("stored; ETag changed={changed}")))
            }
            PutOutcome::PreconditionFailed => Ok((false, "refused although the ETag was current".into())),
        }
    })
    .await;
    c.step("replace with stale ETag refused", async |c| {
        let refused = matches!(c.io.put_if_match(&k, &etag_a, Bytes::from_static(b"stale")).await?, PutOutcome::PreconditionFailed);
        let body = c.io.get_with_etag(&k).await?.map(|(b, _)| b);
        let intact = body.as_deref() == Some(b"b".as_slice());
        Ok((refused && intact, format!("stale write refused={refused}, content intact={intact}")))
    })
    .await;
    let missing = c.key("never-written");
    c.step("replace of a missing key refused", async |c| {
        let refused = matches!(c.io.put_if_match(&missing, &etag_b, Bytes::from_static(b"x")).await?, PutOutcome::PreconditionFailed);
        let absent = c.io.get_with_etag(&missing).await?.is_none();
        Ok((refused && absent, format!("refused={refused}, key still absent={absent}")))
    })
    .await;

    // 3. Racing conditional replaces on one key: exactly one may win each round.
    let race_key = c.key("race-replace");
    c.step("racing replaces: exactly one wins", async |c| {
        let PutOutcome::Stored { etag: mut current } = c.io.put_if_absent(&race_key, Bytes::from_static(b"start")).await? else {
            return Ok((false, "could not create the race key".into()));
        };
        let (mut double_wins, mut no_winner, mut wrong_content, mut refused) = (0usize, 0usize, 0usize, 0usize);
        let mut errors = Vec::new();
        for round in 0..race_rounds {
            let (key, etag) = (race_key.clone(), current.clone());
            let tally = c
                .race(race_writers, move |io, i| {
                    let (key, etag) = (key.clone(), etag.clone());
                    async move { io.put_if_match(&key, &etag, payload(round, i)).await }
                })
                .await;
            refused += tally.refused;
            let Some((body, etag_now)) = c.io.get_with_etag(&race_key).await? else {
                return Ok((false, format!("round {round}: the key vanished")));
            };
            match tally.stored.as_slice() {
                [] => no_winner += 1,
                [w] => wrong_content += usize::from(body != payload(round, *w)),
                _ => double_wins += 1,
            }
            errors.extend(tally.errors);
            current = etag_now;
        }
        let ok = double_wins == 0 && wrong_content == 0 && no_winner == 0 && errors.is_empty();
        let mut detail = format!(
            "{race_rounds} rounds: {} with one winner, {double_wins} with several winners, {no_winner} with none, \
             {wrong_content} where the stored content was not the winner's; {refused} writes refused",
            race_rounds - double_wins - no_winner
        );
        if !errors.is_empty() {
            detail.push_str(&format!("; {} writes answered with an error: {}", errors.len(), describe_errors(&errors)));
        }
        Ok((ok, detail))
    })
    .await;

    // 4. Racing create-only writes on fresh keys.
    c.step("racing creates: exactly one wins", async |c| {
        let (mut bad, mut errors) = (0usize, Vec::new());
        for round in 0..race_rounds {
            let key = c.key(&format!("race-create-{round}"));
            let k2 = key.clone();
            let tally = c
                .race(race_writers, move |io, i| {
                    let key = k2.clone();
                    async move { io.put_if_absent(&key, payload(round, i)).await }
                })
                .await;
            let body = c.io.get_with_etag(&key).await?.map(|(b, _)| b);
            let good = matches!(tally.stored.as_slice(), [w] if body == Some(payload(round, *w)));
            bad += usize::from(!good);
            errors.extend(tally.errors);
        }
        let mut detail = format!("{race_rounds} rounds: {} correct, {bad} wrong", race_rounds - bad);
        if !errors.is_empty() {
            detail.push_str(&format!("; {} writes answered with an error: {}", errors.len(), describe_errors(&errors)));
        }
        Ok((bad == 0 && errors.is_empty(), detail))
    })
    .await;

    // 5. Listing and deletes (orphan GC depends on both).
    let list_dir = format!("{dir}/list");
    c.step("list right after write", async |c| {
        let mut missing = 0usize;
        for i in 0..10 {
            let key = c.key(&format!("list/obj-{i}"));
            c.io.put_if_absent(&key, Bytes::from_static(b"l")).await?;
            missing += usize::from(!c.io.list_direct_keys(&list_dir).await?.contains(&key));
        }
        Ok((missing == 0, format!("10 writes each followed by a list: {missing} listings missed the new object")))
    })
    .await;
    c.step("delete, then read and list", async |c| {
        let key = c.io.prefixed_key(&format!("{list_dir}/obj-0"));
        let deleted = c.io.delete_object(&key).await?;
        let gone = c.io.get_with_etag(&key).await?.is_none();
        let unlisted = !c.io.list_direct_keys(&list_dir).await?.contains(&key);
        Ok((deleted && gone && unlisted, format!("deleted={deleted}, GET sees it gone={gone}, list omits it={unlisted}")))
    })
    .await;

    // 6. Informational: do identical bytes get an identical ETag?
    let same = c.key("same-bytes");
    if let Ok(PutOutcome::Stored { etag: e1 }) = c.io.put_if_absent(&same, Bytes::from_static(b"same")).await {
        if let Ok(PutOutcome::Stored { etag: e2 }) = c.io.put_if_match(&same, &e1, Bytes::from_static(b"same")).await {
            c.info(
                "ETag of identical bytes",
                if e1 == e2 {
                    "rewriting identical bytes keeps the ETag (content hash); Kura is safe because every CURRENT write differs".to_string()
                } else {
                    "rewriting identical bytes changes the ETag (version-based)".to_string()
                },
            );
        }
    }

    // Clean up everything this run wrote.
    let mut leftover = 0usize;
    for key in std::mem::take(&mut c.written) {
        leftover += usize::from(c.io.delete_object(&key).await.is_err());
    }
    c.record("cleanup", leftover == 0, format!("{leftover} scratch objects could not be deleted"));

    Ok(StoreCheckReport {
        target,
        scratch_prefix: c.io.prefixed_key(&dir),
        race_rounds,
        race_writers,
        elapsed_ms: started.elapsed().as_millis() as u64,
        checks: c.checks,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn local_directory_store_passes_every_check() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = Config { data_dir: Some(tmp.path().to_path_buf()), ..Config::default() };
        let report = check_store(&cfg, 5, 8).await.unwrap();
        assert!(report.passed(), "{}", report.render());
        assert!(report.checks.iter().any(|c| c.name == "racing replaces: exactly one wins"));
        assert!(report.render().contains("RESULT: PASS"));
        // Nothing but the lock file and empty directories may be left behind.
        let leftovers: Vec<_> = walk(tmp.path()).into_iter().filter(|p| !p.ends_with(".kura.lock")).collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
    }

    fn walk(dir: &std::path::Path) -> Vec<String> {
        let mut out = Vec::new();
        for e in std::fs::read_dir(dir).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() {
                out.extend(walk(&p));
            } else {
                out.push(p.display().to_string());
            }
        }
        out
    }
}
