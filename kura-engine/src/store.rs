//! S3 object-storage wrapper with explicit conditional PUTs (PutOutcome per request, bounded 409 retries to CasOutcome),
//! and a byte-weighted immutable range cache (zero warm S3 GETs or HEADs).

use std::any::{Any, TypeId};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use bytes::Bytes;
use futures::TryStreamExt;
use moka::sync::Cache;
use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{ClientOptions, ObjectStore, PutMode, PutOptions, PutPayload, RetryConfig, UpdateVersion};
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;

use crate::disk_cache::DiskRangeCache;
use crate::local_store::LocalCasStore;
use crate::metrics::Metrics;
use crate::model::{KuraError, Result};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    #[serde(default)]
    pub session_token: Option<String>,
    pub prefix: String,
    pub allow_http: bool,
    pub max_retries: usize,
}

impl Default for S3Config {
    fn default() -> Self {
        Self {
            endpoint: "http://127.0.0.1:19000".into(),
            bucket: "kura-engine".into(),
            region: "us-east-1".into(),
            access_key: "kuraadmin".into(),
            secret_key: "kurabenchpassword".into(),
            session_token: None,
            prefix: "kura".into(),
            allow_http: true,
            max_retries: 2,
        }
    }
}

/// The store's answer to ONE conditional PUT request (`If-None-Match: *` or `If-Match`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PutOutcome {
    Stored { etag: String },
    /// `412 Precondition Failed` (or `304`): the condition was false, nothing was written.
    PreconditionFailed,
    /// `409 Conflict`: the store refused the request without writing it and asks the caller to
    /// retry (S3 `ConditionalRequestConflict` while another conditional write on the key is in
    /// flight; R2 answers a write to a locked bucket the same way).
    ConflictRetry,
}

/// Answer to a conditional write after `RunIo`'s bounded 409 retries. A `409 Conflict` cannot
/// reach callers here: it is retried in place and, if every attempt gets 409, becomes an error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CasOutcome {
    Stored { etag: String },
    PreconditionFailed,
}

/// Requests per conditional write before a persistent `409 Conflict` becomes an error.
pub(crate) const CONFLICT_ATTEMPTS: u32 = 4;
/// First backoff after a 409; doubles per attempt, plus up to the same again as random jitter.
const CONFLICT_BACKOFF_MS: u64 = 20;

#[derive(Clone, Debug, Hash, Eq, PartialEq)]
struct RangeKey {
    key: String,
    start: u64,
    len: u64,
}

/// A decoded value is keyed by its byte range AND its Rust type, so two readers that decode the
/// same range into different types (`routes` as `RoutesSidecar`, and the end of `routes` searched
/// for a Bloom frame) each keep their own entry instead of evicting each other.
type DecodedKey = (RangeKey, TypeId);
type Erased = Arc<dyn Any + Send + Sync>;

pub(crate) struct RunIo {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    cache: Cache<RangeKey, Bytes>,
    decoded_cache: Cache<DecodedKey, (Erased, u32)>,
    /// Reads in progress through [`RunIo::get_decoded_shared`], one per `(range, type)`, so
    /// concurrent callers share one read and decode.
    inflight: Mutex<HashMap<DecodedKey, Arc<OnceCell<Erased>>>>,
    /// Run ids revoked in the newest `CURRENT` this node installed (`Catalog::install_view` keeps
    /// it current). Lets readers that hold only a `RunIo` and an older pinned snapshot refuse to
    /// (re)load a GDPR-revoked run's data into the cache.
    /// Shared (`Arc`) so an NVMe write that outlives its caller can still check it.
    revoked_runs: Arc<RwLock<Arc<HashSet<String>>>>,
    disk_cache: Option<Arc<DiskRangeCache>>,
    max_cache_entry_bytes: u64,
    metrics: Arc<Metrics>,
}

impl RunIo {
    pub(crate) fn s3(
        cfg: &S3Config,
        cache_max_bytes: u64,
        disk_cache_dir: Option<PathBuf>,
        disk_cache_max_bytes: u64,
        metrics: Arc<Metrics>,
    ) -> Result<Self> {
        let retry = RetryConfig {
            max_retries: cfg.max_retries,
            retry_timeout: Duration::from_secs(15),
            ..Default::default()
        };
        let client_opts = ClientOptions::new()
            .with_allow_http(cfg.allow_http)
            .with_timeout(Duration::from_secs(60));
        let mut builder = AmazonS3Builder::new()
            .with_endpoint(&cfg.endpoint)
            .with_bucket_name(&cfg.bucket)
            .with_region(&cfg.region)
            .with_access_key_id(&cfg.access_key)
            .with_secret_access_key(&cfg.secret_key)
            .with_allow_http(cfg.allow_http)
            .with_virtual_hosted_style_request(false)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .with_retry(retry)
            .with_client_options(client_opts);
        if let Some(tok) = cfg.session_token.as_deref().filter(|s| !s.is_empty()) {
            builder = builder.with_token(tok);
        }
        let s3 = builder
            .build()
            .map_err(|e| KuraError::StorageUnavailable(format!("s3 builder: {e}")))?;

        let disk_cache = match disk_cache_dir {
            Some(dir) => Some(Arc::new(DiskRangeCache::open(dir, disk_cache_max_bytes)?)),
            None => None,
        };

        Ok(Self::from_store(
            Arc::new(s3),
            cfg.prefix.trim_matches('/').to_string(),
            cache_max_bytes,
            disk_cache,
            metrics,
        ))
    }

    pub(crate) fn local_dir(
        root: PathBuf,
        prefix: &str,
        read_only: bool,
        cache_max_bytes: u64,
        metrics: Arc<Metrics>,
    ) -> Result<Self> {
        let local = Arc::new(LocalCasStore::open(root, read_only)?);
        Ok(Self::from_store(
            local,
            prefix.trim_matches('/').to_string(),
            cache_max_bytes,
            None,
            metrics,
        ))
    }

    pub(crate) fn max_cache_entry_bytes(&self) -> u64 {
        self.max_cache_entry_bytes
    }

    pub(crate) fn in_memory(
        prefix: &str,
        cache_max_bytes: u64,
        disk_cache_dir: Option<PathBuf>,
        disk_cache_max_bytes: u64,
        metrics: Arc<Metrics>,
    ) -> Result<Self> {
        let disk_cache = match disk_cache_dir {
            Some(dir) => Some(Arc::new(DiskRangeCache::open(dir, disk_cache_max_bytes)?)),
            None => None,
        };
        Ok(Self::from_store(
            Arc::new(InMemory::new()),
            prefix.trim_matches('/').to_string(),
            cache_max_bytes,
            disk_cache,
            metrics,
        ))
    }

    #[cfg(any(test, feature = "fuzzing"))]
    pub(crate) fn with_shared_store(
        store: Arc<dyn ObjectStore>,
        prefix: &str,
        cache_max_bytes: u64,
        disk_cache_dir: Option<PathBuf>,
        disk_cache_max_bytes: u64,
        metrics: Arc<Metrics>,
    ) -> Result<Self> {
        let disk_cache = match disk_cache_dir {
            Some(dir) => Some(Arc::new(DiskRangeCache::open(dir, disk_cache_max_bytes)?)),
            None => None,
        };
        Ok(Self::from_store(
            store,
            prefix.trim_matches('/').to_string(),
            cache_max_bytes,
            disk_cache,
            metrics,
        ))
    }

    fn from_store(
        store: Arc<dyn ObjectStore>,
        prefix: String,
        cache_max_bytes: u64,
        disk_cache: Option<Arc<DiskRangeCache>>,
        metrics: Arc<Metrics>,
    ) -> Self {
        let max_bytes = cache_max_bytes.max(1024 * 1024);
        let cache = Cache::builder()
            .max_capacity(max_bytes)
            .weigher(|_k: &RangeKey, v: &Bytes| -> u32 { v.len().min(u32::MAX as usize) as u32 })
            .build();
        let decoded_cache = Cache::builder()
            .max_capacity(max_bytes / 2)
            .weigher(|_k: &DecodedKey, v: &(Erased, u32)| -> u32 { v.1 })
            .build();
        Self {
            store,
            prefix,
            cache,
            decoded_cache,
            inflight: Mutex::default(),
            revoked_runs: Arc::default(),
            disk_cache,
            // Avoid letting a single 200 MB stress trace evict all cached sidecars
            max_cache_entry_bytes: (max_bytes / 4).max(16 * 1024 * 1024),
            metrics,
        }
    }

    pub(crate) fn disk_cache_stats(&self) -> (u64, u64) {
        self.disk_cache.as_ref().map_or((0, 0), |d| d.stats())
    }

    #[cfg(test)]
    pub(crate) fn s3_range_gets(&self) -> u64 {
        self.metrics.s3_range_gets.load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn shared_store(&self) -> Arc<dyn ObjectStore> {
        self.store.clone()
    }

    pub(crate) fn prefixed_key(&self, rel: &str) -> String {
        if self.prefix.is_empty() {
            rel.trim_start_matches('/').to_string()
        } else {
            format!("{}/{}", self.prefix, rel.trim_start_matches('/'))
        }
    }

    pub(crate) fn cache_weighted_bytes(&self) -> u64 {
        self.cache.run_pending_tasks();
        self.decoded_cache.run_pending_tasks();
        self.cache.weighted_size() + self.decoded_cache.weighted_size()
    }

    pub(crate) fn cache_entry_count(&self) -> u64 {
        self.cache.run_pending_tasks();
        self.decoded_cache.run_pending_tasks();
        self.cache.entry_count() + self.decoded_cache.entry_count()
    }

    /// Look up or decode-and-cache a parsed immutable sidecar keyed by `(object_key, start, len)`
    /// and its type. CPU-bound Zstd/bincode decoding runs on `tokio::task::spawn_blocking` so
    /// multi-run queries (e.g. 20 runs at 1M spans) parallelize across CPU cores without blocking
    /// async I/O.
    pub(crate) async fn get_decoded_cached<T, F>(
        &self,
        key: &str,
        start: u64,
        len: u64,
        decode_fn: F,
    ) -> Result<Arc<T>>
    where
        T: Send + Sync + 'static,
        F: FnOnce(&[u8]) -> Result<(T, usize)> + Send + 'static,
    {
        self.refuse_revoked(key)?;
        let dk = decoded_key::<T>(key, start, len);
        if let Some(hit) = self.decoded_hit::<T>(&dk) {
            // Re-checked after the lookup: a revocation between the check above and the lookup
            // has not necessarily evicted the entry yet.
            self.refuse_revoked(key)?;
            return Ok(hit);
        }
        let (arc, weight) = self.read_and_decode(key, start, len, decode_fn).await?;
        self.refuse_revoked(key)?;
        if (weight as u64) <= self.max_cache_entry_bytes {
            let erased: Erased = arc.clone();
            self.decoded_cache.insert(dk, (erased, weight));
        }
        // Re-checked after the insert, as in `get_decoded_shared`.
        self.refuse_revoked(key)?;
        Ok(arc)
    }

    fn decoded_hit<T: Send + Sync + 'static>(&self, dk: &DecodedKey) -> Option<Arc<T>> {
        let (val, _) = self.decoded_cache.get(dk)?;
        let typed = val.downcast::<T>().ok()?;
        self.metrics.inc_decoded_hit();
        Some(typed)
    }

    /// Read `[start..start+len)` (RAM, NVMe, then the object store) and decode it off the async
    /// runtime. Returns the value and its cache weight; caches only the raw bytes.
    async fn read_and_decode<T, F>(&self, key: &str, start: u64, len: u64, decode_fn: F) -> Result<(Arc<T>, u32)>
    where
        T: Send + Sync + 'static,
        F: FnOnce(&[u8]) -> Result<(T, usize)> + Send + 'static,
    {
        let raw = self.get_range_cached(key, start, len).await?;
        let decoded_res = tokio::task::spawn_blocking(move || decode_fn(&raw))
            .await
            .map_err(|e| KuraError::Internal(format!("sidecar decode join: {e}")))?;
        let (decoded, est_bytes) = match decoded_res {
            Ok(pair) => pair,
            Err(e) => {
                // Evict potentially corrupt RAM/NVMe cache entries so subsequent requests re-fetch from S3.
                self.cache.invalidate(&RangeKey { key: key.to_string(), start, len });
                if let Some(ref disk) = self.disk_cache {
                    disk.invalidate(key, start, len);
                }
                return Err(e);
            }
        };
        Ok((Arc::new(decoded), est_bytes.clamp(64, u32::MAX as usize) as u32))
    }

    /// Like [`RunIo::get_decoded_cached`], for a value many queries want at once (a run's Bloom
    /// frame on a cold start, `bloom_load.rs`), with two additions:
    /// - single flight: concurrent callers for the same `(range, T)` wait for one read and decode
    ///   instead of each sending its own range GET;
    /// - `admit` (e.g. "this run is not revoked") is asked before anything is read or served, and
    ///   again after the value is cached. If it says no, nothing is read and `None` comes back;
    ///   if it turns false during the read, the value is not served and every cache entry of
    ///   `key` is evicted, so a revoked run's bytes are never (re)admitted by a late read.
    pub(crate) async fn get_decoded_shared<T, F>(
        &self,
        key: &str,
        start: u64,
        len: u64,
        admit: impl Fn() -> bool,
        decode_fn: F,
    ) -> Result<Option<Arc<T>>>
    where
        T: Send + Sync + 'static,
        F: FnOnce(&[u8]) -> Result<(T, usize)> + Send + 'static,
    {
        if !admit() {
            return Ok(None);
        }
        let dk = decoded_key::<T>(key, start, len);
        if let Some(hit) = self.decoded_hit::<T>(&dk) {
            if !admit() {
                self.invalidate_key(key);
                return Ok(None);
            }
            return Ok(Some(hit));
        }
        let cell = self.inflight.lock().unwrap().entry(dk.clone()).or_default().clone();
        let _done = InflightGuard { io: self, key: &dk, cell: &cell };
        let flight = cell
            .get_or_try_init(|| async {
                // A flight that finished between the cache check above and joining this one.
                if let Some((val, _)) = self.decoded_cache.get(&dk) {
                    return Ok(val);
                }
                let (arc, weight) = self.read_and_decode(key, start, len, decode_fn).await?;
                let erased: Erased = arc;
                if admit() && (weight as u64) <= self.max_cache_entry_bytes {
                    self.decoded_cache.insert(dk.clone(), (erased.clone(), weight));
                }
                Ok::<_, KuraError>(erased)
            })
            .await;
        let erased = match flight {
            Ok(v) => v.clone(),
            // `get_range_cached` refused a run revoked during the read: the same answer as below.
            Err(_) if !admit() => {
                self.invalidate_key(key);
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        // Re-checked after the insert: either this sees the revocation, or the revocation's own
        // `invalidate_key` runs after the insert and removes it.
        if !admit() {
            self.invalidate_key(key);
            return Ok(None);
        }
        Ok(erased.downcast::<T>().ok())
    }

    /// `.rng` files the NVMe cache holds on disk for `key`.
    #[cfg(test)]
    pub(crate) fn nvme_files_for(&self, key: &str) -> usize {
        self.disk_cache.as_ref().map_or(0, |d| d.files_for_key(key))
    }

    /// Whether RAM (raw or decoded) holds any entry of `key`.
    #[cfg(test)]
    pub(crate) fn ram_has_key(&self, key: &str) -> bool {
        self.cache.iter().any(|(k, _)| k.key == key) || self.decoded_cache.iter().any(|(k, _)| k.0.key == key)
    }

    /// Record the run ids revoked in the `CURRENT` this node just installed, and evict every RAM
    /// and NVMe entry of each run that was not revoked before. That covers a node that learns of a
    /// revocation without running the delete itself (a `--read-only` replica's refresh, a writer
    /// adopting a same-owner-advanced `CURRENT`) and, at startup, `.rng` files a persistent NVMe
    /// cache kept from before the delete.
    pub(crate) fn set_revoked_runs(&self, ids: &[String]) {
        let set: HashSet<String> = ids.iter().cloned().collect();
        let newly: Vec<String> = {
            let mut cur = self.revoked_runs.write().unwrap();
            let newly = set.difference(&cur).cloned().collect();
            *cur = Arc::new(set);
            newly
        };
        self.invalidate_keys(&newly.iter().map(|id| self.prefixed_key(&format!("runs/{id}.krun"))).collect());
    }

    /// True when the newest installed `CURRENT` revokes `run_id` (GDPR / PII erasure).
    pub(crate) fn is_run_revoked(&self, run_id: &str) -> bool {
        self.revoked_runs.read().unwrap().contains(run_id)
    }

    /// True when `key` is a run object (`.../runs/<id>.krun`) whose run the newest installed
    /// `CURRENT` revokes.
    fn key_revoked(&self, key: &str) -> bool {
        run_id_from_key(key).is_some_and(|id| self.is_run_revoked(id))
    }

    /// Refuse a revoked run's key: evict every RAM and NVMe entry of it and fail the read, so no
    /// reader, whatever snapshot it pinned, is served or re-caches a GDPR-revoked run's bytes.
    fn refuse_revoked(&self, key: &str) -> Result<()> {
        if !self.key_revoked(key) {
            return Ok(());
        }
        self.invalidate_key(key);
        Err(KuraError::StorageUnavailable(format!("{key}: run revoked by a GDPR delete")))
    }

    /// A `'static` "is `key`'s run revoked now?" check for work that can outlive this call.
    fn revoked_check(&self, key: &str) -> impl Fn() -> bool + Send + 'static {
        let (revoked, id) = (self.revoked_runs.clone(), run_id_from_key(key).map(str::to_owned));
        move || id.as_ref().is_some_and(|id| revoked.read().unwrap().contains(id))
    }

    /// Admit an immutable byte range into the local cache (write-through for fresh WAL runs).
    pub(crate) fn admit_range(&self, key: &str, start: u64, bytes: Bytes) {
        let len = bytes.len() as u64;
        if self.key_revoked(key) {
            return;
        }
        if len > 0 && len <= self.max_cache_entry_bytes {
            before_ram_insert();
            self.cache.insert(
                RangeKey {
                    key: key.to_string(),
                    start,
                    len,
                },
                bytes,
            );
            // Either this sees a revocation that raced the insert, or that revocation's own
            // `invalidate_key` runs after the insert and removes it.
            if self.key_revoked(key) {
                self.invalidate_key(key);
            }
        }
    }

    /// Conditional create (`If-None-Match: *`) with bounded in-place retries on `409 Conflict`.
    /// Fails loudly on storage errors, and on a 409 that outlasts `CONFLICT_ATTEMPTS` requests.
    pub(crate) async fn put_if_absent(&self, key: &str, bytes: Bytes) -> Result<CasOutcome> {
        let (outcome, _) = self.retry_conflicts(|| self.try_put_if_absent(key, bytes.clone())).await?;
        settle(key, outcome)
    }

    /// Conditional replace (`If-Match: etag`) with bounded in-place retries on `409 Conflict`.
    /// Re-sending the same body under the same `If-Match` is safe: at most one request can match
    /// an ETag, so if `CURRENT` moved on (another writer, or our own earlier request) the retry
    /// gets `412` and the caller reconciles as usual.
    pub(crate) async fn put_if_match(&self, key: &str, expected_etag: &str, bytes: Bytes) -> Result<CasOutcome> {
        let (outcome, _) = self
            .retry_conflicts(|| self.try_put_if_match(key, expected_etag, bytes.clone()))
            .await?;
        settle(key, outcome)
    }

    /// `put_if_match` that also reports how many `409` answers it retried past (`kura check-store`).
    /// Returns `PutOutcome::ConflictRetry` instead of an error when every attempt got 409.
    pub(crate) async fn put_if_match_counting(&self, key: &str, expected_etag: &str, bytes: Bytes) -> Result<(PutOutcome, u32)> {
        self.retry_conflicts(|| self.try_put_if_match(key, expected_etag, bytes.clone())).await
    }

    /// Send `attempt` up to `CONFLICT_ATTEMPTS` times while it answers `ConflictRetry`, sleeping a
    /// jittered, doubling backoff in between. Returns the last answer and the number of 409s.
    async fn retry_conflicts<F, Fut>(&self, attempt: F) -> Result<(PutOutcome, u32)>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = Result<PutOutcome>>,
    {
        let mut conflicts = 0;
        loop {
            let outcome = attempt().await?;
            if outcome != PutOutcome::ConflictRetry {
                return Ok((outcome, conflicts));
            }
            conflicts += 1;
            self.metrics.inc_put_conflict();
            if conflicts >= CONFLICT_ATTEMPTS {
                return Ok((PutOutcome::ConflictRetry, conflicts));
            }
            let base = CONFLICT_BACKOFF_MS << (conflicts - 1);
            let jitter = (ulid::Ulid::new().random() as u64) % base.max(1);
            tokio::time::sleep(Duration::from_millis(base + jitter)).await;
        }
    }

    /// ONE conditional create request (`If-None-Match: *`), no retries.
    pub(crate) async fn try_put_if_absent(&self, key: &str, bytes: Bytes) -> Result<PutOutcome> {
        let res = self.store.put_opts(&ObjPath::from(key), PutPayload::from(bytes), PutOptions { mode: PutMode::Create, ..Default::default() }).await;
        match res {
            Ok(put_res) => stored_with_etag("put_if_absent", key, put_res.e_tag),
            // object_store 0.12.5's S3 client maps BOTH 409 and 412/304 on `If-None-Match` to
            // `AlreadyExists`; only the error text tells them apart (store.rs `is_http_conflict`).
            Err(e @ object_store::Error::AlreadyExists { .. }) if is_http_conflict(&e) => Ok(PutOutcome::ConflictRetry),
            Err(object_store::Error::AlreadyExists { .. })
            | Err(object_store::Error::Precondition { .. }) => Ok(PutOutcome::PreconditionFailed),
            Err(e) => Err(KuraError::StorageUnavailable(format!(
                "put_if_absent {key}: {e}"
            ))),
        }
    }

    /// ONE conditional replace request (`If-Match: etag`), no retries of our own. object_store's
    /// S3 client already retries a 409 on `If-Match` up to `S3Config::max_retries` times and then
    /// reports it as `AlreadyExists`, which no store returns for `PutMode::Update` otherwise
    /// (`InMemory` and `LocalCasStore` answer a stale ETag with `Precondition`).
    pub(crate) async fn try_put_if_match(&self, key: &str, expected_etag: &str, bytes: Bytes) -> Result<PutOutcome> {
        let mode = PutMode::Update(UpdateVersion { e_tag: Some(expected_etag.to_string()), version: None });
        let res = self.store.put_opts(&ObjPath::from(key), PutPayload::from(bytes), PutOptions { mode, ..Default::default() }).await;
        match res {
            Ok(put_res) => stored_with_etag("put_if_match", key, put_res.e_tag),
            Err(object_store::Error::Precondition { .. }) => Ok(PutOutcome::PreconditionFailed),
            Err(object_store::Error::AlreadyExists { .. }) => Ok(PutOutcome::ConflictRetry),
            Err(e) => Err(KuraError::StorageUnavailable(format!(
                "put_if_match {key}: {e}"
            ))),
        }
    }

    /// Strong read of an object plus its ETag (returns `None` only on explicit NotFound).
    pub(crate) async fn get_with_etag(&self, key: &str) -> Result<Option<(Bytes, String)>> {
        let path = ObjPath::from(key);
        match self.store.get(&path).await {
            Ok(res) => {
                let etag = res.meta.e_tag.clone().unwrap_or_default();
                if etag.is_empty() {
                    return Err(KuraError::StorageUnavailable(format!(
                        "get {key}: backend omitted required ETag"
                    )));
                }
                let bytes = res
                    .bytes()
                    .await
                    .map_err(|e| KuraError::StorageUnavailable(format!("get bytes {key}: {e}")))?;
                Ok(Some((bytes, etag)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(KuraError::StorageUnavailable(format!("get {key}: {e}"))),
        }
    }

    /// Fetch an exact immutable byte range `[start..start+len)` through L1 RAM -> L2 NVMe -> S3.
    /// Zero S3 HEAD requests; immutable keys never require revalidation.
    pub(crate) async fn get_range_cached(&self, key: &str, start: u64, len: u64) -> Result<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        // A revoked run is refused before any cache or the store is read, again before its bytes
        // would enter RAM or NVMe, and once more after they did: either that last check sees the
        // revocation, or the revocation's own `invalidate_key` runs after the insert.
        self.refuse_revoked(key)?;
        let rk = RangeKey {
            key: key.to_string(),
            start,
            len,
        };
        if let Some(hit) = self.cache.get(&rk) {
            self.metrics.inc_ram_hit();
            self.refuse_revoked(key)?;
            return Ok(hit);
        }
        if let Some(ref disk) = self.disk_cache {
            if let Some(hit) = disk.get(key, start, len).await {
                self.metrics.inc_nvme_hit();
                self.refuse_revoked(key)?;
                if len <= self.max_cache_entry_bytes {
                    self.cache.insert(rk, hit.clone());
                }
                self.refuse_revoked(key)?;
                return Ok(hit);
            }
        }
        let path = ObjPath::from(key);
        let end = start.checked_add(len).ok_or_else(|| {
            KuraError::CorruptData(format!("range overflow for {key}: {start}+{len}"))
        })?;
        self.metrics.record_s3_range(len);
        let bytes = self
            .store
            .get_range(&path, start..end)
            .await
            .map_err(|e| {
                KuraError::StorageUnavailable(format!("get_range {key}[{start}..{end}]: {e}"))
            })?;
        if bytes.len() as u64 != len {
            return Err(KuraError::CorruptData(format!(
                "short range read for {key}[{start}..{end}]: got {} bytes, expected {len}",
                bytes.len()
            )));
        }
        self.refuse_revoked(key)?;
        if len <= self.max_cache_entry_bytes {
            before_ram_insert();
            self.cache.insert(rk, bytes.clone());
        }
        // Checked again before awaiting the NVMe write: if this future is dropped there, the RAM
        // entry was still either refused here or inserted before the revocation's eviction.
        self.refuse_revoked(key)?;
        if let Some(ref disk) = self.disk_cache {
            // The write runs on a blocking thread that finishes even if this future is dropped,
            // so it checks the revocation itself, before and after the file enters the cache.
            disk.put(key, start, bytes.clone(), self.revoked_check(key)).await;
        }
        self.refuse_revoked(key)?;
        Ok(bytes)
    }

    /// Uncached range fetch (used during compaction so compaction cannot evict query cache, and
    /// for large HTTP range reads). Refuses a revoked run before and after the store read.
    pub(crate) async fn get_range_uncached(&self, key: &str, start: u64, len: u64) -> Result<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        self.refuse_revoked(key)?;
        let path = ObjPath::from(key);
        let end = start.checked_add(len).ok_or_else(|| {
            KuraError::CorruptData(format!("range overflow for {key}: {start}+{len}"))
        })?;
        let bytes = self
            .store
            .get_range(&path, start..end)
            .await
            .map_err(|e| {
                KuraError::StorageUnavailable(format!("get_range {key}[{start}..{end}]: {e}"))
            })?;
        if bytes.len() as u64 != len {
            return Err(KuraError::CorruptData(format!(
                "short uncached range read for {key}: got {}, expected {len}",
                bytes.len()
            )));
        }
        self.refuse_revoked(key)?;
        Ok(bytes)
    }

    /// Lightweight HEAD check returning the current ETag (used by `--read-only` replica polling).
    pub(crate) async fn head_etag(&self, key: &str) -> Result<Option<String>> {
        let path = ObjPath::from(key);
        match self.store.head(&path).await {
            Ok(meta) => Ok(meta.e_tag),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(KuraError::StorageUnavailable(format!("head {key}: {e}"))),
        }
    }

    /// List direct child object keys immediately under a relative prefix (non-recursive).
    /// Nested keys like `runs/sub/foo.krun` are excluded so orphan GC can never touch sub-prefixes.
    pub(crate) async fn list_direct_keys(&self, rel_prefix: &str) -> Result<Vec<String>> {
        let full_prefix = self.prefixed_key(rel_prefix);
        let prefix_with_slash = if full_prefix.is_empty() {
            String::new()
        } else if full_prefix.ends_with('/') {
            full_prefix.clone()
        } else {
            format!("{full_prefix}/")
        };
        let path = ObjPath::from(full_prefix);
        let metas: Vec<_> = self
            .store
            .list(Some(&path))
            .try_collect()
            .await
            .map_err(|e| KuraError::StorageUnavailable(format!("list {rel_prefix}: {e}")))?;
        let mut out = Vec::new();
        for m in metas {
            let key = m.location.to_string();
            let rest = if prefix_with_slash.is_empty() {
                key.as_str()
            } else if let Some(stripped) = key.strip_prefix(&prefix_with_slash) {
                stripped
            } else {
                continue;
            };
            if !rest.is_empty() && !rest.contains('/') {
                out.push(key);
            }
        }
        Ok(out)
    }

    /// Delete one object key, returning `Ok(true)` if deleted, `Ok(false)` if already absent,
    /// or `Err` on real storage/permission failure.
    pub(crate) async fn delete_object(&self, key: &str) -> Result<bool> {
        let path = ObjPath::from(key);
        match self.store.delete(&path).await {
            Ok(()) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(KuraError::StorageUnavailable(format!("delete {key}: {e}"))),
        }
    }

    /// Evict all RAM (raw + decoded) and NVMe disk-cache entries for an object key.
    /// Used immediately upon GDPR erasure and after physical object deletion.
    pub(crate) fn invalidate_key(&self, key: &str) {
        self.invalidate_keys(&HashSet::from([key.to_string()]));
    }

    /// `invalidate_key` for many keys with one pass over each cache (a node starting with up to
    /// `MAX_REVOKED_RUN_IDS` revoked runs scans its NVMe index once, not once per run).
    fn invalidate_keys(&self, keys: &HashSet<String>) {
        if keys.is_empty() {
            return;
        }
        let raw_keys: Vec<RangeKey> = self
            .cache
            .iter()
            .filter_map(|(k, _)| keys.contains(&k.key).then(|| (*k).clone()))
            .collect();
        for rk in raw_keys {
            self.cache.invalidate(&rk);
        }
        let dec_keys: Vec<DecodedKey> = self
            .decoded_cache
            .iter()
            .filter_map(|(k, _)| keys.contains(&k.0.key).then(|| (*k).clone()))
            .collect();
        for rk in dec_keys {
            self.decoded_cache.invalidate(&rk);
        }
        if let Some(ref disk) = self.disk_cache {
            disk.invalidate_keys(keys);
        }
    }

    /// Best-effort delete for retired immutable artifacts.
    pub(crate) async fn delete_best_effort(&self, key: &str) {
        self.invalidate_key(key);
        if let Err(e) = self.delete_object(key).await {
            tracing::warn!(key = %key, error = %e, "best-effort object delete failed");
        }
    }
}

fn stored_with_etag(op: &str, key: &str, etag: Option<String>) -> Result<PutOutcome> {
    match etag.filter(|e| !e.is_empty()) {
        Some(etag) => Ok(PutOutcome::Stored { etag }),
        None => Err(KuraError::StorageUnavailable(format!("{op} {key}: backend omitted required ETag"))),
    }
}

/// A 409 that outlasted every retry is an error: the write did not happen and the caller must not
/// assume it did (an immutable run upload must never be treated as stored).
fn settle(key: &str, outcome: PutOutcome) -> Result<CasOutcome> {
    match outcome {
        PutOutcome::Stored { etag } => Ok(CasOutcome::Stored { etag }),
        PutOutcome::PreconditionFailed => Ok(CasOutcome::PreconditionFailed),
        PutOutcome::ConflictRetry => Err(KuraError::StorageUnavailable(format!(
            "conditional PUT {key}: store answered 409 Conflict to all {CONFLICT_ATTEMPTS} attempts"
        ))),
    }
}

/// True when `err` is an HTTP `409 Conflict` answer. object_store 0.12.5 wraps the answer to
/// `If-None-Match: *` as `AlreadyExists` for 409 (directly around the `RetryError`) AND for
/// 412/304 (around an inner `Precondition` / `NotModified`), so an inner `Precondition` or
/// `NotModified` anywhere in the chain means "not a 409". Otherwise the status is only in the
/// text of the private `client::retry::RequestError`, which starts with
/// `Server returned non-2xx status code: 409 Conflict:`; we match that prefix on each error in
/// the chain on its own, never a substring, so a response BODY that quotes the phrase cannot
/// turn a 412 into a 409. `cas_conflict_tests` pin both against a real HTTP server.
pub(crate) fn is_http_conflict(err: &(dyn std::error::Error + 'static)) -> bool {
    const PREFIX: &str = "Server returned non-2xx status code: 409 Conflict:";
    let chain = || std::iter::successors(Some(err), |e| e.source());
    let precondition = |e: &(dyn std::error::Error + 'static)| {
        matches!(e.downcast_ref::<object_store::Error>(), Some(object_store::Error::Precondition { .. } | object_store::Error::NotModified { .. }))
    };
    !chain().skip(1).any(precondition) && chain().any(|e| e.to_string().starts_with(PREFIX))
}

impl RunIo {
    /// Bytes of exactly `[start..start+len)` if RAM or the NVMe cache already holds that range
    /// (an NVMe hit is promoted to RAM). Never contacts the object store, so a reader can cut a
    /// small piece (a run's Bloom frame, `bloom_load.rs`) out of a larger range it already holds.
    /// A revoked run's key is never served (`None`, its entries evicted).
    pub(crate) async fn get_range_if_cached(&self, key: &str, start: u64, len: u64) -> Option<Bytes> {
        self.refuse_revoked(key).ok()?;
        let rk = RangeKey { key: key.to_string(), start, len };
        if let Some(hit) = self.cache.get(&rk) {
            self.metrics.inc_ram_hit();
            self.refuse_revoked(key).ok()?;
            return Some(hit);
        }
        let hit = self.disk_cache.as_ref()?.get(key, start, len).await?;
        self.metrics.inc_nvme_hit();
        self.refuse_revoked(key).ok()?;
        if len <= self.max_cache_entry_bytes {
            self.cache.insert(rk, hit.clone());
        }
        self.refuse_revoked(key).ok()?;
        Some(hit)
    }
}

#[cfg(test)]
thread_local! {
    /// Test-only, one shot: runs right before `admit_range` or a store read in `get_range_cached`
    /// inserts into RAM, so a test can land a revocation between the last check and the insert.
    pub(crate) static BEFORE_RAM_INSERT: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = std::cell::RefCell::new(None);
}

fn before_ram_insert() {
    #[cfg(test)]
    if let Some(hook) = BEFORE_RAM_INSERT.with(|h| h.borrow_mut().take()) {
        hook();
    }
}

/// The run id of a run object key (`<prefix>/runs/<id>.krun`); `None` for any other key.
pub(crate) fn run_id_from_key(key: &str) -> Option<&str> {
    let (dir, file) = key.rsplit_once('/')?;
    (dir == "runs" || dir.ends_with("/runs")).then_some(file.strip_suffix(".krun")?).filter(|id| !id.is_empty())
}

fn decoded_key<T: 'static>(key: &str, start: u64, len: u64) -> DecodedKey {
    (RangeKey { key: key.to_string(), start, len }, TypeId::of::<T>())
}

/// Removes a finished (or cancelled) flight from `RunIo::inflight`, unless a newer flight for the
/// same key already replaced it.
struct InflightGuard<'a> {
    io: &'a RunIo,
    key: &'a DecodedKey,
    cell: &'a Arc<OnceCell<Erased>>,
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        let mut map = self.io.inflight.lock().unwrap();
        if map.get(self.key).is_some_and(|c| Arc::ptr_eq(c, self.cell)) {
            map.remove(self.key);
        }
    }
}
