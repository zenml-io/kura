//! `HookStore`: an in-memory `ObjectStore` that, once armed, advances `CURRENT` by one same-owner
//! generation just before the next PUT whose path contains a given text. Tests use it to make
//! `CURRENT` move between a scan and its CAS (as a concurrent ingest by the same writer would)
//! at an exact, repeatable point. It can also fail every DELETE or every read (GET / range GET) of
//! a path containing a given text, and it counts PUTs and reads. Every other call passes straight through to `InMemory`.

use std::fmt;
use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMode, PutMultipartOptions,
    PutOptions, PutPayload, PutResult, Result as OsResult, UpdateVersion,
};

use crate::catalog::{decode_manifest, encode_manifest};
use crate::run::RunRef;

pub(crate) struct HookStore {
    pub(crate) inner: InMemory,
    current_key: String,
    armed: Mutex<Option<(String, Option<RunRef>)>>,
    failing_deletes: Mutex<Option<String>>,
    failing_reads: Mutex<Option<String>>,
    reads: Mutex<Vec<String>>,
    conflict_updates: std::sync::atomic::AtomicBool,
    puts: AtomicUsize,
}

impl HookStore {
    pub(crate) fn new(prefix: &str) -> Self {
        Self { inner: InMemory::new(), current_key: format!("{prefix}/CURRENT"), armed: Mutex::new(None), failing_deletes: Mutex::new(None), failing_reads: Mutex::new(None), reads: Mutex::new(Vec::new()), conflict_updates: Default::default(), puts: AtomicUsize::new(0) }
    }

    /// Before the next PUT whose path contains `needle`, bump `CURRENT.generation` (same nonce).
    pub(crate) fn bump_current_before_put_to(&self, needle: &str) {
        *self.armed.lock().unwrap() = Some((needle.to_string(), None));
    }

    /// Like `bump_current_before_put_to`, and the bump also adds `run` to `live_runs` (as if a
    /// concurrent publish by the same writer landed first).
    pub(crate) fn publish_before_put_to(&self, needle: &str, run: RunRef) {
        *self.armed.lock().unwrap() = Some((needle.to_string(), Some(run)));
    }

    /// Number of PUTs (any path) seen so far.
    pub(crate) fn put_count(&self) -> usize {
        self.puts.load(Ordering::SeqCst)
    }

    /// Make every later DELETE of a path containing `needle` fail with a storage error.
    pub(crate) fn fail_deletes_containing(&self, needle: &str) {
        *self.failing_deletes.lock().unwrap() = Some(needle.to_string());
    }

    /// Make every later GET or range GET of a path containing `needle` fail with a storage error,
    /// so a test can prove a code path never reads those objects.
    pub(crate) fn fail_reads_containing(&self, needle: &str) {
        *self.failing_reads.lock().unwrap() = Some(needle.to_string());
    }

    /// Answer every later conditional replace (`If-Match`) the way object_store reports an S3
    /// `409 Conflict` there: `AlreadyExists`.
    pub(crate) fn conflict_every_update(&self) {
        self.conflict_updates.store(true, Ordering::SeqCst);
    }

    /// Number of GETs and range GETs so far of paths containing `needle`.
    pub(crate) fn reads_of(&self, needle: &str) -> usize {
        self.reads.lock().unwrap().iter().filter(|p| p.contains(needle)).count()
    }

    fn read_fails(&self, location: &ObjPath) -> OsResult<()> {
        self.reads.lock().unwrap().push(location.to_string());
        let fail = self.failing_reads.lock().unwrap().as_deref().is_some_and(|n| location.as_ref().contains(n));
        if fail {
            return Err(object_store::Error::Generic { store: "HookStore", source: format!("injected read failure: {location}").into() });
        }
        Ok(())
    }

    async fn bump_current(&self, add: Option<RunRef>) {
        let path = ObjPath::from(self.current_key.as_str());
        let res = self.inner.get(&path).await.unwrap();
        let etag = res.meta.e_tag.clone();
        let mut m = decode_manifest(&res.bytes().await.unwrap()).unwrap();
        m.generation += 1;
        m.live_runs.extend(add);
        let mode = PutMode::Update(UpdateVersion { e_tag: etag, version: None });
        let opts = PutOptions { mode, ..Default::default() };
        self.inner.put_opts(&path, PutPayload::from(encode_manifest(&m).unwrap()), opts).await.unwrap();
    }
}

impl fmt::Debug for HookStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HookStore")
    }
}

impl fmt::Display for HookStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HookStore")
    }
}

#[async_trait]
impl ObjectStore for HookStore {
    async fn put_opts(&self, location: &ObjPath, payload: PutPayload, opts: PutOptions) -> OsResult<PutResult> {
        self.puts.fetch_add(1, Ordering::SeqCst);
        if matches!(opts.mode, PutMode::Update(_)) && self.conflict_updates.load(Ordering::SeqCst) {
            return Err(object_store::Error::AlreadyExists { path: location.to_string(), source: "injected 409 Conflict".into() });
        }
        let fire = {
            let mut armed = self.armed.lock().unwrap();
            let hit = armed.as_ref().is_some_and(|(n, _)| location.as_ref().contains(n.as_str()));
            if hit { armed.take() } else { None }
        };
        if let Some((_, add)) = fire {
            self.bump_current(add).await;
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(&self, location: &ObjPath, opts: PutMultipartOptions) -> OsResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &ObjPath, options: GetOptions) -> OsResult<GetResult> {
        self.read_fails(location)?;
        self.inner.get_opts(location, options).await
    }

    async fn get_range(&self, location: &ObjPath, range: Range<u64>) -> OsResult<Bytes> {
        self.read_fails(location)?;
        self.inner.get_range(location, range).await
    }

    async fn delete(&self, location: &ObjPath) -> OsResult<()> {
        let fail = self.failing_deletes.lock().unwrap().as_deref().is_some_and(|n| location.as_ref().contains(n));
        if fail {
            return Err(object_store::Error::Generic { store: "HookStore", source: "injected delete failure".into() });
        }
        self.inner.delete(location).await
    }

    fn list(&self, prefix: Option<&ObjPath>) -> BoxStream<'static, OsResult<ObjectMeta>> {
        self.inner.list(prefix)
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
