//! The only storage the embedded SQL engine (`sql.rs`, `--features sql`) can see.
//!
//! DataFusion reads Parquet through an `object_store::ObjectStore`. Each SQL query gets its own
//! [`PinnedRunStore`], built from ONE pinned `Manifest` snapshot taken when the query starts:
//!
//! - It names exactly the live runs of that snapshot, as `runs/<run id>.krun`. Any other key
//!   (a retired run, a `CURRENT` file, an annotation object, a path outside the store) is
//!   `NotFound`, so rows that `POST /v1/admin/delete` rewrote away are unreachable even while the
//!   retired file still sits on disk or in the bucket during its deletion grace.
//! - Every read goes through Kura's own `RunIo` (RAM cache, NVMe cache, then S3 or the local
//!   `--data-dir`), so it works the same in both storage modes and DataFusion never holds
//!   storage credentials or touches the local filesystem.
//! - Before each read it asks the catalog whether the run was revoked by a GDPR erasure since the
//!   query started, and refuses the read if so (the same rule as `GET /v1/runs/{id}.parquet`).
//! - Writes, deletes, copies and multipart uploads are refused. Listing returns only the
//!   snapshot's runs.
//!
//! The snapshot `Arc<Manifest>` lives as long as the store, and holding it is what pins the
//! generation: GC never deletes a run file a live reader snapshot still lists.
//!
//! [`PinnedRegistry`] replaces DataFusion's default object store registry, which would otherwise
//! map `file://` to the local filesystem. It knows one URL ([`STORE_URL`]) and refuses to register
//! any other store.

use std::collections::HashMap;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use datafusion::execution::object_store::ObjectStoreRegistry;
use futures::stream::{self, BoxStream, StreamExt};
use object_store::path::Path as ObjPath;
use object_store::{
    Attributes, Error as OsError, GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as OsResult,
};
use url::Url;

use crate::catalog::{Catalog, Manifest};
use crate::store::RunIo;

/// URL of the pinned store inside each SQL session (the only store DataFusion can resolve).
pub(crate) const STORE_URL: &str = "kura://snapshot/";
const STORE_NAME: &str = "kura-pinned-snapshot";

/// Virtual key of a live run inside the pinned store.
pub(crate) fn run_key(run_id: &str) -> String {
    format!("runs/{run_id}.krun")
}

/// One readable object: the real storage key and the byte length DataFusion may read.
#[derive(Clone, Debug)]
struct Allowed {
    run_id: String,
    object_key: String,
    size: u64,
}

/// Read-only view of one pinned snapshot's live runs (see the module docs).
pub(crate) struct PinnedRunStore {
    io: Arc<RunIo>,
    catalog: Arc<Catalog>,
    allowed: HashMap<String, Allowed>,
    /// Keeps the snapshot pinned for as long as any query plan holds this store.
    _snapshot: Arc<Manifest>,
    last_modified: DateTime<Utc>,
}

impl PinnedRunStore {
    pub(crate) fn new(io: Arc<RunIo>, catalog: Arc<Catalog>, snapshot: Arc<Manifest>) -> Self {
        let revoked: std::collections::HashSet<&str> = snapshot.revoked_run_ids.iter().map(String::as_str).collect();
        let allowed = snapshot
            .live_runs
            .iter()
            .filter(|r| !revoked.contains(r.id.as_str()))
            .map(|r| {
                // Footer-last runs are Parquet files as a whole; legacy runs end their Parquet
                // part at `parquet.len` (the same length `GET /v1/runs/{id}.parquet` serves).
                let a = Allowed { run_id: r.id.clone(), object_key: r.object_key.clone(), size: r.parquet_http_len() };
                (run_key(&r.id), a)
            })
            .collect();
        Self { io, catalog, allowed, _snapshot: snapshot, last_modified: Utc::now() }
    }

    fn meta(&self, key: &str, a: &Allowed) -> ObjectMeta {
        ObjectMeta { location: ObjPath::from(key), last_modified: self.last_modified, size: a.size, e_tag: None, version: None }
    }

    /// The allowlisted object at `location`, refusing runs revoked since the query started.
    fn lookup(&self, location: &ObjPath) -> OsResult<&Allowed> {
        let Some(a) = self.allowed.get(location.as_ref()) else {
            return Err(OsError::NotFound {
                path: location.to_string(),
                source: "not a live run of this query's pinned snapshot".into(),
            });
        };
        if self.catalog.is_run_revoked(&a.run_id) {
            return Err(OsError::PermissionDenied {
                path: location.to_string(),
                source: "run was revoked by a GDPR erasure while the query ran; retry the query".into(),
            });
        }
        Ok(a)
    }

    async fn read(&self, location: &ObjPath, range: Range<u64>) -> OsResult<Bytes> {
        let a = self.lookup(location)?;
        if range.start > range.end || range.end > a.size {
            return Err(OsError::Generic {
                store: STORE_NAME,
                source: format!("range {}..{} outside {location} ({} bytes)", range.start, range.end, a.size).into(),
            });
        }
        let len = range.end - range.start;
        let res = if len <= self.io.max_cache_entry_bytes() {
            self.io.get_range_cached(&a.object_key, range.start, len).await
        } else {
            self.io.get_range_uncached(&a.object_key, range.start, len).await
        };
        res.map_err(|e| OsError::Generic { store: STORE_NAME, source: e.to_string().into() })
    }

    fn refuse(&self, what: &str) -> OsError {
        OsError::NotSupported { source: format!("the SQL snapshot store is read-only ({what} refused)").into() }
    }
}

impl fmt::Debug for PinnedRunStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PinnedRunStore").field("runs", &self.allowed.len()).finish()
    }
}

impl fmt::Display for PinnedRunStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{STORE_NAME}({} runs)", self.allowed.len())
    }
}

#[async_trait]
impl ObjectStore for PinnedRunStore {
    async fn put_opts(&self, _location: &ObjPath, _payload: PutPayload, _opts: PutOptions) -> OsResult<PutResult> {
        Err(self.refuse("put"))
    }

    async fn put_multipart_opts(&self, _location: &ObjPath, _opts: PutMultipartOptions) -> OsResult<Box<dyn MultipartUpload>> {
        Err(self.refuse("multipart put"))
    }

    async fn get_opts(&self, location: &ObjPath, options: GetOptions) -> OsResult<GetResult> {
        let a = self.lookup(location)?;
        let meta = self.meta(location.as_ref(), a);
        let size = a.size;
        if options.head {
            let payload = GetResultPayload::Stream(Box::pin(stream::empty()));
            return Ok(GetResult { payload, meta, range: 0..0, attributes: Attributes::default() });
        }
        let range = match options.range {
            None => 0..size,
            Some(GetRange::Bounded(r)) => r.start..r.end.min(size),
            Some(GetRange::Offset(o)) => o..size,
            Some(GetRange::Suffix(s)) => size.saturating_sub(s)..size,
        };
        let bytes = self.read(location, range.clone()).await?;
        let payload = GetResultPayload::Stream(Box::pin(stream::once(async move { Ok(bytes) })));
        Ok(GetResult { payload, meta, range, attributes: Attributes::default() })
    }

    async fn get_range(&self, location: &ObjPath, range: Range<u64>) -> OsResult<Bytes> {
        self.read(location, range).await
    }

    async fn head(&self, location: &ObjPath) -> OsResult<ObjectMeta> {
        let a = self.lookup(location)?;
        Ok(self.meta(location.as_ref(), a))
    }

    async fn delete(&self, _location: &ObjPath) -> OsResult<()> {
        Err(self.refuse("delete"))
    }

    fn list(&self, prefix: Option<&ObjPath>) -> BoxStream<'static, OsResult<ObjectMeta>> {
        let prefix = prefix.map(|p| p.to_string()).unwrap_or_default();
        let mut metas: Vec<ObjectMeta> =
            self.allowed.iter().filter(|(k, _)| k.starts_with(&prefix)).map(|(k, a)| self.meta(k, a)).collect();
        metas.sort_by(|x, y| x.location.cmp(&y.location));
        stream::iter(metas.into_iter().map(Ok)).boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&ObjPath>) -> OsResult<ListResult> {
        let objects: Vec<ObjectMeta> = self.list(prefix).filter_map(|m| async move { m.ok() }).collect().await;
        Ok(ListResult { common_prefixes: Vec::new(), objects })
    }

    async fn copy(&self, _from: &ObjPath, _to: &ObjPath) -> OsResult<()> {
        Err(self.refuse("copy"))
    }

    async fn copy_if_not_exists(&self, _from: &ObjPath, _to: &ObjPath) -> OsResult<()> {
        Err(self.refuse("copy"))
    }
}

/// Object store registry holding only one query's [`PinnedRunStore`] (see the module docs).
#[derive(Debug)]
pub(crate) struct PinnedRegistry {
    store: Arc<PinnedRunStore>,
}

impl PinnedRegistry {
    pub(crate) fn new(store: Arc<PinnedRunStore>) -> Self {
        Self { store }
    }
}

impl ObjectStoreRegistry for PinnedRegistry {
    fn register_store(&self, _url: &Url, _store: Arc<dyn ObjectStore>) -> Option<Arc<dyn ObjectStore>> {
        // Registering another store (a local path, an S3 bucket) is never allowed; the new store
        // is dropped and the pinned store stays the only one.
        None
    }

    fn get_store(&self, url: &Url) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        if url.scheme() == "kura" && url.host_str() == Some("snapshot") {
            return Ok(self.store.clone());
        }
        Err(datafusion::error::DataFusionError::Plan(format!(
            "no object store for '{url}': SQL queries can only read the kura_* tables"
        )))
    }
}
