//! Single-process local filesystem `ObjectStore` with atomic conditional PUTs (`If-Match` and
//! `If-None-Match: *`) and an exclusive writer lock file (`.kura.lock`).
//!
//! `object_store::local::LocalFileSystem` returns `NotImplemented` for `PutMode::Update`, which
//! Kura's `CURRENT` manifest relies on. This backend implements exact ETag-based CAS via atomic
//! temp-file write + `sync_all` + `rename` / `hard_link`, while allowing `--read-only` instances
//! to read the same `--data-dir` concurrently alongside the live writer.

use std::fmt;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::stream::{self, BoxStream, StreamExt};
use object_store::path::Path as ObjPath;
use object_store::{
    Attributes, Error as OsError, GetOptions, GetRange, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, Result as OsResult,
};
use ulid::Ulid;

use crate::model::{KuraError, Result};

const STORE_NAME: &str = "LocalCasStore";

/// Test-only crash points inside `put_opts`, for the crash-after-every-write suite
/// (`crash_tests.rs`). When one fires, the blocking write task returns an injected error at once
/// and skips every cleanup step, so the files on disk are exactly what a killed process leaves.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PutCrash {
    /// Half the payload is written to the `.tmp` file; no `sync_all`, link or rename yet.
    MidWrite,
    /// The `.tmp` file is complete and `sync_all` returned; not yet linked or renamed into place.
    AfterSync,
    /// (`PutMode::Create` only) `hard_link` into place succeeded; the `.tmp` file is not removed.
    AfterLink,
}

/// The error a fired `PutCrash` returns (`is_injected_crash` recognises it).
#[cfg(test)]
#[derive(Debug)]
struct InjectedCrash(PutCrash);

#[cfg(test)]
impl fmt::Display for InjectedCrash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "injected test crash at {:?}", self.0)
    }
}

#[cfg(test)]
impl std::error::Error for InjectedCrash {}

#[cfg(test)]
fn injected_crash(at: PutCrash) -> OsError {
    OsError::Generic { store: STORE_NAME, source: Box::new(InjectedCrash(at)) }
}

/// Whether `e` is the error of a fired `PutCrash` (as opposed to a real I/O failure).
#[cfg(test)]
pub(crate) fn is_injected_crash(e: &OsError) -> bool {
    matches!(e, OsError::Generic { source, .. } if source.is::<InjectedCrash>())
}

pub(crate) struct LocalCasStore {
    root: PathBuf,
    tmp_dir: PathBuf,
    write_lock: Arc<Mutex<()>>,
    /// Exclusive OS file lock held for the lifetime of a writer instance (`None` for read-only).
    /// Wrapped in `Arc` and cloned into every blocking write task so canceling an async future
    /// cannot release `.kura.lock` while a rename or link is still in flight.
    process_lock: Arc<Option<File>>,
    /// The next `put_opts` to this location stops at this crash point (tests only).
    #[cfg(test)]
    put_crash: Mutex<Option<(ObjPath, PutCrash)>>,
}

impl fmt::Debug for LocalCasStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(STORE_NAME)
            .field("root", &self.root)
            .field("writer_locked", &self.process_lock.is_some())
            .finish()
    }
}

impl fmt::Display for LocalCasStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{STORE_NAME}({})", self.root.display())
    }
}

impl LocalCasStore {
    pub(crate) fn open(root: PathBuf, read_only: bool) -> Result<Self> {
        if !read_only {
            fs::create_dir_all(&root).map_err(|e| {
                KuraError::StorageUnavailable(format!("create data-dir {}: {e}", root.display()))
            })?;
        }
        let tmp_dir = root.join(".tmp");
        let process_lock = if read_only {
            None
        } else {
            fs::create_dir_all(&tmp_dir).map_err(|e| {
                KuraError::StorageUnavailable(format!(
                    "create data-dir .tmp {}: {e}",
                    tmp_dir.display()
                ))
            })?;
            let lock_path = root.join(".kura.lock");
            let lock_file = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(false)
                .open(&lock_path)
                .map_err(|e| {
                    KuraError::StorageUnavailable(format!(
                        "open lock file {}: {e}",
                        lock_path.display()
                    ))
                })?;
            match lock_file.try_lock() {
                Ok(()) => {}
                Err(TryLockError::WouldBlock) => {
                    return Err(KuraError::ManifestConflict(format!(
                        "data-dir {} is already locked by another Kura writer process",
                        root.display()
                    )));
                }
                Err(TryLockError::Error(e)) => {
                    return Err(KuraError::StorageUnavailable(format!(
                        "lock {}: {e}",
                        lock_path.display()
                    )));
                }
            }
            // Sweep any half-written temp files left behind by a prior SIGKILL.
            if let Ok(rd) = fs::read_dir(&tmp_dir) {
                for ent in rd.flatten() {
                    let _ = fs::remove_file(ent.path());
                }
            }
            Some(lock_file)
        };

        Ok(Self {
            root,
            tmp_dir,
            write_lock: Arc::new(Mutex::new(())),
            process_lock: Arc::new(process_lock),
            #[cfg(test)]
            put_crash: Mutex::new(None),
        })
    }

    /// Make the next `put_opts` to `location` stop at `at` (one-shot; tests only).
    #[cfg(test)]
    pub(crate) fn crash_next_put(&self, location: &ObjPath, at: PutCrash) {
        *self.put_crash.lock().unwrap() = Some((location.clone(), at));
    }

    /// Best-effort directory `fsync` so newly linked/renamed files survive power loss.
    fn sync_dir(dir: &Path) -> std::io::Result<()> {
        if let Ok(d) = File::open(dir) {
            let _ = d.sync_all();
        }
        Ok(())
    }

    fn resolve_path(&self, location: &ObjPath) -> OsResult<PathBuf> {
        let mut out = self.root.clone();
        for part in location.parts() {
            let s = part.as_ref();
            if s.is_empty() || s == "." || s == ".." || s.contains('/') || s.contains('\\') {
                return Err(OsError::InvalidPath {
                    source: object_store::path::Error::InvalidPath {
                        path: PathBuf::from(location.as_ref()),
                    },
                });
            }
            out.push(s);
        }
        Ok(out)
    }

    fn compute_file_etag(path: &Path) -> std::io::Result<(String, u64, DateTime<Utc>)> {
        let mut f = File::open(path)?;
        let meta = f.metadata()?;
        let size = meta.len();
        let last_modified: DateTime<Utc> = meta
            .modified()
            .map(DateTime::<Utc>::from)
            .unwrap_or_else(|_| Utc::now());
        let mut hasher = blake3::Hasher::new();
        let mut buf = [0u8; 64 * 1024];
        loop {
            let n = f.read(&mut buf)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        Ok((hasher.finalize().to_hex().to_string(), size, last_modified))
    }

    fn walk_dir_metas(
        root: &Path,
        dir: &Path,
        out: &mut Vec<ObjectMeta>,
    ) -> std::io::Result<()> {
        if !dir.exists() {
            return Ok(());
        }
        for ent in fs::read_dir(dir)? {
            let ent = ent?;
            let path = ent.path();
            let name = ent.file_name();
            if name == ".tmp" || name == ".kura.lock" {
                continue;
            }
            let meta = ent.metadata()?;
            if meta.is_dir() {
                Self::walk_dir_metas(root, &path, out)?;
            } else if meta.is_file() {
                let rel = path
                    .strip_prefix(root)
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;
                let parts: Vec<String> = rel
                    .components()
                    .filter_map(|c| match c {
                        Component::Normal(s) => s.to_str().map(str::to_string),
                        _ => None,
                    })
                    .collect();
                let loc = ObjPath::from_iter(parts);
                let last_modified: DateTime<Utc> = meta
                    .modified()
                    .map(DateTime::<Utc>::from)
                    .unwrap_or_else(|_| Utc::now());
                out.push(ObjectMeta {
                    location: loc,
                    last_modified,
                    size: meta.len(),
                    e_tag: None,
                    version: None,
                });
            }
        }
        Ok(())
    }
}

fn map_io_err(path: &ObjPath, e: std::io::Error) -> OsError {
    if e.kind() == std::io::ErrorKind::NotFound {
        OsError::NotFound {
            path: path.to_string(),
            source: Box::new(e),
        }
    } else {
        OsError::Generic {
            store: STORE_NAME,
            source: Box::new(e),
        }
    }
}

#[async_trait]
impl ObjectStore for LocalCasStore {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> OsResult<PutResult> {
        if self.process_lock.is_none() {
            return Err(OsError::Generic {
                store: STORE_NAME,
                source: "read-only LocalCasStore cannot mutate files".into(),
            });
        }
        let target = self.resolve_path(location)?;
        let tmp_dir = self.tmp_dir.clone();
        let lock = self.write_lock.clone();
        let proc_lock = self.process_lock.clone();
        let loc_owned = location.clone();
        let bytes = Bytes::from(payload);
        #[cfg(test)]
        let crash = {
            let mut armed = self.put_crash.lock().unwrap();
            match armed.take() {
                Some((loc, at)) if &loc == location => Some(at),
                other => {
                    *armed = other;
                    None
                }
            }
        };

        tokio::task::spawn_blocking(move || {
            let _keep_proc_lock = proc_lock;
            let _guard = lock.lock().unwrap();
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent).map_err(|e| map_io_err(&loc_owned, e))?;
            }
            fs::create_dir_all(&tmp_dir).map_err(|e| map_io_err(&loc_owned, e))?;

            let new_etag = blake3::hash(&bytes).to_hex().to_string();
            let tmp_path = tmp_dir.join(format!("{}.tmp", Ulid::new()));

            // Write the payload to the temp file and `fsync` it. A real I/O error removes the
            // temp file; a test crash point returns before that cleanup, leaving it behind.
            let write_tmp = || -> OsResult<()> {
                let written = (|| -> std::io::Result<OsResult<()>> {
                    let mut f = File::create(&tmp_path)?;
                    #[cfg(test)]
                    if crash == Some(PutCrash::MidWrite) {
                        f.write_all(&bytes[..bytes.len() / 2])?;
                        return Ok(Err(injected_crash(PutCrash::MidWrite)));
                    }
                    f.write_all(&bytes)?;
                    f.sync_all()?;
                    #[cfg(test)]
                    if crash == Some(PutCrash::AfterSync) {
                        return Ok(Err(injected_crash(PutCrash::AfterSync)));
                    }
                    Ok(Ok(()))
                })();
                written.unwrap_or_else(|e| {
                    let _ = fs::remove_file(&tmp_path);
                    Err(map_io_err(&loc_owned, e))
                })
            };

            match opts.mode {
                PutMode::Create => {
                    if target.exists() {
                        return Err(OsError::AlreadyExists {
                            path: loc_owned.to_string(),
                            source: Box::new(std::io::Error::new(
                                std::io::ErrorKind::AlreadyExists,
                                "object already exists",
                            )),
                        });
                    }
                    write_tmp()?;
                    // Atomic POSIX create-if-absent via hard_link + unlink temp.
                    match fs::hard_link(&tmp_path, &target) {
                        Ok(()) => {
                            #[cfg(test)]
                            if crash == Some(PutCrash::AfterLink) {
                                return Err(injected_crash(PutCrash::AfterLink));
                            }
                            let _ = fs::remove_file(&tmp_path);
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                            let _ = fs::remove_file(&tmp_path);
                            return Err(OsError::AlreadyExists {
                                path: loc_owned.to_string(),
                                source: Box::new(e),
                            });
                        }
                        Err(_) => {
                            if target.exists() {
                                let _ = fs::remove_file(&tmp_path);
                                return Err(OsError::AlreadyExists {
                                    path: loc_owned.to_string(),
                                    source: Box::new(std::io::Error::new(
                                        std::io::ErrorKind::AlreadyExists,
                                        "object already exists",
                                    )),
                                });
                            }
                            if let Err(e) = fs::rename(&tmp_path, &target) {
                                let _ = fs::remove_file(&tmp_path);
                                return Err(map_io_err(&loc_owned, e));
                            }
                        }
                    }
                }
                PutMode::Update(uv) => {
                    let (cur_etag, _, _) = Self::compute_file_etag(&target).map_err(|e| {
                        if e.kind() == std::io::ErrorKind::NotFound {
                            OsError::Precondition {
                                path: loc_owned.to_string(),
                                source: Box::new(e),
                            }
                        } else {
                            map_io_err(&loc_owned, e)
                        }
                    })?;
                    if uv.e_tag.as_deref() != Some(cur_etag.as_str()) {
                        return Err(OsError::Precondition {
                            path: loc_owned.to_string(),
                            source: Box::new(std::io::Error::new(
                                std::io::ErrorKind::Other,
                                "etag mismatch",
                            )),
                        });
                    }
                    write_tmp()?;
                    if let Err(e) = fs::rename(&tmp_path, &target) {
                        let _ = fs::remove_file(&tmp_path);
                        return Err(map_io_err(&loc_owned, e));
                    }
                }
                PutMode::Overwrite => {
                    write_tmp()?;
                    if let Err(e) = fs::rename(&tmp_path, &target) {
                        let _ = fs::remove_file(&tmp_path);
                        return Err(map_io_err(&loc_owned, e));
                    }
                }
            }

            if let Some(parent) = target.parent() {
                let _ = Self::sync_dir(parent);
            }

            Ok(PutResult {
                e_tag: Some(new_etag),
                version: None,
            })
        })
        .await
        .map_err(|e| OsError::Generic {
            store: STORE_NAME,
            source: Box::new(e),
        })?
    }

    async fn put_multipart_opts(
        &self,
        _location: &ObjPath,
        _opts: PutMultipartOptions,
    ) -> OsResult<Box<dyn MultipartUpload>> {
        Err(OsError::NotImplemented)
    }

    async fn get_opts(&self, location: &ObjPath, options: GetOptions) -> OsResult<GetResult> {
        let target = self.resolve_path(location)?;
        let loc_owned = location.clone();
        tokio::task::spawn_blocking(move || {
            // Read metadata, blake3 ETag, and requested range from ONE open file descriptor so a
            // concurrent writer rename can never pair one version's ETag with another's bytes!
            let mut f = File::open(&target).map_err(|e| map_io_err(&loc_owned, e))?;
            let file_meta = f.metadata().map_err(|e| map_io_err(&loc_owned, e))?;
            let size = file_meta.len();
            let last_modified: DateTime<Utc> = file_meta
                .modified()
                .map(DateTime::<Utc>::from)
                .unwrap_or_else(|_| Utc::now());

            let mut hasher = blake3::Hasher::new();
            let mut buf = [0u8; 64 * 1024];
            loop {
                let n = f.read(&mut buf).map_err(|e| map_io_err(&loc_owned, e))?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
            }
            let etag = hasher.finalize().to_hex().to_string();

            let meta = ObjectMeta {
                location: loc_owned.clone(),
                last_modified,
                size,
                e_tag: Some(etag),
                version: None,
            };
            if options.head {
                return Ok(GetResult {
                    payload: GetResultPayload::Stream(Box::pin(stream::empty())),
                    meta,
                    range: 0..0,
                    attributes: Attributes::default(),
                });
            }
            let range = match options.range {
                None => 0..size,
                Some(GetRange::Bounded(r)) => r.start.min(size)..r.end.min(size),
                Some(GetRange::Offset(o)) => o.min(size)..size,
                Some(GetRange::Suffix(s)) => size.saturating_sub(s)..size,
            };
            let len = range.end.saturating_sub(range.start) as usize;
            f.seek(SeekFrom::Start(range.start))
                .map_err(|e| map_io_err(&loc_owned, e))?;
            let mut out = vec![0u8; len];
            f.read_exact(&mut out)
                .map_err(|e| map_io_err(&loc_owned, e))?;
            let bytes = Bytes::from(out);
            Ok(GetResult {
                payload: GetResultPayload::Stream(Box::pin(stream::once(async move { Ok(bytes) }))),
                meta,
                range,
                attributes: Attributes::default(),
            })
        })
        .await
        .map_err(|e| OsError::Generic {
            store: STORE_NAME,
            source: Box::new(e),
        })?
    }

    async fn get_range(&self, location: &ObjPath, range: Range<u64>) -> OsResult<Bytes> {
        let target = self.resolve_path(location)?;
        let loc_owned = location.clone();
        tokio::task::spawn_blocking(move || {
            let mut f = File::open(&target).map_err(|e| map_io_err(&loc_owned, e))?;
            let size = f.metadata().map_err(|e| map_io_err(&loc_owned, e))?.len();
            if range.end > size || range.start > range.end {
                return Err(OsError::Generic {
                    store: STORE_NAME,
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        format!("range {}..{} out of bounds for size {size}", range.start, range.end),
                    )),
                });
            }
            let len = (range.end - range.start) as usize;
            f.seek(SeekFrom::Start(range.start))
                .map_err(|e| map_io_err(&loc_owned, e))?;
            let mut buf = vec![0u8; len];
            f.read_exact(&mut buf)
                .map_err(|e| map_io_err(&loc_owned, e))?;
            Ok(Bytes::from(buf))
        })
        .await
        .map_err(|e| OsError::Generic {
            store: STORE_NAME,
            source: Box::new(e),
        })?
    }

    async fn delete(&self, location: &ObjPath) -> OsResult<()> {
        if self.process_lock.is_none() {
            return Err(OsError::Generic {
                store: STORE_NAME,
                source: "read-only LocalCasStore cannot delete files".into(),
            });
        }
        let target = self.resolve_path(location)?;
        let lock = self.write_lock.clone();
        let proc_lock = self.process_lock.clone();
        let loc_owned = location.clone();
        tokio::task::spawn_blocking(move || {
            let _keep_proc_lock = proc_lock;
            let _guard = lock.lock().unwrap();
            fs::remove_file(&target).map_err(|e| map_io_err(&loc_owned, e))?;
            if let Some(parent) = target.parent() {
                let _ = Self::sync_dir(parent);
            }
            Ok(())
        })
        .await
        .map_err(|e| OsError::Generic {
            store: STORE_NAME,
            source: Box::new(e),
        })?
    }

    fn list(&self, prefix: Option<&ObjPath>) -> BoxStream<'static, OsResult<ObjectMeta>> {
        let root = self.root.clone();
        let start_dir = match prefix {
            Some(p) => match self.resolve_path(p) {
                Ok(d) => d,
                Err(e) => return Box::pin(stream::once(async move { Err(e) })),
            },
            None => root.clone(),
        };
        let fut = async move {
            let res = tokio::task::spawn_blocking(move || {
                let mut metas = Vec::new();
                Self::walk_dir_metas(&root, &start_dir, &mut metas)?;
                Ok::<_, std::io::Error>(metas)
            })
            .await;
            match res {
                Ok(Ok(metas)) => metas.into_iter().map(Ok).collect::<Vec<_>>(),
                Ok(Err(e)) => vec![Err(OsError::Generic {
                    store: STORE_NAME,
                    source: Box::new(e),
                })],
                Err(e) => vec![Err(OsError::Generic {
                    store: STORE_NAME,
                    source: Box::new(e),
                })],
            }
        };
        Box::pin(stream::once(fut).flat_map(stream::iter))
    }

    async fn list_with_delimiter(&self, _prefix: Option<&ObjPath>) -> OsResult<ListResult> {
        Err(OsError::NotImplemented)
    }

    async fn copy(&self, _from: &ObjPath, _to: &ObjPath) -> OsResult<()> {
        Err(OsError::NotImplemented)
    }

    async fn copy_if_not_exists(&self, _from: &ObjPath, _to: &ObjPath) -> OsResult<()> {
        Err(OsError::NotImplemented)
    }
}
