//! Crash-injecting `ObjectStore` wrapper for the crash-after-every-write suite (`crash_tests.rs`).
//!
//! `CrashStore` sits between `Kura` and the real backend (`InMemory` standing in for S3, or the
//! real `LocalCasStore` for `--data-dir`). While unarmed it only forwards. Once armed it numbers
//! every mutating call (`put_opts` in any mode, `delete`) from 1, and at the chosen index it
//! leaves storage in one crash state and "kills the process": that call and every later call,
//! reads included, fail at once, so the dying engine can change nothing more.
//!
//! Crash states (`Outcome`):
//! - `Applied`: the write landed, then the process died before it saw the reply.
//! - `Lost`: the process died before the write reached storage.
//! - `TmpPartial` / `TmpSynced` (`--data-dir` puts only): `LocalCasStore` had written half / all
//!   of its `.tmp/<ulid>.tmp` file but not linked or renamed it into place. `TmpSynced` is also
//!   the state a power cut leaves when the rename was done but not yet durable.
//! - `LinkedTmpLeft` (`--data-dir` create-puts only): the hard link into place landed but the
//!   process died before it unlinked the temp file.
//!
//! When the store dies it can also copy the NVMe disk-cache directory, so the reopened engine
//! sees the cache exactly as it was at the moment of death (the dying engine may still touch its
//! own cache while it unwinds, which a killed process could not).

use std::fmt;
use std::fs;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream};
use object_store::path::Path as ObjPath;
use object_store::{
    Error as OsError, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as OsResult,
};
use ulid::Ulid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OpKind {
    /// `put_if_absent` (`PutMode::Create`).
    Create,
    /// `put_if_match` (`PutMode::Update`), i.e. the `CURRENT` CAS.
    Update,
    Overwrite,
    Delete,
}

/// One counted mutating storage call.
#[derive(Clone, Debug)]
pub(crate) struct OpRecord {
    pub kind: OpKind,
    pub key: String,
}

impl OpRecord {
    /// The key with every ULID replaced by `*`, so a replay can check it hits the same kind of
    /// object at the same index even though fresh ULIDs differ per run.
    pub(crate) fn class(&self) -> String {
        let mut out = String::new();
        for (i, part) in self.key.split('/').enumerate() {
            if i > 0 {
                out.push('/');
            }
            let (stem, ext) = part.split_once('.').unwrap_or((part, ""));
            if Ulid::from_string(stem).is_ok() {
                out.push('*');
                if !ext.is_empty() {
                    out.push('.');
                    out.push_str(ext);
                }
            } else {
                out.push_str(part);
            }
        }
        format!("{:?} {out}", self.kind)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Applied,
    Lost,
    TmpPartial,
    TmpSynced,
    LinkedTmpLeft,
}

impl Outcome {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Outcome::Applied => "applied",
            Outcome::Lost => "lost",
            Outcome::TmpPartial => "tmp_partial",
            Outcome::TmpSynced => "tmp_synced",
            Outcome::LinkedTmpLeft => "linked_tmp_left",
        }
    }

    /// Whether this state leaves a file in `<data-dir>/.tmp` for the reopen to sweep.
    pub(crate) fn leaves_tmp(self) -> bool {
        matches!(self, Outcome::TmpPartial | Outcome::TmpSynced | Outcome::LinkedTmpLeft)
    }
}

/// The crash states one write can leave. S3 has two: the write landed or it did not. A
/// `--data-dir` put adds the intermediate file states of `LocalCasStore::put_opts`.
pub(crate) fn outcomes_for(kind: OpKind, local: bool) -> Vec<Outcome> {
    use Outcome::*;
    match (kind, local) {
        (_, false) | (OpKind::Delete, true) => vec![Applied, Lost],
        (OpKind::Create, true) => vec![Applied, LinkedTmpLeft, Lost, TmpPartial, TmpSynced],
        (OpKind::Update | OpKind::Overwrite, true) => vec![Applied, Lost, TmpPartial, TmpSynced],
    }
}

struct CrashPoint {
    index: usize,
    outcome: Outcome,
    expect_class: String,
}

#[derive(Default)]
struct State {
    armed: bool,
    ops: Vec<OpRecord>,
    crash: Option<CrashPoint>,
    crashed: bool,
    freeze_dirs: Option<(PathBuf, PathBuf)>,
}

pub(crate) struct CrashStore {
    inner: Arc<dyn ObjectStore>,
    /// `Some(data-dir)` when `inner` is a `LocalCasStore`, to build its file-level crash states.
    local_root: Option<PathBuf>,
    state: Mutex<State>,
}

impl fmt::Debug for CrashStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CrashStore({})", self.inner)
    }
}

impl fmt::Display for CrashStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CrashStore({})", self.inner)
    }
}

fn killed() -> OsError {
    OsError::Generic {
        store: "CrashStore",
        source: "simulated crash: the writer process was killed".into(),
    }
}

/// Recursive directory copy (the disk cache is two levels deep plus `tmp/`).
pub(crate) fn copy_dir_all(src: &Path, dst: &Path) -> std::io::Result<()> {
    fs::create_dir_all(dst)?;
    for ent in fs::read_dir(src)? {
        let ent = ent?;
        let to = dst.join(ent.file_name());
        if ent.file_type()?.is_dir() {
            copy_dir_all(&ent.path(), &to)?;
        } else {
            // A concurrent cache write may rename or remove a file mid-copy; a killed process
            // would have left either version, so skipping a vanished file is a valid state too.
            let _ = fs::copy(ent.path(), &to);
        }
    }
    Ok(())
}

impl CrashStore {
    pub(crate) fn new(inner: Arc<dyn ObjectStore>, local_root: Option<PathBuf>) -> Arc<Self> {
        Arc::new(Self { inner, local_root, state: Mutex::new(State::default()) })
    }

    /// Crash at the `index`-th (1-based) counted write, leaving `outcome`. `expect_class` is the
    /// `OpRecord::class` the clean run saw there; a mismatch means the workload is not
    /// deterministic and the crash would hit a different write than the one reported.
    pub(crate) fn set_crash(&self, index: usize, outcome: Outcome, expect_class: String) {
        self.state.lock().unwrap().crash = Some(CrashPoint { index, outcome, expect_class });
    }

    /// At the moment of death, copy `src` (the live disk-cache dir) to `dst`.
    pub(crate) fn freeze_dir_on_crash(&self, src: PathBuf, dst: PathBuf) {
        self.state.lock().unwrap().freeze_dirs = Some((src, dst));
    }

    pub(crate) fn arm(&self) {
        self.state.lock().unwrap().armed = true;
    }

    pub(crate) fn crashed(&self) -> bool {
        self.state.lock().unwrap().crashed
    }

    pub(crate) fn ops(&self) -> Vec<OpRecord> {
        self.state.lock().unwrap().ops.clone()
    }

    fn check_alive(&self) -> OsResult<()> {
        if self.state.lock().unwrap().crashed {
            return Err(killed());
        }
        Ok(())
    }

    /// Count one mutating call; returns the crash outcome if this is the chosen write.
    fn begin_write(&self, kind: OpKind, location: &ObjPath) -> OsResult<Option<Outcome>> {
        let mut st = self.state.lock().unwrap();
        if st.crashed {
            return Err(killed());
        }
        if !st.armed {
            return Ok(None);
        }
        let rec = OpRecord { kind, key: location.to_string() };
        st.ops.push(rec.clone());
        let index = st.ops.len();
        match &st.crash {
            Some(cp) if cp.index == index => {
                assert_eq!(
                    rec.class(),
                    cp.expect_class,
                    "crash op {index} hit a different write than the clean run (non-deterministic workload)"
                );
                Ok(Some(cp.outcome))
            }
            _ => Ok(None),
        }
    }

    fn die(&self) {
        let freeze = {
            let mut st = self.state.lock().unwrap();
            st.crashed = true;
            st.freeze_dirs.take()
        };
        if let Some((src, dst)) = freeze {
            copy_dir_all(&src, &dst).expect("freeze disk cache at crash");
        }
    }

    fn local_tmp_path(&self) -> PathBuf {
        let root = self.local_root.as_ref().expect("tmp crash states need a --data-dir backend");
        let tmp = root.join(".tmp");
        fs::create_dir_all(&tmp).expect("create .tmp");
        tmp.join(format!("{}.tmp", Ulid::new()))
    }

    fn local_target(&self, location: &ObjPath) -> PathBuf {
        let mut p = self.local_root.clone().expect("--data-dir backend");
        for part in location.parts() {
            p.push(part.as_ref());
        }
        p
    }
}

#[async_trait]
impl ObjectStore for CrashStore {
    async fn put_opts(&self, location: &ObjPath, payload: PutPayload, opts: PutOptions) -> OsResult<PutResult> {
        let kind = match opts.mode {
            PutMode::Create => OpKind::Create,
            PutMode::Update(_) => OpKind::Update,
            PutMode::Overwrite => OpKind::Overwrite,
        };
        let Some(outcome) = self.begin_write(kind, location)? else {
            return self.inner.put_opts(location, payload, opts).await;
        };
        let bytes = Bytes::from(payload);
        match outcome {
            Outcome::Applied => {
                let _ = self.inner.put_opts(location, PutPayload::from(bytes), opts).await;
            }
            Outcome::LinkedTmpLeft => {
                if self.inner.put_opts(location, PutPayload::from(bytes), opts).await.is_ok() {
                    fs::hard_link(self.local_target(location), self.local_tmp_path())
                        .expect("leave linked temp file behind");
                }
            }
            Outcome::TmpPartial => {
                fs::write(self.local_tmp_path(), &bytes[..bytes.len() / 2]).expect("write partial tmp");
            }
            Outcome::TmpSynced => {
                fs::write(self.local_tmp_path(), &bytes).expect("write full tmp");
            }
            Outcome::Lost => {}
        }
        self.die();
        Err(killed())
    }

    async fn put_multipart_opts(&self, location: &ObjPath, opts: PutMultipartOptions) -> OsResult<Box<dyn MultipartUpload>> {
        self.check_alive()?;
        // Kura never uses multipart uploads; refuse rather than let writes escape the count.
        let _ = (location, opts);
        Err(OsError::NotImplemented)
    }

    async fn get_opts(&self, location: &ObjPath, options: GetOptions) -> OsResult<GetResult> {
        self.check_alive()?;
        self.inner.get_opts(location, options).await
    }

    async fn get_range(&self, location: &ObjPath, range: Range<u64>) -> OsResult<Bytes> {
        self.check_alive()?;
        self.inner.get_range(location, range).await
    }

    async fn delete(&self, location: &ObjPath) -> OsResult<()> {
        let Some(outcome) = self.begin_write(OpKind::Delete, location)? else {
            return self.inner.delete(location).await;
        };
        if outcome == Outcome::Applied {
            let _ = self.inner.delete(location).await;
        }
        self.die();
        Err(killed())
    }

    fn list(&self, prefix: Option<&ObjPath>) -> BoxStream<'static, OsResult<ObjectMeta>> {
        if self.crashed() {
            return Box::pin(stream::once(async { Err(killed()) }));
        }
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&ObjPath>) -> OsResult<ListResult> {
        self.check_alive()?;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, _from: &ObjPath, _to: &ObjPath) -> OsResult<()> {
        Err(OsError::NotImplemented)
    }

    async fn copy_if_not_exists(&self, _from: &ObjPath, _to: &ObjPath) -> OsResult<()> {
        Err(OsError::NotImplemented)
    }
}
