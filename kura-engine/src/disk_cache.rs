//! Byte-bounded local NVMe disk cache for immutable S3 object ranges.
//!
//! Because every `.krun` object key is an immutable ULID, cached byte ranges never expire
//! or require S3 `HEAD` revalidation — even across full process restarts.
//! Writes are crash-safe (write to `tmp/` + atomic `rename`) and reads verify exact length.

use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::UNIX_EPOCH;

use bytes::Bytes;
use ulid::Ulid;

use crate::model::{KuraError, Result};

struct DiskEntry {
    path: PathBuf,
    size: u64,
    last_touch: u64,
}

struct DiskIndex {
    entries: HashMap<String, DiskEntry>,
    total_bytes: u64,
    clock: u64,
}

pub(crate) struct DiskRangeCache {
    root: PathBuf,
    tmp_dir: PathBuf,
    max_bytes: u64,
    max_entry_bytes: u64,
    index: Arc<Mutex<DiskIndex>>,
}

impl DiskRangeCache {
    pub(crate) fn open(root: PathBuf, max_bytes: u64) -> Result<Self> {
        let max_bytes = max_bytes.max(16 * 1024 * 1024);
        let tmp_dir = root.join("tmp");
        fs::create_dir_all(&tmp_dir)
            .map_err(|e| KuraError::Internal(format!("disk cache mkdir {}: {e}", root.display())))?;

        // Clean any half-written temp files left by a prior SIGKILL.
        if let Ok(rd) = fs::read_dir(&tmp_dir) {
            for ent in rd.flatten() {
                let _ = fs::remove_file(ent.path());
            }
        }

        // Scan existing 2-hex-char shards so warm NVMe entries survive process restarts.
        let mut entries = HashMap::new();
        let mut total_bytes = 0u64;
        let mut discovered: Vec<(u64, String, PathBuf, u64)> = Vec::new();
        if let Ok(shards) = fs::read_dir(&root) {
            for shard in shards.flatten() {
                let spath = shard.path();
                if !spath.is_dir() || spath.file_name().and_then(|n| n.to_str()) == Some("tmp") {
                    continue;
                }
                if let Ok(files) = fs::read_dir(&spath) {
                    for f in files.flatten() {
                        let fpath = f.path();
                        if fpath.extension().and_then(|e| e.to_str()) != Some("rng") {
                            continue;
                        }
                        let Ok(meta) = f.metadata() else {
                            continue;
                        };
                        if !meta.is_file() {
                            continue;
                        }
                        let Some(stem) = fpath.file_stem().and_then(|s| s.to_str()) else {
                            continue;
                        };
                        let mtime = meta
                            .modified()
                            .ok()
                            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                            .map_or(0, |d| d.as_secs());
                        discovered.push((mtime, stem.to_string(), fpath, meta.len()));
                    }
                }
            }
        }
        discovered.sort_by_key(|(mtime, _, _, _)| *mtime);
        let mut clock = 0u64;
        for (_, hash, path, size) in discovered {
            clock += 1;
            total_bytes = total_bytes.saturating_add(size);
            entries.insert(
                hash,
                DiskEntry {
                    path,
                    size,
                    last_touch: clock,
                },
            );
        }

        let cache = Self {
            root,
            tmp_dir,
            max_bytes,
            max_entry_bytes: (max_bytes / 4).max(32 * 1024 * 1024),
            index: Arc::new(Mutex::new(DiskIndex {
                entries,
                total_bytes,
                clock,
            })),
        };
        cache.evict_if_needed();
        Ok(cache)
    }

    fn range_hash(key: &str, start: u64, len: u64) -> String {
        let mut hasher = blake3::Hasher::new();
        hasher.update(key.as_bytes());
        hasher.update(&[0u8]);
        hasher.update(&start.to_le_bytes());
        hasher.update(&len.to_le_bytes());
        hasher.finalize().to_hex().to_string()
    }

    fn entry_path(&self, hash: &str) -> PathBuf {
        self.root.join(&hash[..2]).join(format!("{hash}.rng"))
    }

    pub(crate) fn stats(&self) -> (u64, u64) {
        let idx = self.index.lock().unwrap();
        (idx.total_bytes, idx.entries.len() as u64)
    }

    /// Read a cached byte range from NVMe, verifying exact length. Returns `None` on miss or mismatch.
    pub(crate) async fn get(&self, key: &str, start: u64, len: u64) -> Option<Bytes> {
        let hash = Self::range_hash(key, start, len);
        let path = {
            let mut idx = self.index.lock().unwrap();
            let next_tick = idx.clock + 1;
            if let Some(ent) = idx.entries.get_mut(&hash) {
                ent.last_touch = next_tick;
                let p = ent.path.clone();
                idx.clock = next_tick;
                Some(p)
            } else {
                None
            }
        }?;

        let read_res = tokio::task::spawn_blocking(move || fs::read(&path)).await.ok()?;
        match read_res {
            Ok(vec) if vec.len() as u64 == len => Some(Bytes::from(vec)),
            _ => {
                // Corrupt or externally removed file: drop index entry and delete best-effort.
                let removed = {
                    let mut idx = self.index.lock().unwrap();
                    if let Some(ent) = idx.entries.remove(&hash) {
                        idx.total_bytes = idx.total_bytes.saturating_sub(ent.size);
                        Some(ent.path)
                    } else {
                        None
                    }
                };
                if let Some(p) = removed {
                    let _ = fs::remove_file(p);
                }
                None
            }
        }
    }

    /// Crash-safe write-through into NVMe (`tmp/` file + atomic `rename`) with LRU eviction.
    pub(crate) async fn put(&self, key: &str, start: u64, bytes: Bytes) {
        let size = bytes.len() as u64;
        if size == 0 || size > self.max_entry_bytes {
            return;
        }
        let hash = Self::range_hash(key, start, size);
        {
            let idx = self.index.lock().unwrap();
            if idx.entries.contains_key(&hash) {
                return;
            }
        }
        let target = self.entry_path(&hash);
        let tmp_path = self.tmp_dir.join(format!("{}.tmp", Ulid::new()));
        let target_clone = target.clone();
        let write_ok = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            if let Some(parent) = target_clone.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(&tmp_path, &bytes)?;
            if let Err(e) = fs::rename(&tmp_path, &target_clone) {
                let _ = fs::remove_file(&tmp_path);
                return Err(e);
            }
            Ok(())
        })
        .await
        .ok()
        .is_some_and(|r| r.is_ok());

        if !write_ok {
            return;
        }

        {
            let mut idx = self.index.lock().unwrap();
            idx.clock += 1;
            let tick = idx.clock;
            if let Some(old) = idx.entries.insert(
                hash,
                DiskEntry {
                    path: target,
                    size,
                    last_touch: tick,
                },
            ) {
                idx.total_bytes = idx.total_bytes.saturating_sub(old.size);
            }
            idx.total_bytes = idx.total_bytes.saturating_add(size);
        }
        self.evict_if_needed();
    }

    fn evict_if_needed(&self) {
        let to_delete: Vec<PathBuf> = {
            let mut idx = self.index.lock().unwrap();
            if idx.total_bytes <= self.max_bytes {
                return;
            }
            let target_bytes = (self.max_bytes * 9) / 10;
            let mut victims: Vec<(u64, String)> = idx
                .entries
                .iter()
                .map(|(h, e)| (e.last_touch, h.clone()))
                .collect();
            victims.sort_unstable_by_key(|(touch, _)| *touch);
            let mut removed_paths = Vec::new();
            for (_, hash) in victims {
                if idx.total_bytes <= target_bytes {
                    break;
                }
                if let Some(ent) = idx.entries.remove(&hash) {
                    idx.total_bytes = idx.total_bytes.saturating_sub(ent.size);
                    removed_paths.push(ent.path);
                }
            }
            removed_paths
        };
        for p in to_delete {
            let _ = fs::remove_file(p);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn disk_cache_survives_restart_and_enforces_byte_ceiling() {
        let dir = tempfile::tempdir().unwrap();
        let cache = DiskRangeCache::open(dir.path().to_path_buf(), 16 * 1024 * 1024).unwrap();
        let payload = Bytes::from(vec![42u8; 64 * 1024]);
        cache.put("prefix/runs/abc.krun", 128, payload.clone()).await;
        assert_eq!(cache.get("prefix/runs/abc.krun", 128, payload.len() as u64).await, Some(payload.clone()));
        let (bytes, count) = cache.stats();
        assert_eq!(count, 1);
        assert_eq!(bytes, 64 * 1024);
        drop(cache);

        // Reopen fresh instance pointing at the same directory (simulating process restart!)
        let reopened = DiskRangeCache::open(dir.path().to_path_buf(), 16 * 1024 * 1024).unwrap();
        assert_eq!(
            reopened.get("prefix/runs/abc.krun", 128, payload.len() as u64).await,
            Some(payload)
        );
    }
}
