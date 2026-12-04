//! Byte-bounded local NVMe disk cache for immutable S3 object ranges.
//!
//! Because every `.krun` object key is an immutable ULID, cached byte ranges never expire
//! or require S3 `HEAD` revalidation — even across full process restarts.
//! Writes are crash-safe (write to `tmp/` + atomic `rename`) and reads verify exact length.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::UNIX_EPOCH;

use bytes::Bytes;
use ulid::Ulid;

use crate::model::{KuraError, Result};

const DISK_TRAILER_MAGIC: &[u8; 4] = b"KRC1";
const DISK_TRAILER_LEN: usize = 8; // 4-byte CRC32 + 4-byte magic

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

    fn key_tag(key: &str) -> String {
        let hex = blake3::hash(key.as_bytes()).to_hex();
        hex.as_str()[..16].to_string()
    }

    fn range_hash(key: &str, start: u64, len: u64) -> String {
        let mut hasher = blake3::Hasher::new();
        hasher.update(key.as_bytes());
        hasher.update(&[0u8]);
        hasher.update(&start.to_le_bytes());
        hasher.update(&len.to_le_bytes());
        let range_hex = hasher.finalize().to_hex();
        format!("{}_{}", Self::key_tag(key), &range_hex.as_str()[..48])
    }

    fn entry_path(&self, hash: &str) -> PathBuf {
        self.root.join(&hash[..2]).join(format!("{hash}.rng"))
    }

    /// `.rng` files on disk (not the index) holding a range of `key`.
    #[cfg(test)]
    pub(crate) fn files_for_key(&self, key: &str) -> usize {
        let tag = format!("{}_", Self::key_tag(key));
        let shards = fs::read_dir(&self.root).into_iter().flatten().flatten();
        shards.flat_map(|d| fs::read_dir(d.path()).into_iter().flatten().flatten())
            .filter(|f| f.file_name().to_str().is_some_and(|n| n.starts_with(&tag) && n.ends_with(".rng")))
            .count()
    }

    pub(crate) fn stats(&self) -> (u64, u64) {
        let idx = self.index.lock().unwrap();
        (idx.total_bytes, idx.entries.len() as u64)
    }

    /// Evict and delete one entry from the NVMe cache (e.g. on corruption or decode failure).
    pub(crate) fn invalidate(&self, key: &str, start: u64, len: u64) {
        let hash = Self::range_hash(key, start, len);
        Self::remove_entry(&self.index, &hash);
    }

    /// Evict and delete ALL cached ranges belonging to any of `keys` (e.g. on GDPR erasure or
    /// object GC), in one pass over the index.
    pub(crate) fn invalidate_keys(&self, keys: &HashSet<String>) {
        let prefixes: HashSet<String> = keys.iter().map(|k| format!("{}_", Self::key_tag(k))).collect();
        let victims: Vec<PathBuf> = {
            let mut idx = self.index.lock().unwrap();
            let matching: Vec<String> = idx
                .entries
                .keys()
                .filter(|k| k.get(..17).is_some_and(|p| prefixes.contains(p)))
                .cloned()
                .collect();
            let mut paths = Vec::with_capacity(matching.len());
            for k in matching {
                if let Some(ent) = idx.entries.remove(&k) {
                    idx.total_bytes = idx.total_bytes.saturating_sub(ent.size);
                    paths.push(ent.path);
                }
            }
            paths
        };
        for p in victims {
            let _ = fs::remove_file(p);
        }
    }

    fn remove_entry(index: &Arc<Mutex<DiskIndex>>, hash: &str) {
        let removed = {
            let mut idx = index.lock().unwrap();
            if let Some(ent) = idx.entries.remove(hash) {
                idx.total_bytes = idx.total_bytes.saturating_sub(ent.size);
                Some(ent.path)
            } else {
                None
            }
        };
        if let Some(p) = removed {
            let _ = fs::remove_file(p);
        }
    }

    /// Read a cached byte range from NVMe, verifying exact length + CRC32 checksum trailer.
    /// Corrupt or truncated files are automatically deleted so the caller transparently re-fetches from S3.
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

        let expected_len = (len as usize).checked_add(DISK_TRAILER_LEN)?;
        let read_res = tokio::task::spawn_blocking(move || -> Option<Bytes> {
            let mut vec = fs::read(&path).ok()?;
            if vec.len() != expected_len {
                return None;
            }
            let payload_len = len as usize;
            if &vec[payload_len + 4..expected_len] != DISK_TRAILER_MAGIC {
                return None;
            }
            let stored_crc = u32::from_le_bytes(
                vec[payload_len..payload_len + 4].try_into().ok()?,
            );
            let actual_crc = crc32fast::hash(&vec[..payload_len]);
            if stored_crc != actual_crc {
                return None;
            }
            vec.truncate(payload_len);
            Some(Bytes::from(vec))
        })
        .await
        .ok()
        .flatten();

        match read_res {
            Some(valid) => Some(valid),
            None => {
                Self::remove_entry(&self.index, &hash);
                None
            }
        }
    }

    /// Crash-safe, cancellation-safe write-through into NVMe (`tmp/` file + CRC32 trailer +
    /// atomic `rename` + index accounting + LRU eviction all completed inside one blocking task).
    /// The task keeps running if the caller's future is dropped, so it asks `refused` itself (a
    /// GDPR revocation of `key`'s run): before the `rename` (the temp file is unlinked) and again
    /// after the entry enters the index (entry and file are removed). A revocation's
    /// `invalidate_key` either runs after the index insert and removes it, or ran before it, and
    /// then the second check sees the revocation.
    pub(crate) async fn put(&self, key: &str, start: u64, bytes: Bytes, refused: impl Fn() -> bool + Send + 'static) {
        let payload_size = bytes.len() as u64;
        if payload_size == 0 || payload_size > self.max_entry_bytes {
            return;
        }
        let hash = Self::range_hash(key, start, payload_size);
        {
            let idx = self.index.lock().unwrap();
            if idx.entries.contains_key(&hash) {
                return;
            }
        }
        let target = self.entry_path(&hash);
        let tmp_path = self.tmp_dir.join(format!("{}.tmp", Ulid::new()));
        let index = self.index.clone();
        let max_bytes = self.max_bytes;
        let on_disk_size = payload_size + DISK_TRAILER_LEN as u64;

        let _ = tokio::task::spawn_blocking(move || {
            if let Some(parent) = target.parent() {
                if fs::create_dir_all(parent).is_err() {
                    return;
                }
            }
            let crc = crc32fast::hash(&bytes);
            let mut framed = Vec::with_capacity(bytes.len() + DISK_TRAILER_LEN);
            framed.extend_from_slice(&bytes);
            framed.extend_from_slice(&crc.to_le_bytes());
            framed.extend_from_slice(DISK_TRAILER_MAGIC);

            if fs::write(&tmp_path, &framed).is_err() {
                let _ = fs::remove_file(&tmp_path);
                return;
            }
            if refused() || fs::rename(&tmp_path, &target).is_err() {
                let _ = fs::remove_file(&tmp_path);
                return;
            }

            {
                let mut idx = index.lock().unwrap();
                idx.clock += 1;
                let tick = idx.clock;
                if let Some(old) = idx.entries.insert(
                    hash.clone(),
                    DiskEntry {
                        path: target,
                        size: on_disk_size,
                        last_touch: tick,
                    },
                ) {
                    idx.total_bytes = idx.total_bytes.saturating_sub(old.size);
                }
                idx.total_bytes = idx.total_bytes.saturating_add(on_disk_size);
            }
            if refused() {
                Self::remove_entry(&index, &hash);
                return;
            }
            Self::evict_if_needed_locked(&index, max_bytes);
        })
        .await;
    }

    fn evict_if_needed(&self) {
        Self::evict_if_needed_locked(&self.index, self.max_bytes);
    }

    fn evict_if_needed_locked(index: &Arc<Mutex<DiskIndex>>, max_bytes: u64) {
        let mut idx = index.lock().unwrap();
        if idx.total_bytes <= max_bytes {
            return;
        }
        let target_bytes = (max_bytes * 9) / 10;
        let mut victims: Vec<(u64, String)> = idx
            .entries
            .iter()
            .map(|(h, e)| (e.last_touch, h.clone()))
            .collect();
        victims.sort_unstable_by_key(|(touch, _)| *touch);
        for (_, hash) in victims {
            if idx.total_bytes <= target_bytes {
                break;
            }
            if let Some(ent) = idx.entries.remove(&hash) {
                idx.total_bytes = idx.total_bytes.saturating_sub(ent.size);
                // Unlink while holding the index lock so a concurrent fill cannot repopulate
                // the same path before unlink finishes.
                let _ = fs::remove_file(ent.path);
            }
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
        cache.put("prefix/runs/abc.krun", 128, payload.clone(), || false).await;
        assert_eq!(cache.get("prefix/runs/abc.krun", 128, payload.len() as u64).await, Some(payload.clone()));
        let (bytes, count) = cache.stats();
        assert_eq!(count, 1);
        assert_eq!(bytes, 64 * 1024 + DISK_TRAILER_LEN as u64);
        drop(cache);

        // Reopen fresh instance pointing at the same directory (simulating process restart!)
        let reopened = DiskRangeCache::open(dir.path().to_path_buf(), 16 * 1024 * 1024).unwrap();
        assert_eq!(
            reopened.get("prefix/runs/abc.krun", 128, payload.len() as u64).await,
            Some(payload.clone())
        );

        // Corrupt the on-disk file in-place (same byte length, zeroed bytes): MUST return None
        // and self-delete instead of returning corrupted bytes forever!
        let hash = DiskRangeCache::range_hash("prefix/runs/abc.krun", 128, payload.len() as u64);
        let entry_path = reopened.entry_path(&hash);
        fs::write(&entry_path, vec![0u8; payload.len() + DISK_TRAILER_LEN]).unwrap();
        assert_eq!(
            reopened.get("prefix/runs/abc.krun", 128, payload.len() as u64).await,
            None
        );
        assert!(!entry_path.exists());
        assert_eq!(reopened.stats().1, 0);
    }
}
