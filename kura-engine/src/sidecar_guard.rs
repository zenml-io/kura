//! Defensive decoding helpers for `.krun` sidecar bytes read back from object storage.
//!
//! Sidecars are written by Kura itself, but a truncated upload, bit rot, or a foreign object
//! under the same key must surface as [`KuraError::CorruptData`], never as a panic or an
//! unbounded allocation inside a query. Found by the `krun_sidecars` fuzz target.

use std::cell::Cell;
use std::io::Read;
use std::panic::{catch_unwind, AssertUnwindSafe};

use fst::Map;

use crate::model::{KuraError, Result};
use crate::run::RoutesSidecar;

/// Open an FST term dictionary and verify its trailing CRC32C checksum.
///
/// `fst::Map::new` only validates the header; traversing a dictionary whose node bytes were
/// corrupted panics inside the `fst` crate (`assertion failed: 1 <= nbytes && nbytes <= 8`,
/// out-of-bounds slices). Every FST Kura writes (fst >= 0.4) carries a checksum, so a missing or
/// mismatched one is treated as corruption before any lookup can run.
pub(crate) fn open_verified_fst(fst_bytes: Vec<u8>, what: &str) -> Result<Map<Vec<u8>>> {
    let map = Map::new(fst_bytes)
        .map_err(|e| KuraError::CorruptData(format!("{what} open: {e}")))?;
    map.as_fst()
        .verify()
        .map_err(|e| KuraError::CorruptData(format!("{what} checksum: {e}")))?;
    Ok(map)
}

/// Upper bound on one decompressed sidecar (routes, filter, FTS dictionary, cols). Real sidecars
/// for a maximum-size run are tens of MiB; zstd can expand a hostile frame ~32,000x.
pub(crate) const MAX_SIDECAR_DECODED_BYTES: usize = 1 << 30;

/// Decompress a zstd-framed sidecar, failing with `CorruptData` instead of allocating without
/// bound when the frame expands past [`MAX_SIDECAR_DECODED_BYTES`].
pub(crate) fn decode_sidecar_zstd(raw: &[u8], what: &str) -> Result<Vec<u8>> {
    decode_zstd_capped(raw, what, MAX_SIDECAR_DECODED_BYTES)
}

fn decode_zstd_capped(raw: &[u8], what: &str, max_bytes: usize) -> Result<Vec<u8>> {
    let corrupt = |e: std::io::Error| KuraError::CorruptData(format!("{what} zstd decode: {e}"));
    let mut out = Vec::new();
    zstd::stream::read::Decoder::new(raw)
        .map_err(corrupt)?
        .take(max_bytes as u64 + 1)
        .read_to_end(&mut out)
        .map_err(corrupt)?;
    if out.len() > max_bytes {
        return Err(KuraError::CorruptData(format!(
            "{what} zstd decode: decompressed sidecar exceeds {max_bytes} bytes"
        )));
    }
    Ok(out)
}

thread_local! {
    static GUARD_DEPTH: Cell<u32> = const { Cell::new(0) };
}

/// True while the current thread is inside [`catch_decoder_panic`]. Lets a process-wide panic
/// hook (the fuzz harness installs one) tell a contained decoder panic from a real crash.
#[cfg(any(test, feature = "fuzzing"))]
pub(crate) fn in_guarded_decode() -> bool {
    GUARD_DEPTH.with(|d| d.get() > 0)
}

/// Run a third-party decoder over untrusted bytes, turning a panic into `CorruptData`.
///
/// `parquet` 55's Thrift footer reader indexes past the end of a truncated buffer
/// (`thrift.rs: range end index 8 out of range`) instead of returning an error. The footer is
/// decoded on the query task itself, so without this guard one corrupt run footer unwinds the
/// request (and, under `--mcp-stdio`, the whole server loop) instead of failing that query.
pub(crate) fn catch_decoder_panic<T>(what: &str, decode: impl FnOnce() -> Result<T>) -> Result<T> {
    GUARD_DEPTH.with(|d| d.set(d.get() + 1));
    let outcome = catch_unwind(AssertUnwindSafe(decode));
    GUARD_DEPTH.with(|d| d.set(d.get() - 1));
    outcome.unwrap_or_else(|panic| {
        let msg = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied())
            .unwrap_or("non-string panic");
        Err(KuraError::CorruptData(format!("{what}: decoder panicked: {msg}")))
    })
}

/// Reject a decoded routes sidecar whose row intervals are inverted or point past the run.
///
/// Query paths slice per-row vectors with these ordinals (`out[lo..hi]`), so an inverted thread
/// range used to panic the query task (`trajectory.rs: slice index starts at 48 but ends at 0`).
pub(crate) fn validate_routes(routes: &RoutesSidecar) -> Result<()> {
    let bad = |what: &str| Err(KuraError::CorruptData(format!("routes sidecar: {what}")));
    let mut rows = 0u32;
    for rg in &routes.row_groups {
        let in_file = rg.byte_offset.checked_add(rg.byte_len).is_some_and(|end| end <= routes.parquet_len);
        if rg.row_start > rg.row_end || !in_file {
            return bad("row group range is inverted or outside the parquet file");
        }
        rows = rows.max(rg.row_end);
    }
    let ok = |lo: u32, hi: u32| lo <= hi && hi <= rows;
    if !routes.traces.iter().all(|(_, ivs)| ivs.iter().all(|&(lo, hi)| ok(lo, hi))) {
        return bad("trace row interval is inverted or past the last row");
    }
    if !routes.threads.iter().all(|&(_, lo, hi)| ok(lo, hi)) {
        return bad("thread row range is inverted or past the last row");
    }
    Ok(())
}

/// Structural pre-check of a Thrift compact-protocol struct (the Parquet `FileMetaData` footer).
///
/// `parquet` 55 pre-allocates `Vec::with_capacity(list_size)` straight from the wire, so one
/// corrupt list header asks the allocator for hundreds of GiB (~408 B x 2^31 `ColumnChunk`s) and
/// aborts the process. Walking the encoding first rejects truncated footers and any list, map,
/// or binary whose declared length cannot fit in the bytes that remain.
///
/// This is a mitigation, not a full fix: the walk follows the wire types the bytes *declare*,
/// while `parquet` reads each known field id as the type its schema *expects*. A footer whose
/// field header was corrupted into a different wire type still desynchronises the real decoder
/// (see "Open findings" in `fuzz/README.md`); closing that needs a schema-aware decoder, i.e. a
/// `parquet` upgrade, or an integrity checksum over the sidecar.
pub(crate) fn validate_thrift_compact(buf: &[u8], what: &str) -> Result<()> {
    ThriftWalker { buf }
        .skip_struct(0)
        .ok_or_else(|| KuraError::CorruptData(format!("{what}: malformed thrift structure")))
}

struct ThriftWalker<'a> {
    buf: &'a [u8],
}

impl ThriftWalker<'_> {
    const MAX_DEPTH: u32 = 32;

    fn byte(&mut self) -> Option<u8> {
        let (&b, rest) = self.buf.split_first()?;
        self.buf = rest;
        Some(b)
    }

    fn varint(&mut self) -> Option<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.byte()?;
            v |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Some(v);
            }
        }
        None
    }

    fn skip(&mut self, n: u64) -> Option<()> {
        self.buf = self.buf.get(usize::try_from(n).ok()?..)?;
        Some(())
    }

    /// Element count of a list/set/map; every element occupies at least one byte.
    fn count(&self, n: u64) -> Option<u64> {
        (n <= self.buf.len() as u64).then_some(n)
    }

    fn skip_value(&mut self, ty: u8, depth: u32, in_container: bool) -> Option<()> {
        match ty {
            // Booleans live in the field header inside structs, and take a byte in containers.
            1 | 2 => if in_container { self.skip(1) } else { Some(()) },
            3 => self.skip(1),
            4..=6 => self.varint().map(drop),
            7 => self.skip(8),
            8 => {
                let len = self.varint()?;
                self.skip(len)
            }
            9 | 10 => {
                let header = self.byte()?;
                let n = match header >> 4 {
                    15 => self.varint()?,
                    short => u64::from(short),
                };
                for _ in 0..self.count(n)? {
                    self.skip_value(header & 0x0f, depth + 1, true)?;
                }
                Some(())
            }
            11 => {
                let n = self.varint()?;
                if n == 0 {
                    return Some(());
                }
                let n = self.count(n)?;
                let types = self.byte()?;
                for _ in 0..n {
                    self.skip_value(types >> 4, depth + 1, true)?;
                    self.skip_value(types & 0x0f, depth + 1, true)?;
                }
                Some(())
            }
            12 => self.skip_struct(depth + 1),
            _ => None,
        }
    }

    fn skip_struct(&mut self, depth: u32) -> Option<()> {
        if depth > Self::MAX_DEPTH {
            return None;
        }
        loop {
            let header = self.byte()?;
            if header == 0 {
                return Some(());
            }
            if header >> 4 == 0 {
                self.varint()?; // long-form field id
            }
            self.skip_value(header & 0x0f, depth, false)?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_fst() -> Vec<u8> {
        let mut b = fst::MapBuilder::memory();
        for (i, term) in ["alpha", "beta", "rate_limit_exceeded", "watchdog"].iter().enumerate() {
            b.insert(term, i as u64).unwrap();
        }
        b.into_inner().unwrap()
    }

    #[test]
    fn valid_fst_opens_and_answers_lookups() {
        let map = open_verified_fst(sample_fst(), "fst").unwrap();
        assert_eq!(map.get("watchdog"), Some(3));
    }

    #[test]
    fn every_single_byte_corruption_is_rejected_before_traversal() {
        let good = sample_fst();
        for i in 0..good.len() {
            let mut bad = good.clone();
            bad[i] ^= 0x55;
            assert!(
                matches!(open_verified_fst(bad, "fst"), Err(KuraError::CorruptData(_))),
                "flipping byte {i} must be detected"
            );
        }
        let truncated = good[..good.len() - 1].to_vec();
        assert!(open_verified_fst(truncated, "fst").is_err());
    }

    #[test]
    fn capped_zstd_decode_round_trips_and_rejects_bombs() {
        let payload = b"routes sidecar payload ".repeat(64);
        let frame = zstd::bulk::compress(&payload, 3).unwrap();
        assert_eq!(decode_sidecar_zstd(&frame, "routes").unwrap(), payload);
        assert_eq!(decode_zstd_capped(&frame, "routes", payload.len()).unwrap(), payload);
        // Concatenated frames decode like `zstd::stream::decode_all` did.
        let two = [frame.clone(), frame.clone()].concat();
        assert_eq!(decode_sidecar_zstd(&two, "routes").unwrap().len(), payload.len() * 2);

        // 16 MiB of zeros in a ~1 KiB frame must stop at the cap, not inflate.
        let bomb = zstd::bulk::compress(&vec![0u8; 16 << 20], 19).unwrap();
        assert!(bomb.len() < 4096);
        let err = decode_zstd_capped(&bomb, "cols", 1 << 20).unwrap_err();
        assert!(matches!(err, KuraError::CorruptData(ref m) if m.contains("exceeds")), "{err}");
        assert!(matches!(decode_sidecar_zstd(b"not zstd", "cols"), Err(KuraError::CorruptData(_))));
        assert!(decode_sidecar_zstd(&frame[..frame.len() - 3], "cols").is_err());
    }

    #[test]
    fn decoder_panics_become_corrupt_data_errors() {
        assert_eq!(catch_decoder_panic("footer", || Ok(7)).unwrap(), 7);
        assert!(!in_guarded_decode());
        let err = catch_decoder_panic::<()>("footer", || {
            assert!(in_guarded_decode());
            let short: &[u8] = &[1, 2, 3];
            let _ = &short[..std::hint::black_box(8)];
            Ok(())
        })
        .unwrap_err();
        assert!(matches!(err, KuraError::CorruptData(ref m) if m.contains("decoder panicked")), "{err}");
        assert!(!in_guarded_decode());
    }

    #[test]
    fn thrift_walker_accepts_well_formed_and_rejects_hostile_lengths() {
        // struct { 1: i32 = 1, 2: list<binary> ["ab"], 3: bool true, 4: struct { 1: i64 5 }, 5: double }
        let mut good = vec![0x15, 0x02, 0x19, 0x18, 0x02, b'a', b'b', 0x11, 0x1c, 0x16, 0x0a, 0x00, 0x17];
        good.extend_from_slice(&1.5f64.to_le_bytes());
        good.push(0x00);
        validate_thrift_compact(&good, "footer").unwrap();
        for cut in 0..good.len() {
            assert!(validate_thrift_compact(&good[..cut], "footer").is_err(), "truncated at {cut}");
        }
        // list<struct> header claiming i32::MAX elements with 3 bytes left.
        let huge_list = [0x19, 0xfc, 0xff, 0xff, 0xff, 0x07, 0x00, 0x00, 0x00];
        assert!(validate_thrift_compact(&huge_list, "footer").is_err());
        // binary claiming 1 GiB; unknown wire type 14; unterminated nesting.
        assert!(validate_thrift_compact(&[0x18, 0x80, 0x80, 0x80, 0x80, 0x04, 0x00], "footer").is_err());
        assert!(validate_thrift_compact(&[0x1e, 0x00], "footer").is_err());
        assert!(validate_thrift_compact(&[0x1c; 4096], "footer").is_err());
    }
}
