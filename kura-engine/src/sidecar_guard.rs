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
use crate::parquet_guard::validate_parquet_footer;
use crate::run::{Extent, RoutesSidecar};

#[cfg(test)]
pub(crate) use crate::parquet_guard::validate_thrift_compact;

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

/// Upper bound on one decompressed sidecar (routes, filter, FTS dictionary, cols) or `.kannot`
/// annotation batch. Real sidecars for a maximum-size run are tens of MiB; zstd can expand a
/// hostile frame ~32,000x.
pub(crate) const MAX_SIDECAR_DECODED_BYTES: usize = 1 << 30;

/// Decompress a zstd-framed sidecar, failing with `CorruptData` instead of allocating without
/// bound when the frame expands past [`MAX_SIDECAR_DECODED_BYTES`].
pub(crate) fn decode_sidecar_zstd(raw: &[u8], what: &str) -> Result<Vec<u8>> {
    decode_zstd_capped(raw, what, MAX_SIDECAR_DECODED_BYTES)
}

pub(crate) fn decode_zstd_capped(raw: &[u8], what: &str, max_bytes: usize) -> Result<Vec<u8>> {
    let corrupt = |e: std::io::Error| KuraError::CorruptData(format!("{what} zstd decode: {e}"));
    let too_big = || {
        KuraError::CorruptData(format!("{what} zstd decode: decompressed sidecar exceeds {max_bytes} bytes"))
    };
    if declared_content_size(raw) > max_bytes as u64 {
        return Err(too_big());
    }
    // Frames without a declared size (or lying about it) are capped while streaming. `out` grows
    // by explicit, capped reservations, so its capacity never passes `max_bytes` the way
    // `read_to_end`'s doubling would.
    let mut decoder = zstd::stream::read::Decoder::new(raw).map_err(corrupt)?;
    let mut scratch = vec![0u8; 64 << 10];
    let mut out = Vec::new();
    loop {
        let n = decoder.read(&mut scratch).map_err(corrupt)?;
        if n == 0 {
            return Ok(out);
        }
        let need = out.len() + n;
        if need > max_bytes {
            return Err(too_big());
        }
        if need > out.capacity() {
            let target = need.max(out.capacity().saturating_mul(2)).min(max_bytes);
            out.reserve_exact(target - out.len());
        }
        out.extend_from_slice(&scratch[..n]);
    }
}

/// Sum of the content sizes declared by every frame in `raw`, skippable and concatenated frames
/// included (a skippable frame declares 0). Frames Kura writes always declare their size, so a
/// declared bomb is refused before anything is decoded. Stops at the first frame it cannot parse
/// or that declares no size; the streaming decoder reports or caps those.
fn declared_content_size(raw: &[u8]) -> u64 {
    use zstd::zstd_safe::{find_frame_compressed_size, get_frame_content_size};
    let (mut rest, mut total) = (raw, 0u64);
    while let Ok(n) = find_frame_compressed_size(rest) {
        let Some(frame) = rest.get(..n).filter(|f| !f.is_empty()) else { break };
        let Ok(Some(size)) = get_frame_content_size(frame) else { break };
        total = total.saturating_add(size);
        rest = &rest[n..];
    }
    total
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
///
/// It also checks what every reader of the sidecar relies on without looking again: row groups
/// tile the rows `0..row_count` with no gap or overlap (so no row hides behind the maximum
/// endpoint), and the cached Parquet footer passes [`validate_parquet_footer`] before any
/// `ParquetRecordBatchReaderBuilder` (trace/thread loads, trace detail, FTS fallback,
/// compaction) decodes it.
pub(crate) fn validate_routes(routes: &RoutesSidecar) -> Result<()> {
    let bad = |what: &str| Err(KuraError::CorruptData(format!("routes sidecar: {what}")));
    let mut next_row = 0u32;
    for rg in &routes.row_groups {
        let in_file = rg.byte_offset.checked_add(rg.byte_len).is_some_and(|end| end <= routes.parquet_len);
        if rg.row_start > rg.row_end || !in_file {
            return bad("row group range is inverted or outside the parquet file");
        }
        if rg.row_start != next_row {
            return bad("row groups leave a gap or overlap between row ordinals");
        }
        next_row = rg.row_end;
    }
    let footer = &routes.parquet_footer_bytes;
    if !parquet_footer_len_matches(footer) {
        return bad("parquet footer length field does not match the cached footer");
    }
    validate_parquet_footer(&footer[..footer.len() - 8], "routes sidecar parquet footer")?;
    let rows = routes_row_count(routes);
    let ok = |lo: u32, hi: u32| lo <= hi && hi <= rows;
    if !routes.traces.iter().all(|(_, ivs)| ivs.iter().all(|&(lo, hi)| ok(lo, hi))) {
        return bad("trace row interval is inverted or past the last row");
    }
    if !routes.threads.iter().all(|&(_, lo, hi)| ok(lo, hi)) {
        return bad("thread row range is inverted or past the last row");
    }
    Ok(())
}

/// Whether `footer` (`metadata | len: u32 LE | PAR1`) is at least 8 bytes long and its `len`
/// field covers exactly the metadata before it. `parquet` reads the last `len` bytes before the
/// trailer, so a larger buffer would let a validated prefix hide an unvalidated second footer.
pub(crate) fn parquet_footer_len_matches(footer: &[u8]) -> bool {
    let Some(meta_len) = footer.len().checked_sub(8) else { return false };
    let len_field: [u8; 4] = footer[meta_len..meta_len + 4].try_into().expect("4 bytes");
    u32::from_le_bytes(len_field) as usize == meta_len
}

/// Highest row ordinal covered by a routes sidecar's row groups (its row count).
pub(crate) fn routes_row_count(routes: &RoutesSidecar) -> u32 {
    routes.row_groups.iter().map(|rg| rg.row_end).max().unwrap_or(0)
}

/// Reject a decoded section whose row (or item) count disagrees with what `CURRENT` records.
///
/// Query paths index one section with ordinals taken from another (FTS bitmaps index `cols`
/// columns, routes intervals index both), so a section that decodes cleanly but describes a
/// different number of rows either panics (`search.rs: index out of bounds: the len is 40 but
/// the index is 41`) or silently answers for rows that do not exist.
pub(crate) fn check_count(what: &str, got: usize, want: u64) -> Result<()> {
    if got as u64 == want {
        return Ok(());
    }
    Err(KuraError::CorruptData(format!(
        "{what}: holds {got} rows/items, but the manifest records {want}"
    )))
}

/// `base + off` for a byte offset read from storage, as `CorruptData` instead of an overflow.
pub(crate) fn checked_offset(base: u64, off: u64, what: &str) -> Result<u64> {
    base.checked_add(off)
        .ok_or_else(|| KuraError::CorruptData(format!("{what}: offset {base}+{off} overflows")))
}

/// Absolute object offset of the FTS v3 postings window `[win_start, win_end)`, after checking
/// that the window lies inside the postings blob (`fts` minus its `fts_dict_len` prefix) instead
/// of reading another section's bytes as bitmaps.
pub(crate) fn postings_window_offset(
    fts: Extent,
    dict_len: u32,
    win_start: u32,
    win_end: u32,
) -> Result<u64> {
    let blob_len = fts.len.checked_sub(u64::from(dict_len));
    if blob_len.is_none_or(|len| u64::from(win_end) > len) {
        return Err(KuraError::CorruptData(format!(
            "fts posting window [{win_start}..{win_end}) is outside the {} byte postings blob",
            blob_len.unwrap_or(0)
        )));
    }
    let base = checked_offset(fts.offset, u64::from(dict_len), "fts postings blob")?;
    checked_offset(base, u64::from(win_start), "fts postings window")
}

#[cfg(test)]
pub(crate) mod tests {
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

    /// `zstd -c --no-check` style frame without a content size: the cap holds while streaming.
    pub(crate) fn unknown_size_frame(zeros: usize) -> Vec<u8> {
        let mut enc = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
        enc.include_contentsize(false).unwrap();
        for _ in 0..zeros / (1 << 20) {
            std::io::Write::write_all(&mut enc, &[0u8; 1 << 20]).unwrap();
        }
        enc.finish().unwrap()
    }

    /// A skippable frame (magic `0x184D2A50`) carrying 4 bytes of user data; declares size 0.
    pub(crate) const SKIPPABLE: [u8; 12] = [0x50, 0x2a, 0x4d, 0x18, 4, 0, 0, 0, 1, 2, 3, 4];

    /// Regression: only the first frame's declared size was checked, so a skippable (or small)
    /// frame in front of a bomb skipped the upfront refusal.
    #[test]
    fn every_frame_counts_towards_the_declared_size_cap() {
        let payload = b"cols sidecar payload ".repeat(32);
        let small = zstd::bulk::compress(&payload, 3).unwrap();
        assert_eq!(decode_zstd_capped(&[&SKIPPABLE[..], &small].concat(), "cols", 1 << 20).unwrap(), payload);
        let bomb = zstd::bulk::compress(&vec![0u8; 16 << 20], 19).unwrap();
        for prefix in [&SKIPPABLE[..], &small[..]] {
            let input = [prefix, &bomb].concat();
            assert!(declared_content_size(&input) >= 16 << 20, "{} byte prefix hid the bomb", prefix.len());
            let err = decode_zstd_capped(&input, "cols", 1 << 20).unwrap_err();
            assert!(matches!(err, KuraError::CorruptData(ref m) if m.contains("exceeds")), "{err}");
        }
        let unknown = unknown_size_frame(4 << 20);
        assert!(matches!(zstd::zstd_safe::get_frame_content_size(&unknown), Ok(None)));
        let err = decode_zstd_capped(&unknown, "cols", 1 << 20).unwrap_err();
        assert!(matches!(err, KuraError::CorruptData(ref m) if m.contains("exceeds")), "{err}");
        assert_eq!(decode_zstd_capped(&unknown, "cols", 4 << 20).unwrap().len(), 4 << 20);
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
