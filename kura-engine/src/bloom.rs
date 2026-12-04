//! Compact per-run Bloom filter for pruning `trace_id` and `thread_id` lookups across many runs.
//!
//! Uses double-hashing from a single 128-bit `blake3` digest (zero extra dependencies).
//!
//! Where a run's filters live (issue #17):
//! - Runs written since #17 store both filters in a "Bloom frame" appended to the end of the
//!   run's `routes` extent ([`encode_bloom_frame`]). The frame is a zstd *skippable* frame, so
//!   every reader that decodes `routes` (this binary and older ones) skips it, while a reader
//!   that only wants the filters range-reads the last `RunRef::routes_bloom_len` bytes.
//!   `CURRENT` then carries only the frame's length, not the filters.
//! - Runs written before #17 carry `trace_bloom` / `thread_bloom` inline in `CURRENT`, as base64
//!   strings (legacy JSON integer arrays still decode).
//!
//! A loaded frame is kept in the run's [`RunBloomSlot`], shared by every clone of that
//! `RunRef`, so the synchronous pruning checks (`RunRef::may_contain_trace`) see it.

use std::sync::Arc;

use tokio::sync::OnceCell;

use serde::de::{self, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct CompactBloom {
    pub num_hashes: u8,
    #[serde(
        serialize_with = "serialize_bits_b64",
        deserialize_with = "deserialize_bits_b64_or_seq"
    )]
    pub bits: Vec<u8>,
}

const B64_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn encode_base64(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(B64_ALPHABET[((n >> 18) & 63) as usize] as char);
        out.push(B64_ALPHABET[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(B64_ALPHABET[((n >> 6) & 63) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(B64_ALPHABET[(n & 63) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn decode_base64(input: &str) -> std::result::Result<Vec<u8>, &'static str> {
    let bytes = input.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return Err("invalid base64 length");
    }
    let val = |c: u8| -> std::result::Result<u32, &'static str> {
        match c {
            b'A'..=b'Z' => Ok((c - b'A') as u32),
            b'a'..=b'z' => Ok((c - b'a' + 26) as u32),
            b'0'..=b'9' => Ok((c - b'0' + 52) as u32),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err("invalid base64 character"),
        }
    };
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    let last = bytes.len() / 4;
    for (i, chunk) in bytes.chunks_exact(4).enumerate() {
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        let pad2 = chunk[2] == b'=';
        let pad3 = chunk[3] == b'=';
        // Padding only ends the final quad, and `x=y` is not padding: reject non-canonical input
        // so a stored filter decodes to exactly the bits that were written.
        if (pad3 || pad2) && i + 1 != last || pad2 && !pad3 {
            return Err("misplaced base64 padding");
        }
        let c = if pad2 { 0 } else { val(chunk[2])? };
        let d = if pad3 { 0 } else { val(chunk[3])? };
        // The bits a padded quad drops must be zero, or two strings decode to the same filter.
        if (pad2 && (b & 0x0f) != 0) || (pad3 && (c & 0x03) != 0) {
            return Err("non-zero base64 padding bits");
        }
        let n = (a << 18) | (b << 12) | (c << 6) | d;
        out.push(((n >> 16) & 0xff) as u8);
        if !pad2 {
            out.push(((n >> 8) & 0xff) as u8);
        }
        if !pad3 {
            out.push((n & 0xff) as u8);
        }
    }
    Ok(out)
}

fn serialize_bits_b64<S>(bits: &[u8], serializer: S) -> std::result::Result<S::Ok, S::Error>
where
    S: Serializer,
{
    serializer.serialize_str(&encode_base64(bits))
}

fn deserialize_bits_b64_or_seq<'de, D>(deserializer: D) -> std::result::Result<Vec<u8>, D::Error>
where
    D: Deserializer<'de>,
{
    struct BitsVisitor;
    impl<'de> Visitor<'de> for BitsVisitor {
        type Value = Vec<u8>;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a base64 string or legacy byte array")
        }
        fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Vec<u8>, E> {
            decode_base64(v).map_err(E::custom)
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Vec<u8>, A::Error> {
            let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
            while let Some(b) = seq.next_element::<u8>()? {
                out.push(b);
            }
            Ok(out)
        }
    }
    deserializer.deserialize_any(BitsVisitor)
}

impl CompactBloom {
    pub(crate) fn with_capacity(expected_items: usize, bits_per_item: usize, max_bytes: usize) -> Self {
        let items = expected_items.max(1);
        let raw_bits = items.saturating_mul(bits_per_item.max(8));
        let byte_len = raw_bits.div_ceil(8).clamp(16, max_bytes.max(16));
        // Optimal k ~= (m/n) * ln(2), clamped to [3, 10]
        let total_bits = byte_len * 8;
        let k = (((total_bits as f64) / (items as f64)) * std::f64::consts::LN_2)
            .round()
            .clamp(3.0, 10.0) as u8;
        Self {
            num_hashes: k,
            bits: vec![0u8; byte_len],
        }
    }

    fn hash_pair(item: &[u8]) -> (u64, u64) {
        let digest = blake3::hash(item);
        let bytes = digest.as_bytes();
        let h1 = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
        let h2 = u64::from_le_bytes(bytes[8..16].try_into().unwrap()) | 1;
        (h1, h2)
    }

    pub(crate) fn insert_bytes(&mut self, item: &[u8]) {
        if self.bits.is_empty() {
            return;
        }
        let bit_len = (self.bits.len() as u64) * 8;
        let (h1, h2) = Self::hash_pair(item);
        for i in 0..u64::from(self.num_hashes) {
            let idx = (h1.wrapping_add(i.wrapping_mul(h2)) % bit_len) as usize;
            self.bits[idx / 8] |= 1u8 << (idx % 8);
        }
    }

    pub(crate) fn might_contain_bytes(&self, item: &[u8]) -> bool {
        if self.bits.is_empty() {
            return true;
        }
        let bit_len = (self.bits.len() as u64) * 8;
        let (h1, h2) = Self::hash_pair(item);
        for i in 0..u64::from(self.num_hashes) {
            let idx = (h1.wrapping_add(i.wrapping_mul(h2)) % bit_len) as usize;
            if (self.bits[idx / 8] & (1u8 << (idx % 8))) == 0 {
                return false;
            }
        }
        true
    }
}

/// Both filters of one run, as stored in its Bloom frame.
#[derive(Clone, Debug)]
pub(crate) struct RunBlooms {
    pub trace: CompactBloom,
    pub thread: CompactBloom,
}

impl RunBlooms {
    /// Filters that match everything (empty bitsets): what a run whose frame failed to decode
    /// gets, so it is never pruned and its frame is not re-fetched by every query.
    pub(crate) fn match_all() -> Self {
        let none = || CompactBloom { num_hashes: 0, bits: Vec::new() };
        Self { trace: none(), thread: none() }
    }
}

/// In-memory home of a run's Bloom frame once loaded (`#[serde(skip)]` on `RunRef`). Clones of a
/// `RunRef` share one slot, so a manifest built by cloning the previous one keeps what was
/// loaded. Empty means "not loaded yet": the pruning checks then answer "may match".
#[derive(Clone, Default)]
pub(crate) struct RunBloomSlot(Arc<OnceCell<Arc<RunBlooms>>>);

impl RunBloomSlot {
    pub(crate) fn loaded(blooms: RunBlooms) -> Self {
        Self(Arc::new(OnceCell::new_with(Some(Arc::new(blooms)))))
    }

    pub(crate) fn get(&self) -> Option<&RunBlooms> {
        self.0.get().map(Arc::as_ref)
    }

    /// Fill the slot with `load`'s value unless it is already filled. Concurrent callers for one
    /// run (a query and the startup prefetch) share a single `load`; if it fails, the slot stays
    /// empty and a later call tries again.
    pub(crate) async fn load_once<F, Fut>(&self, load: F) -> crate::model::Result<()>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = crate::model::Result<Arc<RunBlooms>>>,
    {
        self.0.get_or_try_init(load).await.map(|_| ())
    }
}

impl std::fmt::Debug for RunBloomSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(if self.0.get().is_some() { "RunBloomSlot(loaded)" } else { "RunBloomSlot(empty)" })
    }
}

/// zstd skippable-frame magic (any of `0x184D2A50..=0x184D2A5F`): zstd decoders skip the frame.
const SKIPPABLE_MAGIC: u32 = 0x184D_2A5B;
/// Payload magic + format version inside the skippable frame.
const BLOOM_FRAME_MAGIC: &[u8; 5] = b"KRBL\x01";
const FRAME_HEADER_LEN: usize = 8;
const CHECKSUM_LEN: usize = 8;
/// The largest frame Kura writes is ~48 KiB (32 KiB trace + 16 KiB thread filters); anything far
/// bigger is corruption, refused before it is fetched or decoded.
pub(crate) const MAX_BLOOM_FRAME_BYTES: u64 = 256 * 1024;
/// `num_hashes` bound for a stored filter (the writer uses 3..=10); bounds per-lookup work.
const MAX_NUM_HASHES: u8 = 32;

/// Encode both filters as one zstd skippable frame:
/// `magic u32 LE | payload_len u32 LE | "KRBL" 0x01 | (k u8, len u32 LE, bits) x2 | blake3[..8]`.
pub(crate) fn encode_bloom_frame(blooms: &RunBlooms) -> Vec<u8> {
    let mut payload = Vec::with_capacity(32 + blooms.trace.bits.len() + blooms.thread.bits.len());
    payload.extend_from_slice(BLOOM_FRAME_MAGIC);
    for b in [&blooms.trace, &blooms.thread] {
        payload.push(b.num_hashes);
        payload.extend_from_slice(&(b.bits.len() as u32).to_le_bytes());
        payload.extend_from_slice(&b.bits);
    }
    let sum = blake3::hash(&payload);
    payload.extend_from_slice(&sum.as_bytes()[..CHECKSUM_LEN]);
    let mut out = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
    out.extend_from_slice(&SKIPPABLE_MAGIC.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&payload);
    out
}

/// Decode a frame written by [`encode_bloom_frame`]. Every length is checked against the bytes
/// actually present and the checksum must match, so a truncated, bit-rotted or foreign frame is
/// `CorruptData`, never a panic, a huge allocation, or a filter with silently flipped bits
/// (flipped bits would mean false negatives: lookups that skip a run holding the trace).
pub(crate) fn decode_bloom_frame(raw: &[u8]) -> crate::model::Result<(RunBlooms, usize)> {
    use crate::model::KuraError;
    let corrupt = |why: &str| KuraError::CorruptData(format!("bloom frame: {why}"));
    if raw.len() as u64 > MAX_BLOOM_FRAME_BYTES {
        return Err(corrupt("frame too large"));
    }
    let (header, payload) = raw.split_at_checked(FRAME_HEADER_LEN).ok_or_else(|| corrupt("truncated header"))?;
    if header[..4] != SKIPPABLE_MAGIC.to_le_bytes() {
        return Err(corrupt("bad frame magic"));
    }
    if u32::from_le_bytes(header[4..8].try_into().unwrap()) as usize != payload.len() {
        return Err(corrupt("frame length mismatch"));
    }
    let (body, sum) = payload
        .split_at_checked(payload.len().saturating_sub(CHECKSUM_LEN))
        .filter(|(_, s)| s.len() == CHECKSUM_LEN)
        .ok_or_else(|| corrupt("truncated checksum"))?;
    if blake3::hash(body).as_bytes()[..CHECKSUM_LEN] != *sum {
        return Err(corrupt("checksum mismatch"));
    }
    let mut rest = body.strip_prefix(BLOOM_FRAME_MAGIC).ok_or_else(|| corrupt("bad payload magic"))?;
    let mut take = || -> crate::model::Result<CompactBloom> {
        let (&k, tail) = rest.split_first().ok_or_else(|| corrupt("truncated filter"))?;
        let (len, tail) = tail.split_at_checked(4).ok_or_else(|| corrupt("truncated filter length"))?;
        let len = u32::from_le_bytes(len.try_into().unwrap()) as usize;
        let (bits, tail) = tail.split_at_checked(len).ok_or_else(|| corrupt("filter longer than frame"))?;
        if !(1..=MAX_NUM_HASHES).contains(&k) || bits.is_empty() {
            return Err(corrupt("invalid filter parameters"));
        }
        rest = tail;
        Ok(CompactBloom { num_hashes: k, bits: bits.to_vec() })
    };
    let trace = take()?;
    let thread = take()?;
    if !rest.is_empty() {
        return Err(corrupt("trailing bytes"));
    }
    Ok((RunBlooms { trace, thread }, raw.len() + 64))
}

/// Find the Bloom frame that ends `tail` (the last bytes of a `routes` extent) without knowing
/// its length, for runs whose `routes_bloom_len` an older writer dropped from `CURRENT`. Only a
/// frame whose length field reaches exactly to the end of `tail` and whose checksum matches is
/// accepted, so compressed `routes` bytes that happen to contain the magic are never mistaken
/// for a frame.
pub(crate) fn find_trailing_bloom_frame(tail: &[u8]) -> Option<RunBlooms> {
    let magic = SKIPPABLE_MAGIC.to_le_bytes();
    (0..tail.len().saturating_sub(FRAME_HEADER_LEN - 1)).find_map(|i| {
        let frame = &tail[i..];
        let fits = frame[..4] == magic
            && u32::from_le_bytes(frame[4..8].try_into().unwrap()) as usize == frame.len() - FRAME_HEADER_LEN;
        fits.then(|| decode_bloom_frame(frame).ok()).flatten().map(|(b, _)| b)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bloom_has_zero_false_negatives_and_low_false_positives() {
        let mut bloom = CompactBloom::with_capacity(1_000, 10, 8_192);
        for i in 0u32..1_000 {
            bloom.insert_bytes(format!("thread-{i:06}").as_bytes());
        }
        for i in 0u32..1_000 {
            assert!(bloom.might_contain_bytes(format!("thread-{i:06}").as_bytes()));
        }
        let mut fps = 0usize;
        for i in 1_000u32..2_000 {
            if bloom.might_contain_bytes(format!("thread-{i:06}").as_bytes()) {
                fps += 1;
            }
        }
        assert!(fps < 30, "expected <3% FPR, got {fps}/1000");

        // Base64 JSON encoding roundtrip + legacy JSON array backwards compatibility
        let json = serde_json::to_string(&bloom).unwrap();
        assert!(json.contains("\"bits\":\""));
        let decoded: CompactBloom = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.bits, bloom.bits);

        let legacy: CompactBloom =
            serde_json::from_str(r#"{"num_hashes":3,"bits":[1,2,3,4]}"#).unwrap();
        assert_eq!(legacy.bits, vec![1, 2, 3, 4]);
    }
}
