//! Fast substring (`*infix*`) lookup over an FTS term dictionary.
//!
//! The term dictionary is an FST, which answers exact and prefix lookups in O(len) but can only
//! answer "which terms contain this substring" by streaming every key. That scan used to run on
//! every substring query for every run (~1-2 ms per 50k-span run), and dominated warm
//! count-by-agent and `*infix*` searches as runs accumulated.
//!
//! [`InfixArena`] is built lazily, per field, once per decoded dictionary (it lives and dies with
//! the cached `FtsIndex`): each field's terms are concatenated into one byte arena separated by `0xFF`, a byte
//! that never occurs in UTF-8, so one SIMD `memmem` pass over the arena finds every term containing
//! the needle. It is an in-memory structure derived from the existing sidecar; the on-disk format
//! is unchanged.

use std::sync::OnceLock;

use fst::{IntoStreamer, Map, Streamer};
use memchr::memmem;

const SEP: u8 = 0xFF;

#[derive(Default)]
struct FieldArena {
    /// `term SEP term SEP ...` in FST (lexicographic) order.
    bytes: Vec<u8>,
    /// Start offset of each term inside `bytes`.
    starts: Vec<u32>,
    /// FST value (posting index) of each term.
    posting_idx: Vec<u64>,
}

impl FieldArena {
    fn collect(&self, needle: &[u8], out: &mut Vec<u64>) {
        if needle.is_empty() {
            out.extend_from_slice(&self.posting_idx);
            return;
        }
        if needle.contains(&SEP) {
            return;
        }
        let mut last_term = usize::MAX;
        for pos in memmem::find_iter(&self.bytes, needle) {
            // The needle holds no separator, so a match lies inside exactly one term.
            let term = self.starts.partition_point(|&s| s as usize <= pos) - 1;
            if term != last_term {
                out.push(self.posting_idx[term]);
                last_term = term;
            }
        }
    }
}

/// Field prefixes that get an arena slot; any other prefix byte is answered by an FST scan.
const SLOT_FIELDS: [u8; 4] = [b'p', b'c', b't', b'a'];

/// Per-field substring arenas, each built on the first substring query that touches the field.
///
/// Building per field matters after a restart: a query over the text fields must not pay for
/// streaming the (often much larger, identifier-heavy) attribute namespace it never searches.
#[derive(Default)]
pub(crate) struct InfixArena {
    /// One slot per [`SLOT_FIELDS`] entry, plus a last slot for legacy single-namespace
    /// dictionaries. `None` inside a slot means "does not fit; scan the FST instead".
    slots: [OnceLock<Option<FieldArena>>; SLOT_FIELDS.len() + 1],
}

/// Stream one field's key range (or the whole legacy dictionary) into an arena. Returns `None` if
/// it is too large for `u32` offsets or holds a term with the separator byte.
fn build_field(terms: &Map<Vec<u8>>, field: Option<u8>) -> Option<FieldArena> {
    let mut arena = FieldArena::default();
    let mut push = |term: &[u8], idx: u64| -> Option<()> {
        if term.contains(&SEP) {
            return None;
        }
        arena.starts.push(u32::try_from(arena.bytes.len()).ok()?);
        arena.bytes.extend_from_slice(term);
        arena.bytes.push(SEP);
        arena.posting_idx.push(idx);
        Some(())
    };
    match field {
        Some(f) => {
            let (lo, hi) = ([f], [f.wrapping_add(1)]);
            let mut stream = terms.range().ge(lo).lt(hi).into_stream();
            while let Some((key, idx)) = stream.next() {
                if key.len() > 1 {
                    push(&key[1..], idx)?;
                }
            }
        }
        None => {
            let mut stream = terms.stream();
            while let Some((key, idx)) = stream.next() {
                push(key, idx)?;
            }
        }
    }
    u32::try_from(arena.bytes.len()).ok()?;
    arena.bytes.shrink_to_fit();
    arena.starts.shrink_to_fit();
    arena.posting_idx.shrink_to_fit();
    Some(arena)
}

impl InfixArena {
    /// Posting indexes of every term containing `needle`, per requested field in the given order
    /// and in FST order within a field (the same order a full FST scan yields).
    pub(crate) fn posting_ids(
        &self,
        terms: &Map<Vec<u8>>,
        field_prefixed: bool,
        fields: &[u8],
        needle: &[u8],
    ) -> Vec<u64> {
        let mut out = Vec::new();
        if !field_prefixed {
            match self.slots[SLOT_FIELDS.len()].get_or_init(|| build_field(terms, None)) {
                Some(arena) => arena.collect(needle, &mut out),
                None => out = scan_posting_ids(terms, false, fields, needle),
            }
            return out;
        }
        for &f in fields {
            let arena = SLOT_FIELDS
                .iter()
                .position(|&s| s == f)
                .and_then(|slot| self.slots[slot].get_or_init(|| build_field(terms, Some(f))).as_ref());
            match arena {
                Some(arena) => arena.collect(needle, &mut out),
                None => out.extend(scan_posting_ids(terms, true, &[f], needle)),
            }
        }
        out
    }
}

/// Reference implementation: stream the FST and test every key. Used when no arena is available
/// and as the oracle in tests.
pub(crate) fn scan_posting_ids(
    terms: &Map<Vec<u8>>,
    field_prefixed: bool,
    fields: &[u8],
    needle: &[u8],
) -> Vec<u64> {
    let contains = |hay: &[u8]| needle.is_empty() || memmem::find(hay, needle).is_some();
    let mut out = Vec::new();
    if field_prefixed {
        for &f in fields {
            let (lo, hi) = ([f], [f.wrapping_add(1)]);
            let mut stream = terms.range().ge(lo).lt(hi).into_stream();
            while let Some((key, idx)) = stream.next() {
                if key.len() > 1 && contains(&key[1..]) {
                    out.push(idx);
                }
            }
        }
    } else {
        let mut stream = terms.stream();
        while let Some((key, idx)) = stream.next() {
            if contains(key) {
                out.push(idx);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use fst::MapBuilder;

    fn map(keys: &mut Vec<Vec<u8>>) -> Map<Vec<u8>> {
        keys.sort();
        keys.dedup();
        let mut b = MapBuilder::memory();
        for (i, k) in keys.iter().enumerate() {
            b.insert(k, i as u64 * 7 + 1).unwrap();
        }
        Map::new(b.into_inner().unwrap()).unwrap()
    }

    fn xorshift(x: &mut u64) -> u64 {
        *x ^= *x << 13;
        *x ^= *x >> 7;
        *x ^= *x << 17;
        *x
    }

    /// The arena must return exactly what a full FST scan returns, in the same order, for both
    /// dictionary layouts, including overlapping matches, repeats, multi-byte UTF-8 and misses.
    #[test]
    fn arena_matches_fst_scan_on_random_dictionaries() {
        let alphabet: Vec<&str> = vec!["a", "b", "ab", "_", "1", "é", "σ", "rate", "limit", "x"];
        let mut seed = 0x5EED_u64;
        for round in 0..40 {
            let prefixed = round % 2 == 0;
            let mut keys: Vec<Vec<u8>> = Vec::new();
            for _ in 0..(xorshift(&mut seed) % 400) {
                let mut k = Vec::new();
                if prefixed {
                    k.push(*b"pcta".get((xorshift(&mut seed) % 4) as usize).unwrap());
                }
                for _ in 0..(xorshift(&mut seed) % 6) {
                    k.extend_from_slice(alphabet[(xorshift(&mut seed) % 10) as usize].as_bytes());
                }
                keys.push(k);
            }
            let terms = map(&mut keys);
            let arena = InfixArena::default();
            for field_set in [&b"pct"[..], &b"c"[..], &b"tp"[..], &b"z"[..], &b""[..]] {
                for needle in ["", "a", "ab", "aba", "rate", "ratelimit", "_1", "é", "σa", "zzz", "limitx"] {
                    assert_eq!(
                        arena.posting_ids(&terms, prefixed, field_set, needle.as_bytes()),
                        scan_posting_ids(&terms, prefixed, field_set, needle.as_bytes()),
                        "round {round} prefixed {prefixed} fields {field_set:?} needle {needle:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn separator_byte_in_a_term_disables_the_arena() {
        let terms = map(&mut vec![b"pab".to_vec(), vec![b'p', 0xFF, b'a']]);
        assert!(build_field(&terms, Some(b'p')).is_none());
        let arena = InfixArena::default();
        assert_eq!(arena.posting_ids(&terms, true, b"p", b"a"), scan_posting_ids(&terms, true, b"p", b"a"));
        assert_eq!(arena.posting_ids(&terms, true, b"p", b"a").len(), 2);
    }
}
