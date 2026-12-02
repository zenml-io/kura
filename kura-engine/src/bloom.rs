//! Compact per-run Bloom filter for pruning `trace_id` and `thread_id` lookups across many runs.
//!
//! Uses double-hashing from a single 128-bit `blake3` digest (zero extra dependencies).
//! Sized dynamically per run (~10 bits/item, capped at 8 KiB) so 20+ compacted runs stay
//! tiny inside `CURRENT` while pruning ~99% of non-matching runs with zero false negatives.

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct CompactBloom {
    pub num_hashes: u8,
    pub bits: Vec<u8>,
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
    }
}
