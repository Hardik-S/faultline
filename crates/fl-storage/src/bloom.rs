//! Bloom filter for SSTables (D4): 10 bits per key, 7 probes, about 1% false positives.
//!
//! Encoding: `bit array | k: u8`. Probes use double hashing (Kirsch & Mitzenmacher):
//! probe i is `h1 + i * h2`, both halves of one 64-bit hash, so a key costs one hash.
//!
//! The hash is part of the on-disk format, so it is written out here rather than
//! taken from `std::hash`, whose algorithm may change between Rust releases.

pub const BITS_PER_KEY: usize = 10;
/// `BITS_PER_KEY * ln 2`, rounded: the k that minimises false positives.
const K: u8 = 7;
/// Tiny filters have a high false-positive rate whatever the key count.
const MIN_BITS: usize = 64;

/// FNV-1a, then the MurmurHash3 finalizer so every input bit reaches both halves.
pub fn hash(key: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in key {
        h = (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^ (h >> 33)
}

/// Builds a filter over keys given by their `hash`.
pub fn build(hashes: &[u64]) -> Vec<u8> {
    let bits = (hashes.len() * BITS_PER_KEY)
        .max(MIN_BITS)
        .next_multiple_of(8);
    let mut filter = vec![0u8; bits / 8 + 1];
    for &h in hashes {
        for bit in probes(h, K, bits as u64) {
            filter[bit / 8] |= 1 << (bit % 8);
        }
    }
    filter[bits / 8] = K;
    filter
}

/// `false` means the key is definitely absent. A filter that doesn't parse answers
/// `true`, so it can cost a block read but never hide a key.
pub fn may_contain(filter: &[u8], key: &[u8]) -> bool {
    let Some((&k, array)) = filter.split_last() else {
        return true;
    };
    if array.is_empty() {
        return true;
    }
    let bits = array.len() as u64 * 8;
    probes(hash(key), k, bits).all(|bit| array[bit / 8] & (1 << (bit % 8)) != 0)
}

fn probes(h: u64, k: u8, bits: u64) -> impl Iterator<Item = usize> {
    let h1 = h & 0xffff_ffff;
    let h2 = h >> 32;
    (0..u64::from(k)).map(move |i| (h1.wrapping_add(i.wrapping_mul(h2)) % bits) as usize)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(prefix: &str, n: usize) -> Vec<Vec<u8>> {
        (0..n)
            .map(|i| format!("{prefix}{i}").into_bytes())
            .collect()
    }

    #[test]
    fn no_false_negatives() {
        let ks = keys("key", 10_000);
        let filter = build(&ks.iter().map(|k| hash(k)).collect::<Vec<_>>());
        assert!(ks.iter().all(|k| may_contain(&filter, k)));
    }

    /// Theory gives 0.82% at 10 bits per key with k = 7. Fail well above it, so
    /// the test catches a broken hash or probe sequence, not noise.
    #[test]
    fn false_positive_rate_near_one_percent() {
        let ks = keys("in", 10_000);
        let filter = build(&ks.iter().map(|k| hash(k)).collect::<Vec<_>>());
        let fp = keys("out", 100_000)
            .iter()
            .filter(|k| may_contain(&filter, k))
            .count();
        assert!(fp < 1_500, "{fp} false positives in 100,000");
    }

    #[test]
    fn empty_filter_rejects_everything() {
        let filter = build(&[]);
        assert!(!may_contain(&filter, b"anything"));
    }

    #[test]
    fn unparseable_filter_admits_everything() {
        assert!(may_contain(&[], b"k"));
        assert!(may_contain(&[7], b"k"));
    }
}
