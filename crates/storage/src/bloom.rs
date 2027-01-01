//! Bloom filters: a compact way to say "this key is definitely not here".
//!
//! A filter is an array of `m` bits. Adding a key sets `k` bits chosen by hashing it;
//! checking a key tests the same `k` bits. If any is 0 the key was never added. If all
//! are 1 it probably was, but other keys may have set those bits (a false positive).
//!
//! With `b` bits per key and the best `k` (about `b × ln 2`), the false-positive rate is
//! about `0.6185^b`: 10 bits per key gives roughly 1%.

/// A stable 64-bit hash (FNV-1a, then a mixing step).
///
/// Filters are saved to disk, so the hash must never change between program versions.
/// That rules out `std::collections::hash_map::DefaultHasher`, whose algorithm is not
/// guaranteed to stay the same across Rust releases.
pub fn hash(key: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in key {
        h ^= u64::from(byte);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    // FNV alone mixes poorly in its low bits; this finalizer (from SplitMix64) spreads
    // every input bit across the whole output.
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

/// The `k` bit positions for a key, from one hash (double hashing): position `i` is
/// `h1 + i × h2`. Two halves of one hash behave almost as well as `k` separate hashes.
fn positions(hash: u64, k: u32, m: u64) -> impl Iterator<Item = u64> {
    let h1 = hash;
    let h2 = hash.rotate_right(32) | 1; // odd, so the steps never repeat early
    (0..u64::from(k)).map(move |i| h1.wrapping_add(i.wrapping_mul(h2)) % m)
}

/// Builds a filter for keys with these hashes and returns it serialized:
/// `[k: u8][bit array]`.
pub fn build(hashes: &[u64], bits_per_key: usize) -> Vec<u8> {
    let bits = (hashes.len() * bits_per_key).max(64);
    let bytes = bits.div_ceil(8);
    let m = (bytes * 8) as u64;
    // The best k is bits_per_key × ln 2 ≈ 0.69 × bits_per_key.
    let k = ((bits_per_key as f64 * std::f64::consts::LN_2).round() as u32).clamp(1, 30);

    let mut filter = vec![0u8; 1 + bytes];
    filter[0] = k as u8;
    let array = &mut filter[1..];
    for &h in hashes {
        for bit in positions(h, k, m) {
            array[(bit / 8) as usize] |= 1 << (bit % 8);
        }
    }
    filter
}

/// Checks a serialized filter. `false` means the key is definitely absent.
pub fn may_contain(filter: &[u8], hash: u64) -> bool {
    let Some((&k, array)) = filter.split_first() else {
        return true; // no filter data: we cannot rule anything out
    };
    if array.is_empty() {
        return true;
    }
    let m = (array.len() * 8) as u64;
    positions(hash, u32::from(k), m).all(|bit| array[(bit / 8) as usize] & (1 << (bit % 8)) != 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(i: u32) -> Vec<u8> {
        format!("key{i:08}").into_bytes()
    }

    #[test]
    fn never_misses_a_key_that_was_added() {
        let hashes: Vec<u64> = (0..10_000).map(|i| hash(&key(i))).collect();
        let filter = build(&hashes, 10);
        for &h in &hashes {
            assert!(may_contain(&filter, h));
        }
    }

    #[test]
    fn false_positive_rate_is_about_one_percent() {
        let hashes: Vec<u64> = (0..10_000).map(|i| hash(&key(i))).collect();
        let filter = build(&hashes, 10);
        let trials = 100_000;
        let false_positives = (10_000..10_000 + trials)
            .filter(|&i| may_contain(&filter, hash(&key(i))))
            .count();
        let rate = false_positives as f64 / f64::from(trials);
        assert!(rate < 0.02, "false-positive rate {rate:.4} is too high");
    }

    #[test]
    fn hash_never_changes() {
        // Filters on disk depend on these exact values. If this test fails, old SSTables
        // would silently give wrong answers, so the hash must not be changed.
        assert_eq!(hash(b"key00000001"), 0x560d_3bb0_c4ed_a889);
    }
}
