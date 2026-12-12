use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// A source of randomness. Takes `&self` so one instance can be shared by the
/// tasks of a process; the order of calls must itself be deterministic for
/// the output to be (which the simulator's executor guarantees).
pub trait Rng: Send + Sync {
    fn next_u64(&self) -> u64;

    /// Fills `dest` with random bytes.
    fn fill_bytes(&self, dest: &mut [u8]) {
        for chunk in dest.chunks_mut(8) {
            let bytes = self.next_u64().to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
    }

    /// A uniformly distributed value in `0..n` (Lemire's method, unbiased).
    /// Returns 0 when `n == 0`.
    fn below(&self, n: u64) -> u64 {
        if n == 0 {
            return 0;
        }
        loop {
            let m = u128::from(self.next_u64()) * u128::from(n);
            let low = m as u64;
            if low >= n.wrapping_neg() % n {
                return (m >> 64) as u64;
            }
        }
    }

    /// `true` with probability `p` (clamped to `[0, 1]`).
    fn chance(&self, p: f64) -> bool {
        // 53 random mantissa bits -> uniform in [0, 1).
        let unit = (self.next_u64() >> 11) as f64 * (1.0 / (1u64 << 53) as f64);
        unit < p
    }
}

impl<T: Rng + ?Sized> Rng for Arc<T> {
    fn next_u64(&self) -> u64 {
        (**self).next_u64()
    }
}

/// A deterministic, seedable generator (SplitMix64). Lock-free: the state is a
/// single atomic counter. Not cryptographically secure.
#[derive(Debug)]
pub struct SeededRng {
    state: AtomicU64,
}

const GOLDEN_GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;

fn mix64(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

impl SeededRng {
    pub fn new(seed: u64) -> Self {
        SeededRng {
            state: AtomicU64::new(seed),
        }
    }

    /// Derives an independent child generator, e.g. one per simulated process.
    pub fn fork(&self) -> SeededRng {
        SeededRng::new(mix64(self.next_u64() ^ 0x5DEE_CE66_D1CE_5EED))
    }
}

impl Rng for SeededRng {
    fn next_u64(&self) -> u64 {
        let prev = self.state.fetch_add(GOLDEN_GAMMA, Ordering::Relaxed);
        mix64(prev.wrapping_add(GOLDEN_GAMMA))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn same_seed_same_stream() {
        let a = SeededRng::new(42);
        let b = SeededRng::new(42);
        let xs: Vec<u64> = (0..100).map(|_| a.next_u64()).collect();
        let ys: Vec<u64> = (0..100).map(|_| b.next_u64()).collect();
        assert_eq!(xs, ys);
        let c = SeededRng::new(43);
        assert_ne!(xs[0], c.next_u64());
    }

    #[test]
    fn splitmix_reference_vector() {
        // First outputs of the reference SplitMix64 with seed 0
        // (Vigna, https://prng.di.unimi.it/splitmix64.c).
        let r = SeededRng::new(0);
        assert_eq!(r.next_u64(), 0xE220_A839_7B1D_CDAF);
        assert_eq!(r.next_u64(), 0x6E78_9E6A_A1B9_65F4);
    }

    #[test]
    fn below_is_roughly_uniform() {
        let r = SeededRng::new(7);
        let mut counts = [0u32; 6];
        for _ in 0..60_000 {
            counts[r.below(6) as usize] += 1;
        }
        for c in counts {
            assert!((9_000..11_000).contains(&c), "{counts:?}");
        }
    }

    proptest! {
        #[test]
        fn below_in_range(seed: u64, n in 1u64..) {
            let r = SeededRng::new(seed);
            for _ in 0..16 {
                prop_assert!(r.below(n) < n);
            }
        }

        #[test]
        fn fill_bytes_any_len(seed: u64, len in 0usize..100) {
            let r = SeededRng::new(seed);
            let mut buf = vec![0u8; len];
            r.fill_bytes(&mut buf);
            let r2 = SeededRng::new(seed);
            let mut buf2 = vec![0u8; len];
            r2.fill_bytes(&mut buf2);
            prop_assert_eq!(buf, buf2);
        }
    }

    #[test]
    fn chance_extremes() {
        let r = SeededRng::new(1);
        assert!((0..1000).all(|_| !r.chance(0.0)));
        assert!((0..1000).all(|_| r.chance(1.0)));
    }
}
