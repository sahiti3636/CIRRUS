//! YCSB core workloads (Cooper et al., SoCC 2010), the subset M6 measures:
//!
//! | Workload | Mix | Keys |
//! |---|---|---|
//! | A | 50% read, 50% update | Zipfian |
//! | B | 95% read, 5% update | Zipfian |
//! | C | 100% read | Zipfian |
//! | E | 95% scan (1–100 records), 5% insert | Zipfian scan starts; inserts append |
//!
//! Keys are `user` + a 12-digit record number, so they sort in insertion
//! order and a scan of `n` records is a key range. YCSB hashes record
//! numbers into keys instead; ordered keys make range scans exact. The
//! Zipfian generator is YCSB's (Gray et al.), constant 0.99, with its
//! "scrambled" variant: the popular items are spread over the key space,
//! not clustered at the start.

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Workload {
    A,
    B,
    C,
    E,
}

impl Workload {
    pub fn parse(s: &str) -> Option<Workload> {
        match s.to_ascii_lowercase().as_str() {
            "a" => Some(Workload::A),
            "b" => Some(Workload::B),
            "c" => Some(Workload::C),
            "e" => Some(Workload::E),
            _ => None,
        }
    }

    pub fn has_writes(self) -> bool {
        self != Workload::C
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum OpKind {
    Read,
    Update,
    Insert,
    Scan,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Read(u64),
    Update(u64),
    Insert(u64),
    /// First record and record count.
    Scan(u64, u64),
}

impl Op {
    pub fn kind(&self) -> OpKind {
        match self {
            Op::Read(_) => OpKind::Read,
            Op::Update(_) => OpKind::Update,
            Op::Insert(_) => OpKind::Insert,
            Op::Scan(..) => OpKind::Scan,
        }
    }
}

pub fn key(record: u64) -> String {
    format!("user{record:012}")
}

/// SplitMix64: small, fast, good enough for workload choices.
#[derive(Clone, Debug)]
pub struct Rand(u64);

impl Rand {
    pub fn new(seed: u64) -> Rand {
        Rand(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in [0, 1).
    pub fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }

    pub fn below(&mut self, n: u64) -> u64 {
        if n == 0 { 0 } else { self.next_u64() % n }
    }
}

/// YCSB's `ZipfianGenerator` over `[0, n)`.
#[derive(Clone, Debug)]
pub struct Zipf {
    n: u64,
    theta: f64,
    alpha: f64,
    zetan: f64,
    eta: f64,
}

fn zeta(n: u64, theta: f64) -> f64 {
    (1..=n).map(|i| 1.0 / (i as f64).powf(theta)).sum()
}

impl Zipf {
    pub const THETA: f64 = 0.99;

    pub fn new(n: u64) -> Zipf {
        let theta = Self::THETA;
        let n = n.max(1);
        let zetan = zeta(n, theta);
        let zeta2 = zeta(2, theta);
        Zipf {
            n,
            theta,
            alpha: 1.0 / (1.0 - theta),
            zetan,
            eta: (1.0 - (2.0 / n as f64).powf(1.0 - theta)) / (1.0 - zeta2 / zetan),
        }
    }

    /// Rank: 0 is the most popular.
    pub fn rank(&self, r: &mut Rand) -> u64 {
        let u = r.unit();
        let uz = u * self.zetan;
        if uz < 1.0 {
            return 0;
        }
        if uz < 1.0 + 0.5f64.powf(self.theta) {
            return 1.min(self.n - 1);
        }
        let v = (self.n as f64 * (self.eta * u - self.eta + 1.0).powf(self.alpha)) as u64;
        v.min(self.n - 1)
    }

    /// Scrambled: the rank hashed over `[0, n)` (YCSB's
    /// `ScrambledZipfianGenerator`).
    pub fn scrambled(&self, r: &mut Rand) -> u64 {
        fnv64(self.rank(r)) % self.n
    }
}

fn fnv64(v: u64) -> u64 {
    let mut h: u64 = 0xCBF2_9CE4_8422_2325;
    for b in v.to_le_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01B3);
    }
    h
}

/// Op generator shared by all clients of one run.
pub struct Generator {
    pub workload: Workload,
    zipf: Zipf,
    /// Next record number to insert (workload E).
    next_insert: AtomicU64,
}

impl Generator {
    pub fn new(workload: Workload, records: u64) -> Generator {
        Generator {
            workload,
            zipf: Zipf::new(records),
            next_insert: AtomicU64::new(records),
        }
    }

    pub fn next(&self, r: &mut Rand) -> Op {
        let pct = r.below(100);
        let k = self.zipf.scrambled(r);
        match self.workload {
            Workload::A if pct < 50 => Op::Read(k),
            Workload::A => Op::Update(k),
            Workload::B if pct < 95 => Op::Read(k),
            Workload::B => Op::Update(k),
            Workload::C => Op::Read(k),
            Workload::E if pct < 95 => Op::Scan(k, 1 + r.below(100)),
            Workload::E => Op::Insert(self.next_insert.fetch_add(1, Ordering::Relaxed)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zipf_ranks_are_skewed_and_in_range() {
        let z = Zipf::new(1000);
        let mut r = Rand::new(1);
        let mut hits = [0u64; 1000];
        for _ in 0..100_000 {
            hits[z.rank(&mut r) as usize] += 1;
        }
        // Rank 0 gets roughly 1/zeta(1000) ≈ 13% of draws; the median rank is
        // far below n/2.
        assert!(hits[0] > 10_000 && hits[0] < 16_000, "{}", hits[0]);
        assert!(hits[0] > hits[10] && hits[10] > hits[500]);
        let mut sum = 0;
        let median = hits
            .iter()
            .position(|h| {
                sum += h;
                sum >= 50_000
            })
            .unwrap_or(999);
        assert!(median < 100, "median rank {median}");
    }

    #[test]
    fn mixes_match_the_workload_definitions() {
        let mut r = Rand::new(2);
        let count = |w: Workload, r: &mut Rand| {
            let g = Generator::new(w, 1000);
            let mut by = std::collections::BTreeMap::new();
            for _ in 0..10_000 {
                *by.entry(g.next(r).kind()).or_insert(0u64) += 1;
            }
            by
        };
        let a = count(Workload::A, &mut r);
        assert!((4_500..5_500).contains(&a[&OpKind::Read]));
        let b = count(Workload::B, &mut r);
        assert!((9_300..9_700).contains(&b[&OpKind::Read]));
        let c = count(Workload::C, &mut r);
        assert_eq!(c[&OpKind::Read], 10_000);
        let e = count(Workload::E, &mut r);
        assert!((9_300..9_700).contains(&e[&OpKind::Scan]));
    }

    #[test]
    fn keys_sort_by_record_number() {
        assert!(key(9) < key(10) && key(999_999) < key(1_000_000));
    }
}
