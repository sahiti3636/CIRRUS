//! Request counts → dollars. Prices are AWS list prices, us-east-1, as
//! published on aws.amazon.com/s3/pricing and aws.amazon.com/ebs/pricing
//! (checked 2026-12-14; docs/benchmarks.md §Cost model states every
//! assumption).

use crate::counting::Counts;

/// S3 Standard, per request: PUT, COPY, POST, LIST ($0.005 per 1 000).
pub const S3_CLASS_A: f64 = 0.005 / 1000.0;
/// S3 Standard, per request: GET, HEAD and others ($0.0004 per 1 000).
pub const S3_CLASS_B: f64 = 0.0004 / 1000.0;
/// S3 Standard storage, first 50 TB, per GB-month. DELETEs are free.
pub const S3_GB_MONTH: f64 = 0.023;
/// EBS gp3 storage per GB-month (3 000 IOPS and 125 MiB/s included).
pub const GP3_GB_MONTH: f64 = 0.08;
/// EBS gp3 IOPS above 3 000, per IOPS-month.
pub const GP3_IOPS_MONTH: f64 = 0.005;
/// Data transfer between AZs in one region, per GB, charged on each side.
pub const CROSS_AZ_GB: f64 = 0.01;

pub const SECONDS_PER_MONTH: f64 = 30.0 * 24.0 * 3600.0;

/// S3 request cost of `c`.
pub fn s3_requests(c: &Counts) -> f64 {
    c.class_a() as f64 * S3_CLASS_A + c.class_b() as f64 * S3_CLASS_B
}

/// `c` scaled to one million operations.
pub fn per_million(c: &Counts, ops: u64) -> f64 {
    if ops == 0 {
        return 0.0;
    }
    s3_requests(c) * 1e6 / ops as f64
}

/// A month of an EBS-backed baseline: `replicas` copies (one per AZ) of
/// `data_gb`, provisioned at `1 / fill` of the data size, plus replicating
/// `write_gb_month` of writes to the other replicas across AZs.
pub fn ebs_month(
    data_gb: f64,
    fill: f64,
    replicas: u32,
    extra_iops: f64,
    write_gb_month: f64,
) -> f64 {
    let r = f64::from(replicas);
    let storage = r * data_gb / fill * GP3_GB_MONTH;
    let iops = r * extra_iops * GP3_IOPS_MONTH;
    // Each write leaves the leader's AZ once per follower and is charged on
    // both sides.
    let transfer = (r - 1.0) * write_gb_month * 2.0 * CROSS_AZ_GB;
    storage + iops + transfer
}

/// A month of Cirrus's storage bill: S3 storage of `stored_gb` plus the
/// request cost of a month at `ops_per_sec`, given the per-million request
/// cost measured by a run.
pub fn s3_month(stored_gb: f64, ops_per_sec: f64, request_cost_per_million: f64) -> f64 {
    stored_gb * S3_GB_MONTH + ops_per_sec * SECONDS_PER_MONTH / 1e6 * request_cost_per_million
}

/// WAL PUTs per second of one writer (docs/benchmarks.md §Cost model). The
/// group-commit loop wakes every `interval_s`, then keeps flushing while
/// writes are pending (`WalWriter::run_group_commit`). So a writer receiving
/// `writes_per_sec` issues one PUT per wake-up when it's idle (at most
/// `1 / interval_s`), and back-to-back PUTs, one per `put_latency_s`, once
/// writes keep arriving during each PUT.
pub fn wal_puts_per_sec(writes_per_sec: f64, put_latency_s: f64, interval_s: f64) -> f64 {
    if writes_per_sec <= 0.0 {
        return 0.0;
    }
    let idle = writes_per_sec.min(1.0 / interval_s);
    if writes_per_sec * put_latency_s >= 1.0 {
        // Something always arrives during a PUT: flushes chain.
        (1.0 / put_latency_s).max(idle)
    } else {
        idle
    }
}

/// Data size (GB) above which Cirrus's monthly storage bill
/// (`space_amp` × data on S3, plus `fixed_month` of requests) is below the
/// EBS baseline's (`replicas` gp3 volumes at `fill`).
pub fn breakeven_gb(space_amp: f64, fixed_month: f64, replicas: u32, fill: f64) -> f64 {
    let per_gb_saving = f64::from(replicas) / fill * GP3_GB_MONTH - space_amp * S3_GB_MONTH;
    fixed_month / per_gb_saving
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_million_gets_cost_forty_cents_and_a_million_puts_five_dollars() {
        let gets = Counts {
            get: 1_000_000,
            ..Counts::default()
        };
        let puts = Counts {
            put: 1_000_000,
            ..Counts::default()
        };
        assert!((s3_requests(&gets) - 0.4).abs() < 1e-9);
        assert!((s3_requests(&puts) - 5.0).abs() < 1e-9);
        assert!((per_million(&gets, 2_000_000) - 0.2).abs() < 1e-9);
    }

    #[test]
    fn ebs_three_replicas_of_100_gb_half_full() {
        // 3 × 200 GB × $0.08 = $48, plus 2 followers × 10 GB × 2 sides × $0.01.
        let m = ebs_month(100.0, 0.5, 3, 0.0, 10.0);
        assert!((m - 48.4).abs() < 1e-9, "{m}");
    }

    #[test]
    fn wal_puts_chain_under_load_and_follow_the_interval_when_idle() {
        // 2 writes/s, 40 ms PUTs, 100 ms interval: one PUT per write.
        assert!((wal_puts_per_sec(2.0, 0.04, 0.1) - 2.0).abs() < 1e-9);
        // 50 writes/s: 2 per PUT on average, flushes chain → 25 PUT/s.
        assert!((wal_puts_per_sec(50.0, 0.04, 0.1) - 25.0).abs() < 1e-9);
        // 20 writes/s: < 1 per PUT, so the interval rules → 10 PUT/s.
        assert!((wal_puts_per_sec(20.0, 0.04, 0.1) - 10.0).abs() < 1e-9);
        assert_eq!(wal_puts_per_sec(0.0, 0.04, 0.1), 0.0);
    }

    #[test]
    fn breakeven_is_where_the_per_gb_saving_pays_the_fixed_cost() {
        // 3 × 2 × $0.08 − 1.5 × $0.023 = $0.4455 per GB-month saved.
        let gb = breakeven_gb(1.5, 44.55, 3, 0.5);
        assert!((gb - 100.0).abs() < 1e-6, "{gb}");
    }
}
