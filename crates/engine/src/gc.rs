//! Garbage collection (CLAUDE.md §4.9). M3 builds GC on these rules; for now
//! this holds the age rule so its safety margin is tested from day one.

use std::time::Duration;

use cirrus_runtime::Timestamp;

/// Margin for whole-second `LastModified` truncation (docs/design.md §5.1).
pub const LAST_MODIFIED_RESOLUTION: Duration = Duration::from_secs(1);

/// True if an object is old enough to delete under the grace period.
///
/// Both timestamps must be **store** timestamps: `store_now` is the
/// `LastModified` of the GC's freshly written `gc/clock-probe`, and
/// `last_modified` is the object's own. Never pass a process clock reading.
/// Requires `store_now − last_modified > grace + 1 s` (strictly), which
/// guarantees the object's true age exceeds `grace` despite truncation.
pub fn old_enough(store_now: Timestamp, last_modified: Timestamp, grace: Duration) -> bool {
    store_now.saturating_duration_since(last_modified)
        > grace.saturating_add(LAST_MODIFIED_RESOLUTION)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    const GRACE: Duration = Duration::from_secs(600);
    const NS: u64 = 1_000_000_000;

    /// S3/sim truncation of a true store time to `LastModified`.
    fn lm(true_nanos: u64) -> Timestamp {
        Timestamp::from_nanos(true_nanos / NS * NS)
    }

    #[test]
    fn fractional_grace_is_the_case_the_margin_exists_for() {
        // Grace 600.5 s; true age 600.01 s < grace, but the truncated
        // observed age is 601 s > grace. Without the margin this is deleted.
        let grace = Duration::from_millis(600_500);
        let (t_obj, t_probe) = (990_000_000, 601 * NS);
        assert_eq!(
            lm(t_probe).saturating_duration_since(lm(t_obj)),
            Duration::from_secs(601)
        );
        assert!(!old_enough(lm(t_probe), lm(t_obj), grace));
    }

    #[test]
    fn boundary_is_strict() {
        let obj = Timestamp::from_nanos(0);
        assert!(
            !old_enough(Timestamp::from_nanos(601 * NS), obj, GRACE),
            "exactly grace + 1 s is not enough"
        );
        assert!(old_enough(Timestamp::from_nanos(602 * NS), obj, GRACE));
    }

    #[test]
    fn future_objects_are_never_old_enough() {
        // Written after the probe (or clock oddities): age saturates to 0.
        assert!(!old_enough(
            Timestamp::from_nanos(5 * NS),
            Timestamp::from_nanos(900 * NS),
            Duration::ZERO
        ));
    }

    proptest! {
        /// The proof in docs/design.md §5.1, executed: whenever the rule says
        /// "delete", the true age (untruncated) exceeds the grace period.
        #[test]
        fn eligible_implies_true_age_exceeds_grace(
            t_obj in 0u64..10_000 * NS,
            grace_ns in 0u64..1_200 * NS,
            // Sample true ages within ±3 s of the grace period: the only
            // region where truncation can flip the decision.
            delta in 0u64..6 * NS,
        ) {
            let grace = Duration::from_nanos(grace_ns);
            let age = (grace_ns + delta).saturating_sub(3 * NS);
            let t_probe = t_obj + age;
            if old_enough(lm(t_probe), lm(t_obj), grace) {
                prop_assert!(Duration::from_nanos(age) > grace, "deleted at true age {age} ns < grace {grace:?}");
            }
        }

        /// And the margin isn't wildly conservative: anything older than
        /// grace + 2 s is always eligible.
        #[test]
        fn margin_costs_at_most_two_seconds(t_obj in 0u64..10_000 * NS, extra in 1u64..1_000 * NS, grace_s in 0u64..1_200) {
            let grace = Duration::from_secs(grace_s);
            let t_probe = t_obj + grace_s * NS + 2 * NS + extra;
            prop_assert!(old_enough(lm(t_probe), lm(t_obj), grace));
        }
    }
}
