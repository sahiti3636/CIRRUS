//! Garbage collection (CLAUDE.md §4.9, docs/design.md §10).
//!
//! One run of [`Gc::run`]:
//!
//! 1. **Store clock.** Overwrites `{root}gc/clock-probe` and HEADs it: its
//!    `LastModified` is `store_now`. The GC process's own clock is never
//!    used for a safety decision (docs/design.md §5).
//! 2. **Protected manifests.** Lists the manifests. Every version from
//!    `floor` up is protected, where `floor` is the lower of the oldest
//!    *retained* version (the newest `manifest_retention`) and the newest
//!    version that is already older than the grace period. That second bound
//!    covers B-11: a reader may hold any manifest that was the newest within
//!    the grace period (docs/design.md §10.2).
//! 3. **Candidates.**
//!    - SSTs no protected manifest references, older than the grace period;
//!    - WAL objects with id ≤ the newest manifest's `replay_after_wal_id`,
//!      older than the grace period, and **not** fencing objects (57 bytes);
//!    - manifests below `floor`, older than the grace period. Never the
//!      newest.
//! 4. **Fence, then delete SSTs.** Before deleting any SST, GC commits a
//!    copy of the newest manifest as the next version, and only if the
//!    newest is still the one it analysed. Any flush or compaction still
//!    in flight then has to rebase, and its commit deadline stops it from
//!    referencing an SST GC is about to delete (docs/design.md §10.4).
//! 5. Deletes WAL objects, then manifests in **ascending** version order
//!    (the manifest commit relies on that order, docs/design.md §10.3).
//!
//! Every delete is idempotent, so a run can crash anywhere and the next run
//! finishes the job.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use cirrus_format::Manifest;
use cirrus_format::object::Role;
use cirrus_runtime::Timestamp;
use cirrus_storage::{ETag, ObjectMeta, PutMode};

use crate::Error;
use crate::db::Env;
use crate::io::{Io, RetryPolicy};
use crate::manifest::{Edit, commit, manifest_key, manifest_prefix, parse_manifest_version};
use crate::wal::{parse_wal_id, wal_prefix};

/// Margin for whole-second `LastModified` truncation (docs/design.md §5.1).
pub const LAST_MODIFIED_RESOLUTION: Duration = Duration::from_secs(1);

/// Size of a fencing WAL object (header + empty record list,
/// docs/format.md). Group commit never writes an empty batch, so a WAL
/// object of exactly this size is a fencing object, and GC never deletes
/// one (docs/design.md §4.2).
pub const FENCE_OBJECT_BYTES: u64 = 57;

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

pub fn clock_probe_key(root: &str) -> String {
    format!("{root}gc/clock-probe")
}

/// `{root}sst/` followed by exactly 32 lowercase hex digits and `.sst`:
/// the keys `db::sst_key` makes. GC leaves anything else alone.
fn is_sst_key(root: &str, key: &str) -> bool {
    key.strip_prefix(root)
        .and_then(|k| k.strip_prefix("sst/"))
        .and_then(|k| k.strip_suffix(".sst"))
        .is_some_and(|id| {
            id.len() == 32
                && id
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        })
}

#[derive(Clone, Debug)]
pub struct GcOptions {
    /// Key prefix of the database, as in `DbOptions::root`.
    pub root: String,
    /// `gc_grace_period` (CLAUDE.md §4.9). Must exceed every process's
    /// `commit_deadline` (docs/design.md §10.4) and every reader's refresh
    /// interval (§9.3). Default 10 min.
    pub grace_period: Duration,
    /// `gc_manifest_retention`: the newest this many manifest versions are
    /// always kept, with everything they reference. At least 1. Default 10.
    pub manifest_retention: u64,
    pub retry: RetryPolicy,
    /// Rebase rounds for the fencing commit.
    pub max_commit_rounds: u32,
}

impl Default for GcOptions {
    fn default() -> Self {
        GcOptions {
            root: String::new(),
            grace_period: Duration::from_secs(600),
            manifest_retention: 10,
            retry: RetryPolicy {
                max_attempts: 8,
                backoff: Duration::from_millis(10),
            },
            max_commit_rounds: 8,
        }
    }
}

/// What one run found and did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcReport {
    /// The store's clock: the probe's `LastModified`.
    pub store_now: Timestamp,
    /// Newest manifest version seen (0: none, and nothing was done).
    pub latest_manifest: u64,
    /// Every manifest version `>= protected_from` was protected.
    pub protected_from: u64,
    /// The version of GC's fencing commit, if it made one.
    pub fenced_at: Option<u64>,
    /// SST deletion was skipped because the newest manifest moved during
    /// the run (it is retried next run).
    pub raced: bool,
    pub deleted_ssts: Vec<String>,
    pub deleted_wals: Vec<u64>,
    pub deleted_manifests: Vec<u64>,
}

pub struct Gc {
    env: Env,
    opts: GcOptions,
    /// Decoded manifests by (version, etag). Manifests are immutable; the
    /// etag tells apart a version GC deleted and someone re-created.
    cache: Mutex<BTreeMap<(u64, ETag), Arc<Manifest>>>,
}

impl std::fmt::Debug for Gc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Gc")
            .field("root", &self.opts.root)
            .finish_non_exhaustive()
    }
}

impl Gc {
    /// No I/O: the first [`Gc::run`] does everything.
    pub fn new(env: Env, opts: GcOptions) -> Gc {
        Gc {
            env,
            opts,
            cache: Mutex::new(BTreeMap::new()),
        }
    }

    fn io(&self) -> Io<'_> {
        Io::new(&*self.env.store, &*self.env.sleep, self.opts.retry)
    }

    fn cache(&self) -> MutexGuard<'_, BTreeMap<(u64, ETag), Arc<Manifest>>> {
        self.cache.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The store's current time: overwrite the probe, then HEAD it. If the
    /// PUT was lost, HEAD returns an older probe: `store_now` is then
    /// understated and GC deletes less, never more (docs/design.md §5.1).
    pub async fn store_now(&self) -> Result<Timestamp, Error> {
        let io = self.io();
        let key = clock_probe_key(&self.opts.root);
        io.retry(|| {
            self.env.store.put(
                &key,
                Bytes::from_static(b"cirrus gc clock probe"),
                PutMode::Overwrite,
            )
        })
        .await?;
        Ok(io.retry(|| self.env.store.head(&key)).await?.last_modified)
    }

    async fn manifest(
        &self,
        io: &Io<'_>,
        version: u64,
        meta: &ObjectMeta,
    ) -> Result<Arc<Manifest>, Error> {
        let id = (version, meta.etag.clone());
        if let Some(m) = self.cache().get(&id) {
            return Ok(Arc::clone(m));
        }
        let key = manifest_key(&self.opts.root, version);
        let obj = io.retry(|| self.env.store.get(&key)).await?;
        let (_, m) = Manifest::decode(&obj.data)?;
        if m.version != version {
            return Err(Error::ManifestMismatch {
                key,
                body_version: m.version,
            });
        }
        let m = Arc::new(m);
        // Keyed by the etag GET returned: that's the body we decoded.
        self.cache()
            .insert((version, obj.meta.etag), Arc::clone(&m));
        Ok(m)
    }

    /// One GC pass. Safe to run concurrently with the writer, the
    /// compactor, replicas and other GC runs, and to crash anywhere.
    pub async fn run(&self) -> Result<GcReport, Error> {
        let io = self.io();
        let root = &self.opts.root;
        let grace = self.opts.grace_period;
        let store_now = self.store_now().await?;
        let old = |lm: Timestamp| old_enough(store_now, lm, grace);

        let (m_prefix, s_prefix, w_prefix) = (
            manifest_prefix(root),
            format!("{root}sst/"),
            wal_prefix(root),
        );
        let mut manifests: Vec<(u64, ObjectMeta)> = io
            .retry(|| self.env.store.list(&m_prefix, None))
            .await?
            .into_iter()
            .filter_map(|m| parse_manifest_version(root, &m.key).map(|v| (v, m)))
            .collect();
        manifests.sort_by_key(|(v, _)| *v);
        let mut report = GcReport {
            store_now,
            latest_manifest: 0,
            protected_from: 0,
            fenced_at: None,
            raced: false,
            deleted_ssts: Vec::new(),
            deleted_wals: Vec::new(),
            deleted_manifests: Vec::new(),
        };
        let Some(latest) = manifests.last().map(|(v, _)| *v) else {
            return Ok(report); // nothing committed yet: nothing to collect
        };
        // A reader may hold any version that was the newest at some point
        // within the grace period: the newest one already older than grace,
        // and everything after it. If none is that old, protect them all.
        let held_from = manifests
            .iter()
            .filter(|(_, m)| old(m.last_modified))
            .map(|(v, _)| *v)
            .max()
            .unwrap_or(0);
        let retained_from = latest.saturating_sub(self.opts.manifest_retention.max(1) - 1);
        let floor = held_from.min(retained_from);
        report.latest_manifest = latest;
        report.protected_from = floor;

        let mut referenced = BTreeSet::new();
        let mut newest = None;
        for (v, meta) in manifests.iter().filter(|(v, _)| *v >= floor) {
            let m = self.manifest(&io, *v, meta).await?;
            referenced.extend(m.all_ssts().map(|s| crate::db::sst_key(root, s.id)));
            newest = Some(m);
        }
        let newest = newest.expect("invariant: latest >= floor is always protected");

        let ssts: Vec<String> = io
            .retry(|| self.env.store.list(&s_prefix, None))
            .await?
            .into_iter()
            .filter(|m| {
                is_sst_key(root, &m.key) && !referenced.contains(&m.key) && old(m.last_modified)
            })
            .map(|m| m.key)
            .collect();
        let wals: Vec<u64> = io
            .retry(|| self.env.store.list(&w_prefix, None))
            .await?
            .into_iter()
            .filter(|m| m.size != FENCE_OBJECT_BYTES && old(m.last_modified))
            .filter_map(|m| parse_wal_id(root, &m.key))
            .filter(|id| *id <= newest.replay_after_wal_id)
            .collect();
        let old_manifests: Vec<u64> = manifests
            .iter()
            .filter(|(v, m)| *v < floor && *v != latest && old(m.last_modified))
            .map(|(v, _)| *v)
            .collect();

        if !ssts.is_empty() {
            let analysed = newest.version;
            let fenced = commit(
                &io,
                root,
                &*self.env.rng,
                // GC runs in the compactor process (docs/design.md §10.6).
                Role::Compactor,
                Manifest::clone(&newest),
                self.opts.max_commit_rounds,
                |b| {
                    if b.version != analysed {
                        return Err(Error::GcRaced {
                            analysed,
                            seen: b.version,
                        });
                    }
                    Ok(Edit::Commit(b.clone()))
                },
            )
            .await;
            match fenced {
                Ok(m) => {
                    report.fenced_at = Some(m.version);
                    for key in ssts {
                        io.retry(|| self.env.store.delete(&key)).await?;
                        report.deleted_ssts.push(key);
                    }
                }
                Err(Error::GcRaced { .. }) => report.raced = true,
                Err(e) => return Err(e),
            }
        }
        for id in wals {
            let key = crate::wal::wal_key(root, id);
            io.retry(|| self.env.store.delete(&key)).await?;
            report.deleted_wals.push(id);
        }
        for v in old_manifests {
            let key = manifest_key(root, v);
            io.retry(|| self.env.store.delete(&key)).await?;
            report.deleted_manifests.push(v);
        }
        self.cache().retain(|(v, _), _| *v >= floor);
        Ok(report)
    }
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
    fn a_fencing_wal_object_is_exactly_fence_object_bytes() {
        let token = cirrus_format::WriteToken::generate(&cirrus_runtime::SeededRng::new(1));
        let fence = cirrus_format::encode_wal_object(3, token, &[]);
        assert_eq!(fence.len() as u64, FENCE_OBJECT_BYTES);
        let one = cirrus_format::encode_wal_object(
            3,
            token,
            &[cirrus_format::WalRecord {
                key: cirrus_format::InternalKey::new(
                    Bytes::new(),
                    1,
                    cirrus_format::ValueKind::Delete,
                ),
                value: Bytes::new(),
            }],
        );
        assert!(
            one.len() as u64 > FENCE_OBJECT_BYTES,
            "any record makes it bigger"
        );
    }

    #[test]
    fn only_engine_sst_keys_are_sst_keys() {
        let id = "0123456789abcdef0123456789abcdef";
        assert!(is_sst_key("db/", &format!("db/sst/{id}.sst")));
        for bad in [
            format!("db/sst/{id}.sst.tmp"),
            format!("db/sst/{id}"),
            format!("other/sst/{id}.sst"),
            format!("db/sst/{}.sst", &id[1..]),
            format!("db/sst/{}X.sst", &id[1..]),
            format!("db/sst/{}A.sst", &id[1..]),
            format!("db/sst/x/{id}.sst"),
        ] {
            assert!(!is_sst_key("db/", &bad), "{bad}");
        }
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
