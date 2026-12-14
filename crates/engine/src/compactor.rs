//! The compactor: a separate process that merges SSTs into size-tiered sorted
//! runs while the writer keeps running (CLAUDE.md §4.8, docs/design.md §8).
//!
//! One compaction is a *job*:
//! 1. **Pick** ([`pick`], pure): the oldest contiguous L0 SSTs (all of L0 at
//!    pick time) plus the newest sorted runs the size-tiered policy wants.
//!    Reads return the first match in the order memtables → L0 newest first
//!    → runs newest first, so only this shape keeps every newer version above
//!    every older one (docs/design.md §8.1).
//! 2. **Merge**: keep the newest version of each user key; drop tombstones
//!    only if the job includes the bottom-most run; write output SSTs.
//! 3. **Commit** by manifest CAS as job `last_compaction_id + 1`. The edit
//!    rebases over writer flushes (they only prepend to L0), checks the
//!    compactor epoch, and reports "already applied" via the monotone
//!    `last_compaction_id` marker, never via presence of its outputs.
//!
//! Deterministic and runtime-agnostic: all I/O, time and randomness come from
//! the injected [`Env`].

use std::sync::{Mutex, MutexGuard, PoisonError};

use cirrus_core::{KvIterator, MergingIterator};
use cirrus_format::object::Role;
use cirrus_format::{
    InternalKey, Manifest, SortedRun, SstId, SstInfo, SstIter, SstMeta, SstReader,
    SstReaderOptions, SstWriter, SstWriterOptions, ValueKind,
};
use cirrus_runtime::Timestamp;
use cirrus_storage::{ObjectReader, ObjectStore, PutMode};
use std::sync::Arc;

use crate::Error;
use crate::db::{Env, sst_key};
use crate::io::{Io, RetryPolicy};
use crate::manifest::{Edit, commit, load_latest};

/// Size-tiered policy parameters (docs/design.md §8.2 lists the defaults
/// and why).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionPolicy {
    /// Compact once L0 holds at least this many SSTs. Default 4.
    pub l0_trigger: usize,
    /// A sorted run joins the job if its size is at most `size_ratio` × the
    /// bytes already in the job (size-tiered: similar sizes merge). With 2,
    /// run sizes grow geometrically, so there are O(log(data / flush)) runs.
    /// 0 never pulls a run in unless `max_sorted_runs` forces it. Default 2.
    pub size_ratio: u64,
    /// Upper bound on sorted runs after a job: runs are pulled in regardless
    /// of size until the count fits. Values below 1 act as 1. Default 8.
    pub max_sorted_runs: usize,
    /// Split output runs into SSTs of about this size. Default 64 MiB.
    pub target_sst_bytes: u64,
}

impl Default for CompactionPolicy {
    fn default() -> Self {
        CompactionPolicy {
            l0_trigger: 4,
            size_ratio: 2,
            max_sorted_runs: 8,
            target_sst_bytes: 64 * 1024 * 1024,
        }
    }
}

#[derive(Clone, Debug)]
pub struct CompactorOptions {
    /// Key prefix of the database, as in `DbOptions::root`.
    pub root: String,
    pub policy: CompactionPolicy,
    pub sst: SstWriterOptions,
    pub sst_reader: SstReaderOptions,
    pub retry: RetryPolicy,
    /// Rebase rounds per manifest commit before giving up.
    pub max_commit_rounds: u32,
    /// A job commits only if its first output upload started less than this
    /// long ago (by this process's clock); otherwise it is abandoned and
    /// re-planned. Must be well below GC's grace period (docs/design.md
    /// §10.4). Jobs whose uploads take longer never commit: raise both.
    pub commit_deadline: std::time::Duration,
}

impl Default for CompactorOptions {
    fn default() -> Self {
        CompactorOptions {
            root: String::new(),
            policy: CompactionPolicy::default(),
            sst: SstWriterOptions::default(),
            sst_reader: SstReaderOptions::default(),
            retry: RetryPolicy {
                max_attempts: 8,
                backoff: std::time::Duration::from_millis(10),
            },
            max_commit_rounds: 32,
            commit_deadline: crate::db::DEFAULT_COMMIT_DEADLINE,
        }
    }
}

/// What one job merges. L0 SSTs are in manifest order (newest first) and
/// are exactly the *last* `l0.len()` entries of L0 at pick time; `runs` are
/// exactly the *first* `runs.len()` sorted runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Plan {
    pub l0: Vec<SstInfo>,
    pub runs: Vec<SortedRun>,
    /// True if `runs` includes the bottom-most run (or there are no runs):
    /// nothing older than the job's inputs exists, so tombstones can go.
    pub drop_tombstones: bool,
}

impl Plan {
    fn inputs(&self) -> impl Iterator<Item = &SstInfo> {
        self.l0
            .iter()
            .chain(self.runs.iter().flat_map(|r| r.ssts.iter()))
    }
}

/// Sizes come from the manifest; saturate rather than trust them not to
/// overflow.
fn total_bytes<'a>(ssts: impl IntoIterator<Item = &'a SstInfo>) -> u64 {
    ssts.into_iter().fold(0, |a, s| a.saturating_add(s.size))
}

fn run_bytes(r: &SortedRun) -> u64 {
    total_bytes(&r.ssts)
}

/// The size-tiered choice for `m`, or `None` if nothing should be compacted.
///
/// Inputs are always "all of L0 (the oldest contiguous L0 SSTs, as L0 only
/// grows at the front) + a prefix of the sorted runs", the only shape that
/// keeps the read order correct (docs/design.md §8.1).
pub fn pick(m: &Manifest, p: &CompactionPolicy) -> Option<Plan> {
    let max_runs = p.max_sorted_runs.max(1);
    if m.l0.len() < p.l0_trigger.max(1) && m.sorted_runs.len() <= max_runs {
        return None;
    }
    let mut acc = total_bytes(&m.l0);
    let mut k = 0;
    for r in &m.sorted_runs {
        // Runs left after the job: the ones not taken, plus the output.
        let forced = m.sorted_runs.len() - k + 1 > max_runs;
        let similar = run_bytes(r) <= p.size_ratio.saturating_mul(acc);
        if !(forced || similar) {
            break;
        }
        acc = acc.saturating_add(run_bytes(r));
        k += 1;
    }
    if m.l0.is_empty() && k < 2 {
        return None; // merging one run into itself gains nothing
    }
    Some(Plan {
        l0: m.l0.clone(),
        runs: m.sorted_runs[..k].to_vec(),
        drop_tombstones: k == m.sorted_runs.len(),
    })
}

/// The manifest after committing job `job_id`, or why not.
///
/// `base` may be newer than the manifest the job was picked from: the writer
/// may have flushed (prepending to L0) in between. Our inputs must still be
/// exactly the last L0 SSTs and the first runs; anything else means another
/// compactor got in, which its epoch bump should have caught first.
pub fn apply(
    base: &Manifest,
    epoch: u64,
    job_id: u64,
    plan: &Plan,
    output: Option<&SortedRun>,
) -> Result<Edit, Error> {
    if base.compactor_epoch != epoch {
        return Err(Error::EpochFenced {
            mine: epoch,
            current: base.compactor_epoch,
        });
    }
    // The marker: only compactor commits move it, and only forward. Never
    // "are my outputs present" (a later job may have merged them away).
    if base.last_compaction_id >= job_id {
        return Ok(Edit::AlreadyApplied);
    }
    let ids = |s: &[SstInfo]| s.iter().map(|i| i.id).collect::<Vec<_>>();
    let keep_l0 = base.l0.len().checked_sub(plan.l0.len());
    let l0_ok = keep_l0.is_some_and(|keep| ids(&base.l0[keep..]) == ids(&plan.l0));
    let runs_ok = base.sorted_runs.len() >= plan.runs.len()
        && base
            .sorted_runs
            .iter()
            .zip(&plan.runs)
            .all(|(b, p)| b.id == p.id && ids(&b.ssts) == ids(&p.ssts));
    let (Some(keep), true, true) = (keep_l0, l0_ok, runs_ok) else {
        return Err(Error::CompactionConflict { job_id });
    };
    let mut m = base.clone();
    m.l0.truncate(keep);
    m.sorted_runs = output
        .cloned()
        .into_iter()
        .chain(base.sorted_runs[plan.runs.len()..].iter().cloned())
        .collect();
    m.last_compaction_id = job_id;
    Ok(Edit::Commit(m))
}

/// The outcome of [`Compactor::compact`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Compaction {
    /// The policy picked nothing.
    Nothing,
    /// Job `job_id` is in `manifest_version`.
    Committed {
        job_id: u64,
        manifest_version: u64,
        inputs: usize,
        outputs: usize,
    },
    /// A retried job whose earlier, unacknowledged commit had landed.
    AlreadyApplied { job_id: u64 },
}

/// A job whose outputs are uploaded but whose commit outcome is unknown.
struct Pending {
    job_id: u64,
    plan: Plan,
    output: Option<SortedRun>,
    /// Process time the first output upload started; `None` if no outputs.
    started: Option<Timestamp>,
}

impl Pending {
    /// How long ago the outputs were started, if that's past `deadline`.
    fn expired(
        &self,
        now: Timestamp,
        deadline: std::time::Duration,
    ) -> Option<std::time::Duration> {
        let elapsed = now.saturating_duration_since(self.started?);
        (elapsed > deadline).then_some(elapsed)
    }
}

pub struct Compactor {
    env: Env,
    opts: CompactorOptions,
    epoch: u64,
    pending: Mutex<Option<Pending>>,
}

impl std::fmt::Debug for Compactor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Compactor")
            .field("root", &self.opts.root)
            .field("epoch", &self.epoch)
            .finish_non_exhaustive()
    }
}

type InputSst = SstReader<ObjectReader<Arc<dyn ObjectStore>>>;

impl Compactor {
    fn io(&self) -> Io<'_> {
        Io::new(&*self.env.store, &*self.env.sleep, self.opts.retry)
    }

    fn pending(&self) -> MutexGuard<'_, Option<Pending>> {
        self.pending.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Becomes the active compactor: CAS-commits `compactor_epoch + 1`. From
    /// then on, every commit by an older compactor fails with `EpochFenced`.
    pub async fn open(env: Env, opts: CompactorOptions) -> Result<Compactor, Error> {
        let io = Io::new(&*env.store, &*env.sleep, opts.retry);
        let base = load_latest(&io, &opts.root).await?.unwrap_or_default();
        let m = commit(
            &io,
            &opts.root,
            &*env.rng,
            Role::Compactor,
            base,
            opts.max_commit_rounds,
            |b| {
                Ok(Edit::Commit(Manifest {
                    compactor_epoch: b.compactor_epoch + 1,
                    ..b.clone()
                }))
            },
        )
        .await?;
        Ok(Compactor {
            epoch: m.compactor_epoch,
            env,
            opts,
            pending: Mutex::new(None),
        })
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Runs one job: retries the pending one if an earlier commit outcome is
    /// unknown, else picks from the newest manifest. Safe to cancel anywhere
    /// (outputs uploaded before a cancelled commit are orphans for GC) and to
    /// call again after any error. `EpochFenced` is permanent: stop.
    pub async fn compact(&self) -> Result<Compaction, Error> {
        let pending = self.pending().take();
        if let Some(p) = pending {
            // A job too old to commit is dropped and planned afresh. If its
            // commit did land, the marker makes the new plan skip it.
            if p.expired(self.env.clock.now(), self.opts.commit_deadline)
                .is_none()
            {
                return self.commit_job(p).await;
            }
        }
        let io = self.io();
        let Some(m) = load_latest(&io, &self.opts.root).await? else {
            return Ok(Compaction::Nothing);
        };
        if m.compactor_epoch != self.epoch {
            return Err(Error::EpochFenced {
                mine: self.epoch,
                current: m.compactor_epoch,
            });
        }
        let Some(plan) = pick(&m, &self.opts.policy) else {
            return Ok(Compaction::Nothing);
        };
        let job_id = m.last_compaction_id + 1;
        let (ssts, started) = self.merge(&plan).await?;
        let output = (!ssts.is_empty()).then_some(SortedRun { id: job_id, ssts });
        self.commit_job(Pending {
            job_id,
            plan,
            output,
            started,
        })
        .await
    }

    async fn commit_job(&self, job: Pending) -> Result<Compaction, Error> {
        let io = self.io();
        let base = load_latest(&io, &self.opts.root).await?.unwrap_or_default();
        let mut already = false;
        let r = commit(
            &io,
            &self.opts.root,
            &*self.env.rng,
            Role::Compactor,
            base,
            self.opts.max_commit_rounds,
            |b| {
                let e = apply(b, self.epoch, job.job_id, &job.plan, job.output.as_ref())?;
                already = matches!(e, Edit::AlreadyApplied);
                // Checked before every attempt, rebases included: a commit
                // must never reference SSTs GC may treat as orphans.
                if !already {
                    if let Some(elapsed) =
                        job.expired(self.env.clock.now(), self.opts.commit_deadline)
                    {
                        return Err(Error::CommitDeadline { elapsed });
                    }
                }
                Ok(e)
            },
        )
        .await;
        match r {
            Ok(_) if already => Ok(Compaction::AlreadyApplied { job_id: job.job_id }),
            Ok(m) => Ok(Compaction::Committed {
                job_id: job.job_id,
                manifest_version: m.version,
                inputs: job.plan.inputs().count(),
                outputs: job.output.as_ref().map_or(0, |r| r.ssts.len()),
            }),
            // Outcome unknown (the commit may have landed): retry this job,
            // with these outputs, on the next call.
            Err(e @ (Error::Store(_) | Error::ManifestContention { .. })) => {
                *self.pending() = Some(job);
                Err(e)
            }
            Err(e) => Err(e),
        }
    }

    /// Merges the plan's inputs into new SSTs and uploads them. Keeps only
    /// the newest version of each user key (no snapshots yet, docs/design.md
    /// §8.4) and drops tombstones only if `plan.drop_tombstones`.
    /// Also returns the process time the first upload started.
    async fn merge(&self, plan: &Plan) -> Result<(Vec<SstInfo>, Option<Timestamp>), Error> {
        let mut children = Vec::new();
        for info in plan.inputs() {
            let object = ObjectReader::new(
                Arc::clone(&self.env.store),
                sst_key(&self.opts.root, info.id),
            );
            let sst: Arc<InputSst> =
                Arc::new(SstReader::open(object, &self.opts.sst_reader).await?);
            children.push(sst.iter());
        }
        let mut it: MergingIterator<SstIter<ObjectReader<Arc<dyn ObjectStore>>>> =
            MergingIterator::new(children);
        it.seek_to_first().await?;

        let mut out = Vec::new();
        let mut started = None;
        let mut w: Option<SstWriter> = None;
        let mut last_user_key: Option<bytes::Bytes> = None;
        while let Some((k, v)) = it.current() {
            // Internal-key order puts the newest version of a user key first.
            let newest = last_user_key.as_ref() != Some(&k.user_key);
            if newest {
                last_user_key = Some(k.user_key.clone());
                if !(k.kind == ValueKind::Delete && plan.drop_tombstones) {
                    let (k, v): (InternalKey, bytes::Bytes) = (k.clone(), v.clone());
                    let writer = w.get_or_insert_with(|| SstWriter::new(self.opts.sst.clone()));
                    writer.add(&k, &v)?;
                    if writer.estimated_size() as u64 >= self.opts.policy.target_sst_bytes {
                        if let Some(full) = w.take() {
                            started.get_or_insert_with(|| self.env.clock.now());
                            out.push(self.upload(full.finish()?).await?);
                        }
                    }
                }
            }
            it.advance().await?;
        }
        if let Some(rest) = w.take() {
            started.get_or_insert_with(|| self.env.clock.now());
            out.push(self.upload(rest.finish()?).await?);
        }
        Ok((out, started))
    }

    async fn upload(&self, (bytes, meta): (bytes::Bytes, SstMeta)) -> Result<SstInfo, Error> {
        let mut rand = [0u8; 16];
        self.env.rng.fill_bytes(&mut rand);
        let id = SstId::new(self.env.clock.now().as_millis(), u128::from_le_bytes(rand));
        let key = sst_key(&self.opts.root, id);
        // Ids are unique, so a plain PUT is idempotent under retries.
        self.io()
            .retry(|| self.env.store.put(&key, bytes.clone(), PutMode::Overwrite))
            .await?;
        Ok(SstInfo {
            id,
            first_key: meta.first_key,
            last_key: meta.last_key,
            size: meta.size,
            min_seq: meta.min_seq,
            max_seq: meta.max_seq,
            num_entries: meta.num_entries,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn sst(id: u128, size: u64) -> SstInfo {
        SstInfo {
            id: SstId::from_u128(id),
            first_key: InternalKey::new(Bytes::from_static(b"a"), 1, ValueKind::Put),
            last_key: InternalKey::new(Bytes::from_static(b"z"), 1, ValueKind::Put),
            size,
            min_seq: 1,
            max_seq: 1,
            num_entries: 1,
        }
    }

    fn run(id: u64, size: u64) -> SortedRun {
        SortedRun {
            id,
            ssts: vec![sst(1000 + u128::from(id), size)],
        }
    }

    fn manifest(l0: &[u64], runs: &[u64]) -> Manifest {
        Manifest {
            l0: l0
                .iter()
                .enumerate()
                .map(|(i, &s)| sst(i as u128 + 1, s))
                .collect(),
            sorted_runs: runs
                .iter()
                .enumerate()
                .map(|(i, &s)| run(i as u64 + 1, s))
                .collect(),
            next_seq: 10,
            ..Default::default()
        }
    }

    fn policy() -> CompactionPolicy {
        CompactionPolicy {
            l0_trigger: 2,
            size_ratio: 2,
            max_sorted_runs: 3,
            target_sst_bytes: 1 << 20,
        }
    }

    fn shape(p: &Plan) -> (usize, Vec<u64>, bool) {
        (
            p.l0.len(),
            p.runs.iter().map(|r| r.id).collect(),
            p.drop_tombstones,
        )
    }

    #[test]
    fn below_the_l0_trigger_nothing_is_picked() {
        assert_eq!(pick(&manifest(&[10], &[5]), &policy()), None);
        assert_eq!(pick(&manifest(&[], &[]), &policy()), None);
    }

    #[test]
    fn l0_always_goes_in_whole_with_a_prefix_of_runs() {
        // acc = 20: run 1 (30 <= 40) joins; acc = 50: run 2 (200 > 100) stops.
        let p = pick(&manifest(&[10, 10], &[30, 200]), &policy()).expect("picked");
        assert_eq!(shape(&p), (2, vec![1], false));
        // Run 2 is the bottom-most: taking every run allows dropping tombstones.
        let p = pick(&manifest(&[10, 10], &[30, 100]), &policy()).expect("picked");
        assert_eq!(shape(&p), (2, vec![1, 2], true));
        // No runs at all: L0 is all the data there is.
        let p = pick(&manifest(&[1, 1], &[]), &policy()).expect("picked");
        assert_eq!(shape(&p), (2, vec![], true));
    }

    #[test]
    fn a_large_newest_run_stops_the_job_at_l0() {
        let p = pick(&manifest(&[10, 10], &[41, 1]), &policy()).expect("picked");
        assert_eq!(
            shape(&p),
            (2, vec![], false),
            "41 > 2 × 20; later runs never jump the queue"
        );
        // Exactly at the ratio it joins (<=).
        let p = pick(&manifest(&[10, 10], &[40]), &policy()).expect("picked");
        assert_eq!(shape(&p), (2, vec![1], true));
    }

    #[test]
    fn size_ratio_zero_never_pulls_runs_in_unless_forced() {
        let p0 = CompactionPolicy {
            size_ratio: 0,
            ..policy()
        };
        let p = pick(&manifest(&[10, 10], &[1, 1]), &p0).expect("picked");
        assert_eq!(shape(&p), (2, vec![], false));
        // 3 runs + output would be 4 > max 3: the newest run is forced in.
        let p = pick(&manifest(&[10, 10], &[1000, 1000, 1000]), &p0).expect("picked");
        assert_eq!(shape(&p), (2, vec![1], false));
    }

    #[test]
    fn too_many_runs_force_a_merge_even_without_l0() {
        // Geometric sizes, so only the run-count limit pulls runs in.
        let sizes = [1_000, 10_000, 100_000, 1_000_000];
        let p = pick(&manifest(&[], &sizes), &policy()).expect("picked");
        assert_eq!(shape(&p), (0, vec![1, 2], false), "4 runs → 3");
        // Similar sizes keep merging once started (size-tiered).
        let p = pick(&manifest(&[], &[1000; 4]), &policy()).expect("picked");
        assert_eq!(shape(&p), (0, vec![1, 2, 3, 4], true));
        assert_eq!(pick(&manifest(&[], &[1000, 1000, 1000]), &policy()), None);
        // max_sorted_runs 0 acts as 1: everything merges into one run.
        let p1 = CompactionPolicy {
            max_sorted_runs: 0,
            ..policy()
        };
        let p = pick(&manifest(&[], &[5, 5]), &p1).expect("picked");
        assert_eq!(shape(&p), (0, vec![1, 2], true));
        // l0_trigger 0 acts as 1: an empty manifest picks nothing.
        let t0 = CompactionPolicy {
            l0_trigger: 0,
            ..policy()
        };
        assert_eq!(pick(&manifest(&[], &[]), &t0), None);
        let p = pick(&manifest(&[3], &[]), &t0).expect("picked");
        assert_eq!(shape(&p), (1, vec![], true));
    }

    #[test]
    fn huge_sizes_saturate_instead_of_overflowing() {
        let p = pick(&manifest(&[u64::MAX, u64::MAX], &[u64::MAX]), &policy()).expect("picked");
        assert_eq!(shape(&p), (2, vec![1], true));
    }

    fn committed(e: Edit) -> Manifest {
        match e {
            Edit::Commit(m) => Some(m),
            Edit::AlreadyApplied => None,
        }
        .expect("expected a commit")
    }

    #[test]
    fn apply_replaces_the_inputs_and_keeps_newer_l0() {
        let picked_from = manifest(&[10, 10], &[30, 200]);
        let plan = pick(&picked_from, &policy()).expect("picked");
        // The writer flushed twice since: two new SSTs at the front of L0.
        let mut base = picked_from.clone();
        base.l0.insert(0, sst(77, 1));
        base.l0.insert(0, sst(78, 1));
        base.compactor_epoch = 3;
        let out = run(9, 60);
        let m = committed(apply(&base, 3, 9, &plan, Some(&out)).expect("applies"));
        let ids: Vec<u128> = m.l0.iter().map(|s| s.id.as_u128()).collect();
        assert_eq!(
            ids,
            vec![78, 77],
            "only the flushes since the pick remain in L0"
        );
        let runs: Vec<u64> = m.sorted_runs.iter().map(|r| r.id).collect();
        assert_eq!(
            runs,
            vec![9, 2],
            "output replaces run 1, above the untouched run 2"
        );
        assert_eq!(m.last_compaction_id, 9);
        assert_eq!(m.version, base.version, "commit() sets the version");
        // Everything dropped: no empty run is added.
        let m = committed(apply(&base, 3, 9, &plan, None).expect("applies"));
        let runs: Vec<u64> = m.sorted_runs.iter().map(|r| r.id).collect();
        assert_eq!(runs, vec![2]);
    }

    #[test]
    fn apply_checks_epoch_first_then_the_marker_then_the_inputs() {
        let picked_from = manifest(&[10, 10], &[30]);
        let plan = pick(&picked_from, &policy()).expect("picked");
        let mut base = picked_from.clone();
        base.compactor_epoch = 2;
        base.last_compaction_id = 5;
        assert!(matches!(
            apply(&base, 1, 5, &plan, None),
            Err(Error::EpochFenced {
                mine: 1,
                current: 2
            })
        ));
        assert!(matches!(
            apply(&base, 2, 5, &plan, None),
            Ok(Edit::AlreadyApplied)
        ));
        assert!(matches!(
            apply(&base, 2, 4, &plan, None),
            Ok(Edit::AlreadyApplied)
        ));
        assert!(matches!(
            apply(&base, 2, 6, &plan, None),
            Ok(Edit::Commit(_))
        ));
        // Inputs no longer where the plan found them: refuse, never guess.
        let mut l0_gone = base.clone();
        l0_gone.l0.pop();
        assert!(matches!(
            apply(&l0_gone, 2, 6, &plan, None),
            Err(Error::CompactionConflict { job_id: 6 })
        ));
        let mut l0_empty = base.clone();
        l0_empty.l0.clear();
        assert!(matches!(
            apply(&l0_empty, 2, 6, &plan, None),
            Err(Error::CompactionConflict { .. })
        ));
        let mut run_changed = base.clone();
        run_changed.sorted_runs[0].ssts[0].id = SstId::from_u128(4242);
        assert!(matches!(
            apply(&run_changed, 2, 6, &plan, None),
            Err(Error::CompactionConflict { .. })
        ));
        let mut run_renamed = base.clone();
        run_renamed.sorted_runs[0].id = 99;
        assert!(matches!(
            apply(&run_renamed, 2, 6, &plan, None),
            Err(Error::CompactionConflict { .. })
        ));
        let mut runs_gone = base.clone();
        runs_gone.sorted_runs.clear();
        assert!(matches!(
            apply(&runs_gone, 2, 6, &plan, None),
            Err(Error::CompactionConflict { .. })
        ));
    }

    #[test]
    fn debug_names_the_root_and_epoch() {
        use cirrus_runtime::{ManualClock, SeededRng};
        let env = Env {
            store: Arc::new(cirrus_storage::SimObjectStore::new(
                Arc::new(ManualClock::default()),
                Arc::new(SeededRng::new(1)),
            )),
            clock: Arc::new(ManualClock::default()),
            rng: Arc::new(SeededRng::new(2)),
            sleep: Arc::new(NoSleep),
        };
        let o = CompactorOptions {
            root: "db/".to_owned(),
            ..Default::default()
        };
        let c = cirrus_runtime::block_on(Compactor::open(env, o)).expect("open");
        let d = format!("{c:?}");
        assert!(d.contains("\"db/\"") && d.contains("epoch: 1"), "{d}");
    }

    struct NoSleep;
    impl cirrus_runtime::Sleep for NoSleep {
        fn sleep(&self, _: std::time::Duration) -> cirrus_runtime::BoxFuture<'static, ()> {
            Box::pin(std::future::ready(()))
        }
    }

    #[test]
    fn default_policy_is_documented() {
        // docs/design.md §8.2 states these; change both together.
        let p = CompactionPolicy::default();
        assert_eq!(
            (
                p.l0_trigger,
                p.size_ratio,
                p.max_sorted_runs,
                p.target_sst_bytes
            ),
            (4, 2, 8, 64 * 1024 * 1024)
        );
    }
}
