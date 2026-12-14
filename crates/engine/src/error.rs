use cirrus_format::FormatError;
use cirrus_storage::StoreError;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// Another writer claimed WAL id `wal_id`. Permanent: this writer must
    /// stop (CLAUDE.md §4.4).
    #[error("fenced: another writer owns WAL id {wal_id}")]
    Fenced { wal_id: u64 },
    /// The manifest's epoch for our role moved past ours: a newer writer (or
    /// compactor) took over. Permanent (CLAUDE.md §4.4).
    #[error("epoch fenced: manifest has epoch {current}, ours is {mine}")]
    EpochFenced { mine: u64, current: u64 },
    /// A compaction's inputs are no longer where its plan found them (only
    /// another compactor can move them, and its epoch bump should have fenced
    /// us first). The job is abandoned; its outputs are orphans for GC.
    #[error("compaction job {job_id}: inputs changed since it was planned")]
    CompactionConflict { job_id: u64 },
    /// A manifest commit kept losing CAS races.
    #[error("gave up committing a manifest after {rounds} rebase rounds")]
    ManifestContention { rounds: u32 },
    /// A manifest's body disagrees with its key, or the newest version vanished.
    #[error("manifest {key} is inconsistent (body version {body_version})")]
    ManifestMismatch { key: String, body_version: u64 },
    /// Opening kept losing the race for the fencing id.
    #[error("gave up claiming a fencing WAL id after {attempts} attempts")]
    FenceContention { attempts: u32 },
    /// The SSTs a commit would reference were uploaded longer than
    /// `commit_deadline` ago, so GC may already treat them as orphans
    /// (docs/design.md §10.4). Nothing was committed; the caller re-uploads
    /// (flush) or re-plans (compaction). The old uploads are orphans for GC.
    #[error("outputs uploaded {elapsed:?} ago, past the commit deadline")]
    CommitDeadline { elapsed: std::time::Duration },
    /// GC's fencing commit found a newer manifest than the one it analysed,
    /// so it deleted no SSTs this run (docs/design.md §10.4).
    #[error("gc: manifest moved from {analysed} to {seen} during the run")]
    GcRaced { analysed: u64, seen: u64 },
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Format(#[from] FormatError),
    #[error(transparent)]
    Core(#[from] cirrus_core::Error),
}
