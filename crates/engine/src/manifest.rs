//! Manifest versions in the store and CAS commits (CLAUDE.md §4.4–4.5,
//! docs/design.md §6).
//!
//! A commit writes version `v+1` with `If-None-Match: *`. Losing the race
//! means re-reading the newest version and re-applying the *edit* on top of it
//! (rebase). Edits are functions of the base manifest and must be idempotent:
//! a commit whose outcome was unknown can be retried later, and the retry must
//! notice "already applied" instead of applying twice.

use cirrus_format::Manifest;
use cirrus_format::WriteToken;
use cirrus_format::object::{ObjectKind, Role};
use cirrus_runtime::Rng;

use crate::Error;
use crate::io::{Claim, Io};

pub fn manifest_key(root: &str, version: u64) -> String {
    format!("{root}manifest/{version:020}.pb")
}

pub fn manifest_prefix(root: &str) -> String {
    format!("{root}manifest/")
}

pub fn parse_manifest_version(root: &str, key: &str) -> Option<u64> {
    let digits = key
        .strip_prefix(&manifest_prefix(root))?
        .strip_suffix(".pb")?;
    if digits.len() != 20 || !digits.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// The newest manifest, or `None` for a database that has never committed one.
pub(crate) async fn load_latest(io: &Io<'_>, root: &str) -> Result<Option<Manifest>, Error> {
    let prefix = manifest_prefix(root);
    let metas = io.retry(|| io.store.list(&prefix, None)).await?;
    let Some(version) = metas
        .iter()
        .filter_map(|m| parse_manifest_version(root, &m.key))
        .max()
    else {
        return Ok(None);
    };
    let key = manifest_key(root, version);
    let obj = io.retry(|| io.store.get(&key)).await?;
    let (_, m) = Manifest::decode(&obj.data)?;
    if m.version != version {
        return Err(Error::ManifestMismatch {
            key,
            body_version: m.version,
        });
    }
    Ok(Some(m))
}

/// What an edit decides for a given base.
pub enum Edit {
    /// Commit this manifest as `base.version + 1` (its `version` is set by
    /// `commit`).
    Commit(Manifest),
    /// The change is already reflected in the base (e.g. an earlier
    /// ambiguous commit of ours landed). Nothing to write.
    AlreadyApplied,
}

/// The header epoch for a manifest written by `role`.
fn header_epoch(role: Role, m: &Manifest) -> u64 {
    match role {
        Role::Writer => m.writer_epoch,
        Role::Compactor => m.compactor_epoch,
    }
}

/// CAS-commits `edit` on top of `base`, rebasing on conflict.
///
/// Returns the manifest that now reflects the edit: the one we wrote, or the
/// base if the edit reported [`Edit::AlreadyApplied`]. Within one call, a
/// version whose PUT was ambiguous is resolved by token before moving on, so
/// we never mistake our own landed commit for a competitor's.
pub(crate) async fn commit(
    io: &Io<'_>,
    root: &str,
    rng: &dyn Rng,
    role: Role,
    mut base: Manifest,
    max_rounds: u32,
    mut edit: impl FnMut(&Manifest) -> Result<Edit, Error>,
) -> Result<Manifest, Error> {
    for _ in 0..max_rounds.max(1) {
        let mut next = match edit(&base)? {
            Edit::AlreadyApplied => return Ok(base),
            Edit::Commit(m) => m,
        };
        next.version = base.version + 1;
        let token = WriteToken::generate(rng);
        let bytes = next.encode(role, header_epoch(role, &next), token);
        let key = manifest_key(root, next.version);
        let claim = io.create(&key, &bytes, token, ObjectKind::Manifest).await?;
        let stale = claim == Claim::Ours && !base_still_exists(io, root, &base).await?;
        match claim {
            Claim::Ours if !stale => return Ok(next),
            // Ours but stale: GC had deleted `next.version`, so our create
            // re-made an old version that readers ignore (it's not the
            // newest). Treat it like a lost race (docs/design.md §10.3).
            Claim::Ours | Claim::Theirs => {
                // Lost the race for this version: rebase on the newest.
                base = load_latest(io, root)
                    .await?
                    .ok_or(Error::ManifestMismatch {
                        key,
                        body_version: 0,
                    })?;
            }
        }
    }
    Err(Error::ManifestContention { rounds: max_rounds })
}

/// True unless GC has deleted `base`. GC deletes manifests in ascending
/// version order and only below a version older than the grace period, so
/// if our create of `base + 1` succeeded but `base` is gone, `base + 1` had
/// been deleted before: our object is a re-created old version, not the
/// newest (docs/design.md §10.3). Version 0 is the empty database: nothing
/// to check.
async fn base_still_exists(io: &Io<'_>, root: &str, base: &Manifest) -> Result<bool, Error> {
    if base.version == 0 {
        return Ok(true);
    }
    let key = manifest_key(root, base.version);
    match io.retry(|| io.store.head(&key)).await {
        Ok(_) => Ok(true),
        Err(cirrus_storage::StoreError::NotFound) => Ok(false),
        Err(e) => Err(e.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_keys_roundtrip_and_sort_numerically() {
        assert_eq!(
            manifest_key("db/", 7),
            "db/manifest/00000000000000000007.pb"
        );
        assert_eq!(
            parse_manifest_version("db/", &manifest_key("db/", 7)),
            Some(7)
        );
        assert!(manifest_key("", 9) < manifest_key("", 10));
        for bad in [
            "db/manifest/7.pb",
            "db/manifest/0000000000000000000x.pb",
            "db/wal/00000000000000000007.pb",
        ] {
            assert_eq!(parse_manifest_version("db/", bad), None, "{bad}");
        }
    }
}
