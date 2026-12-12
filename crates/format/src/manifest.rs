//! Manifest versions (CLAUDE.md §4.5): an object header (kind = manifest)
//! followed by a protobuf body. Layout in docs/format.md §Manifest.
//!
//! The protobuf message types are private; the public [`Manifest`] uses our
//! own types, so a manifest can't be encoded without a [`WriteToken`], and
//! decoded manifests are validated: keys parse, ids are 16 bytes, SSTs in a
//! sorted run are ascending and don't overlap, and `next_seq` is above every
//! referenced SST's seqs.

use std::fmt;

use bytes::Bytes;
use prost::Message;

use crate::object::{ObjectHeader, ObjectKind, Role, decode_object};
use crate::{FormatError, InternalKey, WriteToken};

const WHAT: &str = "manifest";

/// A ULID-like SST id: 48 bits of clock milliseconds, then 80 random bits.
/// Sorts roughly by creation time; collisions need equal ms and 80 equal bits.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SstId(u128);

impl SstId {
    pub fn new(clock_millis: u64, random: u128) -> Self {
        let ms = u128::from(clock_millis & 0xFFFF_FFFF_FFFF);
        SstId((ms << 80) | (random & ((1u128 << 80) - 1)))
    }

    pub fn from_u128(v: u128) -> Self {
        SstId(v)
    }

    pub fn as_u128(self) -> u128 {
        self.0
    }
}

impl fmt::Debug for SstId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SstId({:032x})", self.0)
    }
}

impl fmt::Display for SstId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}", self.0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SstInfo {
    pub id: SstId,
    pub first_key: InternalKey,
    pub last_key: InternalKey,
    pub size: u64,
    pub min_seq: u64,
    pub max_seq: u64,
    pub num_entries: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SortedRun {
    pub id: u64,
    /// Non-overlapping, ascending by key range.
    pub ssts: Vec<SstInfo>,
}

/// One manifest version.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Manifest {
    /// Stored at `manifest/{version:020}.pb`. Version 0 is the implicit empty
    /// manifest of a new database and is never stored.
    pub version: u64,
    pub writer_epoch: u64,
    pub compactor_epoch: u64,
    /// WAL ids `<= replay_after_wal_id` are fully covered by SSTs.
    pub replay_after_wal_id: u64,
    /// Newest first.
    pub l0: Vec<SstInfo>,
    pub sorted_runs: Vec<SortedRun>,
    /// Greater than every seq in any SST this manifest references.
    pub next_seq: u64,
    /// Every write with seq `<= flushed_seq` is in an SST (or was compacted
    /// into one). Only writer flushes advance it, and only forward, so a
    /// retried flush can test "already applied" against it even after
    /// compaction moved or merged the flushed SST (docs/design.md §6.2).
    pub flushed_seq: u64,
    /// Id of the newest compaction this manifest reflects. Only compactor
    /// commits advance it, by exactly the job id they commit, and job ids
    /// increase, so a retried compaction tests "already applied" against it
    /// (docs/design.md §6, §8). 0 means none yet. Manifest format v2.
    pub last_compaction_id: u64,
}

// ---- protobuf wire types (private) -------------------------------------
// Tags are part of the format: never renumber, only add. Tag 8 is reserved
// for `checkpoints` (CLAUDE.md §4.5, stretch goal).

#[derive(Clone, PartialEq, Message)]
struct PbSstInfo {
    #[prost(bytes = "vec", tag = "1")]
    id: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    first_key: Vec<u8>,
    #[prost(bytes = "vec", tag = "3")]
    last_key: Vec<u8>,
    #[prost(uint64, tag = "4")]
    size: u64,
    #[prost(uint64, tag = "5")]
    min_seq: u64,
    #[prost(uint64, tag = "6")]
    max_seq: u64,
    #[prost(uint64, tag = "7")]
    num_entries: u64,
}

#[derive(Clone, PartialEq, Message)]
struct PbSortedRun {
    #[prost(uint64, tag = "1")]
    id: u64,
    #[prost(message, repeated, tag = "2")]
    ssts: Vec<PbSstInfo>,
}

#[derive(Clone, PartialEq, Message)]
struct PbManifest {
    #[prost(uint64, tag = "1")]
    version: u64,
    #[prost(uint64, tag = "2")]
    writer_epoch: u64,
    #[prost(uint64, tag = "3")]
    compactor_epoch: u64,
    #[prost(uint64, tag = "4")]
    replay_after_wal_id: u64,
    #[prost(message, repeated, tag = "5")]
    l0: Vec<PbSstInfo>,
    #[prost(message, repeated, tag = "6")]
    sorted_runs: Vec<PbSortedRun>,
    #[prost(uint64, tag = "7")]
    next_seq: u64,
    // tag 8 is reserved for `checkpoints`.
    #[prost(uint64, tag = "9")]
    flushed_seq: u64,
    // Manifest format v2.
    #[prost(uint64, tag = "10")]
    last_compaction_id: u64,
}

fn sst_to_pb(s: &SstInfo) -> PbSstInfo {
    PbSstInfo {
        id: s.id.0.to_be_bytes().to_vec(),
        first_key: s.first_key.encode(),
        last_key: s.last_key.encode(),
        size: s.size,
        min_seq: s.min_seq,
        max_seq: s.max_seq,
        num_entries: s.num_entries,
    }
}

fn sst_from_pb(p: PbSstInfo) -> Result<SstInfo, FormatError> {
    let id: [u8; 16] =
        p.id.as_slice()
            .try_into()
            .map_err(|_| FormatError::corrupt(WHAT, "sst id is not 16 bytes"))?;
    let info = SstInfo {
        id: SstId(u128::from_be_bytes(id)),
        first_key: InternalKey::decode(&p.first_key)?,
        last_key: InternalKey::decode(&p.last_key)?,
        size: p.size,
        min_seq: p.min_seq,
        max_seq: p.max_seq,
        num_entries: p.num_entries,
    };
    if info.first_key > info.last_key || info.min_seq > info.max_seq || info.num_entries == 0 {
        return Err(FormatError::corrupt(WHAT, "inconsistent sst info"));
    }
    Ok(info)
}

impl Manifest {
    /// Encodes `header ‖ protobuf`. The token is mandatory.
    pub fn encode(&self, role: Role, epoch: u64, token: WriteToken) -> Bytes {
        let pb = PbManifest {
            version: self.version,
            writer_epoch: self.writer_epoch,
            compactor_epoch: self.compactor_epoch,
            replay_after_wal_id: self.replay_after_wal_id,
            l0: self.l0.iter().map(sst_to_pb).collect(),
            sorted_runs: self
                .sorted_runs
                .iter()
                .map(|r| PbSortedRun {
                    id: r.id,
                    ssts: r.ssts.iter().map(sst_to_pb).collect(),
                })
                .collect(),
            next_seq: self.next_seq,
            flushed_seq: self.flushed_seq,
            last_compaction_id: self.last_compaction_id,
        };
        ObjectHeader::new(ObjectKind::Manifest, role, epoch, token)
            .encode_object(&pb.encode_to_vec())
    }

    /// Decodes and validates a manifest object.
    pub fn decode(obj: &Bytes) -> Result<(ObjectHeader, Manifest), FormatError> {
        let (header, body) = decode_object(obj, ObjectKind::Manifest)?;
        let pb =
            PbManifest::decode(body).map_err(|_| FormatError::corrupt(WHAT, "bad protobuf"))?;
        let l0 = pb
            .l0
            .into_iter()
            .map(sst_from_pb)
            .collect::<Result<Vec<_>, _>>()?;
        let mut sorted_runs = Vec::with_capacity(pb.sorted_runs.len());
        for r in pb.sorted_runs {
            let ssts = r
                .ssts
                .into_iter()
                .map(sst_from_pb)
                .collect::<Result<Vec<_>, _>>()?;
            // Structure invariant (CLAUDE.md §6.4): SSTs in a run don't overlap
            // and are in ascending key order.
            let ordered = ssts
                .windows(2)
                .all(|w| w[0].last_key.user_key < w[1].first_key.user_key);
            if !ordered {
                return Err(FormatError::corrupt(
                    WHAT,
                    "overlapping or unordered sorted run",
                ));
            }
            sorted_runs.push(SortedRun { id: r.id, ssts });
        }
        let m = Manifest {
            version: pb.version,
            writer_epoch: pb.writer_epoch,
            compactor_epoch: pb.compactor_epoch,
            replay_after_wal_id: pb.replay_after_wal_id,
            l0,
            sorted_runs,
            next_seq: pb.next_seq,
            flushed_seq: pb.flushed_seq,
            last_compaction_id: pb.last_compaction_id,
        };
        if m.flushed_seq > 0 && m.flushed_seq >= m.next_seq {
            return Err(FormatError::corrupt(WHAT, "flushed_seq not below next_seq"));
        }
        let max_seq = m.all_ssts().map(|s| s.max_seq).max();
        if max_seq.is_some_and(|s| s >= m.next_seq) {
            return Err(FormatError::corrupt(
                WHAT,
                "next_seq not above every sst seq",
            ));
        }
        Ok((header, m))
    }

    /// Every SST the manifest references.
    pub fn all_ssts(&self) -> impl Iterator<Item = &SstInfo> {
        self.l0
            .iter()
            .chain(self.sorted_runs.iter().flat_map(|r| r.ssts.iter()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ValueKind;
    use cirrus_runtime::SeededRng;
    use proptest::prelude::*;

    fn sst(lo: &str, hi: &str, seq: u64, id: u128) -> SstInfo {
        SstInfo {
            id: SstId(id),
            first_key: InternalKey::new(lo.to_owned(), seq, ValueKind::Put),
            last_key: InternalKey::new(hi.to_owned(), seq, ValueKind::Put),
            size: 100,
            min_seq: seq,
            max_seq: seq,
            num_entries: 2,
        }
    }

    fn token(seed: u64) -> WriteToken {
        WriteToken::generate(&SeededRng::new(seed))
    }

    fn arb_manifest() -> impl Strategy<Value = Manifest> {
        (
            any::<u64>(),
            any::<u64>(),
            any::<u64>(),
            any::<u64>(),
            proptest::collection::vec((0u32..100, 0u32..100, 1u64..1000, any::<u128>()), 0..6),
            0usize..3,
            any::<u64>(),
        )
            .prop_map(|(version, we, ce, ra, raw, runs, lc)| {
                let l0: Vec<SstInfo> = raw
                    .iter()
                    .map(|&(a, b, s, id)| {
                        sst(
                            &format!("{:03}", a.min(b)),
                            &format!("{:03}", a.max(b)),
                            s,
                            id,
                        )
                    })
                    .collect();
                let sorted_runs = (0..runs)
                    .map(|r| SortedRun {
                        id: r as u64,
                        ssts: vec![sst("a", "b", 1, 1), sst("c", "d", 2, 2)],
                    })
                    .collect();
                Manifest {
                    version,
                    writer_epoch: we,
                    compactor_epoch: ce,
                    replay_after_wal_id: ra,
                    l0,
                    sorted_runs,
                    next_seq: 5000,
                    flushed_seq: ra % 5000,
                    last_compaction_id: lc,
                }
            })
    }

    proptest! {
        #[test]
        fn roundtrip(m in arb_manifest(), role in prop_oneof![Just(Role::Writer), Just(Role::Compactor)], epoch: u64, seed: u64) {
            let t = token(seed);
            let obj = m.encode(role, epoch, t);
            let (h, got) = Manifest::decode(&obj).expect("fresh manifest decodes");
            prop_assert_eq!((h.role(), h.epoch(), h.token()), (role, epoch, t));
            prop_assert_eq!(got, m);
        }

        #[test]
        fn any_single_bit_flip_is_detected(m in arb_manifest(), bit in any::<prop::sample::Index>()) {
            let mut raw = m.encode(Role::Writer, 1, token(1)).to_vec();
            let i = bit.index(raw.len() * 8);
            raw[i / 8] ^= 1 << (i % 8);
            prop_assert!(Manifest::decode(&Bytes::from(raw)).is_err());
        }

        #[test]
        fn arbitrary_body_never_panics(body in proptest::collection::vec(any::<u8>(), 0..200)) {
            let obj = ObjectHeader::new(ObjectKind::Manifest, Role::Writer, 1, token(2)).encode_object(&body);
            let _ = Manifest::decode(&obj);
        }
    }

    /// Must match `manifest_fixture()` (v1) and `manifest_v2_fixture()` (v2,
    /// `last_compaction_id` = 5) in tests/fixtures/gen_fixtures.py.
    fn golden_manifest(last_compaction_id: u64) -> Manifest {
        let info = |id: u128,
                    first: (&str, u64, ValueKind),
                    last: (&str, u64, ValueKind),
                    size,
                    min,
                    max,
                    n| SstInfo {
            id: SstId(id),
            first_key: InternalKey::new(first.0.to_owned(), first.1, first.2),
            last_key: InternalKey::new(last.0.to_owned(), last.1, last.2),
            size,
            min_seq: min,
            max_seq: max,
            num_entries: n,
        };
        use ValueKind::{Delete, Put};
        Manifest {
            version: 7,
            writer_epoch: 3,
            compactor_epoch: 0, // pins proto3 default omission
            replay_after_wal_id: 41,
            l0: vec![info(
                0x0123_4567_89AB_CDEF_FEDC_BA98_7654_3210,
                ("apple", 9, Put),
                ("melon", 5, Delete),
                4096,
                5,
                9,
                4,
            )],
            sorted_runs: vec![SortedRun {
                id: 2,
                ssts: vec![
                    info(2, ("a", 1, Put), ("b", 1, Put), 100, 1, 2, 2),
                    info(3, ("c", 3, Put), ("d", 4, Delete), 200, 3, 4, 3),
                ],
            }],
            next_seq: 100,
            flushed_seq: 99,
            last_compaction_id,
        }
    }

    const MANIFEST_V1: &[u8] = include_bytes!("../tests/fixtures/manifest_v1.bin");

    const MANIFEST_V2: &[u8] = include_bytes!("../tests/fixtures/manifest_v2.bin");

    #[test]
    fn golden_manifest_encoding_is_frozen() {
        // The fixture was produced by an independent Python encoder written
        // from the spec. If this fails, the byte format changed: that breaks
        // every existing database. Bump the manifest's format version and add
        // a new fixture instead of regenerating this one (CLAUDE.md §7.2).
        let enc = golden_manifest(5).encode(Role::Writer, 3, token(42));
        assert_eq!(
            &enc[..],
            MANIFEST_V2,
            "manifest bytes differ from the frozen v2 fixture"
        );
    }

    #[test]
    fn golden_manifest_fixtures_still_decode() {
        for (fixture, last_compaction_id) in [(MANIFEST_V1, 0), (MANIFEST_V2, 5)] {
            let (h, m) = Manifest::decode(&Bytes::from_static(fixture)).expect("fixture decodes");
            assert_eq!(
                (h.role(), h.epoch(), h.token()),
                (Role::Writer, 3, token(42))
            );
            assert_eq!(m, golden_manifest(last_compaction_id));
        }
    }

    /// v1 and v2 differ only in the header version and tag 10, so a v1
    /// manifest is exactly a v2 one with `last_compaction_id = 0`.
    #[test]
    fn v1_fixture_is_v2_without_the_marker() {
        let v2_of_v1 = golden_manifest(0).encode(Role::Writer, 3, token(42));
        assert_eq!(&v2_of_v1[56..], &MANIFEST_V1[56..], "same body");
        assert_eq!(&MANIFEST_V1[8..12], &1u32.to_le_bytes());
        assert_eq!(&MANIFEST_V2[8..12], &2u32.to_le_bytes());
    }

    #[test]
    fn empty_manifest_roundtrips() {
        let m = Manifest::default();
        let (_, got) = Manifest::decode(&m.encode(Role::Writer, 0, token(3))).expect("decodes");
        assert_eq!(got, m);
    }

    /// Each `SstInfo` consistency rule rejects on its own (the rules are
    /// OR-ed; a test violating several at once can't tell them apart).
    #[test]
    fn each_sst_info_rule_rejects_alone() {
        let enc = |s: SstInfo| {
            Manifest {
                l0: vec![s],
                next_seq: 10,
                ..Default::default()
            }
            .encode(Role::Writer, 1, token(6))
        };
        assert!(
            Manifest::decode(&enc(sst("a", "b", 1, 1))).is_ok(),
            "control"
        );
        let mut seqs = sst("a", "b", 1, 1);
        (seqs.min_seq, seqs.max_seq) = (5, 4);
        assert!(Manifest::decode(&enc(seqs)).is_err_and(|e| e.is_corruption()));
        let mut empty = sst("a", "b", 1, 1);
        empty.num_entries = 0;
        assert!(Manifest::decode(&enc(empty)).is_err_and(|e| e.is_corruption()));
        let mut keys = sst("a", "b", 1, 1);
        keys.first_key.user_key = Bytes::from_static(b"c");
        assert!(Manifest::decode(&enc(keys)).is_err_and(|e| e.is_corruption()));
    }

    /// SSTs in a run may not even share a boundary user key: a key's
    /// versions would then sit in two SSTs, and the binary search in
    /// `Db::get` would look in only one.
    #[test]
    fn sorted_run_ssts_may_not_share_a_boundary_key() {
        let run = |second_first: &str| Manifest {
            sorted_runs: vec![SortedRun {
                id: 1,
                ssts: vec![sst("a", "c", 1, 1), sst(second_first, "e", 2, 2)],
            }],
            next_seq: 10,
            ..Default::default()
        };
        let enc = |m: &Manifest| m.encode(Role::Writer, 1, token(7));
        assert!(Manifest::decode(&enc(&run("d"))).is_ok(), "control");
        assert!(Manifest::decode(&enc(&run("c"))).is_err_and(|e| e.is_corruption()));
    }

    #[test]
    fn sst_id_debug_and_display_print_all_32_hex_digits() {
        let id = SstId(0xab);
        assert_eq!(format!("{id}"), format!("{:032x}", 0xab));
        assert_eq!(format!("{id:?}"), format!("SstId({:032x})", 0xab));
    }

    #[test]
    fn decode_rejects_structural_violations() {
        let enc = |m: &Manifest| m.encode(Role::Writer, 1, token(4));
        let overlapping = Manifest {
            sorted_runs: vec![SortedRun {
                id: 1,
                ssts: vec![sst("a", "c", 1, 1), sst("b", "d", 2, 2)],
            }],
            next_seq: 10,
            ..Default::default()
        };
        assert!(Manifest::decode(&enc(&overlapping)).is_err_and(|e| e.is_corruption()));
        let flushed_ahead = Manifest {
            flushed_seq: 10,
            next_seq: 10,
            ..Default::default()
        };
        assert!(Manifest::decode(&enc(&flushed_ahead)).is_err_and(|e| e.is_corruption()));
        let seq_behind = Manifest {
            l0: vec![sst("a", "b", 9, 1)],
            next_seq: 9,
            ..Default::default()
        };
        assert!(Manifest::decode(&enc(&seq_behind)).is_err_and(|e| e.is_corruption()));
        let mut inverted = sst("z", "a", 1, 1);
        inverted.first_key.user_key = Bytes::from_static(b"z");
        let bad = Manifest {
            l0: vec![inverted],
            next_seq: 10,
            ..Default::default()
        };
        assert!(Manifest::decode(&enc(&bad)).is_err());
        // A WAL object is not a manifest.
        let wal = crate::encode_wal_object(1, token(5), &[]);
        assert!(matches!(
            Manifest::decode(&wal),
            Err(FormatError::BadMagic(_))
        ));
    }

    #[test]
    fn sst_ids_sort_by_time_then_random() {
        let a = SstId::new(1_000, u128::MAX);
        let b = SstId::new(1_001, 0);
        assert!(a < b);
        assert_eq!(format!("{}", SstId::new(0, 1)), format!("{:032x}", 1));
        assert_eq!(
            SstId::new(0, u128::MAX).as_u128(),
            (1u128 << 80) - 1,
            "random part is 80 bits"
        );
    }
}
