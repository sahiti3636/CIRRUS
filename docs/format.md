# Cirrus byte formats

Current `FORMAT_VERSION`: **1** (`cirrus_format::FORMAT_VERSION`).

This is the normative spec. The code in `crates/format` must match it byte for byte. Any layout change bumps `FORMAT_VERSION`, updates this file, and adds round-trip proptests (CLAUDE.md §7.2).

Conventions: fixed-width integers are **little-endian** unless stated otherwise. `varint` is unsigned LEB128, at most 10 bytes for a u64; decoders reject truncated or overflowing varints. `crc32c` is CRC-32C (Castagnoli). `‖` is concatenation.

Status: internal key, block, bloom filter, footer and SST are implemented (M1). The object header, the WAL object (M2b) and the manifest (M2c) are implemented.

---

## Internal key

```
user_key (n bytes) ‖ !seq (u64, BIG-endian) ‖ kind (u8)
```

| kind | value |
|---|---|
| Delete (tombstone) | 0 |
| Put | 1 |

Any other kind byte is corruption.

**Order:** user key ascending (bytewise), then seq descending, then kind ascending. Because seq is stored inverted and big-endian, this equals: compare the user-key parts bytewise, then compare the 9-byte trailers bytewise. The user key must be split off first; comparing whole encodings bytewise is wrong when one user key is a prefix of another.

**Seek key** for "newest version of `k` visible at snapshot `s`": `k ‖ !s ‖ 0x00`. It sorts at or before every entry `(k, seq ≤ s)` and after every entry `(k, seq > s)`.

---

## Block (data and index blocks)

```
entry_0 ‖ … ‖ entry_{n-1} ‖ restart_0 (u32) ‖ … ‖ restart_{r-1} (u32) ‖ r (u32) ‖ crc32c (u32)
```

The crc32c covers every byte before it.

Each entry:

```
shared (varint) ‖ unshared (varint) ‖ value_len (varint) ‖ key[shared..] (unshared bytes) ‖ value (value_len bytes)
```

- Keys are encoded internal keys, strictly increasing in internal-key order.
- `shared` is the number of leading bytes shared with the previous entry's key.
- A **restart point** is placed every `restart_interval` entries: 16 for data blocks (CLAUDE.md §4.6), 1 for the index block. A restart entry has `shared = 0`, and its byte offset (from the start of the block) is recorded in the restart array.

Decoder validity rules (anything else is corruption):

- block length ≥ 8 and the checksum matches;
- `4·r` fits before the count field;
- the entries region is empty **iff** `r = 0`;
- `restart_0 = 0`, restarts strictly increasing, all < length of the entries region;
- every entry lies inside the entries region, and `shared ≤ len(previous key)`.

Seek: binary-search the restart array for the last restart key `< target`, then scan forward.

A **data block** targets 64 KiB (`SstWriterOptions::block_size`). It is cut after the entry that makes its estimated size reach the target, so a block may exceed the target by one entry.

An **index block** has one entry per data block. The key is that block's **last** internal key, and the value is the block's handle (below). To find the block that may contain the first key ≥ `t`, seek the index to `t`.

---

## Block handle

In index-block values: `offset (varint) ‖ len (varint)`, which must consume the value exactly.
In the footer: `offset (u64) ‖ len (u64)`.

`len` includes the block's trailing crc32c.

---

## Bloom filter

There is one per SST, over **distinct user keys**, not internal keys. The writer adds a user key once, however many versions it has. Stored as a checksummed frame:

```
bits (m/8 bytes) ‖ k (u8) ‖ crc32c(bits ‖ k) (u32)
```

- `m = 8 · ceil(max(64, n · bits_per_key) / 8)` bits, where `n` is the number of distinct user keys. Default `bits_per_key = 10`.
- `k = clamp(floor(bits_per_key · 69 / 100), 1, 30)` (integer arithmetic). This gives `k = 6` at 10 bits/key, for a theoretical false-positive rate of about 0.84%.
- `k ∉ 1..=30`, or an empty bit array, is corruption.
- **Hash** (frozen for version 1): `h = fmix64(FNV-1a-64(user_key))`
  - FNV-1a-64: offset basis `0xcbf29ce484222325`, prime `0x100000001b3`.
  - fmix64 (MurmurHash3 finalizer): `h ^= h>>33; h *= 0xff51afd7ed558ccd; h ^= h>>33; h *= 0xc4ceb9fe1a85ec53; h ^= h>>33`, all mod 2⁶⁴.
  - The composition is Cirrus-specific. Its parts are standard and are tested against their references: FNV-1a-64 against the six FNV-64 vectors in draft-eastlake-fnv-17 Appendix C, and fmix64 against `MurmurHash3.cpp` in aappleby/smhasher (constants match; no standalone vectors are published).
  - Composite test vectors: `h("") = 0xefd01f60ba992926`, `h("cirrus") = 0xfb9b666a65b21472`.
- **Probes** (double hashing): `delta = rotl64(h, 32) | 1`. For `i in 0..k`, bit index `(h + i·delta) mod m`, wrapping u64 arithmetic. Bit `b` lives in byte `b/8`, at bit position `b mod 8` (LSB = 0).

---

## Footer (48 bytes, the last bytes of every SST)

| Offset | Size | Field |
|---|---|---|
| 0 | 8 | index handle offset (u64) |
| 8 | 8 | index handle len (u64) |
| 16 | 8 | filter handle offset (u64) |
| 24 | 8 | filter handle len (u64) |
| 32 | 4 | format_version (u32) = 1 |
| 36 | 4 | crc32c of bytes 0..36 (u32) |
| 40 | 8 | magic = `b"CIRRUSST"` as a u64 LE (`0x5453535552524943`) |

The decoder checks, in order: length = 48, magic (`BadMagic`), checksum, version (`UnsupportedVersion`).

---

## SST

```
data_block_0 ‖ … ‖ data_block_{n-1} ‖ filter_frame ‖ index_block ‖ footer
```

- At least one entry. Entries (all versions) are in strictly increasing internal-key order across the whole SST.
- No two entries share `(user_key, seq)`. Seqs identify versions, so a Put and a Delete at the same seq would have no defined winner. The writer rejects such input (`OutOfOrder`, `DuplicateKey`, `DuplicateSeq`) and leaves its state unchanged. The reader doesn't re-check this. It is a writer-side invariant, not a byte-layout rule, so it didn't need a version bump.
- **Every byte is covered by exactly one checksum** (data blocks, filter frame, index block, footer). So any corruption is detected, either on open (filter, index, footer) or on the first read of the damaged data block. A proptest flips every possible bit and checks that each flip is detected.
- Both meta handles must end at or before the footer. Data blocks must end at or before `min(filter.offset, index.offset)`.

**Opening** (`SstReader::open`):

1. Do **one suffix-range read** (`Range: bytes=-N`, with `N = SstReaderOptions::tail_read_bytes`, default 256 KiB). It returns the last `min(N, size)` bytes and the object size.
2. Decode the footer from the last 48 bytes.
3. If the filter and index lie entirely inside the fetched tail (the common case), decode them from it: **one request total**. Otherwise do exactly one more ranged read, `[min(index.offset, filter.offset), size − 48)`.

The size of the index + filter isn't known until the footer has been read. That is why the "one ranged GET" of CLAUDE.md §4.6 is a *speculative* tail read: it is one request whenever the meta blocks fit in `tail_read_bytes`, and two otherwise. With 64 KiB blocks and 10 bits/key, 256 KiB of tail covers roughly 200k distinct keys of filter plus a few thousand index entries.

The writer also returns an `SstMeta` (`first_key`, `last_key`, `min_seq`, `max_seq`, `num_entries`, `size`), which the engine records as the manifest's `SstInfo` (CLAUDE.md §4.5). None of it is stored in the SST itself.

---

## Object header (WAL objects and manifest versions)

Every WAL object and every manifest version is `header (56 bytes) ‖ body`. SSTs don't use it: they are written unconditionally under unique ids and are never the target of a conditional write.

| Offset | Size | Field |
|---|---|---|
| 0 | 8 | magic, u64 LE: `b"CIRRUSWL"` (WAL) or `b"CIRRUSMF"` (manifest) |
| 8 | 4 | format_version (u32), per kind: WAL = 1, manifest = 2 (see below) |
| 12 | 1 | role: 1 = writer, 2 = compactor (WAL objects: always 1) |
| 13 | 3 | reserved, must be zero |
| 16 | 8 | epoch (u64): the writing role's `writer_epoch` / `compactor_epoch` |
| 24 | 16 | write_token: 128 bits from the injected `Rng`, never all-zero |
| 40 | 8 | body_len (u64) |
| 48 | 4 | crc32c(body) (u32) |
| 52 | 4 | crc32c(bytes 0..52) (u32) |

**Why the token exists.** A conditional PUT that times out may have succeeded (CLAUDE.md §4.4). If the retry then gets `PreconditionFailed`, the object is either ours or a competitor's. Etags can't settle this, because they are content-derived: two writers producing identical bytes, such as two empty fencing objects at one epoch, get identical etags. The token makes every logical write's bytes unique. To resolve, do `get_range(key, 0, 56)`, decode the header, and compare tokens.

**Structural rule.** `ObjectHeader::new` takes a `WriteToken` and there is no default. A `WriteToken` can only come from `WriteToken::generate(&dyn Rng)` or from decoding stored bytes, so no code path can encode a WAL object or manifest without a token. A logical write gets **one** token, and every retry of that write resends the same bytes and therefore the same token.

**Decoder checks, in order:** length ≥ 56, magic matches the expected kind (`BadMagic`), header crc, version (`UnsupportedVersion`), role ∈ {1, 2}, reserved bytes zero, token not all-zero. For a whole object it also checks that the body length equals `body_len` and that the body crc matches. Any single bit flip anywhere is detected (proptest).

**Format version, per kind.** The header layout itself has never changed. Its `format_version` field versions the **body** of its kind, so a change to one kind doesn't strand the others (`ObjectKind::format_version`):

| Kind | Writes | Reads | History |
|---|---|---|---|
| WAL | 1 | 1 | — |
| Manifest | 2 | 1, 2 | v2 (M3b) adds `last_compaction_id`, tag 10 |

- A decoder accepts `min_readable_version..=format_version` for the expected kind and rejects anything else, newer versions included, with `UnsupportedVersion`. Test: `versions_are_per_kind_and_newer_ones_are_rejected`.
- **Why v2 needed a bump, although adding a proto field is wire-compatible.** A v1 binary would decode a v2 manifest without complaint. It would then drop tag 10 when it re-encoded the manifest on its next commit, and `last_compaction_id` would move backwards. That is the one thing a "monotone" marker must never do (design.md §6, §8.3). Bumping makes old binaries refuse v2 manifests instead.
- **Reading v1 as v2 is exact.** A v1 manifest decodes with `last_compaction_id = 0`, which is the truth: no v1 binary had a compactor.
- SSTs don't use this header. Their footer carries `FORMAT_VERSION` (still 1), and the SST format is unchanged.

---

## WAL object

`object header (kind = WAL, role = writer) ‖ body`, where:

```
body   = count (varint) ‖ record_0 ‖ … ‖ record_{count-1}
record = user_key_len (varint) ‖ user_key ‖ seq (u64 LE) ‖ kind (u8: 0 = Delete, 1 = Put) ‖ value_len (varint) ‖ value
```

- Records appear in append order. Seqs are assigned by the engine and are not required to be sorted within an object.
- The decoder rejects:
  - a role other than writer;
  - an unknown kind;
  - a truncated record;
  - trailing bytes after `count` records;
  - a `count` that the body is too small to hold (each record is at least 11 bytes; checked before allocating).
- **Fencing object:** a WAL object with `count = 0`. Its body is the single byte `0x00`, so its total size is exactly **57 bytes**. Group commit never writes an empty batch, so a 57-byte WAL object is always a fencing object. GC relies on this to never delete one (CLAUDE.md §4.9, docs/design.md §4.2).
- Key: `{root}wal/{id:020}.wal`. Ids are dense per writer and start at 1.

---

## Manifest

`object header (kind = manifest, role = writer | compactor, epoch = that role's epoch) ‖ protobuf body`, stored at `{root}manifest/{version:020}.pb`.

The protobuf is encoded by `prost` from hand-derived message types (no `.proto` codegen). The schema is documented in `crates/format/proto/manifest.proto`, and the structs must match it. **Tags are part of the format: never renumber or reuse a tag, only add.**

**Frozen by golden fixtures.** The files `crates/format/tests/fixtures/{manifest_v1,manifest_v2,wal_v1}.bin` were produced by `gen_fixtures.py`, an independent Python encoder written from this document, not from the Rust code. The tests that pin them:
- `golden_manifest_encoding_is_frozen`: today's encoder must produce `manifest_v2.bin` byte for byte;
- `golden_manifest_fixtures_still_decode`: both manifest versions must still decode;
- `v1_fixture_is_v2_without_the_marker`: the v1 and v2 manifests differ only in the header version and tag 10;
- `golden_wal_encoding_is_frozen`.

Never change a committed fixture. A deliberate format change bumps the kind's version and adds a new fixture. Re-running the generator rewrites the old files with identical bytes (checked when v2 was added).

```
message Manifest {
  uint64 version             = 1;   // must equal the version in the object key
  uint64 writer_epoch        = 2;
  uint64 compactor_epoch     = 3;
  uint64 replay_after_wal_id = 4;
  repeated SstInfo l0        = 5;   // newest first
  repeated SortedRun sorted_runs = 6;   // newest first
  uint64 next_seq            = 7;
  // tag 8 reserved: checkpoints (stretch goal)
  uint64 flushed_seq         = 9;   // every seq <= this is in an SST; only grows
  uint64 last_compaction_id  = 10;  // v2: id of the newest compaction job reflected; only grows
}
message SstInfo {
  bytes  id          = 1;   // 16 bytes, big-endian u128
  bytes  first_key   = 2;   // encoded internal key
  bytes  last_key    = 3;   // encoded internal key
  uint64 size        = 4;
  uint64 min_seq     = 5;
  uint64 max_seq     = 6;
  uint64 num_entries = 7;
}
message SortedRun { uint64 id = 1; repeated SstInfo ssts = 2; }
```

`format_version` (CLAUDE.md §4.5) lives in the object header, not in the protobuf. Manifest bodies are version 2; version 1 is the same message without tag 10.

**`last_compaction_id`** (v2). It holds the id of the newest compaction job this manifest reflects, and 0 means none. Only compactor commits change it: each sets it to its own job id, which is `base.last_compaction_id + 1` when the job is planned. So it only grows, and a retried compaction tests "already applied" against it (design.md §8.3). Sorted runs a compaction creates take the job id as their run id.

**Decoder validation** (any failure is corruption):

- the header and the body crc check out;
- the protobuf parses;
- every SST id is 16 bytes and both keys decode as internal keys;
- every SST has `first_key ≤ last_key`, `min_seq ≤ max_seq` and `num_entries > 0`;
- the SSTs in each sorted run are ascending and **non-overlapping** by user key;
- `next_seq` is greater than every referenced SST's `max_seq`;
- `flushed_seq < next_seq`, unless both are 0.

The engine also checks that the body's `version` equals the version in the key.

**SST ids** are ULID-like: `(clock_ms & 0xFFFF_FFFF_FFFF) << 80 | random80`, from the injected `Clock` and `Rng`. Key: `{root}sst/{id:032x}.sst`.

## Disk cache entry (format version 1)

One file per cached data block, written by `cirrus-cache` through the `DiskStore` trait. Code: `crates/cache/src/entry.rs`. All integers are little-endian.

| Field | Bytes | Notes |
|---|---|---|
| magic | 4 | `"CBLK"` |
| version | 1 | `1` |
| sst_id | 16 | `u128` |
| offset | 8 | `u64`, the block's offset in the SST |
| len | 8 | `u64`, the block's length |
| data | `len` | the block exactly as stored in the SST, with its own crc32c |
| crc32c | 4 | over every preceding byte of the entry |

The overhead is 41 bytes (`ENTRY_OVERHEAD`). The file name is `{sst_id:032x}-{offset:016x}.blk`, and the cache ignores any other name.

An entry is served only if all of these hold:
- the crc matches;
- the magic and version are right;
- the header's `(sst_id, offset)` equals the key the file was looked up under;
- `len` equals the file's actual data length.

So torn writes (truncated files), bit flips, and a file read under the wrong name are all rejected. The cache drops a rejected entry and refetches the block from the object store. The `len` check makes rejecting a torn file certain, not just probable. Without it, a truncated file would be rejected only because its last 4 bytes are unlikely to be the crc of the rest, a 2⁻³² chance of slipping through.

**Versioning.** An entry whose `version` isn't the current one, even an intact one with a valid crc (for example, left by an older or newer binary sharing the directory), is a **cache miss, never an error**. The cache counts it as `disk_corrupt`, drops it, fetches the block from the store, and writes a current-version entry in its place.

Tests:
- `entry::tests::any_bit_flip_is_detected` (proptest, single-bit flips anywhere);
- `rejects_wrong_key_truncation_and_garbage` (every truncation point);
- `other_versions_are_rejected_even_with_a_valid_crc` (versions 0, 2, 255);
- `an_entry_of_another_version_is_a_miss_and_is_rewritten` (`crates/cache/tests/block_cache.rs`: a planted v2 entry is refetched and overwritten with v1).

No golden fixture: a disk cache entry is only ever read by the process that can rewrite it from the store, so a format change costs one cold cache, not data. A format change must still bump `version`, so that old entries fail the version check above.

The real-filesystem backend (`LocalDisk`) stores each entry as `entries/<file name>` under its cache directory, written atomically via `tmp/` (design.md §7). That layout isn't a byte format and has no version: the entries inside it carry their own.
