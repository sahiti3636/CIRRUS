#!/usr/bin/env python3
"""Independent encoder for Cirrus golden fixtures.

Fixtures: manifest_v1.bin, wal_v1.bin (format version 1) and manifest_v2.bin
(manifest format version 2: adds last_compaction_id, tag 10).

Written from docs/format.md and the protobuf wire format, NOT from the Rust
code, so the golden tests check the Rust encoder against the spec. Regenerate
only on a deliberate format change (bump FORMAT_VERSION, new fixture names):

    python3 -I crates/format/tests/fixtures/gen_fixtures.py
"""
import os
import struct

M64 = (1 << 64) - 1
HERE = os.path.dirname(os.path.abspath(__file__))


# --- crc32c (Castagnoli, reflected poly 0x82F63B78) -------------------------
def _crc_table():
    t = []
    for i in range(256):
        c = i
        for _ in range(8):
            c = (c >> 1) ^ 0x82F63B78 if c & 1 else c >> 1
        t.append(c)
    return t


_T = _crc_table()


def crc32c(data):
    c = 0xFFFFFFFF
    for b in data:
        c = _T[(c ^ b) & 0xFF] ^ (c >> 8)
    return c ^ 0xFFFFFFFF


assert crc32c(b"123456789") == 0xE3069283  # standard check value


# --- SeededRng (SplitMix64) and WriteToken::generate ------------------------
class SplitMix64:
    def __init__(self, seed):
        self.state = seed & M64

    def next_u64(self):
        self.state = (self.state + 0x9E3779B97F4A7C15) & M64
        z = self.state
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & M64
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & M64
        return z ^ (z >> 31)


def write_token(seed):
    r = SplitMix64(seed)
    while True:
        t = struct.pack("<Q", r.next_u64()) + struct.pack("<Q", r.next_u64())
        if t != bytes(16):
            return t


# --- protobuf wire format ---------------------------------------------------
def varint(v):
    out = bytearray()
    while v >= 0x80:
        out.append((v & 0x7F) | 0x80)
        v >>= 7
    out.append(v)
    return bytes(out)


def f_u64(tag, v):  # proto3: default (0) is omitted
    return b"" if v == 0 else varint(tag << 3 | 0) + varint(v)


def f_bytes(tag, b):  # proto3: empty is omitted
    return b"" if len(b) == 0 else varint(tag << 3 | 2) + varint(len(b)) + b


def f_msg(tag, b):  # repeated message elements are always emitted
    return varint(tag << 3 | 2) + varint(len(b)) + b


# --- Cirrus encodings ---------------------------------------------------------
PUT, DELETE = 1, 0


def internal_key(user_key, seq, kind):
    return user_key + struct.pack(">Q", (~seq) & M64) + bytes([kind])


def sst_info(id128, first, last, size, min_seq, max_seq, n):
    return (f_bytes(1, id128.to_bytes(16, "big")) + f_bytes(2, internal_key(*first))
            + f_bytes(3, internal_key(*last)) + f_u64(4, size) + f_u64(5, min_seq)
            + f_u64(6, max_seq) + f_u64(7, n))


def object_(magic, role, epoch, token, body, version=1):
    h = magic + struct.pack("<I", version) + bytes([role, 0, 0, 0]) + struct.pack("<Q", epoch)
    h += token + struct.pack("<Q", len(body)) + struct.pack("<I", crc32c(body))
    h += struct.pack("<I", crc32c(h))
    assert len(h) == 56
    return h + body


def manifest_body():
    # Must match manifest::tests::golden_manifest(0) exactly.
    l0 = sst_info(0x0123456789ABCDEF_FEDCBA9876543210, (b"apple", 9, PUT), (b"melon", 5, DELETE), 4096, 5, 9, 4)
    r1 = sst_info(2, (b"a", 1, PUT), (b"b", 1, PUT), 100, 1, 2, 2)
    r2 = sst_info(3, (b"c", 3, PUT), (b"d", 4, DELETE), 200, 3, 4, 3)
    run = f_u64(1, 2) + f_msg(2, r1) + f_msg(2, r2)
    body = (f_u64(1, 7) + f_u64(2, 3) + f_u64(3, 0) + f_u64(4, 41)
            + f_msg(5, l0) + f_msg(6, run) + f_u64(7, 100) + f_u64(9, 99))
    return body


def manifest_fixture():
    return object_(b"CIRRUSMF", 1, 3, write_token(42), manifest_body())


def manifest_v2_fixture():
    # Must match manifest::tests::golden_manifest(5): v2 header, tag 10 = 5.
    body = manifest_body() + f_u64(10, 5)
    return object_(b"CIRRUSMF", 1, 3, write_token(42), body, version=2)


def wal_fixture():
    # Must match wal::tests::golden_records() exactly.
    recs = [(b"k1", 1, PUT, b"v1"), (b"k2", 2, DELETE, b"")]
    body = varint(len(recs))
    for uk, seq, kind, val in recs:
        body += varint(len(uk)) + uk + struct.pack("<Q", seq) + bytes([kind]) + varint(len(val)) + val
    return object_(b"CIRRUSWL", 1, 3, write_token(43), body)


if __name__ == "__main__":
    # Writing the v1 files again is harmless: the output is deterministic, and
    # the golden tests fail if a v1 file's bytes ever change.
    for name, data in [("manifest_v1.bin", manifest_fixture()), ("wal_v1.bin", wal_fixture()),
                       ("manifest_v2.bin", manifest_v2_fixture())]:
        with open(os.path.join(HERE, name), "wb") as f:
            f.write(data)
        print(f"{name}: {len(data)} bytes, crc32c {crc32c(data):08x}")
