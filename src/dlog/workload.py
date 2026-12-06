"""Deterministic mixed workload shared by the broker and the experiment harness.

Record sizes follow a fixed pattern per gid, so a rerun with the same seed
produces byte-identical payloads and the harness can recompute a digest for any
gid it expects to see replayed.  The pattern deliberately mixes small records
(the bulk), medium batches, and occasional large ones, which is what makes one
consumer fall behind while the other keeps up.
"""

from __future__ import annotations

import hashlib
import random

KIB = 1024


def size_for(gid: int) -> int:
    """Mixed sizes: mostly small, some medium, a few large.

    Tuned so that a 2000-record workload is ~20 MiB of log, enough for
    reclamation to matter, while most records stay cheap to process.
    """
    if gid % 101 == 0:
        return 256 * KIB
    if gid % 37 == 0:
        return 64 * KIB
    if gid % 7 == 0:
        return 8 * KIB
    if gid % 3 == 0:
        return 2 * KIB
    return 256


def _rng_for(gid: int, seed: int) -> random.Random:
    # Random.seed accepts int deterministically across processes and versions.
    return random.Random((seed * 1_000_003 + gid * 31 + 0x5EED) & 0xFFFFFFFFFFFF)


def payload_for(gid: int, seed: int = 1234) -> bytes:
    return _rng_for(gid, seed).randbytes(size_for(gid))


def digest_for(gid: int, seed: int = 1234) -> str:
    return hashlib.sha256(payload_for(gid, seed)).hexdigest()


def payloads(start_gid: int, count: int, seed: int = 1234) -> list[bytes]:
    return [payload_for(start_gid + i, seed) for i in range(count)]
