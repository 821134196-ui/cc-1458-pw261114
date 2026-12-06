"""Ack intervals: the set arithmetic at the heart of the broker.

A per-consumer acknowledgment is a set S of gids.  Two derived quantities
matter and they are easy to confuse:

    committed  = the largest c such that [0, c) is a subset of S
                 ("every message up to this point is safe").
    coverage   = S itself, expressed as a cumulative prefix plus a sorted list
                 of disjoint half-open ranges above it.

The mistake this module exists to prevent is treating ``max(S)`` as the
committed point: a consumer that has finished messages 10, 11 and 13 but not
12 must not cause 12 to be reclaimed.  ``covers(lo, hi)`` answers the question
reclamation actually asks ("may I delete every gid in [lo, hi)?") using the
full interval, not a span between its endpoints.

All operations are O(number of ranges); a range list stays small because
adjacent acknowledgments merge.
"""

from __future__ import annotations


def merge_ranges(ranges) -> list[tuple[int, int]]:
    """Sort and merge overlapping/adjacent half-open ranges."""
    if not ranges:
        return []
    ordered = sorted((lo, hi) for lo, hi in ranges if hi > lo)
    if not ordered:
        return []
    out = [list(ordered[0])]
    for lo, hi in ordered[1:]:
        if lo <= out[-1][1]:
            if hi > out[-1][1]:
                out[-1][1] = hi
        else:
            out.append([lo, hi])
    return [(lo, hi) for lo, hi in out]


class AckSet:
    """A set of acknowledged gids, stored as prefix + disjoint ranges."""

    __slots__ = ("committed", "ranges")

    def __init__(self, committed: int = 0, ranges=()):
        self.committed = int(committed)
        self.ranges: list[tuple[int, int]] = []
        if ranges:
            self.add_ranges(ranges)

    # -- construction ----------------------------------------------------------

    def add_ranges(self, ranges) -> int:
        """Add acknowledged gids; return the new committed value."""
        merged = merge_ranges(list(self.ranges) + list(ranges))
        committed = self.committed
        kept = []
        for lo, hi in merged:
            if hi <= committed:
                continue
            if lo <= committed:
                committed = hi
                continue
            kept.append((lo, hi))
        self.committed = committed
        self.ranges = kept
        return committed

    def add(self, gid: int) -> int:
        return self.add_ranges([(gid, gid + 1)])

    # -- queries ---------------------------------------------------------------

    def covers(self, lo: int, hi: int) -> bool:
        """True iff every gid in [lo, hi) is acknowledged."""
        if hi <= lo:
            return True
        pos = lo
        if pos < self.committed:
            pos = min(self.committed, hi)
        if pos >= hi:
            return True
        for rlo, rhi in self.ranges:
            if rhi <= pos:
                continue
            if rlo > pos:
                return False
            pos = rhi
            if pos >= hi:
                return True
        return False

    def acked(self, gid: int) -> bool:
        if gid < self.committed:
            return True
        for lo, hi in self.ranges:
            if lo > gid:
                return False
            if gid < hi:
                return True
        return False

    def first_unacked(self) -> int:
        return self.committed

    def acked_gids(self, lo: int, hi: int) -> list[tuple[int, int]]:
        """Intersect with [lo, hi), returning ranges (for replay skipping)."""
        out = []
        if self.committed > lo:
            out.append((lo, min(self.committed, hi)))
        for rlo, rhi in self.ranges:
            a, b = max(rlo, lo), min(rhi, hi)
            if a < b:
                out.append((a, b))
        return merge_ranges(out)

    # -- serialization ---------------------------------------------------------

    def to_json(self) -> dict:
        return {"committed": self.committed, "ranges": [list(r) for r in self.ranges]}

    @classmethod
    def from_json(cls, data) -> "AckSet":
        return cls(int(data.get("committed", 0)), [tuple(r) for r in data.get("ranges", [])])

    def __repr__(self) -> str:
        return f"AckSet(committed={self.committed}, ranges={self.ranges})"
