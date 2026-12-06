"""Broker state: delivery windows, per-consumer ack intervals, restart replay.

Model
-----
*Log.*  One append-only log shared by every consumer; gids are the only
identity.  ``head`` is the next gid.

*Per consumer.*
  ``next_deliver``  first gid never yet handed to this consumer.
  ``AckSet``        the gids this consumer confirmed, as committed prefix +
                    disjoint ranges (see ``ack.py``).
  ``inflight``      delivered gids that are not in the AckSet.  Bounded by
                    ``window`` -- this is the delivery window.  A consumer may
                    ack any subset of inflight, in any order; nothing forces
                    the completions to be contiguous.
  ``committed``     ``AckSet.committed``: every gid below it is acked.

*Delivery.*  ``poll`` hands over ``[next_deliver, min(next_deliver+batch,
next_deliver + window - inflight, head))``.  Acks remove gids from inflight; a
hole (acked gid 40 while 12 is still inflight) neither blocks further delivery
nor counts as done.

*Restart replay.*  The durable state is exactly (next_deliver, AckSet).  The
gids that must be re-sent after a restart are:
``[committed, next_deliver) minus AckSet`` -- i.e. every delivered gid that
was never confirmed.  Nothing below ``committed`` is re-sent and nothing
undelivered is skipped.  This is the range the restart experiment verifies.

*Reclamation.*  A segment may be deleted only when, for every consumer, its
gids are (a) acked and (b) below ``next_deliver``.  (a) is what makes an
interval ack different from a "span" ack: acked 40 does not release 12.  (b)
keeps still-deliverable records from disappearing under a slow consumer.  The
reclaim watermark is therefore ``min`` over consumers of the largest fully
acked, fully delivered prefix -- the shared ack chain is safe but conservative.
"""

from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import dataclass, field

from .ack import AckSet, merge_ranges as _merge_ranges
from .log import Log

STRATEGIES = ("cumulative", "sparse")


def _atomic_write(path: str, data: bytes, *, count_fsync: list | None = None) -> None:
    tmp = path + ".tmp"
    fd = os.open(tmp, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
    try:
        os.write(fd, data)
        os.fsync(fd)          # data durable before the rename exposes it
    finally:
        os.close(fd)
    os.replace(tmp, path)
    dfd = os.open(os.path.dirname(path) or ".", os.O_RDONLY)
    try:
        os.fsync(dfd)         # rename durable
    finally:
        os.close(dfd)
    if count_fsync is not None:
        count_fsync[0] += 2


@dataclass
class Consumer:
    name: str
    strategy: str = "cumulative"
    next_deliver: int = 0
    ack: AckSet = field(default_factory=AckSet)
    inflight: set[int] = field(default_factory=set)
    # Diagnostics.
    delivered: int = 0
    ack_msgs: int = 0
    acked_gids: int = 0
    replayed_gids: int = 0
    resume_ranges: list[tuple[int, int]] = field(default_factory=list)

    @property
    def committed(self) -> int:
        return self.ack.committed

    def to_json(self) -> dict:
        return {
            "strategy": self.strategy,
            "next_deliver": self.next_deliver,
            "ack": self.ack.to_json(),
            "acked_gids": self.acked_gids,
            "ack_msgs": self.ack_msgs,
            "replayed_gids": self.replayed_gids,
        }

    @classmethod
    def from_json(cls, name: str, d: dict) -> "Consumer":
        return cls(
            name=name,
            strategy=d.get("strategy", "cumulative"),
            next_deliver=int(d.get("next_deliver", 0)),
            ack=AckSet.from_json(d.get("ack", {})),
            acked_gids=int(d.get("acked_gids", 0)),
            ack_msgs=int(d.get("ack_msgs", 0)),
            replayed_gids=int(d.get("replayed_gids", 0)),
        )


class Broker:
    """Owns the log and all consumer state.  Thread-safe; one lock."""

    def __init__(self, directory: str, consumers: list[str] | None = None, *,
                 window: int = 256, batch: int = 64, segment_bytes: int = 1 << 20,
                 state_name: str = "broker-state.json", recover: bool = True):
        self.dir = directory
        self.state_path = os.path.join(directory, state_name)
        self.window = window
        self.batch = batch
        self.lock = threading.RLock()
        self.log = Log(os.path.join(directory, "log"), segment_bytes=segment_bytes)
        self.consumers: dict[str, Consumer] = {}
        # Write accounting, per cause.  The shared ack chain costs one state
        # write per ack; delivery cursors cost one per poll batch.  Keeping
        # them apart is what makes "merged acks write less" measurable.
        self.writes: dict[str, int] = {}
        self.write_bytes = [0]
        self.started_at = time.time()
        self.restarts = 0
        if recover and os.path.exists(self.state_path):
            self._load()
        for name in consumers or []:
            self.consumers.setdefault(name, Consumer(name=name))

    # -- persistence ---------------------------------------------------------

    def _load(self) -> None:
        with open(self.state_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        self.restarts = int(data.get("restarts", 0)) + 1
        head = self.log.next_gid
        base = self.log.reclaim_base
        for name, d in data.get("consumers", {}).items():
            c = Consumer.from_json(name, d)
            # Disk is authoritative: never point at a replayed range the log
            # can no longer serve.  Reclamation never crosses an unacked gid,
            # so this is an invariant repair, not a normal path.
            c.ack.committed = max(c.ack.committed, base)
            c.ack.ranges = [(max(lo, c.ack.committed), hi) for lo, hi in c.ack.ranges
                            if hi > c.ack.committed]
            c.next_deliver = min(max(c.next_deliver, c.ack.committed), head)
            c.inflight = set()
            self.consumers[name] = c

    def save(self, cause: str = "other") -> None:
        """Persist ack + delivery state.  One atomic rewrite per call."""
        with self.lock:
            payload = {
                "version": 1,
                "restarts": self.restarts,
                "head": self.log.next_gid,
                "reclaim_base": self.log.reclaim_base,
                "consumers": {name: c.to_json() for name, c in self.consumers.items()},
            }
            data = json.dumps(payload).encode()
            _atomic_write(self.state_path, data)
            self.writes[cause] = self.writes.get(cause, 0) + 1
            self.write_bytes[0] += len(data)

    # -- production ----------------------------------------------------------

    def produce(self, payloads: list[bytes]) -> list[int]:
        with self.lock:
            return self.log.append_batch(payloads)

    # -- consumer lifecycle --------------------------------------------------

    def join(self, name: str, strategy: str | None = None) -> dict:
        """A consumer connects.  Returns what it must replay, if anything."""
        with self.lock:
            c = self.consumers.get(name)
            if c is None:
                c = Consumer(name=name, strategy=strategy or "cumulative")
                self.consumers[name] = c
            elif strategy:
                c.strategy = strategy
            # Everything delivered but unacked is replayed, as extra ranges.
            missing = [g for g in range(c.ack.committed, c.next_deliver)
                       if not c.ack.acked(g)]
            ranges = _to_ranges(missing)
            c.inflight = set(missing)
            c.replayed_gids += len(missing)
            c.resume_ranges = ranges
            self.save("join")
            return {
                "consumer": name,
                "next_deliver": c.next_deliver,
                "committed": c.ack.committed,
                "replay": [list(r) for r in ranges],
                "replay_count": len(missing),
                "head": self.log.next_gid,
            }

    def poll(self, name: str) -> dict:
        with self.lock:
            c = self._c(name)
            room = self.window - len(c.inflight)
            end = min(c.next_deliver + self.batch, c.next_deliver + max(room, 0),
                      self.log.next_gid)
            if c.next_deliver >= end:
                return {"op": "idle", "head": self.log.next_gid,
                        "committed": c.ack.committed, "inflight": len(c.inflight)}
            start = c.next_deliver
            gids = list(range(start, end))
            c.next_deliver = end
            c.inflight.update(gids)
            c.delivered += len(gids)
            # Delivered-but-unacked must survive a crash, so persist the new
            # next_deliver before telling the client anything.
            self.save("delivery")
            return {"op": "deliver", "start": start, "end": end, "gids": gids,
                    "head": self.log.next_gid, "committed": c.ack.committed}

    def fetch(self, name: str, gids: list[int]) -> dict[int, bytes]:
        with self.lock:
            c = self._c(name)
            allowed = set(gids) & c.inflight
        return self.log.read_many(allowed)

    def ack(self, name: str, ranges: list[tuple[int, int]]) -> dict:
        with self.lock:
            c = self._c(name)
            clean = []
            for lo, hi in ranges:
                lo = max(lo, 0)
                hi = min(hi, c.next_deliver)
                if lo < hi:
                    clean.append((lo, hi))
            clean = _merge(clean)
            before = c.ack.committed
            cum = c.ack.add_ranges(clean)
            n = sum(hi - lo for lo, hi in clean)
            c.acked_gids += n
            c.ack_msgs += 1
            # Remove confirmed gids from the delivery window.
            for lo, hi in clean:
                c.inflight.difference_update(range(lo, hi))
            self.save("ack")  # one durable ack -> one atomic state rewrite
            return {
                "op": "ack_ok",
                "committed": cum,
                "committed_advanced": cum - before,
                "acked": n,
                "inflight": len(c.inflight),
                "cursor": cum,
                "head": self.log.next_gid,
            }

    # -- reclamation ---------------------------------------------------------

    def reclaimable(self) -> int:
        """Highest gid below which every consumer has acked and been delivered."""
        if not self.consumers:
            return self.log.reclaim_base
        return min(c.next_deliver for c in self.consumers.values())

    def reclaim(self) -> dict:
        with self.lock:
            data = self._reclaim_segments()
            if data["freed_bytes"]:
                self.save("reclaim")
            return data

    def _reclaim_segments(self) -> dict:
        freed = 0
        deleted = []
        base_before = self.log.reclaim_base
        while len(self.log.segments) > 1:
            seg = self.log.segments[0]
            if not self._segment_safe(seg):
                break
            freed += self.log.reclaim(seg.end_gid + 1)
            deleted.append([seg.base_gid, seg.end_gid + 1])
        # Diagnose the span mistake: how many unacked gids a consumer's max
        # acked gid, rather than its full interval, would have authorized.
        hazard = 0
        for c in self.consumers.values():
            top = c.ack.committed - 1
            for lo, hi in c.ack.ranges:
                top = max(top, hi - 1)
            if top + 1 > self.log.reclaim_base:
                hazard += _count_unacked(c.ack, self.log.reclaim_base, top + 1)
        return {
            "reclaim_base": self.log.reclaim_base,
            "base_before": base_before,
            "deleted": deleted,
            "freed_bytes": freed,
            "span_hazard_gids": hazard,
        }

    def _segment_safe(self, seg) -> bool:
        for c in self.consumers.values():
            if seg.end_gid >= c.next_deliver:
                return False
            if not c.ack.covers(seg.base_gid, seg.end_gid + 1):
                return False
        return True

    # -- introspection -------------------------------------------------------

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "head": self.log.next_gid,
                "reclaim_base": self.log.reclaim_base,
                "restarts": self.restarts,
                "log": self.log.stats(),
                "state_writes": dict(self.writes),
                "state_write_bytes": self.write_bytes[0],
                "consumers": {
                    name: {
                        "strategy": c.strategy,
                        "committed": c.ack.committed,
                        "ranges": c.ack.ranges,
                        "next_deliver": c.next_deliver,
                        "inflight": len(c.inflight),
                        "delivered": c.delivered,
                        "acked_gids": c.acked_gids,
                        "ack_msgs": c.ack_msgs,
                        "replayed_gids": c.replayed_gids,
                        "reclaimable": c.next_deliver,
                    }
                    for name, c in self.consumers.items()
                },
            }

    def _c(self, name: str) -> Consumer:
        c = self.consumers.get(name)
        if c is None:
            c = Consumer(name=name)
            self.consumers[name] = c
        return c

    def close(self) -> None:
        with self.lock:
            self.save("close")
            self.log.close()


# -- small helpers ------------------------------------------------------------

def _merge(ranges: list[tuple[int, int]]) -> list[tuple[int, int]]:
    return _merge_ranges(ranges)


def _to_ranges(gids: list[int]) -> list[tuple[int, int]]:
    out = []
    for g in gids:
        if out and out[-1][1] == g:
            out[-1] = (out[-1][0], g + 1)
        else:
            out.append((g, g + 1))
    return out


def _count_unacked(a: AckSet, lo: int, hi: int) -> int:
    """Gids in [lo, hi) that are not in the ack set."""
    total = hi - lo
    covered = 0
    for a1, b1 in a.acked_gids(lo, hi):
        covered += b1 - a1
    return total - covered
