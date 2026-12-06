"""Consumer process.  One process per consumer, driven by a few knobs.

The consumer owns the decision the experiment is about: *how it acknowledges.*

* ``--ack-mode cumulative``: after each poll it acks one contiguous range
  covering everything it has received since the last ack.  This matches tailing
  retrieval; the broker sees a single advancing edge.
* ``--ack-mode sparse``: it processes records out of order relative to the ack
  edge (``--sparse-defer`` holds a few gids per batch back for one round), so
  the ack it sends is a set of disjoint ranges.  The broker's ``committed``
  point can sit far behind the highest processed gid.

* ``--ack-batch N``: collect N confirmed gids (or wait ``--ack-interval``
  seconds) before sending one ack.  This is the shared confirmation channel's
  batching: cumulative mode collapses the batch into one range, sparse mode
  keeps the disjoint ranges unless the holes closed.  ``--ack-batch 1
  --ack-interval 0`` acks each delivered batch -- the finest granularity.

Processing cost is ``--sleep-per-record`` seconds per record, plus
``--slow-sleep`` for every ``--slow-every``-th record; that is how one consumer
is made genuinely slower than the other.  ``--fail-first N`` simulates a
record whose work fails: the first N delivered gids are never acknowledged,
leaving holes
below the advanced ack edge.

On reconnect the broker's ``hello`` reply lists unacked gids; the consumer
refetches them (``--replay-only`` prints them and exits, which the restart
experiment uses to read the replay range).
"""

from __future__ import annotations

import argparse
import json
import socket
import struct
import sys
import time

FRAME = struct.Struct("<I")
GID = struct.Struct("<q")


class Client:
    def __init__(self, host: str, port: int, consumer: str):
        self.consumer = consumer
        self.sock = socket.create_connection((host, port), timeout=30)
        self.rfile = self.sock.makefile("rb")

    def send(self, obj: dict) -> None:
        self.sock.sendall(json.dumps(obj, separators=(",", ":")).encode() + b"\n")

    def recv(self) -> dict:
        line = self.rfile.readline()
        if not line:
            raise ConnectionError("broker closed the connection")
        return json.loads(line)

    def fetch(self, gids: list[int]) -> dict[int, bytes | None]:
        self.send({"op": "fetch", "gids": gids})
        header = self.recv()
        out: dict[int, bytes | None] = {}
        for _ in range(header.get("count", 0)):
            (length,) = FRAME.unpack(self.rfile.read(FRAME.size))
            (gid,) = GID.unpack(self.rfile.read(GID.size))
            out[gid] = self.rfile.read(length)
        for g in header.get("missing", []):
            out[g] = None
        return out

    def close(self) -> None:
        try:
            self.send({"op": "bye"})
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


def _ranges_from(gids: list[int]) -> list[tuple[int, int]]:
    out = []
    for g in sorted(gids):
        if out and out[-1][1] == g:
            out[-1] = (out[-1][0], g + 1)
        else:
            out.append((g, g + 1))
    return out


class Consumer:
    def __init__(self, args):
        self.args = args
        self.received = 0
        self.processed = 0
        self.acked = 0
        self.ack_msgs = 0
        self.skipped: list[int] = []
        self.replayed: list[int] = []
        self.held: list[int] = []   # sparse mode's deferred gids

    def run(self, stop_after: int | None) -> dict:
        cfg = self.args
        client = Client(cfg.host, cfg.port, cfg.consumer)
        hello = self._hello(client)
        if cfg.events_file:
            _emit(cfg.events_file, {"event": "hello", **hello})
        replayed_done = self._do_replay(client, hello)

        pending: list[tuple[int, int]] = []   # finished ranges not yet sent
        pending_gids = 0                     # gids covered by `pending`
        pending_since = time.monotonic()
        if replayed_done:
            done = [g for g, ok in replayed_done if ok]
            pending.extend(_ranges_from(done))
            pending_gids += len(done)
            if pending_gids >= cfg.ack_batch or (pending and cfg.ack_interval <= 0):
                self._flush_ack(client, pending)
                pending, pending_gids, pending_since = [], 0, time.monotonic()
        dry_polls = 0
        while True:
            if stop_after is not None and self.processed >= stop_after:
                break
            if cfg.acked_limit and self.acked >= cfg.acked_limit:
                break
            client.send({"op": "poll"})
            msg = client.recv()
            if msg.get("op") != "deliver":
                dry_polls += 1
                if pending:
                    self._flush_ack(client, pending)
                    pending, pending_gids, pending_since = [], 0, time.monotonic()
                if stop_after is not None:
                    continue
                if dry_polls > cfg.idle_polls:
                    break
                time.sleep(cfg.idle_sleep)
                continue
            dry_polls = 0
            gids = msg["gids"]
            records = client.fetch(gids)
            self.received += len(gids)
            done = self._process(gids, records)
            finished = [g for g, ok in done if ok]
            pending.extend(_ranges_from(finished))
            pending_gids += len(finished)
            # ``--ack-batch N`` is a count of *confirmed gids*, not ranges:
            # ack-batch=1 acks each delivered batch, ack-batch=8 sends one
            # message per eight gids no matter how many disjoint ranges they span.
            if (pending_gids >= cfg.ack_batch
                    or (pending and cfg.ack_interval > 0
                        and time.monotonic() - pending_since >= cfg.ack_interval)):
                self._flush_ack(client, pending)
                pending, pending_gids, pending_since = [], 0, time.monotonic()
        if pending:
            self._flush_ack(client, pending)
            pending, pending_gids = [], 0
        # Sparse mode can finish here with deferred gids still unfetched.  Keep
        # polling until the hold-back set is empty so no finished work is lost
        # to the process boundary (the restart experiment terminates us, so
        # this is a correctness anchor, not politeness).
        while self.held and not (cfg.acked_limit and self.acked >= cfg.acked_limit):
            client.send({"op": "poll"})
            msg = client.recv()
            if msg.get("op") != "deliver":
                break
            records = client.fetch(msg["gids"])
            self.received += len(msg["gids"])
            done = self._process(msg["gids"], records)
            pending.extend(_ranges_from([g for g, ok in done if ok]))
            if pending:
                self._flush_ack(client, pending)
                pending, pending_gids = [], 0
        client.close()
        return self.summary()

    # -- protocol helpers ----------------------------------------------------

    def _hello(self, client: Client) -> dict:
        client.send({"op": "hello", "consumer": self.args.consumer,
                     "strategy": self.args.ack_mode})
        return client.recv()

    def _do_replay(self, client: Client, hello: dict) -> list[tuple[int, bool]]:
        """Refetch gids left unacked at the broker; return their process result.

        These records belong to this consumer's delivered window, so they are
        acked exactly like new work once finished; otherwise the broker would
        redeliver them forever.
        """
        replay = hello.get("replay", [])
        gids = [g for lo, hi in replay for g in range(lo, hi)]
        if not gids:
            return []
        self.replayed = gids
        records = client.fetch(gids)   # a real consumer would redo the work here
        self.received += len(gids)
        if self.args.events_file:
            _emit(self.args.events_file, {"event": "replay", "count": len(gids),
                                          "ranges": [list(r) for r in replay]})
        return self._process(gids, records)

    def _process(self, gids: list[int], records: dict[int, bytes | None]) -> list[tuple[int, bool]]:
        cfg = self.args
        out: list[tuple[int, bool]] = []

        # Sparse mode: gids held back on the previous poll are finished now,
        # i.e. after later gids, so the ack interval keeps real holes.
        for gid in self.held:
            if records.get(gid) is None:
                out.append((gid, False))
            else:
                if cfg.sleep_per_record:
                    time.sleep(cfg.sleep_per_record)
                out.append((gid, True))
                self.processed += 1
        self.held = []

        deferred: list[int] = []
        for gid in gids:
            payload = records.get(gid)
            if payload is None:
                out.append((gid, False))   # payload gone; cannot process
                continue
            if cfg.sleep_per_record:
                time.sleep(cfg.sleep_per_record)
            if cfg.slow_every and gid % cfg.slow_every == cfg.slow_every - 1:
                time.sleep(cfg.slow_sleep)   # slow consumer's processing burst
            if cfg.fail_first and gid < cfg.fail_first:
                self.skipped.append(gid)
                out.append((gid, False))   # work failed: never acked
                continue
            if cfg.ack_mode == "sparse" and cfg.sparse_defer > 0 \
                    and gid % (cfg.sparse_defer + 1) == cfg.sparse_defer:
                # Defer a scattered gid, not a prefix: the records finished in
                # this batch are then genuinely disjoint, which is the shape a
                # non-tailing consumer produces.
                deferred.append(gid)
                continue
            out.append((gid, True))
            self.processed += 1
        self.held = deferred
        return out

    def _flush_ack(self, client: Client, ranges: list[tuple[int, int]]) -> None:
        if not ranges:
            return
        # Each consumer speaks its own interval.  Cumulative mode collapses to
        # one contiguous range (the shape tailing retrieval produces).  Sparse
        # mode sends its disjoint set exactly as finished -- unless it is
        # batching across polls, in which case merging adjacent finished ranges
        # is honest and keeps the message from growing without bound.
        if self.args.ack_mode == "cumulative":
            ack_ranges = self._merge(ranges)
        elif self.args.ack_batch > 1:
            ack_ranges = self._merge(ranges)
        else:
            ack_ranges = list(ranges)
        client.send({"op": "ack", "ranges": [list(r) for r in ack_ranges]})
        reply = client.recv()
        self.ack_msgs += 1
        self.acked += reply.get("acked", 0)
        if self.args.events_file:
            _emit(self.args.events_file, {"event": "ack", "ranges": len(ack_ranges),
                                          "acked": reply.get("acked"),
                                          "committed": reply.get("committed"),
                                          "inflight": reply.get("inflight"),
                                          "range_list": [list(r) for r in ack_ranges]})
        if self.args.verbose:
            print(json.dumps({"event": "ack", "ranges": len(ack_ranges),
                              "acked": reply.get("acked"),
                              "committed": reply.get("committed"),
                              "inflight": reply.get("inflight")}), flush=True)

    @staticmethod
    def _merge(ranges):
        out = []
        for lo, hi in sorted(ranges):
            if out and lo <= out[-1][1]:
                out[-1] = (out[-1][0], max(hi, out[-1][1]))
            else:
                out.append((lo, hi))
        return out

    def summary(self) -> dict:
        return {
            "consumer": self.args.consumer,
            "strategy": self.args.ack_mode,
            "received": self.received,
            "processed": self.processed,
            "acked": self.acked,
            "ack_msgs": self.ack_msgs,
            "failed": len(self.skipped),
            "failed_gids": self.skipped[:32],
            "replayed_gids": len(self.replayed),
            "held": len(self.held),
            "acked_limit_reached": bool(self.args.acked_limit
                                        and self.acked >= self.args.acked_limit),
        }


def _emit(path: str, obj: dict) -> None:
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(obj, separators=(",", ":")) + "\n")


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="dlog-consumer")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--consumer", required=True)
    p.add_argument("--ack-mode", choices=("cumulative", "sparse"), default="cumulative")
    p.add_argument("--ack-batch", type=int, default=1,
                   help="max ranges collected before one ack")
    p.add_argument("--ack-interval", type=float, default=0.0,
                   help="max seconds an ack is held open (0 = do not hold)")
    p.add_argument("--sleep-per-record", type=float, default=0.0)
    p.add_argument("--slow-every", type=int, default=0,
                   help="every Nth record costs --slow-sleep")
    p.add_argument("--slow-sleep", type=float, default=0.0)
    p.add_argument("--fail-first", type=int, default=0,
                   help="never ack the first N gids of this consumer (leaves holes)")
    p.add_argument("--sparse-defer", type=int, default=0,
                   help="hold this many gids back per batch (sparse mode)")
    p.add_argument("--replay", action=argparse.BooleanOptionalAction, default=True,
                   help="refetch unacked gids named in hello (default on)")
    p.add_argument("--replay-only", action="store_true",
                   help="fetch unacked gids, print the replay range, exit")
    p.add_argument("--idle-polls", type=int, default=20)
    p.add_argument("--idle-sleep", type=float, default=0.05)
    p.add_argument("--limit", type=int, default=0, help="stop after N processed records")
    p.add_argument("--acked-limit", type=int, default=0,
                   help="stop after this many gids have been acknowledged")
    p.add_argument("--verbose", action="store_true")
    p.add_argument("--events-file", help="append per-ack events here (JSONL)")
    p.add_argument("--summary-file")
    args = p.parse_args(argv)

    if args.replay_only:
        client = Client(args.host, args.port, args.consumer)
        client.send({"op": "hello", "consumer": args.consumer,
                     "strategy": args.ack_mode})
        hello = client.recv()
        gids = [g for lo, hi in hello.get("replay", []) for g in range(lo, hi)]
        result = {
            "consumer": args.consumer,
            "committed": hello.get("committed"),
            "next_deliver": hello.get("next_deliver"),
            "replay": hello.get("replay", []),
            "replay_count": len(gids),
            "head": hello.get("head"),
        }
        if args.summary_file:
            with open(args.summary_file, "w", encoding="utf-8") as f:
                json.dump(result, f)
        print(json.dumps(result), flush=True)
        client.close()
        return 0

    stop_after = args.limit if args.limit > 0 else None
    cons = Consumer(args)
    try:
        summary = cons.run(stop_after)
    except KeyboardInterrupt:
        summary = cons.summary()
    if args.summary_file:
        with open(args.summary_file, "w", encoding="utf-8") as f:
            json.dump(summary, f)
    print(json.dumps(summary), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
