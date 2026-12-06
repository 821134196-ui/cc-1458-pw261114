# dlog — disk message broker, delivery windows, ack intervals, restart replay

A single-node, disk-backed message broker with two consumers whose processing
times differ by an order of magnitude and who share one acknowledgment channel.
The point of the exercise is the seam between three things that are usually
implemented separately and then disagree: the **delivery window**, the **ack
interval**, and **log reclamation**.  A restart experiment measures exactly what
gets re-delivered when the broker dies mid-flight.

```
src/dlog/
  log.py        append-only segmented log, fsync append, torn-tail repair,
                whole-segment reclamation
  ack.py        ack intervals as prefix + disjoint ranges; coverage queries
  state.py      Broker: per-consumer delivery windows, ack merging, replay plan,
                segment-safety rules for reclamation, durable state
  server.py     JSON/binary line protocol over TCP; producer + admin ops
  consumer.py   a consumer process: cumulative vs sparse acking, ack batching
  workload.py   deterministic mixed record sizes (reproducible reruns)
  matched.py    equal-work ack-policy comparison
  experiment.py restart-replay verification + time-sliced comparison
  harness.py    subprocess lifecycle used by tests and the experiment
tests/
  test_ack.py test_log.py test_broker.py test_integration.py
```

## Running

```bash
python -m unittest discover -s tests -t .      # ~90 s, includes a SIGKILL restart
PYTHONPATH=src python -m dlog.experiment --quick --out artifacts/report.json
PYTHONPATH=src python -m dlog.experiment --out artifacts/report.json   # full
```

`dlog-broker` and `dlog-consumer` console scripts are declared in
`pyproject.toml`; the modules also run directly with `python -m dlog.server`
and `python -m dlog.consumer`.

## The model

**Log.** One append-only file set shared by all consumers.  Gids are dense;
a segment file holds a dense run.  Each append batch is `pwrite` + one `fsync`.
On open the log re-walks records, verifying `gid` density and payload CRC; the
first failure (or short record) is a torn tail and is truncated.  A message is
either fully durable or absent.

**Per consumer.** `next_deliver` (never handed out yet), an `AckSet` (committed
prefix + disjoint acked ranges), and `inflight` (delivered, not acked, bounded by
`--window`).  `poll` returns
`[next_deliver, min(next_deliver+batch, next_deliver + window - inflight, head))`
and persists the new cursor before answering: delivered-but-unacked must be
replayable after a crash.

**Ack intervals.** An ack message carries a list of `[lo, hi)` ranges over gids
the consumer actually finished.  The broker clamps them to `[0, next_deliver)`
and merges them into the consumer's `AckSet`:

* `committed` = the largest `c` with `[0, c)` all acked.
* the remainder is kept as disjoint ranges.

The crucial distinction: `max(acked)` is **not** `committed`.  A consumer may
finish gid 40 while 12 is still in flight; `committed` stays at 12 and 13..40
lives in the range list.  `AckSet.covers(lo, hi)` answers what reclamation
actually asks — "is every gid in this segment acked?" — using the full interval.

**Reclamation.** A segment is deleted only when, for *every* consumer, its gids
are acked (`covers`) **and** below that consumer's `next_deliver`.  The second
condition keeps records a slow consumer has not even been offered from
disappearing; the first is what makes interval ack different from span ack.
`span_hazard_gids` in the report counts the still-unacked gids that a
"reclaim up to the highest acked gid" policy would have destroyed.

**Restart replay.** Durable state is `(next_deliver, AckSet)`.  On restart the
broker replays exactly

```
[committed, next_deliver)  minus  AckSet
```

i.e. every delivered-but-unacked gid, nothing below committed and nothing
undelivered skipped.  `hello` reports these as ranges; the consumer refetches
and acks them, which is what closes the gap.

## Acknowledgment strategies

| mode | consumer behavior | ack shape |
|---|---|---|
| `cumulative` | acks the contiguous prefix it has finished | one range per message |
| `sparse` | defers scattered gids to a later round, acks finished gids | disjoint ranges per message |

`--ack-batch N` is a count of **confirmed gids** collected before one ack
message (with `--ack-interval` as a time cap).  `--ack-batch 1` acks each
delivered batch; larger N is the merge lever.  Batching reduces state writes —
the broker persists once per ack, so fewer acks mean fewer atomic rewrites of
the state file.  The *safe* upper bound on merging is not the ack message
count but the delivery window: reclamation cannot pass an unacked gid no matter
how aggressively acks are batched, and a sparse consumer's `committed` point is
set by its first hole, not its newest completion.

## What the experiment shows (quick profile, this machine)

**Equal work** (`matched`: each consumer acks its first 160 gids; delivery
batch 8; same 400-gid log).  This is the row to read for the merge question:

| policy | acks fast/slow | gids per ack | max ranges | `ack` writes | `committed` |
|---|---|---|---|---|---|
| per-batch (`--ack-batch 1`) | 20 / 20 | 8.0 | 1 | 40 | 160 / 160 |
| merged (`--ack-batch 32`) | 5 / 5 | 32.0 | 1 | 10 | 160 / 160 |
| sparse (`--ack-batch 32`, defer) | 5 / 5 | 33.0 | 8 | 10 | **5 / 5** |

Merging four delivery batches per ack cuts ack messages 4× and state writes
4× with no change in `committed`.  Sparse acking finishes *more* gids than it
needs (165) as 32 disjoint ranges and its `committed` stops at 5, because gid
5 is the first hole.  That is the safe shape — and it costs 64
**span-hazard gids**: a "reclaim up to the highest acked gid" policy would
have deleted 64 records that were never acked, one of which is gid 5.

**Time-sliced** (every policy gets the same wall-clock budget; faster policies
simply do more work, so this table is for throughput, not for cross-policy
ack counts):

| policy | acks fast/slow | acked/ack | max ranges | `span-hazard` |
|---|---|---|---|---|
| per-batch | 35 / 18 | 8.0 | 1 | 0 |
| merged | 9 / 5 | 31.1 | 1 | 0 |
| sparse | 17 / 15 | 11.3 | 12 | 125 |

The slow consumer reaches `committed` 144 while the fast one reaches 800 in
every policy. The per-consumer windows keep the fast consumer flowing; the slow
one only holds back *reclamation* — the watermark stops at 102 (the slow
consumer's fully-acked, fully-delivered prefix) instead of following the fast
consumer up to 800. That is the intended consequence of sharing one ack chain:
correctness is free, retention is the price. The sparse run stops at watermark
1: its `committed` is 3 because gid 3 is a hole, and only segment `[0,1)` (the
one oversized first record) could be dropped. Same rule, sharper consequence —
and 125 span-hazard gids is what an interval-blind policy would have freed.

**Restart** (SIGKILL with both windows open; 4 KiB torn tail appended; recover).
The exact pre-crash figures depend on when the settle timer fires, so these
are from one run; what is asserted is the set equality, not the numbers:

```
head before / after     800 / 800          nothing lost, nothing invented
torn tail               truncated to pre-crash size
fast  committed 240     replay [240,248)    8 gids    expected  8   exact
slow  committed 0       replay 51 gids      51        expected 51   exact
                        [[0,6) [7,8) [11,12) ... [151,160)]
drain (reconnect slow)  replayed 51, acked 691, committed == next_deliver == 800
```

The slow consumer's replay is a list of separate ranges, not one span. A
span-based replay (committed .. highest seen) would have re-sent 160 gids, and
a span-based reclaim would have destroyed the holes.  Both are pinned at the
unit level in `tests/test_broker.py::SparseAckTest::
test_acked_span_does_not_release_hole`.

## Reproducibility

`workload.payload_for(gid, seed)` is a pure function of gid, so a rerun with the
same `--seed` produces byte-identical payloads and the same gids.  The report's
`artifacts` key points at the data directories (state JSON, segment files,
per-consumer event logs, stdout) for the run; pass `--keep` to retain them
deliberately.  Wall-clock timings vary with the machine; everything the
experiment asserts on is in gid space.

## Deliberate simplifications

* One broker, one process, one lock.  No clustering, no replication.
* State is a whole-file atomic rewrite per ack.  That is honest about the
  fsync cost being measured (one durable write per ack) and trivial to audit;
  a production broker would append a journal and compact.
* A consumer that crashes mid-record re-does the record on replay; there is no
  exactly-once contract, only at-least-once with an explicit interval.
* `--fail-first` / `--slow-sleep` are failure/latency simulations for the
  experiment, not part of the protocol.
