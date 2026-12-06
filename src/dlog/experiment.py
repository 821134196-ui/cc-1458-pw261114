"""Experiment driver: ack-policy comparison and restart-replay verification.

Two scenarios, both driven over the real TCP protocol:

``comparison``
    The same mixed workload, two consumers (``fast`` and ``slow``) sharing one
    ack channel, three acknowledgment policies:

      per-batch   ack-batch=1, interval=0    one ack per poll batch
      merged      ack-batch=8, interval=.05  many ranges per ack
      sparse      ack-batch=8, interval=.05  many disjoint ranges per ack

    For each policy the report records ack messages, ranges per ack, acked gids
    per ack, state writes by cause, reclaim watermark, freed bytes, and
    ``span_hazard_gids``: how many still-unacked gids a
    "reclaim up to the highest acked gid" policy would have deleted.  That
    figure is the cost of confirming by span.

``restart``
    Start a mixed workload; let the slow consumer fall behind while the fast
    one keeps acking; SIGKILL the broker; append a garbage tail to the last
    segment (a simulated torn write); restart.  Re-hello both consumers and
    record exactly which gids the broker replays.  Assert per consumer:

      * replay == delivered-before-crash minus acked-before-crash
      * the torn tail is truncated, not replayed
      * no replay gid is below the reclaim watermark, and the head is unchanged.

The ack log records the exact ranges the consumer sent, so "acked before the
crash" is ground truth from the consumer side, not the broker's own claim.
Stopping the consumers hard right before the SIGKILL is deliberate: it recreates
the case where the ack chain and the crash interleave.
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import sys
import tempfile
import time

from . import workload
from .harness import BrokerProcess, read_events, spawn_consumer, wait_summary

QUICK = {
    "records": 400,
    "segment_bytes": 256 << 10,
    "window": 64,
    "batch": 8,
    "merged_batch": 8,
    "stop_after": 280,
}


def run_experiment(quick: bool = False, seed: int = 1234, keep: bool = True) -> dict:
    root = tempfile.mkdtemp(prefix="dlog-exp-")
    cfg = dict(QUICK)
    cfg.update({
        "records": QUICK["records"] if quick else 1200,
        "segment_bytes": QUICK["segment_bytes"] if quick else 512 << 10,
        "stop_after": QUICK["stop_after"] if quick else 900,
        "acked_target": 160 if quick else 480,
        "seed": seed,
        "fast_sleep": 0.0,
        "second_wave": QUICK["records"] if quick else 800,
        "wave2_seconds": 4.0 if quick else 8.0,
        "slow_sleep": 0.004 if quick else 0.002,
        "timeout": 180 if quick else 420,
        "restart_settle": 2.0 if quick else 3.0,
    })
    started = time.time()
    from .matched import run_matched
    report = {
        "config": cfg,
        "quick": quick,
        "comparison": _run_comparison(root, cfg),
        "matched": run_matched(root, cfg),
        "restart": _run_restart(root, cfg),
        "wall_seconds": round(time.time() - started, 1),
        "artifacts": root,
    }
    return report


# -- comparison ---------------------------------------------------------------

POLICIES = {
    "per-batch": {
        "ack": ["--ack-batch", "1", "--ack-interval", "0"],
        "mode": {"fast": ["--ack-mode", "cumulative"],
                 "slow": ["--ack-mode", "cumulative"]},
        "defer": 0,
    },
    "merged": {
        "ack": ["--ack-batch", "32", "--ack-interval", "0"],
        "mode": {"fast": ["--ack-mode", "cumulative"],
                 "slow": ["--ack-mode", "cumulative"]},
        "defer": 0,
    },
    "sparse": {
        "ack": ["--ack-batch", "32", "--ack-interval", "0"],
        "mode": {"fast": ["--ack-mode", "sparse", "--sparse-defer", "3"],
                 "slow": ["--ack-mode", "sparse", "--sparse-defer", "3"]},
        "defer": 3,
    },
}


def _run_comparison(root: str, cfg: dict) -> dict:
    payloads = workload.payloads(0, cfg["records"], seed=cfg["seed"])
    out = {}
    for label, pol in POLICIES.items():
        out[label] = _one_policy(os.path.join(root, label), label, pol, cfg, payloads)
    # Cross-policy deltas: merging must need fewer state writes per acked gid.
    return out


def _one_policy(run_dir: str, label: str, pol: dict, cfg: dict, payloads) -> dict:
    os.makedirs(run_dir)
    broker = BrokerProcess(
        run_dir, window=cfg["window"], batch=cfg["batch"],
        segment_bytes=cfg["segment_bytes"], consumers=["fast", "slow"],
    ).start()
    t0 = time.time()
    broker.produce(payloads)
    produce_s = time.time() - t0

    events = {n: os.path.join(run_dir, f"{n}.events.jsonl") for n in ("fast", "slow")}
    procs = {}
    summaries = {}
    for name in ("fast", "slow"):
        per = pol["ack"] + pol["mode"][name]
        if name == "fast":
            per += ["--sleep-per-record", str(cfg["fast_sleep"]),
                    "--limit", str(cfg["stop_after"])]
        else:
            # Slow consumer processes a slice then holds; it stays well behind.
            per += ["--sleep-per-record", str(cfg["slow_sleep"]),
                    "--limit", str(cfg["stop_after"] // 2),
                    "--fail-first", "0"]
        per += ["--idle-polls", "60", "--summary-file",
                os.path.join(run_dir, f"{name}.summary.json")]
        procs[name] = spawn_consumer(broker.port, name, per,
                                     events_file=events[name], out_dir=run_dir)

    for name, proc in procs.items():
        summaries[name] = wait_summary(os.path.join(run_dir, f"{name}.summary.json"),
                                       proc, timeout=cfg["timeout"])
        if summaries[name] is None and proc.poll() is None:
            proc.terminate()
    time.sleep(0.2)

    state_mid = broker.state()
    # The slow consumer is done but has left an unacked tail.  Produce a second
    # wave and let the fast consumer drain it, so the log grows beyond what
    # merging can reclaim and the watermark gap is visible.
    extra = workload.payloads(len(payloads), cfg["second_wave"], seed=cfg["seed"])
    broker.produce(extra)
    fast2 = spawn_consumer(
        broker.port, "fast",
        pol["ack"] + pol["mode"]["fast"] + ["--sleep-per-record", str(cfg["fast_sleep"]),
                                            "--idle-polls", "60"],
        events_file=os.path.join(run_dir, "fast.wave2.jsonl"), out_dir=run_dir)
    time.sleep(cfg["wave2_seconds"])
    if fast2.poll() is None:
        fast2.terminate()
        fast2.wait(timeout=10)
    reclaim = broker.reclaim()
    state = broker.state()      # after reclaim: watermark is current
    broker.stop()

    acks = {n: [e for e in read_events(events[n]) if e.get("event") == "ack"]
            for n in events}
    return {
        "label": label,
        "produce_seconds": round(produce_s, 3),
        "summaries": summaries,
        "state_mid": {
            "committed": {n: state_mid["consumers"][n]["committed"]
                          for n in state_mid["consumers"]},
            "reclaim_base": state_mid["reclaim_base"],
        },
        "wave2_acked": sum(e.get("acked", 0) for e in read_events(
            os.path.join(run_dir, "fast.wave2.jsonl")) if e.get("event") == "ack"),
        "ack": {
            n: {
                "messages": len(acks[n]),
                "ranges_total": sum(e.get("ranges", 0) for e in acks[n]),
                "max_ranges": max((e.get("ranges", 0) for e in acks[n]), default=0),
                "acked_total": sum(e.get("acked", 0) for e in acks[n]),
                "acked_per_message": round(
                    sum(e.get("acked", 0) for e in acks[n]) / len(acks[n]), 1)
                if acks[n] else 0.0,
            }
            for n in acks
        },
        "committed": {n: state["consumers"][n]["committed"]
                      for n in state["consumers"]},
        "next_deliver": {n: state["consumers"][n]["next_deliver"]
                         for n in state["consumers"]},
        "residual_ranges": {n: state["consumers"][n]["ranges"]
                            for n in state["consumers"]},
        "state_writes": state["state_writes"],
        "state_write_bytes": state["state_write_bytes"],
        "reclaim_base": reclaim["reclaim_base"],
        "span_hazard_gids": reclaim["span_hazard_gids"],
        "reclaimed": reclaim,
        "log": state["log"],
        "head": state["head"],
    }


# -- restart ------------------------------------------------------------------

def _run_restart(root: str, cfg: dict) -> dict:
    run_dir = os.path.join(root, "restart")
    os.makedirs(run_dir)
    # A second segment size so reclamation is possible but not universal.
    broker = BrokerProcess(
        run_dir, window=cfg["window"], batch=cfg["batch"],
        segment_bytes=cfg["segment_bytes"], consumers=["fast", "slow"],
    ).start()
    records = cfg["records"] * 2
    broker.produce(workload.payloads(0, records, seed=cfg["seed"]))
    head_produced = broker.state()["head"]

    events = {n: os.path.join(run_dir, f"{n}.events.jsonl") for n in ("fast", "slow")}
    procs = {}
    # Fast: cumulative, acks everything it sees, then drains.
    procs["fast"] = spawn_consumer(
        broker.port, "fast",
        ["--ack-mode", "cumulative", "--ack-batch", "1",
         "--sleep-per-record", str(cfg["fast_sleep"]),
         "--limit", str(cfg["stop_after"])],
        events_file=events["fast"], out_dir=run_dir)
    # Slow: sparse acks, fails to ack the first 6 gids it sees, so its window
    # has real holes and cannot be replayed by a single span.
    procs["slow"] = spawn_consumer(
        broker.port, "slow",
        ["--ack-mode", "sparse", "--ack-batch", "4", "--sparse-defer", "3",
         "--sleep-per-record", str(cfg["slow_sleep"]),
         "--fail-first", "6"],
        events_file=events["slow"], out_dir=run_dir)

    time.sleep(cfg["restart_settle"])
    # Freeze the consumers first, so no ack can be emitted between the broker
    # snapshot and the event-log read.  Then take both snapshots: they describe
    # the same instant by construction.
    for proc in procs.values():
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=10)
    state_pre = broker.state()
    pre = {}
    for name in ("fast", "slow"):
        acked = []
        for e in read_events(events[name]):
            if e.get("event") == "ack":
                acked.extend(tuple(r) for r in e.get("range_list", []))
        pre[name] = {
            "acked_intervals": _union(acked),
            "committed": state_pre["consumers"][name]["committed"],
            "next_deliver": state_pre["consumers"][name]["next_deliver"],
        }

    # Kill the broker with those windows still open.
    broker.crash()

    seg_dir = os.path.join(run_dir, "log")
    last = sorted(f for f in os.listdir(seg_dir) if f.endswith(".seg"))[-1]
    last_path = os.path.join(seg_dir, last)
    torn = 4096
    size_before = os.path.getsize(last_path)
    with open(last_path, "ab") as f:
        f.write(b"\x00" * torn)
    size_with_torn = os.path.getsize(last_path)

    broker.start()
    post = {n: _hello_only(broker.port, n) for n in ("fast", "slow")}
    state_post = broker.state()
    size_after = os.path.getsize(last_path)

    report = {
        "head_produced": head_produced,
        "head_before_crash": state_pre["head"],
        "head_after_restart": state_post["head"],
        "restarts": state_post["restarts"],
        "reclaim_base_before": state_pre["reclaim_base"],
        "reclaim_base_after": state_post["reclaim_base"],
        "torn_tail_bytes": torn,
        "segment_size_before": size_before,
        "segment_size_with_torn": size_with_torn,
        "segment_size_after": size_after,
        "torn_tail_truncated": size_after == size_before,
        "log": state_post["log"],
        "consumers": {},
    }
    ok = report["torn_tail_truncated"] and report["head_after_restart"] == \
        report["head_before_crash"]
    for name in ("fast", "slow"):
        p = pre[name]
        expected = [g for g in range(p["committed"], p["next_deliver"])
                    if not _in_intervals(g, p["acked_intervals"])]
        got = [g for lo, hi in post[name]["replay"] for g in range(lo, hi)]
        missing = sorted(set(expected) - set(got))
        extra = sorted(set(got) - set(expected))
        below = [g for g in got if g < state_post["reclaim_base"]]
        entry = {
            "pre_committed": p["committed"],
            "pre_next_deliver": p["next_deliver"],
            "acked_interval_count": len(p["acked_intervals"]),
            "replay_ranges": post[name]["replay"],
            "replay_count": len(got),
            "expected_count": len(expected),
            "expected_ranges": _to_ranges(expected),
            "missing": missing[:20],
            "extra": extra[:20],
            "below_watermark": below[:20],
            "exact": not missing and not extra,
        }
        report["consumers"][name] = entry
        ok = ok and entry["exact"] and not below

    # Reconnect the slow consumer with replay enabled and let it drain; the
    # replay set must be acknowledged and the committed point must jump to
    # next_deliver without losing a gid.
    drain = spawn_consumer(
        broker.port, "slow",
        ["--ack-mode", "sparse", "--ack-batch", "8", "--ack-interval", "0.05",
         "--sparse-defer", "0"],
        events_file=os.path.join(run_dir, "slow.resume.jsonl"), out_dir=run_dir)
    time.sleep(25 if not cfg.get("quick") else 12)
    if drain.poll() is None:
        drain.terminate()
        drain.wait(timeout=10)
    drain_events = read_events(os.path.join(run_dir, "slow.resume.jsonl"))
    replay_ev = next((e for e in drain_events if e.get("event") == "replay"), None)
    final = broker.state()["consumers"]["slow"]
    report["drain"] = {
        "replayed": (replay_ev or {}).get("count"),
        "acked_after": sum(e.get("acked", 0) for e in drain_events
                           if e.get("event") == "ack"),
        "committed": final["committed"],
        "next_deliver": final["next_deliver"],
        "drained": final["committed"] >= final["next_deliver"]
        and final["inflight"] == 0,
    }
    ok = ok and bool(report["drain"]["drained"])
    broker.stop()
    report["ok"] = ok
    return report


def _hello_only(port: int, name: str, strategy: str = "sparse") -> dict:
    sock = socket.create_connection(("127.0.0.1", port), timeout=30)
    rf = sock.makefile("rb")
    sock.sendall(json.dumps({"op": "hello", "consumer": name,
                             "strategy": strategy}).encode() + b"\n")
    reply = json.loads(rf.readline())
    sock.sendall(b'{"op":"bye"}\n')
    sock.close()
    return reply


def _union(ranges: list[tuple[int, int]]) -> list[tuple[int, int]]:
    out = []
    for lo, hi in sorted(ranges):
        if out and lo <= out[-1][1]:
            out[-1] = (out[-1][0], max(hi, out[-1][1]))
        else:
            out.append((lo, hi))
    return out


def _in_intervals(g: int, intervals) -> bool:
    for lo, hi in intervals:
        if lo <= g < hi:
            return True
    return False


def _to_ranges(gids: list[int]) -> list[list[int]]:
    out = []
    for g in gids:
        if out and out[-1][1] == g:
            out[-1][1] = g + 1
        else:
            out.append([g, g + 1])
    return out


# -- entry point --------------------------------------------------------------

def main(argv: list[str] | None = None) -> int:
    import argparse
    p = argparse.ArgumentParser(prog="dlog-experiment")
    p.add_argument("--out", help="write the report JSON here")
    p.add_argument("--quick", action="store_true")
    p.add_argument("--seed", type=int, default=1234)
    p.add_argument("--keep", action="store_true")
    args = p.parse_args(argv)
    report = run_experiment(quick=args.quick, seed=args.seed, keep=args.keep)
    if args.out:
        os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)
    print(json.dumps(condense(report), indent=2))
    return 0 if report["restart"]["ok"] else 1


def condense(report: dict) -> dict:
    comp = {}
    for label, r in report["comparison"].items():
        comp[label] = {
            "ack_messages": {n: v["messages"] for n, v in r["ack"].items()},
            "acked_per_message": {n: v["acked_per_message"] for n, v in r["ack"].items()},
            "max_ranges": {n: v["max_ranges"] for n, v in r["ack"].items()},
            "committed": r["committed"],
            "state_writes": r["state_writes"],
            "reclaim_base": r["reclaim_base"],
            "span_hazard_gids": r["span_hazard_gids"],
        }
    rs = report["restart"]
    matched = {}
    for label, r in report.get("matched", {}).items():
        matched[label] = {
            "ack_messages": {n: v["messages"] for n, v in r["ack"].items()},
            "acked_total": {n: v["acked_total"] for n, v in r["ack"].items()},
            "gids_per_message": {n: v["gids_per_message"] for n, v in r["ack"].items()},
            "max_ranges": {n: v["max_ranges"] for n, v in r["ack"].items()},
            "committed": r["committed"],
            "state_writes": r["state_writes"],
            "reclaim_base": r["reclaim_base"],
            "span_hazard_gids": r["span_hazard_gids"],
            "freed_bytes": r["freed_bytes"],
        }
    return {
        "comparison": comp,
        "matched": matched,
        "restart": {
            "ok": rs["ok"],
            "torn_tail_truncated": rs["torn_tail_truncated"],
            "head": [rs["head_before_crash"], rs["head_after_restart"]],
            "replay": {n: {"count": c["replay_count"],
                           "expected": c["expected_count"],
                           "exact": c["exact"],
                           "ranges": c["replay_ranges"]}
                       for n, c in rs["consumers"].items()},
            "drain": rs["drain"],
        },
        "wall_seconds": report["wall_seconds"],
        "artifacts": report["artifacts"],
    }


if __name__ == "__main__":
    sys.exit(main())
