"""Same policies, but measured for *the same amount of acked work*.

The first comparison (``experiment._run_comparison``) uses a time slice, so
faster policies simply do more work and the ack-message counts are not
comparable.  Here every policy acks exactly the first K gids per consumer, so:

* ack messages / K          -- protocol cost per unit of work
* state writes / K          -- disk cost of merging (the point of batching)
* committed and reclaim base -- safety (must never differ by correctness, only
                               by policy shape)

The slow consumer is made *slower in CPU terms* (more per-record sleep), not
by failing records, so it genuinely lags the shared head.  The fast one acks
the whole prefix, so the only thing holding the watermark back is the slow
consumer's lag -- exactly the situation in the task statement.
"""

from __future__ import annotations

import json
import os
import time

from . import workload
from .harness import BrokerProcess, read_events, spawn_consumer, wait_summary

# runs in ~1-2 min; every consumer acks exactly `acked_target` gids.
POLICIES = {
    "per-batch": (["--ack-batch", "1", "--ack-interval", "0"],
                   {"fast": ["--ack-mode", "cumulative"],
                    "slow": ["--ack-mode", "cumulative"]}),
    "merged": (["--ack-batch", "32", "--ack-interval", "0"],
               {"fast": ["--ack-mode", "cumulative"],
                "slow": ["--ack-mode", "cumulative"]}),
    "sparse": (["--ack-batch", "32", "--ack-interval", "0"],
               {"fast": ["--ack-mode", "sparse", "--sparse-defer", "5"],
                "slow": ["--ack-mode", "sparse", "--sparse-defer", "5"]}),
}


def run_matched(root: str, cfg: dict) -> dict:
    records = cfg["records"]
    payloads = workload.payloads(0, records, seed=cfg["seed"])
    out = {}
    for label, (ack_args, mode_args) in POLICIES.items():
        run_dir = os.path.join(root, f"matched-{label}")
        os.makedirs(run_dir, exist_ok=True)
        broker = BrokerProcess(
            run_dir, window=cfg["window"], batch=cfg["batch"],
            segment_bytes=cfg["segment_bytes"], consumers=["fast", "slow"],
        ).start()
        broker.produce(payloads)
        target = cfg["acked_target"]
        events = {n: os.path.join(run_dir, f"{n}.events.jsonl") for n in ("fast", "slow")}
        procs = {}
        for name in ("fast", "slow"):
            sleep = cfg["fast_sleep"] if name == "fast" else cfg["slow_sleep"]
            summ = os.path.join(run_dir, f"{name}.summary.json")
            procs[name] = spawn_consumer(
                broker.port, name,
                ack_args + mode_args[name] + [
                    "--sleep-per-record", str(sleep),
                    "--acked-limit", str(target),
                    "--idle-polls", "60",
                    "--summary-file", summ],
                events_file=events[name], out_dir=run_dir)
        summaries = {}
        for name, proc in procs.items():
            summaries[name] = wait_summary(
                os.path.join(run_dir, f"{name}.summary.json"), proc,
                timeout=cfg["timeout"])
            if summaries[name] is None and proc.poll() is None:
                proc.terminate()
        reclaim = broker.reclaim()
        state = broker.state()      # after reclaim: watermark is current
        broker.stop()
        acks = {n: [e for e in read_events(events[n]) if e.get("event") == "ack"]
                for n in events}
        total_acked = {n: sum(e.get("acked", 0) for e in acks[n]) for n in acks}
        writes = state["state_writes"]
        out[label] = {
            "ack_args": ack_args + mode_args["fast"],
            "summaries": summaries,
            "ack": {n: {
                "messages": len(acks[n]),
                "acked_total": total_acked[n],
                "gids_per_message": round(total_acked[n] / len(acks[n]), 1)
                if acks[n] else 0.0,
                "max_ranges": max((e.get("ranges", 0) for e in acks[n]), default=0),
                "total_ranges": sum(e.get("ranges", 0) for e in acks[n]),
            } for n in acks},
            "committed": {n: state["consumers"][n]["committed"]
                          for n in state["consumers"]},
            "ranges": {n: state["consumers"][n]["ranges"]
                       for n in state["consumers"]},
            "state_writes": writes,
            "state_writes_per_100_acked": {
                "fast": round(writes.get("ack", 0) / max(total_acked["fast"], 1) * 100, 2),
                "slow": round(writes.get("ack", 0) / max(total_acked["slow"], 1) * 100, 2),
            },
            "reclaim_base": reclaim["reclaim_base"],
            "span_hazard_gids": reclaim["span_hazard_gids"],
            "freed_bytes": reclaim["freed_bytes"],
            "log": state["log"],
            "head": state["head"],
        }
    return out
