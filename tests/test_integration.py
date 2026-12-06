"""End-to-end tests over the real TCP protocol and real consumer processes.

Slower than the unit tests (they spawn subprocesses), but they pin the pieces
the unit tests cannot: the wire protocol, the consumer's ack batching, and an
actual SIGKILL/restart.
"""

import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "..", "src")
sys.path.insert(0, SRC)

from dlog.harness import BrokerProcess, read_events, spawn_consumer, wait_summary  # noqa: E402

ENV = dict(os.environ)
ENV["PYTHONPATH"] = SRC + os.pathsep + ENV.get("PYTHONPATH", "")


def _session(port):
    return socket.create_connection(("127.0.0.1", port), timeout=20)


def _send(sock, obj):
    sock.sendall(json.dumps(obj).encode() + b"\n")


def _recv(sock, rf):
    return json.loads(rf.readline())


class ProtocolTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="dlog-it-")
        self.broker = BrokerProcess(self.dir, window=8, batch=4,
                                    segment_bytes=4096, consumers=["c"]).start()

    def tearDown(self):
        try:
            self.broker.stop()
        finally:
            shutil.rmtree(self.dir, ignore_errors=True)

    def test_hello_poll_ack_cycle(self):
        sock = _session(self.broker.port)
        rf = sock.makefile("rb")
        _send(sock, {"op": "hello", "consumer": "c", "strategy": "cumulative"})
        hello = _recv(sock, rf)
        self.assertTrue(hello["ok"])
        self.assertEqual(hello["replay_count"], 0)

        self.broker.produce([b"a", b"b", b"c"])
        _send(sock, {"op": "poll"})
        msg = _recv(sock, rf)
        self.assertEqual(msg["gids"], [0, 1, 2])
        _send(sock, {"op": "ack", "ranges": [[0, 2], [2, 3]]})
        ack = _recv(sock, rf)
        self.assertEqual(ack["committed"], 3)
        _send(sock, {"op": "bye"})
        sock.close()

    def test_window_is_enforced_over_wire(self):
        sock = _session(self.broker.port)
        rf = sock.makefile("rb")
        _send(sock, {"op": "hello", "consumer": "c"})
        _recv(sock, rf)
        self.broker.produce([b"x"] * 20)
        _send(sock, {"op": "poll"})
        first = _recv(sock, rf)
        self.assertEqual(len(first["gids"]), 4)   # batch=4, window=8
        _send(sock, {"op": "poll"})
        second = _recv(sock, rf)
        self.assertEqual(len(second["gids"]), 4)
        _send(sock, {"op": "poll"})
        self.assertEqual(_recv(sock, rf)["op"], "idle")
        sock.close()


class ConsumerProcessTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="dlog-it-")
        self.broker = BrokerProcess(self.dir, window=64, batch=16,
                                    segment_bytes=8192, consumers=["c"]).start()

    def tearDown(self):
        try:
            self.broker.stop()
        finally:
            shutil.rmtree(self.dir, ignore_errors=True)

    def test_consumer_acks_everything_and_reclaim_runs(self):
        self.broker.produce([b"y" * 256] * 120)
        events = os.path.join(self.dir, "c.events.jsonl")
        summ = os.path.join(self.dir, "c.summary.json")
        proc = spawn_consumer(
            self.broker.port, "c",
            ["--ack-mode", "cumulative", "--ack-batch", "8", "--ack-interval", "0",
             "--idle-polls", "30", "--summary-file", summ],
            events_file=events, out_dir=self.dir)
        summary = wait_summary(summ, proc, timeout=60)
        self.assertIsNotNone(summary)
        self.assertEqual(summary["acked"], 120)
        state = self.broker.state()
        self.assertEqual(state["consumers"]["c"]["committed"], 120)
        rec = self.broker.reclaim()
        self.assertGreater(rec["reclaim_base"], 0)
        self.assertGreater(rec["freed_bytes"], 0)

    def test_merged_ack_has_more_ranges_than_cumulative(self):
        self.broker.produce([b"z" * 256] * 120)
        ev_cum = os.path.join(self.dir, "cum.events.jsonl")
        ev_sp = os.path.join(self.dir, "sparse.events.jsonl")
        p1 = spawn_consumer(self.broker.port, "c", ["--ack-mode", "cumulative"],
                            events_file=ev_cum, out_dir=self.dir)
        p1.wait(timeout=60)
        self.broker.stop()
        # fresh broker for the second consumer
        self.dir2 = tempfile.mkdtemp(prefix="dlog-it-")
        self.broker = BrokerProcess(self.dir2, window=64, batch=16,
                                    segment_bytes=8192, consumers=["c"]).start()
        self.broker.produce([b"z" * 256] * 120)
        p2 = spawn_consumer(self.broker.port, "c",
                            ["--ack-mode", "sparse", "--sparse-defer", "5"],
                            events_file=ev_sp, out_dir=self.dir2)
        p2.wait(timeout=60)
        max_cum = max((e.get("ranges", 0) for e in read_events(ev_cum)), default=0)
        max_sp = max((e.get("ranges", 0) for e in read_events(ev_sp)), default=0)
        self.assertEqual(max_cum, 1)
        self.assertGreater(max_sp, 1)


class RestartTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="dlog-it-")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_kill_restart_replays_delivered_unacked(self):
        broker = BrokerProcess(self.dir, window=16, batch=8,
                               segment_bytes=4096, consumers=["c"]).start()
        broker.produce([b"r" * 100] * 60)
        ev = os.path.join(self.dir, "c.events.jsonl")
        proc = spawn_consumer(
            broker.port, "c",
            ["--ack-mode", "sparse", "--ack-batch", "1", "--sparse-defer", "3",
             "--fail-first", "4"],
            events_file=ev, out_dir=self.dir)
        time.sleep(1.5)
        pre = broker.state()
        acked = []
        for e in read_events(ev):
            if e.get("event") == "ack":
                acked.extend(tuple(r) for r in e.get("range_list", []))
        proc.terminate()
        proc.wait(timeout=10)
        broker.crash()

        # Torn tail.
        last = sorted(f for f in os.listdir(os.path.join(self.dir, "log"))
                      if f.endswith(".seg"))[-1]
        path = os.path.join(self.dir, "log", last)
        size_before = os.path.getsize(path)
        with open(path, "ab") as f:
            f.write(b"\x00" * 64)

        broker.start()
        hello = _hello(broker.port, "c")
        self.assertEqual(broker.state()["head"], pre["head"])

        acked_set = set()
        for lo, hi in acked:
            acked_set.update(range(lo, hi))
        expected = [g for g in range(pre["consumers"]["c"]["committed"],
                                     pre["consumers"]["c"]["next_deliver"])
                    if g not in acked_set]
        got = [g for lo, hi in hello["replay"] for g in range(lo, hi)]
        self.assertEqual(sorted(got), sorted(expected))
        self.assertEqual(os.path.getsize(path), size_before)  # tail truncated
        broker.stop()

    def test_all_acked_nothing_replayed(self):
        broker = BrokerProcess(self.dir, window=32, batch=16,
                               segment_bytes=8192, consumers=["c"]).start()
        broker.produce([b"q" * 200] * 80)
        summ = os.path.join(self.dir, "s.json")
        proc = spawn_consumer(broker.port, "c",
                              ["--ack-batch", "8", "--idle-polls", "30",
                               "--summary-file", summ], out_dir=self.dir)
        wait_summary(summ, proc, timeout=60)
        broker.crash()
        broker.start()
        hello = _hello(broker.port, "c")
        self.assertEqual(hello["replay_count"], 0)
        self.assertEqual(hello["committed"], 80)
        broker.stop()


def _hello(port, name):
    sock = _session(port)
    rf = sock.makefile("rb")
    _send(sock, {"op": "hello", "consumer": name})
    reply = _recv(sock, rf)
    _send(sock, {"op": "bye"})
    sock.close()
    return reply


if __name__ == "__main__":
    unittest.main()
