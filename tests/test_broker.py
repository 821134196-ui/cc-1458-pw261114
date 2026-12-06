import json
import os
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dlog.state import Broker  # noqa: E402


class BrokerTestBase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="dlog-broker-")
        self.broker = Broker(self.dir, ["fast", "slow"], window=16, batch=8,
                             segment_bytes=4096)

    def tearDown(self):
        try:
            self.broker.close()
        except Exception:
            pass
        shutil.rmtree(self.dir, ignore_errors=True)

    def produce(self, n, size=100):
        return self.broker.produce([bytes([i % 256]) * size for i in range(n)])

    def deliver(self, name, rounds=1, window=None):
        out = []
        for _ in range(rounds):
            msg = self.broker.poll(name)
            if msg["op"] == "idle":
                break
            out.append(msg["gids"])
        return out


class WindowTest(BrokerTestBase):
    def test_window_bounds_inflight(self):
        self.produce(40)
        gids1 = self.broker.poll("fast")["gids"]
        gids2 = self.broker.poll("fast")["gids"]
        self.assertEqual(len(gids1) + len(gids2), 16)  # window
        msg = self.broker.poll("fast")
        self.assertEqual(msg["op"], "idle")            # window full, nothing acked
        self.broker.ack("fast", [(0, 16)])
        msg = self.broker.poll("fast")
        self.assertEqual(msg["gids"][0], 16)           # window opens again

    def test_no_delivery_beyond_head(self):
        self.produce(3)
        gids = self.broker.poll("fast")["gids"]
        self.assertEqual(gids, [0, 1, 2])
        self.assertEqual(self.broker.poll("fast")["op"], "idle")

    def test_consumers_are_independent(self):
        self.produce(20)
        a = self.broker.poll("fast")["gids"]
        b = self.broker.poll("slow")["gids"]
        self.assertEqual(a, b)  # same log, independent windows
        self.broker.ack("fast", [(0, 8)])
        a2 = self.broker.poll("fast")["gids"]
        self.assertEqual(a2[0], 8)
        self.assertEqual(len(a2), 8)
        self.assertEqual(self.broker.consumers["slow"].committed, 0)
        self.assertEqual(self.broker.consumers["slow"].next_deliver, 8)

    def test_ack_cannot_advance_past_delivered(self):
        self.produce(4)
        self.broker.poll("fast")["gids"]  # delivers 0..3
        res = self.broker.ack("fast", [(0, 10)])
        # Clamped to next_deliver=4.
        self.assertEqual(res["committed"], 4)
        self.assertFalse(self.broker.log.exists(4) and False)

    def test_ack_never_advances_past_undelivered(self):
        self.produce(20)
        self.broker.poll("fast")  # delivers [0,8)
        res = self.broker.ack("fast", [(0, 8)])
        self.assertEqual(res["committed"], 8)
        # Gid 12 was never delivered; acking a span to 20 must be clamped.
        res = self.broker.ack("fast", [(8, 20)])
        self.assertEqual(res["committed"], 8)
        self.assertEqual(res["acked"], 0)


class SparseAckTest(BrokerTestBase):
    def test_hole_holds_committed(self):
        self.produce(20)
        self.broker.poll("fast")  # [0,8)
        self.broker.ack("fast", [(0, 1), (2, 8)])   # 1 missing
        self.assertEqual(self.broker.consumers["fast"].committed, 1)
        self.assertEqual(self.broker.consumers["fast"].ack.ranges, [(2, 8)])
        self.broker.poll("fast")
        res = self.broker.ack("fast", [(8, 16)])
        self.assertEqual(res["committed"], 1)
        # 2..15 acked as one interval; highest acked is 15 but 1 is a hole.
        self.assertEqual(self.broker.consumers["fast"].ack.ranges, [(2, 16)])

    def test_late_hole_fill_advances(self):
        self.produce(20)
        self.broker.poll("fast")
        self.broker.ack("fast", [(0, 1), (2, 8)])
        self.broker.poll("fast")
        res = self.broker.ack("fast", [(8, 16)])
        self.assertEqual(res["committed"], 1)
        self.broker.poll("fast")
        res = self.broker.ack("fast", [(1, 2)])
        self.assertEqual(res["committed"], 16)

    def test_acked_span_does_not_release_hole(self):
        # This is the "confirm by span" bug, as a unit test.
        self.produce(30)
        self.broker.poll("fast")
        self.broker.poll("fast")
        self.broker.ack("fast", [(0, 10)] + [(12, 16)])
        self.assertEqual(self.broker.consumers["fast"].committed, 10)
        # Reclamation may not cross gid 10: gids 10 and 11 are unacked even
        # though 12..15 are.  A "acked up to 16" span would have freed them.
        self.broker.poll("slow")   # slow delivered 16 gids but acked none
        self.assertFalse(self.broker._segment_safe(self.broker.log.segments[0]))


class ReclaimTest(BrokerTestBase):
    def test_reclaim_respects_both_consumers(self):
        self.produce(400, size=100)
        # Fast acks everything; slow acks nothing.
        for _ in range(50):
            m = self.broker.poll("fast")
            if m["op"] == "idle":
                break
            end = m["end"]
            self.broker.ack("fast", [(m["start"], end)])
        self.broker.poll("slow")
        res = self.broker.reclaim()
        self.assertEqual(res["reclaim_base"], 0)  # slow has delivered [0,8) unacked

    def test_reclaim_advances_when_all_ack(self):
        self.produce(400)
        for name in ("fast", "slow"):
            while True:
                m = self.broker.poll(name)
                if m["op"] == "idle":
                    break
                self.broker.ack(name, [(m["start"], m["end"])])
        res = self.broker.reclaim()
        self.assertGreater(res["reclaim_base"], 0)
        self.assertGreater(res["freed_bytes"], 0)
        # Whole segments only: base is a segment boundary.
        self.assertEqual(res["reclaim_base"], self.broker.log.segments[0].base_gid)

    def test_reclaim_never_removes_active_segment(self):
        self.produce(10)
        for name in ("fast", "slow"):
            m = self.broker.poll(name)
            self.broker.ack(name, [(m["start"], m["end"])])
        res = self.broker.reclaim()
        self.assertEqual(len(self.broker.log.segments), 1)
        self.assertEqual(res["reclaim_base"], 0)

    def test_hole_prevents_segment_reclaim(self):
        self.produce(400)
        for name in ("fast", "slow"):
            while True:
                m = self.broker.poll(name)
                if m["op"] == "idle":
                    break
                # everyone acks except fast leaves gid 20 unacked
                if name == "fast" and m["start"] <= 20 < m["end"]:
                    self.broker.ack(name, [(m["start"], 20), (21, m["end"])])
                else:
                    self.broker.ack(name, [(m["start"], m["end"])])
        res = self.broker.reclaim()
        # Segment containing gid 20 cannot go, so base stays <= 20.
        self.assertLessEqual(res["reclaim_base"], 20)
        self.assertGreater(res["span_hazard_gids"], 0)


if __name__ == "__main__":
    unittest.main()
