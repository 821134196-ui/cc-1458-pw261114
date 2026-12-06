import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dlog.ack import AckSet, merge_ranges  # noqa: E402
from dlog.state import _count_unacked, _to_ranges  # noqa: E402


class MergeRangesTest(unittest.TestCase):
    def test_merges_adjacent_and_overlapping(self):
        self.assertEqual(merge_ranges([(1, 3), (3, 5)]), [(1, 5)])
        self.assertEqual(merge_ranges([(5, 8), (1, 4)]), [(1, 4), (5, 8)])
        self.assertEqual(merge_ranges([(2, 4), (1, 3)]), [(1, 4)])
        self.assertEqual(merge_ranges([]), [])
        self.assertEqual(merge_ranges([(3, 3)]), [])

    def test_to_ranges(self):
        self.assertEqual(_to_ranges([12, 13, 14, 20]), [(12, 15), (20, 21)])
        self.assertEqual(_to_ranges([]), [])


class AckSetTest(unittest.TestCase):
    def test_in_order_advances_committed(self):
        a = AckSet()
        self.assertEqual(a.add(0), 1)
        self.assertEqual(a.add(1), 2)
        self.assertEqual(a.committed, 2)
        self.assertEqual(a.ranges, [])

    def test_gap_above_committed_is_retained(self):
        a = AckSet()
        for g in (0, 1, 2, 4, 5):
            a.add(g)
        # 3 was never acked: committed stops at 3, 4..5 is a range.
        self.assertEqual(a.committed, 3)
        self.assertEqual(a.ranges, [(4, 6)])
        self.assertTrue(a.acked(4))
        self.assertFalse(a.acked(3))
        self.assertEqual(a.first_unacked(), 3)

    def test_hole_does_not_advance_committed(self):
        a = AckSet()
        a.add_ranges([(0, 10), (20, 30)])
        self.assertEqual(a.committed, 10)
        self.assertEqual(a.ranges, [(20, 30)])
        # The highest acked gid is 29, but 10..19 are not acked.
        self.assertFalse(a.covers(10, 30))
        self.assertTrue(a.covers(0, 10))
        self.assertTrue(a.covers(20, 30))

    def test_hole_filled_late_advances_far(self):
        a = AckSet()
        a.add_ranges([(0, 5), (6, 100)])
        self.assertEqual(a.committed, 5)
        a.add(5)
        self.assertEqual(a.committed, 100)
        self.assertEqual(a.ranges, [])

    def test_covers_requires_interval_not_span(self):
        a = AckSet(0, [(0, 3), (3, 4), (5, 6)])
        # (0,6) is not covered even though 0..3 and 5 are; gid 4 is missing.
        self.assertFalse(a.covers(0, 6))
        self.assertTrue(a.covers(0, 4))
        self.assertTrue(a.covers(5, 6))

    def test_acked_gids_intersection(self):
        a = AckSet(4, [(7, 9)])
        self.assertEqual(a.acked_gids(0, 10), [(0, 4), (7, 9)])
        self.assertEqual(a.acked_gids(4, 7), [])
        self.assertEqual(_count_unacked(a, 4, 10), 4)  # 4,5,6,9 unacked

    def test_json_roundtrip(self):
        a = AckSet(3, [(5, 8), (10, 12)])
        b = AckSet.from_json(a.to_json())
        self.assertEqual((b.committed, b.ranges), (3, [(5, 8), (10, 12)]))

    def test_range_add_is_idempotent(self):
        a = AckSet()
        a.add_ranges([(0, 10)])
        a.add_ranges([(0, 10)])
        self.assertEqual(a.committed, 10)
        self.assertEqual(a.ranges, [])

    def test_add_ranges_merges_old_and_new(self):
        # committed 5 means gid 5 itself is still a hole; ranges start at 6.
        a = AckSet(5, [(6, 10)])
        a.add_ranges([(10, 20)])
        self.assertEqual(a.committed, 5)
        self.assertEqual(a.ranges, [(6, 20)])
        a.add(5)
        self.assertEqual(a.committed, 20)
        self.assertEqual(a.ranges, [])


if __name__ == "__main__":
    unittest.main()
