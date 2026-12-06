import os
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dlog.log import HEADER, HEADER_SIZE, Log, LogError  # noqa: E402


class LogTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="dlog-test-")
        self.log = Log(os.path.join(self.dir, "log"), segment_bytes=4096)

    def tearDown(self):
        try:
            self.log.close()
        except Exception:
            pass
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_append_and_read(self):
        gids = self.log.append_batch([b"a" * 100, b"b" * 50, b"c"])
        self.assertEqual(gids, [0, 1, 2])
        self.assertEqual(self.log.read(0), b"a" * 100)
        self.assertEqual(self.log.read(2), b"c")
        self.assertEqual(self.log.next_gid, 3)

    def test_rotation_and_reopen(self):
        payloads = [b"x" * 200 for _ in range(40)]  # ~8.6 KiB, several segments
        self.log.append_batch(payloads)
        self.assertGreater(len(self.log.segments), 1)
        self.log.close()
        log2 = Log(os.path.join(self.dir, "log"), segment_bytes=4096)
        self.assertEqual(log2.next_gid, 40)
        self.assertEqual(log2.read(39), b"x" * 200)
        self.assertEqual(len(log2.segments), len(self.log.segments))
        log2.close()

    def test_torn_tail_is_truncated(self):
        self.log.append_batch([b"one", b"two"])
        self.log.close()
        path = self.log.segments[-1].path
        # Append garbage that looks like a partial record.
        with open(path, "ab") as f:
            f.write(HEADER.pack(999, 0, 99) + b"partial")
        log2 = Log(os.path.join(self.dir, "log"), segment_bytes=4096)
        self.assertEqual(log2.next_gid, 2)
        self.assertEqual(log2.read(1), b"two")
        self.assertEqual(os.path.getsize(path), log2.segments[-1].size)
        log2.close()

    def test_corrupt_payload_stops_scan(self):
        self.log.append_batch([b"aaa", b"bbb", b"ccc"])
        self.log.close()
        path = self.log.segments[0].path
        r1 = HEADER_SIZE + 3          # record 1's payload starts here
        with open(path, "r+b") as f:
            f.seek(r1 + 2)            # clobber a payload byte of record 1
            f.write(b"X")
        log2 = Log(os.path.join(self.dir, "log"), segment_bytes=4096)
        self.assertEqual(log2.next_gid, 1)   # stop before the bad record
        self.assertEqual(log2.read(0), b"aaa")
        log2.close()

    def test_reclaim_deletes_whole_segments(self):
        payloads = [b"y" * 200 for _ in range(40)]
        self.log.append_batch(payloads)
        nseg = len(self.log.segments)
        freed = self.log.reclaim(35)
        self.assertGreater(freed, 0)
        self.assertGreaterEqual(self.log.reclaim_base, 1)
        self.assertLess(len(self.log.segments), nseg)
        # Everything still readable is contiguous after the watermark.
        base = self.log.reclaim_base
        for gid in range(base, 40):
            self.assertTrue(self.log.exists(gid))
        self.assertFalse(self.log.exists(base - 1))
        self.log.close()

    def test_reclaim_keeps_active_segment(self):
        self.log.append_batch([b"z" * 200])
        freed = self.log.reclaim(10_000)
        self.assertEqual(freed, 0)
        self.assertEqual(len(self.log.segments), 1)
        self.assertEqual(self.log.read(0), b"z" * 200)
        self.log.close()

    def test_reopen_after_reclaim(self):
        self.log.append_batch([b"y" * 200 for _ in range(40)])
        self.log.reclaim(30)
        base = self.log.reclaim_base
        self.log.close()
        log2 = Log(os.path.join(self.dir, "log"), segment_bytes=4096)
        self.assertEqual(log2.reclaim_base, base)
        self.assertEqual(log2.reclaim_base, log2.segments[0].base_gid)
        self.assertTrue(log2.exists(base))
        log2.close()

    def test_read_many_missing(self):
        self.log.append_batch([b"p", b"q"])
        self.log.close()
        log2 = Log(os.path.join(self.dir, "log"), segment_bytes=4096)
        from dlog.log import _MISSING
        out = log2.read_many([0, 1, 5])
        self.assertEqual(out[0], b"p")
        self.assertIs(out[5], _MISSING)
        log2.close()

    def test_large_payload_rejected(self):
        with self.assertRaises(LogError):
            self.log.append(b"x" * (2 << 20))


if __name__ == "__main__":
    unittest.main()
