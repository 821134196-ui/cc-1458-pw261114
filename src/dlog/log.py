"""Disk-backed segment log with a rebuild-on-open index and whole-segment reclamation.

File format
-----------
A log is a directory of files named ``<base_gid:012d>.seg``.  Each file holds a
dense run of records starting at ``base_gid``.  A record is::

    struct <IIq  (uint32 payload_len, uint32 crc32(payload), int64 gid)
    payload[payload_len]

Gid assignment is dense across the whole log, so on open the scan only has to
verify that each record's gid equals the next expected gid and that the payload
crc matches.  The first record that fails either check (or runs past EOF) marks
a torn tail; that record and everything after it is truncated.  A message is
therefore either fully durable and readable, or absent -- never half-written.

Appends are ``pwrite`` + ``fsync`` on the active segment's open fd.  Rotation
creates a new file, fsyncs the directory, and only then writes into it, so the
directory entry cannot be lost while records inside it are durable.

Reclamation deletes whole segments only.  It never punches holes in a live
segment, so a reclaimed log always has the shape: gids ``[reclaim_base, head)``
are present, everything below ``reclaim_base`` is physically gone.  The broker
persists consumers' committed prefixes separately; it must never let
``reclaim_base`` exceed the minimum committed prefix over live consumers.
"""

from __future__ import annotations

import os
import struct
import threading
import zlib
from dataclasses import dataclass

HEADER = struct.Struct("<IIq")
HEADER_SIZE = HEADER.size
MAX_PAYLOAD = 1 << 20
_MISSING = object()


class LogError(Exception):
    pass


def _crc(payload: bytes) -> int:
    return zlib.crc32(payload) & 0xFFFFFFFF


def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _read_range(path: str, offset: int, length: int) -> bytes | None:
    try:
        with open(path, "rb") as f:
            f.seek(offset)
            return f.read(length)
    except FileNotFoundError:
        return None


@dataclass
class Segment:
    base_gid: int
    end_gid: int      # inclusive; base_gid - 1 when empty
    path: str
    size: int = 0     # bytes on disk

    @property
    def name(self) -> str:
        return os.path.basename(self.path)

    @property
    def nrecords(self) -> int:
        return self.end_gid - self.base_gid + 1


@dataclass
class Entry:
    gid: int
    segment: str
    offset: int
    length: int  # payload length


class Log:
    def __init__(self, directory: str, *, segment_bytes: int = 4 << 20):
        if segment_bytes < HEADER_SIZE * 4:
            raise ValueError("segment_bytes too small")
        # A record is allowed to exceed the segment target (a segment always
        # accepts at least one record); the target only decides *where*
        # rotation happens.
        self.dir = directory
        self.segment_bytes = segment_bytes
        os.makedirs(directory, exist_ok=True)
        self._lock = threading.RLock()
        self.segments: list[Segment] = []
        self.index: dict[int, Entry] = {}
        self.next_gid = 0
        self.reclaim_base = 0
        self._active: Segment | None = None
        self._fd: int | None = None
        self._next_offset = 0
        self._scan()
        with self._lock:
            self._reclaim_base_from_disk()

    # ------------------------------------------------------------------ open

    def _scan(self) -> None:
        files = []
        for name in os.listdir(self.dir):
            if name.endswith(".seg") and name[:-4].isdigit():
                files.append((int(name[:-4]), os.path.join(self.dir, name)))
        files.sort()

        # Gids are dense within the retained log, but the log may have been
        # reclaimed: the lowest surviving file defines the reclaim watermark
        # and the scan starts there.
        expected = files[0][0] if files else 0
        kept: list[Segment] = []
        for base, path in files:
            if base != expected:
                # A segment that does not continue the dense run can only be a
                # leftover of a crash during rotation (or a stray file).  It is
                # either empty or overlaps a segment we already accepted.
                self._unlink(path)
                continue

            with open(path, "rb") as f:
                data = f.read()
            pos = 0
            last_gid = base - 1
            while pos + HEADER_SIZE <= len(data):
                plen, crc, gid = HEADER.unpack_from(data, pos)
                total = HEADER_SIZE + plen
                if (
                    gid != expected
                    or plen > MAX_PAYLOAD
                    or pos + total > len(data)
                    or _crc(data[pos + HEADER_SIZE : pos + total]) != crc
                ):
                    break
                self.index[gid] = Entry(gid, os.path.basename(path), pos, plen)
                expected += 1
                last_gid = gid
                pos += total
            if pos != len(data):
                # Torn tail: keep the durable prefix.
                with open(path, "r+b") as f:
                    f.truncate(pos)
                    f.flush()
                    os.fsync(f.fileno())
            if pos == 0 and len(kept) == 0:
                # An empty first file is a crash leftover; a fresh log will
                # recreate it lazily on the first append.
                self._unlink(path)
                continue
            if pos == 0:
                # Empty tail file from a crash mid-rotation; drop it.  A future
                # append will rotate again from the same gid.
                self._unlink(path)
                continue
            kept.append(Segment(base_gid=base, end_gid=last_gid, path=path, size=pos))

        self.segments = kept
        self.next_gid = expected

    def _unlink(self, path: str) -> None:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass

    def _reclaim_base_from_disk(self) -> None:
        self.reclaim_base = self.segments[0].base_gid if self.segments else 0

    # -------------------------------------------------------------- lifecycle

    def close(self) -> None:
        with self._lock:
            self._close_fd()

    def _close_fd(self) -> None:
        if self._fd is not None:
            try:
                os.fsync(self._fd)
            finally:
                os.close(self._fd)
                self._fd = None

    def _activate(self, seg: Segment) -> None:
        self._close_fd()
        self._fd = os.open(seg.path, os.O_RDWR)
        self._next_offset = seg.size

    def _rotate(self) -> Segment:
        self._close_fd()
        _fsync_dir(self.dir)
        base = self.next_gid
        path = os.path.join(self.dir, f"{base:012d}.seg")
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o644)
        os.close(fd)
        _fsync_dir(self.dir)  # name is durable before any record is written
        seg = Segment(base_gid=base, end_gid=base - 1, path=path, size=0)
        self.segments.append(seg)
        self._active = seg
        self._activate(seg)
        return seg

    # ---------------------------------------------------------------- append

    def append(self, payload: bytes) -> int:
        return self.append_batch([payload])[0]

    def append_batch(self, payloads: list[bytes]) -> list[int]:
        """Append records; one fsync per segment touched, one batch = one commit."""
        if not payloads:
            return []
        for p in payloads:
            if len(p) > MAX_PAYLOAD:
                raise LogError("payload too large")
        with self._lock:
            gids = list(range(self.next_gid, self.next_gid + len(payloads)))
            i = 0
            while i < len(payloads):
                if self._active is None or (
                    self._next_offset > 0
                    and self._next_offset + HEADER_SIZE + len(payloads[i]) > self.segment_bytes
                ):
                    self._rotate()
                # Fill the active segment with as many records as fit.
                chunk = self._next_offset
                buf = []
                start = i
                while i < len(payloads):
                    rec = HEADER.pack(len(payloads[i]), _crc(payloads[i]), gids[i]) + payloads[i]
                    if chunk + len(rec) > self.segment_bytes and chunk > 0:
                        break
                    buf.append(rec)
                    chunk += len(rec)
                    i += 1
                data = b"".join(buf)
                os.pwrite(self._fd, data, self._next_offset)
                os.fsync(self._fd)
                for j, rec in enumerate(buf):
                    gid = gids[start + j]
                    self.index[gid] = Entry(
                        gid, self._active.name, self._next_offset, len(payloads[start + j])
                    )
                    self._next_offset += len(rec)
                self._active.size = self._next_offset
                self._active.end_gid = gids[i - 1]
                self.next_gid = gids[i - 1] + 1
            return gids

    # ------------------------------------------------------------------ read

    def read(self, gid: int) -> bytes:
        with self._lock:
            entry = self.index.get(gid)
            if entry is None:
                raise LogError(f"gid {gid} is not readable")
            path = os.path.join(self.dir, entry.segment)
        buf = _read_range(path, entry.offset, HEADER_SIZE + entry.length)
        if buf is None:
            raise LogError(f"segment for gid {gid} vanished")
        plen, crc, got = HEADER.unpack_from(buf, 0)
        payload = buf[HEADER_SIZE:]
        if got != gid or plen != entry.length or _crc(payload) != crc:
            raise LogError(f"corrupt record at gid {gid}")
        return payload

    def read_many(self, gids) -> dict[int, bytes | object]:
        """Read gids; values are payload bytes or ``_MISSING``."""
        out: dict[int, bytes | object] = {}
        todo: dict[str, list[Entry]] = {}
        with self._lock:
            for gid in gids:
                e = self.index.get(gid)
                if e is None:
                    out[gid] = _MISSING
                else:
                    todo.setdefault(e.segment, []).append(e)
        for name, entries in todo.items():
            path = os.path.join(self.dir, name)
            # Open once per segment; reads are seek+read, no lock held.
            try:
                f = open(path, "rb")
            except FileNotFoundError:
                for e in entries:
                    out[e.gid] = _MISSING
                continue
            with f:
                for e in entries:
                    f.seek(e.offset)
                    buf = f.read(HEADER_SIZE + e.length)
                    if len(buf) != HEADER_SIZE + e.length:
                        out[e.gid] = _MISSING
                        continue
                    plen, crc, got = HEADER.unpack_from(buf, 0)
                    payload = buf[HEADER_SIZE:]
                    if got != e.gid or plen != e.length or _crc(payload) != crc:
                        out[e.gid] = _MISSING
                    else:
                        out[e.gid] = payload
        return out

    def exists(self, gid: int) -> bool:
        with self._lock:
            return gid in self.index

    # --------------------------------------------------------------- reclaim

    def reclaim(self, upto_gid: int) -> int:
        """Delete segments whose every gid is < ``upto_gid``.  Returns bytes freed."""
        freed = 0
        with self._lock:
            while len(self.segments) > 1 and self.segments[0].end_gid < upto_gid:
                seg = self.segments.pop(0)
                if self._active is seg:
                    raise AssertionError("refusing to reclaim the active segment")
                for gid in range(seg.base_gid, seg.end_gid + 1):
                    self.index.pop(gid, None)
                try:
                    freed += os.stat(seg.path).st_size
                except FileNotFoundError:
                    pass
                self._unlink(seg.path)
                self.reclaim_base = max(self.reclaim_base, seg.end_gid + 1)
            # A single-segment log is never reclaimed: the active segment is
            # always retained, which also keeps the "at least one file" case
            # simple for the scan above.
        return freed

    # ------------------------------------------------------------ diagnostics

    def stats(self) -> dict:
        with self._lock:
            return {
                "segments": len(self.segments),
                "bytes": sum(s.size for s in self.segments),
                "head_gid": self.next_gid,
                "reclaim_base": self.reclaim_base,
                "first_live_gid": self.segments[0].base_gid if self.segments else self.next_gid,
            }
