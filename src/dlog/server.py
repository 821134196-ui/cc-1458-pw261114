"""Line-oriented JSON server in front of :class:`dlog.state.Broker`.

Each TCP connection is one session.  The first message must be ``hello`` for a
consumer session, or any of the producer/admin ops for a stateless session.

Consumer ops
    hello  {consumer, strategy}
           -> {ok, next_deliver, committed, replay:[[lo,hi]], replay_count, head}
    poll   -> {op:"deliver", start, end, gids:[..], head, committed}
              or {op:"idle", head, committed, inflight}
    fetch  {gids:[..]} -> json header line + one binary frame per record
    ack    {ranges:[[lo,hi],..]} -> {op:"ack_ok", committed, acked, ...}
    bye    -> closes

Producer / admin ops (new connection per call)
    produce {payloads:[str|{b64}], count?, size?, seed?} -> {gids:[..]}
    state   -> broker.snapshot()
    reclaim -> broker.reclaim()
    stop    -> {ok:true}; server shuts down after the reply is flushed.

Nothing here re-reads the log on behalf of a consumer without checking that the
gid is inside that consumer's delivery window, so a client cannot ack or read
around the window.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import random
import signal
import socketserver
import struct
import sys
import threading
import time

from .log import LogError
from .state import Broker

FRAME = struct.Struct("<I")
GID = struct.Struct("<q")


class Session:
    def __init__(self, sock, server):
        self.sock = sock
        self.server = server
        self.consumer: str | None = None
        self._rfile = sock.makefile("rb")

    def readline(self) -> bytes:
        return self._rfile.readline()

    def send(self, obj: dict) -> None:
        self.sock.sendall(json.dumps(obj, separators=(",", ":")).encode() + b"\n")

    def send_records(self, header: dict, records: list[tuple[int, bytes]]) -> None:
        self.send(header)
        for gid, payload in records:
            self.sock.sendall(FRAME.pack(len(payload)) + GID.pack(gid) + payload)

    def serve(self) -> None:
        while True:
            line = self.readline()
            if not line:
                return
            try:
                req = json.loads(line)
            except json.JSONDecodeError:
                self.send({"ok": False, "error": "bad json"})
                continue
            op = req.get("op")
            try:
                if not self._dispatch(op, req):
                    return
            except (LogError, ValueError) as exc:
                self.send({"ok": False, "error": str(exc)})

    # -- dispatch ------------------------------------------------------------

    def _dispatch(self, op: str, req: dict) -> bool:
        broker: Broker = self.server.broker
        if op == "hello":
            self.consumer = str(req["consumer"])
            info = broker.join(self.consumer, req.get("strategy"))
            self.send({"ok": True, **info})
            return True
        if op == "produce":
            payloads = _payloads(req)
            gids = broker.produce(payloads)
            self.send({"ok": True, "gids": gids, "head": broker.log.next_gid})
            return True
        if op == "state":
            self.send({"ok": True, **broker.snapshot()})
            return True
        if op == "reclaim":
            self.send({"ok": True, **broker.reclaim()})
            return True
        if op == "stop":
            self.send({"ok": True})
            self.server.request_stop()
            return False
        if op == "bye":
            return False
        if self.consumer is None:
            self.send({"ok": False, "error": "hello first"})
            return True
        if op == "poll":
            self.send(broker.poll(self.consumer))
            return True
        if op == "fetch":
            gids = [int(g) for g in req.get("gids", [])]
            recs = broker.fetch(self.consumer, gids)
            missing = [g for g, v in recs.items() if v is None]
            present = [(g, v) for g, v in recs.items() if v is not None]
            self.send_records(
                {"op": "records", "count": len(present), "missing": missing, "head": broker.log.next_gid},
                present,
            )
            return True
        if op == "ack":
            ranges = [tuple(int(x) for x in r) for r in req.get("ranges", [])]
            self.send(broker.ack(self.consumer, ranges))
            return True
        self.send({"ok": False, "error": f"unknown op {op}"})
        return True


def _payloads(req: dict) -> list[bytes]:
    if "payloads" in req:
        out = []
        for p in req["payloads"]:
            if isinstance(p, dict) and "b64" in p:
                out.append(base64.b64decode(p["b64"]))
            else:
                out.append(str(p).encode())
        return out
    n = int(req.get("count", 1))
    size = int(req.get("size", 64))
    seed = req.get("seed")
    rng = random.Random(seed if seed is not None else random.randrange(1 << 30))
    return [rng.randbytes(size) for _ in range(n)]


class _Handler(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        Session(self.request, self.server).serve()


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr, broker: Broker):
        self.broker = broker
        self._stop = threading.Event()
        super().__init__(addr, _Handler)

    def request_stop(self) -> None:
        self._stop.set()

    def wait_stop(self) -> None:
        self._stop.wait()

    def shutdown_now(self) -> None:
        # Called from signal handler: closing the listening socket unblocks
        # serve_forever without joining worker threads (an abrupt exit is the
        # scenario we want to survive, so do not wait for consumers).
        self._stop.set()
        try:
            self.socket.close()
        except OSError:
            pass


def make_broker(args) -> Broker:
    names = [c.strip() for c in (args.consumers or "").split(",") if c.strip()]
    return Broker(
        args.data_dir,
        names,
        window=args.window,
        batch=args.batch,
        segment_bytes=args.segment_bytes,
    )


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="dlog-broker", description="disk message broker")
    p.add_argument("--data-dir", required=True)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=0)
    p.add_argument("--port-file", help="write the bound port here (for test harnesses)")
    p.add_argument("--consumers", default="", help="comma-separated consumer names to pre-create")
    p.add_argument("--window", type=int, default=256, help="max inflight gids per consumer")
    p.add_argument("--batch", type=int, default=64, help="max gids handed over per poll")
    p.add_argument("--segment-bytes", type=int, default=1 << 20)
    p.add_argument("--reclaim-interval", type=float, default=0.0,
                   help="seconds between automatic reclaims; 0 disables")
    p.add_argument("--recover", default="true")
    p.add_argument("--quiet", action="store_true")
    args = p.parse_args(argv)

    names = [c.strip() for c in args.consumers.split(",") if c.strip()]
    broker = Broker(
        args.data_dir,
        names,
        window=args.window,
        batch=args.batch,
        segment_bytes=args.segment_bytes,
        recover=args.recover.lower() in ("1", "true", "yes"),
    )
    server = Server((args.host, args.port), broker)
    host, port = server.server_address
    if args.port_file:
        with open(args.port_file, "w", encoding="utf-8") as f:
            f.write(str(port))
    if not args.quiet:
        print(json.dumps({"event": "listening", "host": host, "port": port,
                          "restarts": broker.restarts,
                          "head": broker.log.next_gid}), flush=True)

    if args.reclaim_interval > 0:
        def loop():
            while not server._stop.is_set():
                time.sleep(args.reclaim_interval)
                if not server._stop.is_set():
                    broker.reclaim()
        threading.Thread(target=loop, daemon=True).start()

    def on_signal(signum, _frame):
        server.shutdown_now()
    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    try:
        server.serve_forever(poll_interval=0.05)
    finally:
        server.server_close()
        try:
            broker.save()
            broker.close()
        except Exception:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
