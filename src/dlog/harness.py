"""In-process harness for the broker: spawn, talk to it, kill it abruptly.

Everything the experiment does happens over the same TCP protocol the shipped
CLI uses, so the measured numbers are the real ones.  Only the *lifecycle*
helpers (start/stop/crash) live here; unit tests drive :class:`dlog.state.Broker`
directly for the fast path.
"""

from __future__ import annotations

import base64
import json
import os
import socket
import struct
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


class BrokerProcess:
    """A broker in a child process, reachable over the binary/JSON protocol."""

    def __init__(self, data_dir: str, *, window: int = 256, batch: int = 64,
                 segment_bytes: int = 1 << 20, consumers: list[str] | None = None,
                 reclaim_interval: float = 0.0, recover: bool = True, quiet: bool = True):
        self.data_dir = data_dir
        self.window = window
        self.batch = batch
        self.segment_bytes = segment_bytes
        self.consumers = consumers or []
        self.reclaim_interval = reclaim_interval
        self.recover = recover
        self.quiet = quiet
        self.proc: subprocess.Popen | None = None
        self.port: int | None = None
        self.port_file = os.path.join(data_dir, "port")

    # -- lifecycle ----------------------------------------------------------

    def start(self, *, recover: bool | None = None) -> "BrokerProcess":
        if recover is not None:
            self.recover = recover
        os.makedirs(self.data_dir, exist_ok=True)
        try:
            os.unlink(self.port_file)
        except FileNotFoundError:
            pass
        cmd = [
            sys.executable, "-m", "dlog.server",
            "--data-dir", self.data_dir,
            "--port", "0",
            "--port-file", self.port_file,
            "--window", str(self.window),
            "--batch", str(self.batch),
            "--segment-bytes", str(self.segment_bytes),
            "--consumers", ",".join(self.consumers),
            "--reclaim-interval", str(self.reclaim_interval),
            "--recover", "true" if self.recover else "false",
        ]
        if self.quiet:
            cmd.append("--quiet")
        env = dict(os.environ)
        env["PYTHONPATH"] = os.path.join(ROOT, "src") + os.pathsep + env.get("PYTHONPATH", "")
        self.proc = subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL,
                                     stderr=subprocess.PIPE, text=True)
        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                with open(self.port_file, "r", encoding="utf-8") as f:
                    txt = f.read().strip()
                if txt:
                    self.port = int(txt)
                    break
            except (FileNotFoundError, ValueError):
                if self.proc.poll() is not None:
                    err = self.proc.stderr.read()
                    raise RuntimeError(f"broker exited:\n{err}")
                time.sleep(0.02)
        else:
            raise RuntimeError("broker did not report a port")
        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=1).close()
                return self
            except OSError:
                time.sleep(0.02)
        raise RuntimeError("broker listener not reachable")

    def crash(self) -> None:
        """SIGKILL: no atexit, no graceful close.  This is the restart test."""
        if self.proc and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=10)
        self.proc = None

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.proc = None

    # -- convenience ops ----------------------------------------------------

    def _admin(self, req: dict) -> dict:
        sock = socket.create_connection(("127.0.0.1", self.port), timeout=60)
        rf = sock.makefile("rb")
        try:
            sock.sendall(json.dumps(req).encode() + b"\n")
            line = rf.readline()
            if not line:
                raise RuntimeError("broker closed connection without a reply")
            return json.loads(line)
        finally:
            sock.close()

    def produce(self, payloads: list[bytes]) -> list[int]:
        out = []
        step = 256
        for i in range(0, len(payloads), step):
            chunk = payloads[i : i + step]
            resp = self._admin({
                "op": "produce",
                "payloads": [{"b64": base64.b64encode(p).decode()} for p in chunk],
            })
            if not resp.get("ok"):
                raise RuntimeError(resp)
            out.extend(resp["gids"])
        return out

    def state(self) -> dict:
        return self._admin({"op": "state"})

    def reclaim(self) -> dict:
        return self._admin({"op": "reclaim"})


def spawn_consumer(port: int, name: str, args: list[str], *, events_file: str | None = None,
                   out_dir: str | None = None) -> subprocess.Popen:
    cmd = [
        sys.executable, "-m", "dlog.consumer",
        "--port", str(port), "--consumer", name,
    ] + args
    if events_file:
        cmd += ["--events-file", events_file]
    env = dict(os.environ)
    env["PYTHONPATH"] = os.path.join(ROOT, "src") + os.pathsep + env.get("PYTHONPATH", "")
    out = open(os.path.join(out_dir, f"{name}.stdout"), "w") if out_dir else subprocess.DEVNULL
    proc = subprocess.Popen(cmd, env=env, stdout=out, stderr=subprocess.STDOUT, text=True)
    proc._dlog_out = out
    return proc


def wait_summary(path: str, proc: subprocess.Popen, timeout: float = 120) -> dict | None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    return json.load(f)
            except json.JSONDecodeError:
                pass
        if proc.poll() is not None:
            if os.path.exists(path):
                continue   # writer may still be flushing
            return None
        time.sleep(0.05)
    return None


def read_events(path: str) -> list[dict]:
    out = []
    if not os.path.exists(path):
        return out
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    return out
