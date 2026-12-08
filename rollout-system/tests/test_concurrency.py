#!/usr/bin/env python3
"""End-to-end verification for TWO concurrent releases on one topology.

Everything runs as real OS processes on 127.0.0.1 with no external services.
The scenarios use the demo topology and split its nodes into two disjoint
groups; each group is one release with its own per-batch cap and forward
window.  Control traffic still enters only at the fixed entry.

Scenarios
  1. safe concurrency  - both releases' pending batches are dispatched in the
                         same window (joint safety holds for every completion
                         order) and both finish within their budgets.
  2. conflict wait     - the two pending batches are not jointly safe, so only
                         one proceeds; the other exposes a wait reason and
                         then completes once the conflict clears.
  3. pause compatibility - pausing one release freezes its nodes while the
                         compatible peer keeps releasing; resume finishes it.
  4. restart recovery + independent rollback - both releases are paused mid
                         flight, the controller is restarted, it takes over
                         each release from persisted used budget, and each
                         release can then roll back independently to its own
                         pre-release versions without touching forward budget.

Run (offline, ~40-60s):
    python3 -I tests/test_concurrency.py
"""
from __future__ import annotations

import json
import os
import shutil
import signal
import sqlite3
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from app.model import load_topology
from app.transport import http_get, RouteError

PY = sys.executable
TOPO = os.path.join(ROOT, "topologies", "demo.json")
ALL_NODES = ("n1", "n2", "n3", "n4")


def free_port(preferred: int) -> int:
    for port in (preferred, 0):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind(("127.0.0.1", port))
                return sock.getsockname()[1]
            except OSError:
                continue
    raise RuntimeError("no free API port")


API_PORT = free_port(10990)
RESTART_PORT = free_port(10992)


def run_fixture(data_dir: str, *args: str) -> None:
    subprocess.run(
        [PY, "-I", os.path.join(ROOT, "scripts", "fixture.py"),
         "--topology", TOPO, "--data-dir", data_dir, *args],
        cwd=ROOT, check=True, capture_output=True, text=True)


def start_controller(data_dir: str, port: int) -> subprocess.Popen:
    log = open(os.path.join(data_dir, "logs", f"controller-{port}.log"),
               "a", encoding="utf-8")
    proc = subprocess.Popen(
        [PY, "-I", os.path.join(ROOT, "app", "controller.py"), "serve",
         "--db", os.path.join(data_dir, "controller.db"), "--port", str(port)],
        cwd=ROOT, stdout=log, stderr=log, start_new_session=True)
    proc._log_handle = log  # type: ignore[attr-defined]
    return proc


def http(port: int, path: str, payload=None, timeout: float = 10.0):
    url = f"http://127.0.0.1:{port}{path}"
    if payload is None:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return json.loads(resp.read())
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        return {"_http_error": exc.code, **json.loads(exc.read().decode())}


def active_versions() -> dict:
    topo = load_topology(TOPO)
    return {n.name: http_get(n.port, "/version")["version"] for n in topo.nodes}


def spec(nodes, relay=None) -> dict:
    out = {}
    for n in nodes:
        out[n] = {"pre": "old", "target": "new"}
        if relay:
            out[n]["relay"] = relay
    return out


class TwoReleaseTests(unittest.TestCase):
    data_dir = ""
    controllers: list = []

    @classmethod
    def setUpClass(cls) -> None:
        cls.data_dir = tempfile.mkdtemp(prefix="rollout-concurrent-")
        os.makedirs(os.path.join(cls.data_dir, "logs"), exist_ok=True)
        run_fixture(cls.data_dir, "up")
        cls.controller = start_controller(cls.data_dir, API_PORT)
        cls.controllers.append(cls.controller)
        cls._wait_health(API_PORT)

    @classmethod
    def tearDownClass(cls) -> None:
        for proc in cls.controllers:
            try:
                os.kill(proc.pid, signal.SIGTERM)
                proc.wait(timeout=10)
            except (ProcessLookupError, OSError):
                pass
            try:
                proc._log_handle.close()
            except OSError:
                pass
        run_fixture(cls.data_dir, "down")
        shutil.rmtree(cls.data_dir, ignore_errors=True)

    # ------------------------------------------------------------- utilities
    @staticmethod
    def _wait_health(port: int) -> None:
        for _ in range(60):
            try:
                http(port, "/health")
                return
            except (RouteError, urllib.error.URLError):
                time.sleep(0.2)
        raise RuntimeError(f"controller on {port} never became healthy")

    def submit(self, rid: str, nodes, cap: int, window: int, relay=None,
               port: int = None, start_paused: bool = False) -> dict:
        return http(port or API_PORT, "/release", {
            "topology": TOPO, "spec": spec(nodes, relay),
            "batch_cap": cap, "forward_window": window,
            "release_id": rid, "start_paused": start_paused})

    def rel(self, prog: dict, rid: str) -> dict:
        for r in prog["releases"]:
            if r["release_id"] == rid:
                return r
        raise AssertionError(f"release {rid} missing: {prog['releases']}")

    def wait_until(self, predicate, timeout: float = 40.0,
                   port: int = None, interval: float = 0.15) -> dict:
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            last = http(port or API_PORT, "/progress")
            if predicate(last):
                return last
            time.sleep(interval)
        raise AssertionError("timeout waiting; last progress:\n"
                             + json.dumps(last, indent=2)[:4000])

    def db(self) -> sqlite3.Connection:
        conn = sqlite3.connect(os.path.join(self.data_dir, "controller.db"))
        conn.row_factory = sqlite3.Row
        return conn

    def max_seq(self) -> int:
        conn = self.db()
        row = conn.execute("SELECT COALESCE(MAX(seq),0) AS s FROM events").fetchone()
        conn.close()
        return int(row["s"])

    def events_since(self, seq: int, kinds=None) -> list:
        conn = self.db()
        rows = conn.execute(
            "SELECT release_id, kind, detail FROM events WHERE seq>? ORDER BY seq",
            (seq,)).fetchall()
        conn.close()
        out = []
        for r in rows:
            if kinds and r["kind"] not in kinds:
                continue
            try:
                detail = json.loads(r["detail"])
            except (TypeError, json.JSONDecodeError):
                detail = r["detail"]
            out.append({"release_id": r["release_id"], "kind": r["kind"],
                        "detail": detail})
        return out

    def rollback_all(self, ids, port: int = None) -> None:
        for rid in ids:
            http(port or API_PORT, "/rollback", {"release_id": rid})
        self.wait_until(
            lambda p: all(self.rel(p, r)["status"] in ("rolled_back", "failed")
                          for r in ids),
            timeout=30, port=port)

    def set_delay(self, node: str, seconds: float) -> None:
        run_fixture(self.data_dir, "fault", node, "--delay", str(seconds))

    # ------------------------------------------------- safe concurrency
    def test_01_safe_concurrency_joins_both_batches(self):
        self.assertEqual(active_versions(), {n: "old" for n in ALL_NODES})
        seq = self.max_seq()
        # A owns {n1,n4}, B owns {n2,n3}; disjoint groups, one topology.
        # A relay keeps both groups jointly safe through the 'mid' version,
        # so their pending batches may be in flight at the same time.
        # Submit both paused, then resume atomically: the first worker round
        # sees both pending batches, so the joint-safety check is exercised
        # deterministically rather than depending on submission timing.
        self.submit("A1", ("n1", "n4"), cap=2, window=2, relay="mid",
                    start_paused=True)
        self.submit("B1", ("n2", "n3"), cap=2, window=2, relay="mid",
                    start_paused=True)
        http(API_PORT, "/resume", {"release_ids": ["A1", "B1"]})
        prog = self.wait_until(lambda p: all(
            self.rel(p, r)["status"] == "completed" for r in ("A1", "B1")), 40)

        self.assertEqual(active_versions(), {n: "new" for n in ALL_NODES})
        for rid in ("A1", "B1"):
            r = self.rel(prog, rid)
            self.assertEqual(r["batches_used"], 2)
            self.assertLessEqual(r["batches_used"], r["forward_window"])
            self.assertIsNone(r["wait_reason"])

        events = self.events_since(seq, {"joint_batches_dispatched"})
        self.assertTrue(events, "no joint dispatch recorded")
        rids = {e["detail"]["releases"][0] for e in events} | \
               {e["detail"]["releases"][1] for e in events}
        self.assertEqual(rids, {"A1", "B1"})
        joint_batch = events[0]["detail"]["batch"]
        self.assertEqual(set(joint_batch), {"n1", "n2", "n3", "n4"})
        print(f"\n[1] safe concurrency: both pending batches jointly dispatched "
              f"({len(events)} joi<t rounds), A=2/B=2 batches within window 2")

        # Independent rollback: rolling A1 back must not touch B1's nodes.
        http(API_PORT, "/rollback", {"release_id": "A1"})
        prog = self.wait_until(lambda p: self.rel(p, "A1")["status"] == "rolled_back")
        versions = active_versions()
        self.assertEqual(versions["n1"], "old")
        self.assertEqual(versions["n4"], "old")
        self.assertEqual(versions["n2"], "new")
        self.assertEqual(versions["n3"], "new")
        self.assertEqual(self.rel(prog, "A1")["batches_used"], 2,
                         "rollback must not consume forward budget")
        http(API_PORT, "/rollback", {"release_id": "B1"})
        self.wait_until(lambda p: self.rel(p, "B1")["status"] == "rolled_back")
        self.assertEqual(active_versions(), {n: "old" for n in ALL_NODES})
        print("[1] independent rollback restored each group to its pre-release version")

    # ------------------------------------------------- conflict wait
    def test_02_conflicting_batches_show_wait_reason(self):
        self.assertEqual(active_versions(), {n: "old" for n in ALL_NODES})
        seq = self.max_seq()
        # No relays: A's first batch {n1:new} and B's first batch {n2:new}
        # would together cut n3/n4 off from the entry, so they may not share
        # a window.  One proceeds; the other shows why it waits.
        # Submit both paused, then resume them atomically so the very first
        # worker round has BOTH pending batches to coordinate - this makes the
        # joint-safety decision deterministic instead of timing-dependent.
        self.submit("A2", ("n1",), cap=2, window=5, start_paused=True)
        self.submit("B2", ("n2", "n3", "n4"), cap=2, window=5, start_paused=True)
        http(API_PORT, "/resume", {"release_ids": ["A2", "B2"]})
        prog = self.wait_until(lambda p: all(
            self.rel(p, r)["status"] == "completed" for r in ("A2", "B2")), 45)

        self.assertEqual(active_versions(), {n: "new" for n in ALL_NODES})
        waits = self.events_since(seq, {"batch_wait_conflict"})
        self.assertTrue(waits, "conflict wait was never surfaced")
        detail = waits[0]["detail"]
        self.assertIn("blocked_by", detail)
        self.assertTrue(detail["violation"]["unreachable"])
        self.assertIn("waiting", self.rel(prog, "B2")["last_wait_reason"] or "")
        self.assertIsNone(self.rel(prog, "B2")["wait_reason"],
                          "wait reason must clear once the conflict is gone")

        # Jointly-incompatible batches never went in flight together.
        joint = self.events_since(seq, {"joint_batches_dispatched"})
        self.assertEqual(joint, [])

        self.assertEqual(self.rel(prog, "A2")["batches_used"], 1)
        self.assertEqual(self.rel(prog, "B2")["batches_used"], 3)
        self.assertLessEqual(self.rel(prog, "B2")["batches_used"], 5)
        print(f"[2] conflict wait surfaced: {detail['blocked_by']} blocked "
              f"{waits[0]['release_id']} (violation {detail['violation']}); "
              f"both later completed within their own windows")
        self.rollback_all(("A2", "B2"))

    # ------------------------------------------------- pause compatibility
    def test_03_pause_freezes_one_peer_keeps_running(self):
        self.assertEqual(active_versions(), {n: "old" for n in ALL_NODES})
        # Slow A's nodes enough that the pause lands on a live release.
        # Startup pause is a deterministic control point: A is submitted
        # already paused, so none of its nodes can switch until resume.
        self.submit("A3", ("n1", "n4"), cap=2, window=2, relay="mid",
                    start_paused=True)
        frozen = {n: active_versions()[n] for n in ("n1", "n4")}
        self.assertEqual(frozen, {"n1": "old", "n4": "old"})
        self.submit("B3", ("n2", "n3"), cap=2, window=2, relay="mid")

        prog = self.wait_until(
            lambda p: self.rel(p, "B3")["status"] == "completed", 30)
        self.assertEqual(self.rel(prog, "A3")["status"], "paused")
        after = {n: active_versions()[n] for n in ("n1", "n4")}
        self.assertEqual(frozen, after, "paused release's nodes must not change")
        self.assertEqual({n: active_versions()[n] for n in ("n2", "n3")},
                         {"n2": "new", "n3": "new"})

        http(API_PORT, "/resume", {"release_id": "A3"})
        self.wait_until(lambda p: self.rel(p, "A3")["status"] == "completed", 30)
        self.assertEqual(active_versions(), {n: "new" for n in ALL_NODES})
        print(f"[3] pause froze A3 at {frozen} while B3 completed; resume finished A3")
        self.set_delay("n1", 0.0)
        self.set_delay("n4", 0.0)
        self.rollback_all(("A3", "B3"))

    # ------------------------------------------------- restart + rollback
    def test_04_controller_restart_takes_over_and_rolls_back_each(self):
        self.assertEqual(active_versions(), {n: "old" for n in ALL_NODES})
        for n in ALL_NODES:
            self.set_delay(n, 0.4)
        # Each release needs exactly 2 forward batches; pausing after one
        # leaves real unfinished work for the restarted controller.
        self.submit("A4", ("n1", "n4"), cap=2, window=2, relay="mid")
        self.submit("B4", ("n2", "n3"), cap=2, window=2, relay="mid")
        # Wait until each release has durably recorded one forward batch and
        # still has work left, then quiesce both for a deterministic restart.
        self.wait_until(lambda p: all(
            self.rel(p, r)["batches_used"] >= 1 and
            self.rel(p, r)["status"] == "running" for r in ("A4", "B4")), 30)
        self.assertEqual(http(API_PORT, "/pause", {"release_id": "A4"})["status"],
                         "paused")
        self.assertEqual(http(API_PORT, "/pause", {"release_id": "B4"})["status"],
                         "paused")
        used_before = {r: self.rel(http(API_PORT, "/progress"), r)["batches_used"]
                       for r in ("A4", "B4")}

        os.kill(self.controller.pid, signal.SIGTERM)
        self.controller.wait(timeout=10)
        self.controller._log_handle.close()
        new = start_controller(self.data_dir, RESTART_PORT)
        self.controllers.append(new)
        self._wait_health(RESTART_PORT)

        prog = http(RESTART_PORT, "/progress")
        for r in ("A4", "B4"):
            self.assertEqual(self.rel(prog, r)["status"], "paused")
            self.assertEqual(self.rel(prog, r)["batches_used"], used_before[r],
                             "restarted controller must take over the used budget")

        for r in ("A4", "B4"):
            http(RESTART_PORT, "/resume", {"release_id": r})
        prog = self.wait_until(lambda p: all(
            self.rel(p, r)["status"] == "completed" for r in ("A4", "B4")),
            60, port=RESTART_PORT)
        self.assertEqual(active_versions(), {n: "new" for n in ALL_NODES})
        for r in ("A4", "B4"):
            self.assertEqual(self.rel(prog, r)["batches_used"], 2)
            self.assertLessEqual(self.rel(prog, r)["batches_used"], 2)
        print(f"[4] controller restart resumed both releases from used budget "
              f"{used_before} -> completed")

        # Independent rollback after the restart: A4 alone first.
        http(RESTART_PORT, "/rollback", {"release_id": "A4"})
        prog = self.wait_until(
            lambda p: self.rel(p, "A4")["status"] == "rolled_back",
            30, port=RESTART_PORT)
        versions = active_versions()
        self.assertEqual((versions["n1"], versions["n4"]), ("old", "old"))
        self.assertEqual((versions["n2"], versions["n3"]), ("new", "new"))
        self.assertEqual(self.rel(prog, "A4")["batches_used"], 2,
                         "rollback must not consume forward budget")
        self.assertEqual(self.rel(prog, "B4")["status"], "completed")

        http(RESTART_PORT, "/rollback", {"release_id": "B4"})
        self.wait_until(lambda p: self.rel(p, "B4")["status"] == "rolled_back",
                        30, port=RESTART_PORT)
        self.assertEqual(active_versions(), {n: "old" for n in ALL_NODES})
        print("[4] independent rollback restored each group without forward budget")
        for n in ALL_NODES:
            self.set_delay(n, 0.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
