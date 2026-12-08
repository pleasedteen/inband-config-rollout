#!/usr/bin/env python3
"""End-to-end test with real OS processes and injected faults.

Scenarios (all exercised against the demo topology on 127.0.0.1):
  1. happy-path release via the entry, version-aware path changes included
  2. pause freezes active versions; resume finishes the release
  3. lost command receipts and lost acks are healed by idempotent retries
  4. node restart and controller restart: reconciliation takes over
  5. rollback restores every pre-release version (no window restriction)
  6. exhausted forward window still allows a full rollback
  7. an impossible release is rejected before the first node switches
  8. a partially applied batch is adopted (not re-issued); counted once
  9. the controller is killed mid-batch; the restart adopts the same batch
 10. a forward request released after the rollback is fenced, even on restart
"""
from __future__ import annotations

import json
import os
import shutil
import signal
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
from app.transport import http_get, http_post, RouteError

API_PORT = 10990
RESTART_API_PORT = 10992
PY = sys.executable
TOPO = os.path.join(ROOT, "topologies", "demo.json")
BAD_TOPO = os.path.join(ROOT, "topologies", "impossible.json")


def _free_port(preferred: int) -> int:
    """Return a port we can bind right now (preferred if still free)."""
    import socket
    for port in (preferred, 0):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind(("127.0.0.1", port))
                return sock.getsockname()[1]
            except OSError:
                continue
    raise RuntimeError("no free API port available")


# mutable holder: points at whichever controller incarnation is current.
# Ports are probed for availability each run so a leftover process from a
# crashed earlier run can never hijack a test.
CURRENT = {"api_port": _free_port(API_PORT)}
RESTART_PORT = _free_port(RESTART_API_PORT)

SPEC = {
    "n1": {"pre": "old", "target": "new", "relay": "mid"},
    "n2": {"pre": "old", "target": "new", "relay": "mid"},
    "n3": {"pre": "old", "target": "new", "relay": "mid"},
    "n4": {"pre": "old", "target": "new", "relay": "mid"},
}


def run_fixture(data_dir: str, *args: str) -> str:
    cmd = [PY, "-I", os.path.join(ROOT, "scripts", "fixture.py"),
           "--topology", TOPO, "--data-dir", data_dir, *args]
    out = subprocess.run(cmd, cwd=ROOT, check=True, text=True,
                         capture_output=True)
    return out.stdout


def start_controller(data_dir: str, port: int = API_PORT) -> subprocess.Popen:
    log = open(os.path.join(data_dir, "logs", f"controller-{port}.log"), "a",
               encoding="utf-8")
    proc = subprocess.Popen(
        [PY, "-I", os.path.join(ROOT, "app", "controller.py"), "serve",
         "--db", os.path.join(data_dir, "controller.db"),
         "--port", str(port)],
        cwd=ROOT, stdout=log, stderr=log, start_new_session=True)
    proc._log_handle = log  # type: ignore[attr-defined]
    return proc


def api(path: str, payload=None, port: int = None):
    use_port = CURRENT["api_port"] if port is None else port
    if payload is None and path == "/progress":
        with urllib.request.urlopen(
                f"http://127.0.0.1:{use_port}{path}", timeout=5) as resp:
            return json.loads(resp.read())
    req = urllib.request.Request(
        f"http://127.0.0.1:{use_port}{path}",
        data=json.dumps(payload if payload is not None else {}).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        return {"_http_error": exc.code, **json.loads(resp_read(exc))}


def resp_read(exc):
    return exc.read().decode()


def wait_status(data_dir: str, *terminal: str, timeout: float = 45.0,
                port: int = None):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = api("/progress", port=port)
        if last["release"]["status"] in terminal:
            return last
        time.sleep(0.4)
    raise AssertionError(f"timeout waiting for {terminal}, last={last}")

def active_versions(data_dir: str):
    topo = load_topology(TOPO)
    return {n.name: http_get(n.port, "/version")["version"] for n in topo.nodes}


def submit(topology: str = TOPO, cap: int = 2, window: int = 5,
           spec=None, port: int = None) -> dict:
    return api("/release", {"topology": topology, "spec": spec or SPEC,
                            "batch_cap": cap, "forward_window": window},
               port=port)


def restart_controller(test: "RolloutTests") -> None:
    """Kill the current controller and start a fresh one on RESTART_PORT."""
    proc = type(test).controller
    try:
        os.kill(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        pass
    try:
        proc._log_handle.close()
    except OSError:
        pass
    type(test).controller = start_controller(test.data_dir, RESTART_PORT)
    type(test)._controllers.append(type(test).controller)
    CURRENT["api_port"] = RESTART_PORT
    for _ in range(50):
        try:
            http_get(RESTART_PORT, "/health")
            return
        except RouteError:
            time.sleep(0.2)
    raise RuntimeError("restarted controller never became healthy")


class RolloutTests(unittest.TestCase):
    data_dir = ""
    _controllers: list = []

    @classmethod
    def setUpClass(cls) -> None:
        cls.data_dir = tempfile.mkdtemp(prefix="rollout-e2e-")
        os.makedirs(os.path.join(cls.data_dir, "logs"), exist_ok=True)
        run_fixture(cls.data_dir, "up")
        cls.controller = start_controller(cls.data_dir)
        cls._controllers.append(cls.controller)
        healthy = False
        for _ in range(50):
            if cls.controller.poll() is not None:
                raise RuntimeError("controller exited at startup; "
                                   "a stale process may hold the API port")
            try:
                http_get(API_PORT, "/health")
                healthy = True
                break
            except RouteError:
                time.sleep(0.2)
        if not healthy:
            raise RuntimeError("controller never became healthy")

    @classmethod
    def tearDownClass(cls) -> None:
        for proc in cls._controllers:
            try:
                os.kill(proc.pid, signal.SIGTERM)
                proc.wait(timeout=10)
            except (ProcessLookupError, OSError):
                pass
            try:
                proc._log_handle.close()
            except OSError:
                pass
        CURRENT["api_port"] = API_PORT
        run_fixture(cls.data_dir, "down")
        if os.environ.get("KEEP_E2E_DIR"):
            print(f"\n[debug] kept data dir: {cls.data_dir}")
        else:
            shutil.rmtree(cls.data_dir, ignore_errors=True)

    # ------------------------------------------------------------- scenario 1
    def test_01_happy_path(self):
        result = submit(cap=2, window=5)
        self.assertEqual(result["status"], "running")
        self.assertEqual(len(result["planned_batches"]), 4)
        prog = wait_status(self.data_dir, "completed")
        self.assertEqual(active_versions(self.data_dir),
                         {n: "new" for n in SPEC})
        self.assertEqual(prog["release"]["batches_used"], 4)
        for node in prog["nodes"].values():
            self.assertTrue(node["verified"])
        print("\n[1] happy path completed:", prog["release"]["batches_used"],
              "forward batches")

    # ------------------------------------------------------------- scenario 2
    def test_02_pause_and_resume(self):
        # fresh release from new -> ... -> new is a no-op; first reset via
        # rollback is covered later, so here pause/resume is tested on a new
        # release using a different target chain is unnecessary: pause a
        # release right after submission, verify stability, then resume.
        api("/rollback")
        wait_status(self.data_dir, "rolled_back")
        self.assertEqual(active_versions(self.data_dir),
                         {n: "old" for n in SPEC})

        run_fixture(self.data_dir, "fault", "n1", "--delay", "1.5")
        submit(cap=2, window=5)
        api("/pause")  # request the pause immediately at the batch boundary
        # let the in-flight first batch settle, then confirm the pause holds
        time.sleep(2.5)
        paused = api("/progress")
        # the pause may have landed mid-batch; it must progress to paused (or
        # already be paused) and then freeze every active version
        deadline = time.time() + 10
        while time.time() < deadline and \
                paused["release"]["status"] != "paused":
            time.sleep(0.2)
            paused = api("/progress")
        self.assertEqual(paused["release"]["status"], "paused")
        versions_a = active_versions(self.data_dir)
        time.sleep(1.0)
        versions_b = active_versions(self.data_dir)
        self.assertEqual(versions_a, versions_b, "versions must freeze on pause")
        api("/resume")
        wait_status(self.data_dir, "completed")
        self.assertEqual(active_versions(self.data_dir),
                         {n: "new" for n in SPEC})
        print("[2] pause froze versions at", versions_b, "; resume completed")

    # ------------------------------------------------------------- scenario 3
    def test_03_lost_receipts_and_acks(self):
        api("/rollback")
        wait_status(self.data_dir, "rolled_back")
        # n2 loses two command receipts; n3 sends no ack for two applied
        # switches - the controller must heal every one via retries
        run_fixture(self.data_dir, "fault", "n2", "--drop", "2")
        run_fixture(self.data_dir, "fault", "n3", "--ackloss", "2")
        submit(cap=2, window=5)
        wait_status(self.data_dir, "completed")
        self.assertEqual(active_versions(self.data_dir),
                         {n: "new" for n in SPEC})
        # inspect the durable, full event log rather than the trimmed API view
        import sqlite3
        conn = sqlite3.connect(os.path.join(self.data_dir, "controller.db"))
        rows = conn.execute(
            "SELECT detail FROM events WHERE kind='switch_confirmed'").fetchall()
        idempotent = [r for r in rows
                      if json.loads(r[0]).get("idempotent")]
        conn.close()
        self.assertTrue(idempotent, "retried command should be deduplicated")
        print("[3] healed lost receipt/ack; idempotent confirmations:",
              len(idempotent))

    # ------------------------------------------------------------- scenario 4
    def test_04_node_and_controller_restart(self):
        api("/rollback")
        wait_status(self.data_dir, "rolled_back")
        submit(cap=2, window=5)
        # wait until at least one batch is durably recorded before rebooting,
        # so the restarted controller demonstrably takes over an IN-PROGRESS
        # operation rather than re-planning from scratch
        deadline = time.time() + 15
        while time.time() < deadline:
            if (api("/progress")["release"] or {}).get("batches_used", 0) >= 1:
                break
            time.sleep(0.2)
        else:
            self.fail("first batch never recorded before restart")
        run_fixture(self.data_dir, "restart", "n3")  # node reboot, state kept
        time.sleep(0.5)
        # controller reboot: in-memory worker gone, SQLite survives.  The new
        # process takes a fresh API port so it never collides with leftovers.
        restart_controller(self)
        prog = wait_status(self.data_dir, "completed")
        for node in prog["nodes"].values():
            self.assertTrue(node["verified"])
        self.assertEqual(active_versions(self.data_dir),
                         {n: "new" for n in SPEC})
        print("[4] restart of node n3 and the controller was reconciled")

    # ------------------------------------------------------------- scenario 5+6
    def test_05_rollback_after_window_exhausted(self):
        # drive a release whose window is exactly consumed, then show rollback
        # still runs even though zero forward batches remain available
        api("/rollback")
        wait_status(self.data_dir, "rolled_back")
        self.assertEqual(active_versions(self.data_dir),
                         {n: "old" for n in SPEC})
        submit(cap=2, window=4)  # plan needs exactly 4 forward batches
        done = wait_status(self.data_dir, "completed")
        prog = api("/progress")
        self.assertEqual(prog["release"]["batches_used"], 4)
        rb = api("/rollback")
        self.assertEqual(rb["status"], "rolling_back")
        final = wait_status(self.data_dir, "rolled_back")
        self.assertEqual(active_versions(self.data_dir),
                         {n: "old" for n in SPEC})
        # rollback batches must not consume the forward window
        self.assertEqual(final["release"]["batches_used"], 4)
        print("[5] rollback completed with forward window fully consumed")

    # ------------------------------------------------------------- scenario 7
    def test_06_partial_batch_takeover(self):
        """A batch cut off mid-switch is adopted, not re-issued as a new batch.

        n2 drops more switch receipts than a single dispatch round can retry,
        so the first batch ({n1: mid, n2: mid}) ends only partially applied:
        n1 switched, n2 did not, and the durable batch row stays in_progress.
        The next worker cycle must adopt that same batch (same command ids),
        finish it, and count it exactly once -- it must not start an extra
        batch or push n2 through a different (uncounted) batch.
        """
        api("/rollback")
        wait_status(self.data_dir, "rolled_back")
        run_fixture(self.data_dir, "fault", "n2", "--drop", "8")
        submit(cap=2, window=5)
        deadline = time.time() + 20
        while time.time() < deadline:
            prog = api("/progress")
            if (prog["release"] or {}).get("batches_used", 0) >= 1:
                break
            time.sleep(0.2)
        wait_status(self.data_dir, "completed", timeout=45)
        prog = api("/progress")
        self.assertEqual(prog["release"]["batches_used"], 4)
        for node in prog["nodes"].values():
            self.assertTrue(node["verified"])
        self.assertEqual(active_versions(self.data_dir),
                         {n: "new" for n in SPEC})
        import sqlite3
        conn = sqlite3.connect(os.path.join(self.data_dir, "controller.db"))
        fw = conn.execute(
            "SELECT COUNT(*) FROM batches WHERE direction='fw' AND "
            "epoch=(SELECT epoch FROM release WHERE id=1)").fetchone()[0]
        adopted = conn.execute(
            "SELECT COUNT(*) FROM events WHERE kind='batch_adopted'").fetchone()[0]
        conn.close()
        self.assertEqual(fw, 4, "takeover must not create extra batches")
        self.assertGreaterEqual(adopted, 1, "a partial batch must be adopted")
        print(f"[7] partial batch adopted {adopted} time(s); forward batches=4")

    # ------------------------------------------------------------- scenario 8
    def test_07_adopt_after_controller_restart_mid_batch(self):
        """Kill the controller while a batch is mid-flight; the restart adopts.

        Both nodes of the first batch are delayed, so the first durable batch
        row is still in_progress when the controller is killed.  The restarted
        controller reads that row from SQLite and finishes the same batch with
        the same command ids: no extra batch, window still counted once.
        """
        api("/rollback")
        wait_status(self.data_dir, "rolled_back")
        run_fixture(self.data_dir, "fault", "n1", "--delay", "2.5")
        run_fixture(self.data_dir, "fault", "n2", "--delay", "2.5")
        submit(cap=2, window=5)
        # wait until the first batch row is durable and still in flight
        db = os.path.join(self.data_dir, "controller.db")
        import sqlite3
        deadline = time.time() + 15
        epoch = None
        while time.time() < deadline:
            conn = sqlite3.connect(db)
            row = conn.execute(
                "SELECT epoch, status FROM release WHERE id=1").fetchone()
            ip = conn.execute(
                "SELECT COUNT(*) FROM batches WHERE state='in_progress'"
            ).fetchone()[0]
            conn.close()
            if row and ip and row[1] == "running":
                epoch = row[0]
                break
            time.sleep(0.1)
        self.assertIsNotNone(epoch, "first batch never became in_progress")
        restart_controller(self)
        prog = wait_status(self.data_dir, "completed")
        self.assertEqual(prog["release"]["batches_used"], 4)
        self.assertEqual(active_versions(self.data_dir),
                         {n: "new" for n in SPEC})
        conn = sqlite3.connect(db)
        fw = conn.execute(
            "SELECT COUNT(*) FROM batches WHERE direction='fw' AND epoch=?",
            (epoch,)).fetchone()[0]
        adopted = conn.execute(
            "SELECT COUNT(*) FROM events WHERE kind='batch_adopted'").fetchone()[0]
        conn.close()
        self.assertEqual(fw, 4, "restart must not create extra batches")
        self.assertGreaterEqual(adopted, 1)
        print(f"[8] controller restart adopted {adopted} in-flight batch(es); "
              "window still 4/4")

    # ------------------------------------------------------------- scenario 9
    def test_08_rollback_forbids_old_forward_after_restart(self):
        """A forward request released after the rollback cannot move a version.

        n2's (sid, ``mid``) switch is parked inside n2 for five seconds (the
        forward request is delayed; rollback/fence/read-only traffic is not).
        While it is parked the rollback completes and fences every node -- n2
        included, even though the rollback had no reason to move it because n2
        still ran its pre-release version.  The parked request is then released
        and must bounce off the fence.  n2 is restarted and the exact same old
        request (same command id) is replayed; the fence is rebuilt only from
        n2's durable applied ledger, and it still refuses to change the version.
        """
        api("/rollback")
        wait_status(self.data_dir, "rolled_back")
        run_fixture(self.data_dir, "fault", "n2", "--delay", "5.0")
        submit(cap=2, window=5)
        # n1 switches quickly; grab the durable, still-unconfirmed n2 command
        db = os.path.join(self.data_dir, "controller.db")
        import sqlite3
        payload = late_cmd = None
        deadline = time.time() + 15
        while time.time() < deadline:
            if (api("/progress")["release"] or {}).get("batches_used", 0) >= 1:
                # n2's request is still parked; capture its recorded payload
                conn = sqlite3.connect(db)
                row = conn.execute(
                    "SELECT cmd_id, payload_json FROM commands WHERE node='n2' "
                    "AND direction='fw' AND status!='done'").fetchone()
                conn.close()
                if row:
                    late_cmd = row[0]
                    payload = json.loads(row[1])
                    break
            time.sleep(0.15)
        self.assertIsNotNone(payload, "the parked forward request was not recorded")
        # roll back while that request is still parked; n1 (already mid) comes
        # back, n2 is fenced though it does not need to move
        api("/rollback")
        final = wait_status(self.data_dir, "rolled_back", timeout=45)
        self.assertEqual(active_versions(self.data_dir),
                         {n: "old" for n in SPEC})
        # the parked request is released now: it must bounce off the fence
        time.sleep(5.5)
        self.assertEqual(active_versions(self.data_dir),
                         {n: "old" for n in SPEC},
                         "released forward request must not move n2")
        # restart n2, then replay the identical old request: the durable fence
        # is rebuilt from the applied ledger and must still refuse it
        run_fixture(self.data_dir, "restart", "n2")
        time.sleep(1.0)
        resp = http_post("127.0.0.1", load_topology(TOPO).entry.port,
                         "/command", payload)
        self.assertEqual(resp.get("status"), "stale",
                         f"replayed request should be fenced, got {resp}")
        self.assertEqual(http_get(load_topology(TOPO).node("n2").port,
                                  "/version")["version"], "old")
        print("[9] rollback fenced the released request; replay after n2 "
              "restart was refused")


class RejectionTests(unittest.TestCase):
    def test_rejected_before_any_switch(self):
        data_dir = tempfile.mkdtemp(prefix="rollout-reject-")
        os.makedirs(os.path.join(data_dir, "logs"), exist_ok=True)
        try:
            # bring up the impossible fleet directly (custom fixture invocation)
            cmd = [PY, "-I", os.path.join(ROOT, "scripts", "fixture.py"),
                   "--topology", BAD_TOPO, "--data-dir", data_dir, "up"]
            subprocess.run(cmd, cwd=ROOT, check=True, capture_output=True, text=True)
            db = os.path.join(data_dir, "controller.db")
            port = _free_port(10991)
            log = open(os.path.join(data_dir, "logs", "controller.log"), "w",
                       encoding="utf-8")
            ctrl = subprocess.Popen(
                [PY, "-I", os.path.join(ROOT, "app", "controller.py"), "serve",
                 "--db", db, "--port", str(port)],
                cwd=ROOT, stdout=log, stderr=log, start_new_session=True)
            try:
                for _ in range(50):
                    try:
                        http_get(port, "/health")
                        break
                    except RouteError:
                        time.sleep(0.2)
                bad_spec = {n: {"pre": "old", "target": "new"}
                            for n in load_topology(BAD_TOPO).node_names}
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/release",
                    data=json.dumps({"topology": BAD_TOPO, "spec": bad_spec,
                                     "batch_cap": 2,
                                     "forward_window": 6}).encode(),
                    headers={"Content-Type": "application/json"}, method="POST")
                try:
                    urllib.request.urlopen(req, timeout=5)
                    self.fail("release should have been rejected")
                except urllib.error.HTTPError as exc:
                    self.assertEqual(exc.code, 409)
                    body = json.loads(exc.read().decode())
                    self.assertIn("no safe batch sequence", body["error"])
                # not a single switch happened: every node still on old
                topo = load_topology(BAD_TOPO)
                for node in topo.nodes:
                    self.assertEqual(http_get(node.port, "/version")["version"],
                                     "old")
                print("[7] impossible release rejected before first switch")
            finally:
                os.kill(ctrl.pid, signal.SIGTERM)
                ctrl.wait(timeout=10)
                log.close()
        finally:
            subprocess.run([PY, "-I", os.path.join(ROOT, "scripts", "fixture.py"),
                            "--topology", BAD_TOPO, "--data-dir", data_dir,
                            "down"], cwd=ROOT, check=True, capture_output=True)
            shutil.rmtree(data_dir, ignore_errors=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
