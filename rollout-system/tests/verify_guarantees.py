#!/usr/bin/env python3
"""Single offline acceptance command for the batch rollout guarantees.

Run from the project root (or anywhere; paths are resolved from this file):

    python3 -I tests/verify_guarantees.py

It boots the REAL system (entry + 4 node OS processes, a controller daemon,
SQLite persistence, HTTP hop-by-hop transport) on a freshly generated,
port-shifted copy of topologies/demo.json, injects the exact fault family
from the requirement, and prints readable assertions for four axes:

  批次归属  batch attribution  - partial batch + timeout + restart keeps the
                                  original batch identity / deterministic cmd
                                  ids; retries and late receipts belong to it.
  额度      forward quota      - duplicate delivery / confirmation and restart
                                  charge each original batch at most once; the
                                  plan completes inside its window and never
                                  exceeds it; every batch respects the cap.
  可达性    reachability        - version-aware symmetric links keep the fixed
                                  entry bidirectionally connected to every
                                  node at every sampled moment and at checkpoints.
  回退终态  rollback terminal   - rollback requested while pending restores each
                                  node's pre-release version batch by batch,
                                  keeps the used forward quota, and late
                                  old-generation messages (including a
                                  reachability-breaking n3->new jump) are fenced
                                  and cannot rewrite the rollback result.

The script exits 0 iff every assertion passes and the whole run finishes in
under 80 seconds.  Only the Python standard library is used; no network
access beyond 127.0.0.1.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from app.model import load_topology, is_connected, unreachable_nodes  # noqa: E402
from app.transport import compute_path, http_get, http_post, RouteError  # noqa: E402

LIMIT_SECONDS = 80.0
PY = sys.executable
TEMPLATE_TOPO = os.path.join(ROOT, "topologies", "demo.json")

G_ATTR = "批次归属"
G_QUOTA = "额度"
G_REACH = "可达性"
G_ROLL = "回退终态"

SPEC: Dict[str, Dict[str, str]] = {
    "n1": {"pre": "old", "target": "new", "relay": "mid"},
    "n2": {"pre": "old", "target": "new", "relay": "mid"},
    "n3": {"pre": "old", "target": "new", "relay": "mid"},
    "n4": {"pre": "old", "target": "new", "relay": "mid"},
}
NODES = list(SPEC)
OLD_MAP = {n: "old" for n in NODES}
NEW_MAP = {n: "new" for n in NODES}
CAP = 2
WINDOW = 4  # the demo plan needs exactly 4 batches -> window is fully used


# --------------------------------------------------------------------------- #
# tiny assertion reporter
# --------------------------------------------------------------------------- #
class Report:
    GROUP_TITLES = {
        G_ATTR: "断言组 1 · 批次归属：原批身份 / 确定性 cmd_id / 迟到回执归原批",
        G_QUOTA: "断言组 2 · 额度：重复投递或确认只占一次 / 不超窗口 / 批次上限",
        G_REACH: "断言组 3 · 可达性：固定入口与所有节点双向可达（含全程采样）",
        G_ROLL: "断言组 4 · 回退终态：逐批恢复发布前版本 / 迟到旧指令不得改写",
        "命令约束": "命令约束",
        "HARNESS": "脚本健康",
    }

    def __init__(self) -> None:
        self.passed = 0
        self.failed = 0
        self.lines: List[str] = []
        self._bannered: set = set()

    def section(self, title: str) -> None:
        bar = "=" * 76
        print(f"\n{bar}\n{title}\n{bar}", flush=True)

    def check(self, group: str, name: str, ok: bool,
              detail: str = "") -> bool:
        if group not in self._bannered:
            self._bannered.add(group)
            self.section(self.GROUP_TITLES.get(group, group))
        tag = "PASS" if ok else "FAIL"
        line = f"  [{tag}] {group} | {name}"
        if detail:
            line += f"  -- {detail}"
        print(line, flush=True)
        self.lines.append(line)
        if ok:
            self.passed += 1
        else:
            self.failed += 1
        return ok


REPORT = Report()


def free_port() -> int:
    import socket
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def log(msg: str) -> None:
    print(f"  .. {msg}", flush=True)


# --------------------------------------------------------------------------- #
# HTTP helpers (verifier side; default timeouts)
# --------------------------------------------------------------------------- #
def api_request(port: int, path: str, payload: Optional[dict] = None,
                timeout: float = 10.0) -> Tuple[int, dict]:
    if payload is None:
        req = urllib.request.Request(f"http://127.0.0.1:{port}{path}")
    else:
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}{path}",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        try:
            body = json.loads(exc.read().decode("utf-8"))
        except Exception:  # noqa: BLE001
            body = {"error": exc.reason}
        return exc.code, body


def wait_health(port: int, timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            http_get(port, "/health", timeout=2.0)
            return
        except RouteError:
            time.sleep(0.2)
    raise RuntimeError(f"service on port {port} never became healthy")


def wait_for(predicate, timeout: float, what: str) -> Any:
    deadline = time.time() + timeout
    last: Any = None
    while time.time() < deadline:
        try:
            last = predicate()
            if last:
                return last
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.25)
    raise AssertionError(f"timeout waiting for {what}; last={last!r}")


# --------------------------------------------------------------------------- #
# reachability sampler: continuous ground-truth BFS over version-aware links
# --------------------------------------------------------------------------- #
class ReachSampler(threading.Thread):
    def __init__(self, topo) -> None:
        super().__init__(daemon=True, name="reach-sampler")
        self.topo = topo
        self.stop_event = threading.Event()
        self.muted = threading.Event()
        self.samples = 0
        self.errors = 0
        self.violations: List[Tuple[float, Dict[str, str], List[str]]] = []

    def _versions(self) -> Dict[str, str]:
        versions = {self.topo.entry.name: self.topo.entry.fixed_version}
        for node in self.topo.nodes:
            versions[node.name] = http_get(node.port, "/version",
                                           timeout=2.0)["version"]
        return versions

    def run(self) -> None:
        while not self.stop_event.wait(0.4):
            if self.muted.is_set():
                continue  # planned process restart window; not a fabric fault
            try:
                versions = self._versions()
                self.samples += 1
                missing = unreachable_nodes(self.topo, versions)
                if missing:
                    self.violations.append((time.time(), versions, missing))
            except Exception:  # noqa: BLE001
                self.errors += 1

    def mute(self) -> None:
        self.muted.set()

    def unmute(self) -> None:
        self.muted.clear()

    def stop(self) -> None:
        self.stop_event.set()
        self.join(timeout=5)


# --------------------------------------------------------------------------- #
# main scenario
# --------------------------------------------------------------------------- #
def main() -> int:
    started = time.monotonic()
    keep = bool(os.environ.get("ROLLOUT_VERIFY_KEEP"))
    data_dir = tempfile.mkdtemp(prefix="rollout-verify-")
    logs_dir = os.path.join(data_dir, "logs")
    os.makedirs(logs_dir, exist_ok=True)
    topo_path = os.path.join(data_dir, "topology-verify.json")
    db_path = os.path.join(data_dir, "controller.db")
    api_port = free_port()
    ctrl_proc: Optional[subprocess.Popen] = None
    ctrl_log = None
    sampler: Optional[ReachSampler] = None
    failed_setup = False

    # Fleet processes keep the stock timing; only the controller under test
    # gets tighter retry/timeout knobs so the long-delay phase stays short.
    fleet_env = {k: v for k, v in os.environ.items()
                 if not k.startswith("ROLLOUT_")}
    controller_env = dict(fleet_env)
    controller_env.update({
        "ROLLOUT_HTTP_TIMEOUT": "1.5",
        "ROLLOUT_DISPATCH_RETRIES": "4",
        "ROLLOUT_BACKOFF": "0.2",
    })

    def fixture(*args: str, timeout: float = 90.0) -> subprocess.CompletedProcess:
        cmd = [PY, "-I", os.path.join(ROOT, "scripts", "fixture.py"),
               "--topology", topo_path, "--data-dir", data_dir, *args]
        proc = subprocess.run(cmd, cwd=ROOT, env=fleet_env,
                             capture_output=True, text=True, timeout=timeout)
        if proc.returncode != 0:
            raise RuntimeError(
                f"fixture {' '.join(args)} failed ({proc.returncode}):\n"
                f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}")
        return proc

    def start_controller() -> subprocess.Popen:
        nonlocal ctrl_log
        ctrl_log = open(os.path.join(logs_dir, "controller-verify.log"),
                        "a", encoding="utf-8")
        proc = subprocess.Popen(
            [PY, "-I", os.path.join(ROOT, "app", "controller.py"), "serve",
             "--db", db_path, "--port", str(api_port)],
            cwd=ROOT, stdout=ctrl_log, stderr=ctrl_log,
            stdin=subprocess.DEVNULL, start_new_session=True,
            env=controller_env)
        try:
            wait_health(api_port)
        except Exception:
            try:
                os.kill(proc.pid, signal.SIGKILL)
            except OSError:
                pass
            raise
        return proc

    def stop_controller(proc: Optional[subprocess.Popen]) -> None:
        if proc is None:
            return
        try:
            os.kill(proc.pid, signal.SIGTERM)
            proc.wait(timeout=10)
        except (ProcessLookupError, OSError, subprocess.TimeoutExpired):
            try:
                os.kill(proc.pid, signal.SIGKILL)
            except OSError:
                pass
        if ctrl_log is not None:
            try:
                ctrl_log.close()
            except OSError:
                pass

    def progress() -> dict:
        code, body = api_request(api_port, "/progress")
        if code != 200:
            raise RuntimeError(f"progress HTTP {code}: {body}")
        return body

    def wait_status(*terminal: str, timeout: float) -> dict:
        deadline = time.time() + timeout
        last: Optional[dict] = None
        while time.time() < deadline:
            try:
                last = progress()
                status = (last.get("release") or {}).get("status")
                if status in terminal:
                    return last
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.3)
        raise AssertionError(f"timeout waiting for status {terminal}; "
                             f"last={last if last is None else (last.get('release') or {}).get('status')}")

    def versions_direct(topo) -> Dict[str, str]:
        return {n: http_get(topo.node(n).port, "/version", timeout=2.0)["version"]
                for n in NODES}

    def fabric_versions(topo) -> Dict[str, str]:
        resp = http_post("127.0.0.1", topo.entry.port, "/discover",
                         {"visited": [], "ttl": 2 * (len(NODES) + 1)},
                         timeout=5.0)
        return dict(resp["versions"])

    def ctrl_conn() -> sqlite3.Connection:
        conn = sqlite3.connect(db_path, timeout=10)
        conn.row_factory = sqlite3.Row
        return conn

    def node_kv(node: str) -> Dict[str, str]:
        path = os.path.join(data_dir, "nodes", f"{node}.db")
        conn = sqlite3.connect(path, timeout=10)
        try:
            return {r[0]: r[1] for r in
                    conn.execute("SELECT k,v FROM kv").fetchall()}
        finally:
            conn.close()

    def node_applied(node: str) -> List[Tuple[str, str]]:
        path = os.path.join(data_dir, "nodes", f"{node}.db")
        conn = sqlite3.connect(path, timeout=10)
        try:
            return [(r[0], r[1]) for r in
                    conn.execute("SELECT cmd_id, version FROM applied").fetchall()]
        finally:
            conn.close()

    def wait_log_marker(name: str, needle: str, timeout: float) -> bool:
        path = os.path.join(logs_dir, f"{name}.log")
        deadline = time.time() + timeout
        seen = ""
        while time.time() < deadline:
            try:
                with open(path, "r", encoding="utf-8", errors="replace") as fh:
                    seen = fh.read()
                if needle in seen:
                    return True
            except FileNotFoundError:
                pass
            time.sleep(0.3)
        log(f"marker {needle!r} not found in {path}; tail:\n{seen[-800:]}")
        return False

    try:
        # ---- build a private, port-shifted topology ----------------------- #
        with open(TEMPLATE_TOPO, "r", encoding="utf-8") as fh:
            topo_data = json.load(fh)
        topo_data["entry"]["port"] = free_port()
        used = {topo_data["entry"]["port"]}
        for node in topo_data["nodes"]:
            port = free_port()
            while port in used:
                port = free_port()
            used.add(port)
            node["port"] = port
        with open(topo_path, "w", encoding="utf-8") as fh:
            json.dump(topo_data, fh, ensure_ascii=False, indent=2)
        topo = load_topology(topo_path)
        entry_port = topo.entry.port
        log(f"private topology: entry={entry_port} "
            f"nodes={ {n.name: n.port for n in topo.nodes} }")

        # ---- boot real fleet + controller -------------------------------- #
        fixture("up")
        ctrl_proc = start_controller()
        sampler = ReachSampler(topo)
        sampler.start()
        log("fleet and controller are up; reachability sampler running")

        # =================================================================== #
        # PHASE A: partial batch + timeout/loss + restart, original plan that
        # exactly uses the window must auto-complete without quota inflation
        # =================================================================== #
        # Arm the fault family before submission so the first batch sees it:
        #  n2: first two switch commands are dropped before applying (duplicate
        #      delivery retries of the SAME deterministic cmd_id)
        #  n3: two applied switches lose their acks (late receipts / idempotent)
        #  n4: 2.8s handler delay -> controller-side 1.5s timeouts, late apply
        fixture("fault", "n2", "--drop", "2")
        fixture("fault", "n3", "--ackloss", "2")
        fixture("fault", "n4", "--delay", "2.8")

        code, submitted = api_request(api_port, "/release", {
            "topology": topo_path, "spec": SPEC,
            "batch_cap": CAP, "forward_window": WINDOW})
        REPORT.check(G_ATTR, "提交被接受（202 running）",
                     code == 202 and submitted.get("status") == "running",
                     f"http={code} status={submitted.get('status')}")
        plan_a: List[Dict[str, str]] = submitted.get("planned_batches", [])
        REPORT.check(G_ATTR, "原计划为 4 个批次（窗口=4 被计划用满）",
                    len(plan_a) == WINDOW, f"plan={plan_a}")
        REPORT.check(G_QUOTA, "原计划每个批次成员数 ≤ 单批上限 2",
                     all(len(b) <= CAP for b in plan_a),
                     f"sizes={[len(b) for b in plan_a]}")

        # Let the first original batch be durably counted, then restart a node
        # and the controller mid-release (state survives in SQLite).
        wait_for(lambda: (progress().get("release") or {})
                 .get("batches_used", 0) >= 1, 20.0, "first batch counted")
        sampler.mute()  # expected direct-probe outage while n1 is rebooted
        fixture("restart", "n1")
        sampler.unmute()
        stop_controller(ctrl_proc)
        ctrl_proc = start_controller()
        log("node n1 and controller restarted; durable batch ledger resumes")

        done_a = wait_status("completed", timeout=60.0)
        versions_a = versions_direct(topo)
        REPORT.check(G_ATTR,
                     "故障解除后原计划自动完成，4 节点均到目标版本 new",
                     versions_a == NEW_MAP, f"versions={versions_a}")

        conn = ctrl_conn()
        rel_a = dict(conn.execute(
            "SELECT * FROM release WHERE id=1").fetchone())
        epoch_a = int(rel_a["epoch"])
        rows_a = [dict(r) for r in conn.execute(
            "SELECT * FROM batch_log WHERE direction='fw' AND epoch=? "
            "ORDER BY seq", (epoch_a,))]
        plan_match = (len(rows_a) == len(plan_a) and all(
            json.loads(r["members_json"]) == plan_a[i]
            for i, r in enumerate(rows_a)))
        REPORT.check(G_ATTR,
                     "批次台账逐行保留原批 batch_id/顺序/成员（重启后仍归原批）",
                     plan_match and [r["seq"] for r in rows_a] ==
                     list(range(1, len(plan_a) + 1)),
                     f"batch_ids={[r['batch_id'] for r in rows_a]}")
        REPORT.check(G_QUOTA, "台账每批成员数遵守节点数上限",
                     all(len(json.loads(r["members_json"])) <= CAP
                         for r in rows_a))

        fw_ids = [r[0] for r in conn.execute(
            "SELECT cmd_id FROM commands WHERE cmd_id LIKE 'sw-e%-fw-%'")]
        id_pattern = re.compile(rf"^sw-e{epoch_a}-fw-n[1-4]-(mid|new)$")
        REPORT.check(G_ATTR,
                     "8 个节点级切换各有唯一确定性 cmd_id（重试/迟到回执归同一条）",
                     len(fw_ids) == 8 and len(set(fw_ids)) == 8
                     and all(id_pattern.match(c) for c in fw_ids),
                     f"ids={sorted(fw_ids)}")

        ledger_ok, ledger_detail = True, []
        for n in NODES:
            applied = node_applied(n)
            fw = sorted(cid for cid, _v in applied if "-fw-" in cid)
            expected = sorted({f"sw-e{epoch_a}-fw-{n}-mid",
                               f"sw-e{epoch_a}-fw-{n}-new"})
            kv = node_kv(n)
            ok = fw == expected and kv.get("active_version") == "new"
            ledger_ok = ledger_ok and ok
            ledger_detail.append(f"{n}:{fw}")
        REPORT.check(G_ATTR,
                     "每个节点落账恰好含本链两次正向切换（重复投递不重复切换）",
                     ledger_ok, "; ".join(ledger_detail))

        used_a = int(rel_a["batches_used"])
        counted_rows = sum(1 for r in rows_a
                           if r["counted"] == 1 and r["status"] == "done")
        batch_events = conn.execute(
            "SELECT COUNT(*) c FROM events WHERE kind='batch_completed'"
        ).fetchone()["c"]
        idem_events = conn.execute(
            "SELECT COUNT(*) c FROM events WHERE kind='switch_confirmed' "
            "AND detail LIKE '%\"idempotent\": true%'"
        ).fetchone()["c"]
        conn.close()
        REPORT.check(G_QUOTA,
                     "batches_used=4，恰好等于原计划批数（超时/重启/重复均不增额）",
                     used_a == WINDOW, f"batches_used={used_a}")
        REPORT.check(G_QUOTA,
                     "每批只在 counted 0->1 时计一次：台账计数行数 == batches_used",
                     counted_rows == used_a == WINDOW,
                     f"counted_rows={counted_rows} used={used_a}")
        REPORT.check(G_QUOTA,
                     "正向额度始终不超过维护窗口",
                     used_a <= int(rel_a["forward_window"]) == WINDOW,
                     f"used={used_a} window={rel_a['forward_window']}")
        REPORT.check(G_QUOTA, "batch_completed 事件恰好 4 条（无重复记账）",
                     int(batch_events) == WINDOW, f"events={batch_events}")
        REPORT.check(G_QUOTA,
                     "注入的丢回执/丢包触发了幂等确认（重复确认不占新额度）",
                     int(idem_events) >= 1, f"idempotent_events={idem_events}")

        # ---- reachability at phase-A completion (fabric + model) ---------- #
        fab_a = fabric_versions(topo)
        REPORT.check(G_REACH, "A 完成态：入口 /discover 泛洪返回全部节点",
                     all(n in fab_a for n in NODES),
                     f"discovered={sorted(fab_a)}")
        REPORT.check(G_REACH, "A 完成态：当前版本集合下 BFS 全节点可达",
                     is_connected(topo, versions_a),
                     f"unreachable={unreachable_nodes(topo, versions_a)}")

        # ---- rollback the faulted release: quota preserved ---------------- #
        code, rb = api_request(api_port, "/rollback", {})
        REPORT.check(G_ROLL, "未决/完成态可请求回退（202 rolling_back）",
                     code == 202 and rb.get("status") == "rolling_back",
                     f"http={code} {rb.get('status')}")
        wait_status("rolled_back", timeout=45.0)
        versions_rb1 = versions_direct(topo)
        conn = ctrl_conn()
        rel_rb1 = dict(conn.execute("SELECT * FROM release WHERE id=1").fetchone())
        conn.close()
        REPORT.check(G_ROLL, "A 回退终态：逐批恢复后全部节点回到发布前 old",
                     versions_rb1 == OLD_MAP, f"versions={versions_rb1}")
        REPORT.check(G_QUOTA,
                     "回退不占用正向窗口，已用正向额度 4 完整保留",
                     int(rel_rb1["batches_used"]) == WINDOW,
                     f"batches_used={rel_rb1['batches_used']}")
        REPORT.check(G_REACH, "A 回退终态：入口到所有节点双向可达",
                     is_connected(topo, versions_rb1)
                     and all(n in fabric_versions(topo) for n in NODES),
                     f"versions={versions_rb1}")
        fixture("fault", "n4", "--delay", "0")

        # =================================================================== #
        # PHASE B: a fresh release whose old-batch switch is still in flight
        # (long handler delay) when rollback is requested; late old-generation
        # writes must be fenced and must not rewrite the rollback terminal.
        # =================================================================== #
        fixture("fault", "n3", "--delay", "9")  # switch-only latency
        code, sub_b = api_request(api_port, "/release", {
            "topology": topo_path, "spec": SPEC,
            "batch_cap": CAP, "forward_window": WINDOW})
        plan_b = sub_b.get("planned_batches", [])
        epoch_b = int(sub_b.get("epoch", 2))
        gen_b = int(sub_b.get("write_gen", 3))
        REPORT.check(G_ATTR, "后续发布的批次仍遵守单批节点数上限",
                      code == 202 and len(plan_b) == WINDOW
                      and all(len(b) <= CAP for b in plan_b),
                      f"epoch={epoch_b} gen={gen_b} plan={plan_b}")

        wait_for(lambda: (progress().get("release") or {})
                 .get("batches_used", 0) >= 1, 20.0, "phase B first batch")
        # Request rollback while the n3 old-batch switch is still sleeping.
        code, rb_b = api_request(api_port, "/rollback", {})
        REPORT.check(G_ROLL, "旧批未决期间回退请求被接受",
                      code == 202 and rb_b.get("status") == "rolling_back",
                      f"http={code} gen={rb_b.get('write_gen')}")
        rb_gen = int(rb_b.get("write_gen") or gen_b + 1)
        wait_status("rolled_back", timeout=50.0)
        log("phase B rollback reached terminal; waiting for the delayed "
            "old switch handler to wake and hit the fence")

        stale_marker = wait_log_marker(
            "n3", f"STALE command sw-e{epoch_b}-fw-n3-mid", timeout=25.0)
        REPORT.check(G_ROLL,
                     "真实在途的旧批切换延迟生效时被节点代次栅栏拒绝（日志留证）",
                     stale_marker,
                     f"cmd=sw-e{epoch_b}-fw-n3-mid gen={gen_b} fence={rb_gen}")

        # The marker proves the first sleeping old handler was fenced.  Clear
        # the sticky switch delay now: it only affected handlers that read it
        # before the marker; already-sleeping threads keep their own timer, and
        # the deterministic barrage below must reach the fence immediately.
        fixture("fault", "n3", "--delay", "0")
        # Let every retry-spawned sleeping handler (same deterministic id) wake
        # and hit the fence so terminal state is judged after all late writers.
        time.sleep(6.0)

        # Deterministic late-message barrage straight through the fixed entry:
        # ancient generation (gen=1) switch instructions, including the
        # n3 -> new jump that would partition the demo fabric if applied.
        cur = versions_direct(topo)
        late_rows: List[Tuple[str, str, int, dict]] = []
        for n in NODES:
            for target in ("mid", "new"):
                cmd_id = f"late-old-gen1-{n}-{target}"
                path = compute_path(topo, n, cur)
                try:
                    resp = http_post("127.0.0.1", entry_port, "/command", {
                        "cmd_id": cmd_id, "node": n, "op": "switch",
                        "version": target, "gen": 1, "path": path}, timeout=5.0)
                    late_rows.append((n, target, 200, resp))
                except RouteError as exc:
                    late_rows.append((n, target, 503,
                                      {"status": "error", "error": str(exc)}))
        stale_barrage = all(row[3].get("status") == "stale"
                            for row in late_rows)
        REPORT.check(G_ROLL,
                     "迟到的旧代指令（含 n3->new 断链跳变）全部返回 stale 且零写入",
                     stale_barrage,
                     "; ".join(f"{n}->{t}:{resp.get('status')}"
                               for n, t, _code, resp in late_rows))

        # A late command carrying the *previous* release generation is fenced
        # by the rollback generation as well.
        path_n3 = compute_path(topo, "n3", versions_direct(topo))
        try:
            resp_prev = http_post("127.0.0.1", entry_port, "/command", {
                "cmd_id": f"late-prev-gen{gen_b}-n3-new", "node": "n3",
                "op": "switch", "version": "new", "gen": gen_b,
                "path": path_n3}, timeout=5.0)
            prev_stale = resp_prev.get("status") == "stale"
            prev_detail = f"resp={resp_prev}"
        except RouteError as exc:
            prev_stale = False
            prev_detail = f"RouteError: {exc}"
        REPORT.check(G_ROLL,
                     f"上一正向代次 gen={gen_b} 的迟到 n3->new 同样被拒",
                     prev_stale, prev_detail)

        versions_final = versions_direct(topo)
        REPORT.check(G_ROLL,
                     "回退终态断言：所有节点保持发布前版本 old，迟到消息未改写",
                     versions_final == OLD_MAP, f"versions={versions_final}")
        REPORT.check(G_REACH,
                     "迟到消息冲击后：入口 /discover 仍返回全部节点且 BFS 全可达",
                     all(n in fabric_versions(topo) for n in NODES)
                     and is_connected(topo, versions_final),
                     f"unreachable={unreachable_nodes(topo, versions_final)}")

        fence_detail = []
        fence_ok = True
        ledger_clean = True
        for n in NODES:
            kv = node_kv(n)
            fence = int(kv.get("fence_gen", "0"))
            fence_detail.append(f"{n}:fence={fence}")
            fence_ok = fence_ok and fence == rb_gen
            applied = node_applied(n)
            if any(cid.startswith("late-") for cid, _v in applied):
                ledger_clean = False
            if n == "n3":
                # the delayed original old-batch write must not be ledgered
                if any(cid == f"sw-e{epoch_b}-fw-n3-mid" for cid, _v in applied):
                    ledger_clean = False
        REPORT.check(G_ROLL,
                     f"每个节点持久化栅栏都推进到回退代次 gen={rb_gen}",
                     fence_ok, "; ".join(fence_detail))
        REPORT.check(G_ROLL,
                     "节点落账表无任何迟到指令写入（栅栏拒绝发生在提交之前）",
                     ledger_clean)

        conn = ctrl_conn()
        rel_b = dict(conn.execute("SELECT * FROM release WHERE id=1").fetchone())
        counted_b = conn.execute(
            "SELECT COUNT(*) c FROM batch_log WHERE direction='fw' "
            "AND epoch=? AND counted=1", (epoch_b,)).fetchone()["c"]
        conn.close()
        REPORT.check(G_QUOTA,
                     "第二发布额度与台账一致且未超窗口（回退不改写计数）",
                     int(rel_b["batches_used"]) == int(counted_b)
                     <= WINDOW,
                     f"used={rel_b['batches_used']} counted_rows={counted_b}")

        # ---- whole-run reachability sampling verdict ---------------------- #
        sampler.stop()
        sample_count = sampler.samples
        sample_errors = sampler.errors
        violations = list(sampler.violations)
        sampler = None
        REPORT.check(G_REACH,
                     f"全程每 0.4s 采样一次版本感知连通图，共 {sample_count} 次采样",
                     sample_count > 0, f"sampler_errors={sample_errors}")
        REPORT.check(G_REACH, "全程连通性采样零违规（任一中间子集/迟到生效均保持可达）",
                     not violations and sample_errors == 0,
                     f"violations={len(violations)}"
                     + (f" first={violations[0][2]}" if violations else ""))

        elapsed = time.monotonic() - started
        REPORT.check("命令约束", f"整条命令在 {LIMIT_SECONDS:.0f}s 内完成",
                     elapsed <= LIMIT_SECONDS, f"elapsed={elapsed:.1f}s")

    except Exception as exc:  # noqa: BLE001
        failed_setup = True
        REPORT.check("HARNESS", "验证脚本自身无异常", False,
                     f"{type(exc).__name__}: {exc}")
        import traceback
        traceback.print_exc()
    finally:
        if sampler is not None:
            sampler.stop()
        stop_controller(ctrl_proc)
        try:
            fixture("down", timeout=60.0)
        except Exception as exc:  # noqa: BLE001
            print(f"[cleanup] fixture down failed: {exc}", flush=True)
        if keep or REPORT.failed > 0 or failed_setup:
            print(f"\n[debug] data dir kept for inspection: {data_dir}",
                  flush=True)
        else:
            shutil.rmtree(data_dir, ignore_errors=True)

    # ---- final readable summary ------------------------------------------ #
    elapsed = time.monotonic() - started
    print("\n" + "#" * 76, flush=True)
    print(f"断言汇总: PASS={REPORT.passed}  FAIL={REPORT.failed}  "
          f"耗时={elapsed:.1f}s / 上限 {LIMIT_SECONDS:.0f}s", flush=True)
    if REPORT.failed == 0 and elapsed <= LIMIT_SECONDS:
        print("RESULT: PASS —— 批次归属 / 额度 / 可达性 / 回退终态全部断言通过",
              flush=True)
        print("#" * 76, flush=True)
        return 0
    print("RESULT: FAIL —— 存在未通过断言（见上方 [FAIL] 行）", flush=True)
    print("#" * 76, flush=True)
    return 1


if __name__ == "__main__":
    try:
        sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)  # type: ignore[attr-defined]
        sys.stderr.reconfigure(encoding="utf-8")  # type: ignore[attr-defined]
    except Exception:  # noqa: BLE001
        pass
    raise SystemExit(main())
