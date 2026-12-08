"""Controller engine: reconciliation, batch execution, pause/resume/rollback.

The controller never assumes its own bookkeeping is correct after a fault.
Every worker cycle starts with a *discovery* round through the entry: the
returned version map is the ground truth.  Nodes missing from that map are
marked "unverified" and the operation waits (with bounded retries) until the
network heals.

Switch commands carry deterministic command ids and are idempotent at the
node (applied-command ledger), so lost acks, duplicated deliveries and
controller restarts converge without double-switching.
"""
from __future__ import annotations

import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Mapping, Optional

from .model import Topology, load_topology, unreachable_nodes
from .planner import Plan, PlanRejected, plan_forward, plan_rollback
from .store import ControllerStore
from .transport import RouteError, compute_path, http_get_along_path, http_post

RECONCILE_RETRIES = 60
# Timing knobs (defaults preserve the original, gentle timing); the offline
# acceptance command runs its controller with tighter values so the whole
# assertion suite stays comfortably inside the 80s budget.
DISPATCH_RETRIES = int(os.environ.get("ROLLOUT_DISPATCH_RETRIES", "8"))
BACKOFF = float(os.environ.get("ROLLOUT_BACKOFF", "0.5"))
FENCE_RETRIES = 6

# controller statuses
IDLE = "idle"
RUNNING = "running"
PAUSED = "paused"
COMPLETED = "completed"
ROLLING_BACK = "rolling_back"
ROLLED_BACK = "rolled_back"
REJECTED = "rejected"
FAILED = "failed"


class EngineError(RuntimeError):
    pass


class Controller:
    def __init__(self, db_path: str):
        self.store = ControllerStore(db_path)
        self._wake = threading.Event()
        self._lock = threading.RLock()
        self._worker: Optional[threading.Thread] = None
        self._bootstrap_worker()

    # ------------------------------------------------------------------ setup
    def _bootstrap_worker(self) -> None:
        rel = self.store.get_release()
        if rel and rel["status"] in (RUNNING, ROLLING_BACK):
            self._start_worker()

    def _start_worker(self) -> None:
        with self._lock:
            if self._worker and self._worker.is_alive():
                return
            self._worker = threading.Thread(target=self._worker_loop,
                                            daemon=True, name="controller-worker")
            self._worker.start()

    # --------------------------------------------------------------- discovery
    def _discover(self, topo: Topology) -> Optional[Dict[str, str]]:
        try:
            resp = http_post("127.0.0.1", topo.entry.port, "/discover",
                             {"visited": [], "ttl": 2 * (len(topo.nodes) + 1)})
            return dict(resp["versions"])
        except RouteError as exc:
            self.store.event("discovery_failed", {"error": str(exc)})
            return None

    def reconcile(self, topo: Topology) -> Optional[Dict[str, str]]:
        """Discover ground-truth versions; update store; return map or None.

        Returns None unless EVERY node is present: a partial map would cause
        KeyErrors downstream because planning and path computation index the
        full topology.  Missing nodes are flagged unverified and the worker
        retries on its next cycle once the network heals.
        """
        versions = self._discover(topo)
        if versions is None:
            self.store.mark_unverified_all()
            return None
        complete = all(n in versions for n in topo.node_names)
        for name in topo.node_names:
            if name in versions:
                self.store.update_version(
                    name, versions[name], verified=complete)
            else:
                self.store.mark_unverified_one(name)
        if not complete:
            missing = [n for n in topo.node_names if n not in versions]
            self.store.event("incomplete_discovery", {"missing": missing})
            return None
        return {n: versions[n] for n in topo.node_names}

    # ------------------------------------------------------------------ public
    def submit_release(self, topology_path: str,
                       spec: Mapping[str, Mapping[str, str]],
                       batch_cap: int, forward_window: int) -> Dict[str, Any]:
        with self._lock:
            rel = self.store.get_release()
            if rel and rel["status"] in (RUNNING, PAUSED, ROLLING_BACK):
                raise EngineError(
                    f"a release is already active (status={rel['status']}); "
                    "roll it back or let it finish first")
            topo = load_topology(topology_path)
            # always read the ground truth at submission; stale local records
            # from an earlier, finished release must not be trusted
            current = self._bootstrap_versions(topo)
            prior_epoch = rel["epoch"] if rel else 0
            epoch = prior_epoch + 1
            # write_gen is monotonic across submissions and rollback phases on
            # this controller DB; nodes fence older generations.
            prior_gen = int(rel["write_gen"]) if rel and rel.get("write_gen") else 0
            write_gen = prior_gen + 1
            try:
                plan = plan_forward(topo, spec, current,
                                    batch_cap=batch_cap,
                                    forward_window=forward_window)
            except PlanRejected as exc:
                self.store.event("release_rejected",
                                 {"reason": exc.reason,
                                  "unreachable": exc.unreachable})
                # rejection happens BEFORE the first node switches
                self.store.save_release(
                    status=REJECTED, topology_path=topology_path,
                    spec_json=_j(spec), chains_json=_j({}),
                    pre_json=_j(current), batch_cap=batch_cap,
                    forward_window=forward_window, batches_used=0,
                    epoch=epoch, write_gen=write_gen)
                raise
            chains = plan.chains
            self.store.save_release(
                status=RUNNING, topology_path=topology_path,
                spec_json=_j(spec), chains_json=_j(chains),
                pre_json=_j(current), batch_cap=batch_cap,
                forward_window=forward_window, batches_used=0,
                epoch=epoch, write_gen=write_gen)
            # Durable attribution of the ORIGINAL plan batches: every retry,
            # late receipt, timeout and restart resumes these same rows and
            # each row charges the forward quota at most once.
            self.store.replace_batches("fw", epoch, plan.batches)
            self.store.event("release_accepted",
                             {"batches": plan.batches, "chains": chains,
                              "window": forward_window, "cap": batch_cap,
                              "epoch": epoch, "write_gen": write_gen})
            if not plan.batches:
                self.store.set_status(COMPLETED)
                self.store.event("release_completed", {"note": "already at goal"})
            else:
                self._start_worker()
            return {"status": RUNNING if plan.batches else COMPLETED,
                    "planned_batches": plan.batches,
                    "epoch": epoch, "write_gen": write_gen}

    def pause(self) -> Dict[str, Any]:
        rel = self._require_release()
        if rel["status"] != RUNNING:
            raise EngineError(f"pause requires status=running (got {rel['status']})")
        self.store.set_status(PAUSED)
        self.store.event("pause_requested", {})
        return {"status": PAUSED}

    def resume(self) -> Dict[str, Any]:
        rel = self._require_release()
        if rel["status"] != PAUSED:
            raise EngineError(f"resume requires status=paused (got {rel['status']})")
        self.store.set_status(RUNNING)
        self.store.event("resume_requested", {})
        self._wake.set()
        self._start_worker()
        return {"status": RUNNING}

    def rollback(self) -> Dict[str, Any]:
        rel = self._require_release()
        if rel["status"] not in (RUNNING, PAUSED, COMPLETED):
            raise EngineError(
                f"rollback requires running/paused/completed (got {rel['status']})")
        topo = load_topology(rel["topology_path"])
        actual = self.reconcile(topo)
        if actual is None:
            raise EngineError("cannot start rollback: fleet currently unreachable")
        try:
            plan = plan_rollback(topo, rel["chains"] or self._fallback_chains(rel),
                                 rel["pre"], actual, rel["batch_cap"])
        except PlanRejected as exc:
            raise EngineError(f"rollback impossible: {exc.reason}") from exc
        # Open a new write generation: every rollback command and the fence
        # barrier broadcast carry it, so late old-batch switch messages (even
        # ones still sleeping in a node handler) can never rewrite the
        # rollback terminal state.
        write_gen = int(rel.get("write_gen") or 1) + 1
        self.store.save_release(status=ROLLING_BACK, write_gen=write_gen)
        self.store.event("rollback_started",
                         {"batches": plan.batches, "write_gen": write_gen})
        self._wake.set()
        self._start_worker()
        return {"status": ROLLING_BACK, "planned_batches": plan.batches,
                "write_gen": write_gen}

    def progress(self) -> Dict[str, Any]:
        rel = self.store.get_release()
        nodes = self.store.get_versions()
        out: Dict[str, Any] = {"release": None, "nodes": nodes, "events": self.store.events(20)}
        if rel:
            topo = load_topology(rel["topology_path"])
            verified_map = {n: s["version"] for n, s in nodes.items() if s["verified"]}
            unreachable = (unreachable_nodes(topo, verified_map)
                           if len(verified_map) == len(topo.nodes) else
                           [n for n in topo.node_names if not nodes.get(n, {}).get("verified")])
            out["release"] = {k: rel[k] for k in
                              ("status", "batch_cap", "forward_window",
                               "batches_used", "pre", "chains", "spec")}
            out["release"]["unreachable_or_unverified"] = unreachable
        return out

    # ------------------------------------------------------------------ worker
    def _worker_loop(self) -> None:
        while True:
            rel = self.store.get_release()
            if rel is None or rel["status"] in (COMPLETED, ROLLED_BACK,
                                                 REJECTED, FAILED):
                return
            if rel["status"] == PAUSED:
                self._wake.wait(timeout=1.0)
                self._wake.clear()
                continue
            try:
                if rel["status"] == RUNNING:
                    self._run_forward_cycle(rel)
                elif rel["status"] == ROLLING_BACK:
                    self._run_rollback_cycle(rel)
            except Exception as exc:  # keep the worker alive; retry next cycle
                self.store.event("worker_error", {"error": repr(exc)})
            time.sleep(BACKOFF)

    def _run_forward_cycle(self, rel: Dict[str, Any]) -> None:
        topo = load_topology(rel["topology_path"])
        actual = self.reconcile(topo)
        if actual is None:
            return
        goal = {n: rel["spec"][n]["target"] for n in topo.node_names}
        if all(actual.get(n) == goal[n] for n in topo.node_names):
            self.store.set_status(COMPLETED)
            self.store.event("release_completed", {"versions": actual})
            return
        rows = self.store.get_batches(direction="fw", epoch=rel["epoch"])
        if rows:
            # Resume the ORIGINAL planned batches with stable attribution;
            # ground-truth discovery inside each dispatch absorbs partial
            # effects, lost receipts and restarts.
            self._execute_durable_forward(topo, rel, rows)
            return
        self._run_forward_cycle_replan(rel, topo, actual)

    def _run_forward_cycle_replan(self, rel: Dict[str, Any],
                                  topo: Topology,
                                  actual: Dict[str, str]) -> None:
        """Fallback for releases without a durable batch ledger."""
        try:
            plan = plan_forward(topo, rel["spec"], actual,
                                rel["batch_cap"],
                                rel["forward_window"] - rel["batches_used"])
        except PlanRejected as exc:
            self.store.set_status(FAILED)
            self.store.event("forward_replan_failed", {"reason": exc.reason})
            return
        self._execute_batches(topo, plan, rel, is_rollback=False)

    def _execute_durable_forward(self, topo: Topology,
                                 rel: Dict[str, Any],
                                 rows: List[Dict[str, Any]]) -> None:
        """Walk the persisted original batch sequence, one row at a time."""
        for row in rows:
            status = self.store.get_release()["status"]
            if status == PAUSED:
                self.store.event("paused_at_batch_boundary",
                                 {"batch_id": row["batch_id"]})
                return
            if status != RUNNING:
                # A rollback was requested while the old release was pending.
                # The in-flight batch is settled first (below), then the worker
                # switches phase; unstarted original batches are superseded and
                # never charged.
                return
            if row["counted"]:
                continue
            batch = row["members"]
            self.store.mark_batch_in_progress(row["batch_id"])
            result = self._dispatch_batch(
                topo, batch, "fw", gen=rel.get("write_gen", 1))
            if result is None:
                self.store.event("batch_aborted_will_reconcile",
                                 {"batch_id": row["batch_id"], "batch": batch})
                return
            # Atomic once-only quota charge tied to this original batch id.
            counted = self.store.complete_forward_batch(row["batch_id"])
            if counted:
                used = self.store.get_release()["batches_used"]
                self.store.event("batch_completed",
                                 {"batch_id": row["batch_id"], "batch": batch,
                                  "batches_used": used})

    def _run_rollback_cycle(self, rel: Dict[str, Any]) -> None:
        topo = load_topology(rel["topology_path"])
        actual = self.reconcile(topo)
        if actual is None:
            return
        pre = rel["pre"]
        if all(actual.get(n) == pre[n] for n in topo.node_names):
            self.store.set_status(ROLLED_BACK)
            self.store.event("rollback_completed", {"versions": actual})
            return
        # Barrier first: every node learns the new write generation, including
        # nodes that already sit at their pre-release version and therefore
        # receive no reverse switch.  Late old-generation commands are then
        # rejected at the node instead of rewriting the rollback result.
        self._broadcast_fence(topo, rel, actual)
        try:
            plan = plan_rollback(topo, rel["chains"] or self._fallback_chains(rel),
                                 pre, actual, rel["batch_cap"])
        except PlanRejected as exc:
            self.store.event("rollback_replan_failed", {"reason": exc.reason})
            return
        self._execute_batches(topo, plan, rel, is_rollback=True)

    def _broadcast_fence(self, topo: Topology, rel: Dict[str, Any],
                         actual: Dict[str, str]) -> None:
        gen = int(rel.get("write_gen") or 1)
        epoch = rel["epoch"]
        for node in topo.node_names:
            cmd_id = f"fence-e{epoch}-g{gen}-{node}"
            payload = {"cmd_id": cmd_id, "node": node, "op": "fence",
                       "gen": gen, "path": [topo.entry.name, node]}
            fenced = False
            for attempt in range(1, FENCE_RETRIES + 1):
                current = self.reconcile(topo) or actual
                try:
                    payload["path"] = compute_path(topo, node, current)
                    resp = http_post("127.0.0.1", topo.entry.port,
                                     "/command", payload)
                    if resp.get("status") == "fenced":
                        fenced = True
                        break
                except RouteError as exc:
                    self.store.event("fence_broadcast_retry",
                                     {"node": node, "gen": gen,
                                      "attempt": attempt, "error": str(exc)})
                    time.sleep(BACKOFF)
            if not fenced:
                self.store.event("fence_broadcast_failed",
                                 {"node": node, "gen": gen})

    def _execute_batches(self, topo: Topology, plan: Plan,
                         rel: Dict[str, Any], *, is_rollback: bool) -> None:
        direction = "rb" if is_rollback else "fw"
        for batch in plan.batches:
            status = self.store.get_release()["status"]
            if status == PAUSED and not is_rollback:
                self.store.event("paused_at_batch_boundary", {})
                return
            if is_rollback and status != ROLLING_BACK:
                return
            if not is_rollback and status != RUNNING:
                return
            result = self._dispatch_batch(
                topo, batch, direction, gen=rel.get("write_gen", 1))
            if result is None:
                self.store.event("batch_aborted_will_reconcile", {"batch": batch})
                return
            if not is_rollback:
                used = self.store.get_release()["batches_used"] + 1
                self.store.save_release(batches_used=used)
                self.store.event("batch_completed",
                                 {"batch": batch, "batches_used": used})
            else:
                self.store.event("rollback_batch_completed", {"batch": batch})

    def _dispatch_batch(self, topo: Topology, batch: Mapping[str, str],
                        direction: str,
                        gen: Optional[int] = None) -> Optional[Dict[str, str]]:
        """Send one safe batch; return confirmed versions or None on failure."""
        confirmed: Dict[str, str] = {}
        failures: Dict[str, str] = {}
        rel = self.store.get_release()
        epoch = rel["epoch"]
        if gen is None:
            gen = int(rel.get("write_gen") or 1)

        def send_one(node: str, version: str) -> None:
            # deterministic per (release epoch, direction, node, target version):
            # retries and restarts reuse the id (node-side dedup), while the
            # forward pass and the rollback pass never collide on it.
            cmd_id = f"sw-e{epoch}-{direction}-{node}-{version}"
            for attempt in range(1, DISPATCH_RETRIES + 1):
                if direction == "fw" and \
                        self.store.get_release()["status"] == PAUSED:
                    failures[node] = "paused before dispatch"
                    return
                actual = self.reconcile(topo)
                if actual is None:
                    time.sleep(BACKOFF)
                    continue
                if actual.get(node) == version:
                    confirmed[node] = version
                    self.store.update_version(node, version, verified=True)
                    # Distinguish "already applied, ack was lost" (the node's
                    # ledger contains our command id) from a version reached by
                    # some earlier operation. The query travels through the
                    # same version-aware path as every other control message.
                    try:
                        path = compute_path(topo, node, actual)
                        q = http_get_along_path(topo, path, f"/applied/{cmd_id}")
                        if q.get("applied"):
                            self.store.event("switch_confirmed", {
                                "node": node, "version": version,
                                "cmd_id": cmd_id, "idempotent": True})
                    except RouteError:
                        # read-only probe is best effort; the version itself
                        # is already confirmed by discovery above
                        pass
                    return
                try:
                    path = compute_path(topo, node, actual)
                except RouteError as exc:
                    self.store.event("route_unavailable",
                                     {"node": node, "error": str(exc),
                                      "attempt": attempt})
                    time.sleep(BACKOFF)
                    continue
                payload = {"cmd_id": cmd_id, "node": node, "op": "switch",
                           "version": version, "gen": gen, "path": path}
                self.store.record_command(cmd_id, node, "switch", payload, "sent")
                try:
                    resp = http_post("127.0.0.1", topo.entry.port,
                                     "/command", payload)
                except RouteError as exc:
                    self.store.event("command_failed",
                                     {"node": node, "cmd_id": cmd_id,
                                      "error": str(exc), "attempt": attempt})
                    time.sleep(BACKOFF)
                    continue
                if resp.get("status") == "stale":
                    # A newer rollback generation has fenced this old writer.
                    failures[node] = "stale command fenced by newer generation"
                    self.store.event("switch_fenced",
                                     {"node": node, "cmd_id": cmd_id,
                                      "gen": gen,
                                      "fence": resp.get("fence")})
                    return
                if resp.get("version") == version:
                    confirmed[node] = version
                    self.store.update_version(node, version, verified=True)
                    self.store.event("switch_confirmed",
                                     {"node": node, "version": version,
                                      "cmd_id": cmd_id,
                                      "idempotent": resp.get("status") == "already"})
                    return
                failures[node] = f"unexpected response {resp}"
                time.sleep(BACKOFF)
            failures.setdefault(node, "retries exhausted")

        with ThreadPoolExecutor(max_workers=max(1, len(batch))) as pool:
            futures = [pool.submit(send_one, n, v) for n, v in batch.items()]
            for f in futures:
                f.result()
        if failures:
            self.store.event("batch_failures", {"failures": failures})
            return None
        return confirmed

    # ------------------------------------------------------------------ helpers
    def _bootstrap_versions(self, topo: Topology) -> Dict[str, str]:
        # Ground truth always comes from a live discovery round.
        for attempt in range(RECONCILE_RETRIES):
            versions = self._discover(topo)
            if versions and all(n in versions for n in topo.node_names):
                self.store.init_nodes(list(topo.node_names), versions)
                for n in topo.node_names:
                    self.store.update_version(n, versions[n], verified=True)
                return {n: versions[n] for n in topo.node_names}
            time.sleep(BACKOFF)
        raise EngineError("fleet unreachable at submission; cannot read current versions")

    def _fallback_chains(self, rel: Dict[str, Any]) -> Dict[str, List[str]]:
        return {n: [rel["pre"][n], rel["spec"][n]["target"]]
                for n in rel["spec"]}

    def _require_release(self) -> Dict[str, Any]:
        rel = self.store.get_release()
        if rel is None:
            raise EngineError("no release has been submitted yet")
        return rel

    def shutdown(self) -> None:
        self.store.close()


def _j(obj: Any) -> str:
    import json
    return json.dumps(obj, ensure_ascii=False)
