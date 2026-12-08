"""Controller engine: multi-release reconciliation and batch execution.

One topology, several releases, each owning a **disjoint** node group.  Each
release has its own state machine, per-batch node cap and forward window, so
two releases can safely make progress in parallel instead of excluding each
other.

Cross-release safety
--------------------
Node groups are disjoint but the physical links *between* the groups are
shared: whether a group's next batch is safe depends on the versions its
neighbours in the other group are switching through.  Every round the
controller discovers the live ground truth, replans each release against it,
and then asks one question before dispatching: *can the pending changes of
both releases complete in any order while keeping the entry bidirectionally
reachable to every node?*  If yes the batches go in flight together; if not,
a deterministic priority release proceeds and the other records a
``wait_reason``.  A stale plan is rechecked against the live state at
dispatch time and rescheduled rather than blindly executed.

Fault handling is unchanged per release: switch commands carry deterministic
ids (node-side applied ledger) and are delivered hop by hop through the fixed
entry; every cycle starts from a discovery round; controller restart resumes
each release's pending batches using its persisted budget.  Pause is confirmed
at a batch boundary (the API waits until no batch of that release is in
flight) and freezes that release's nodes while a compatible peer keeps running.
Rollback reverses each release's own chains and never consumes forward budget.
"""
from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Mapping, Optional, Tuple

from .model import (
    Topology,
    batch_violation,
    is_safe_batch,
    load_topology,
    unreachable_nodes,
)
from .planner import PlanRejected, plan_forward, plan_rollback
from .store import ControllerStore
from .transport import RouteError, compute_path, http_get_along_path, http_post

RECONCILE_RETRIES = 60
DISPATCH_RETRIES = 8
BACKOFF = 0.5
PAUSE_CONFIRM_TIMEOUT = 10.0

# controller statuses
IDLE = "idle"
RUNNING = "running"
PAUSED = "paused"
COMPLETED = "completed"
ROLLING_BACK = "rolling_back"
ROLLED_BACK = "rolled_back"
REJECTED = "rejected"
FAILED = "failed"

ACTIVE_STATUSES = (RUNNING, PAUSED, ROLLING_BACK)


class EngineError(RuntimeError):
    pass


class Controller:
    def __init__(self, db_path: str):
        self.store = ControllerStore(db_path)
        self._lock = threading.RLock()
        self._pause_cond = threading.Condition(self._lock)
        self._wake = threading.Event()
        self._worker: Optional[threading.Thread] = None
        self._inflight: set = set()          # release ids with a batch in flight
        self._bootstrap_worker()

    # ------------------------------------------------------------------ setup
    def _bootstrap_worker(self) -> None:
        # restart: pick up every release that was still pending
        if self.store.active_releases():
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

        Returns None unless EVERY node is present: partial maps cannot be used
        to plan or compute paths.  Missing nodes are flagged unverified and
        the worker retries once the network heals.
        """
        versions = self._discover(topo)
        if versions is None:
            self.store.mark_unverified_all()
            return None
        complete = all(n in versions for n in topo.node_names)
        for name in topo.node_names:
            if name in versions:
                self.store.update_version(name, versions[name], verified=complete)
            else:
                self.store.mark_unverified_one(name)
        if not complete:
            missing = [n for n in topo.node_names if n not in versions]
            self.store.event("incomplete_discovery", {"missing": missing})
            return None
        return {n: versions[n] for n in topo.node_names}

    # ------------------------------------------------------------------ submit
    def submit_release(self, topology_path: str,
                       spec: Mapping[str, Mapping[str, str]],
                       batch_cap: int, forward_window: int,
                       release_id: Optional[str] = None,
                       start_paused: bool = False) -> Dict[str, Any]:
        with self._lock:
            if not spec:
                raise EngineError("release spec must cover at least one node")
            scope = sorted(spec)
            if batch_cap < 1 or forward_window < 1:
                raise EngineError("batch cap and forward window must be >= 1")

            active = self.store.active_releases()
            for other in active:
                clash = sorted(set(other["scope"]) & set(scope))
                if clash:
                    raise EngineError(
                        f"node group overlaps active release "
                        f"{other['release_id']} on {clash}; releases must own "
                        f"disjoint node groups")
                if other["topology_path"] != topology_path:
                    raise EngineError(
                        "concurrent releases must share one topology")

            if release_id is None:
                release_id = self._new_release_id()
            elif self.store.get_release(release_id) is not None:
                raise EngineError(f"release id {release_id} already exists")

            topo = load_topology(topology_path)
            unknown = set(scope) - set(topo.node_names)
            if unknown:
                raise EngineError(f"spec references unknown nodes: {sorted(unknown)}")
            # always read the ground truth at submission
            current = self._bootstrap_versions(topo)
            try:
                plan = plan_forward(topo, spec, current,
                                    batch_cap=batch_cap,
                                    forward_window=forward_window,
                                    scope=scope)
            except PlanRejected as exc:
                self.store.event("release_rejected",
                                 {"reason": exc.reason,
                                  "unreachable": exc.unreachable},
                                 release_id)
                self.store.save_release(
                    release_id, status=REJECTED, topology_path=topology_path,
                    spec_json=_j(spec), chains_json=_j({}),
                    pre_json=_j(current), scope_json=_j(scope),
                    batch_cap=batch_cap, forward_window=forward_window,
                    batches_used=0, epoch=1, wait_reason=exc.reason)
                raise

            chains = plan.chains
            initial_status = PAUSED if start_paused else RUNNING
            self.store.save_release(
                release_id, status=initial_status, topology_path=topology_path,
                spec_json=_j(spec), chains_json=_j(chains),
                pre_json=_j(current), scope_json=_j(scope),
                batch_cap=batch_cap, forward_window=forward_window,
                batches_used=0, epoch=1, wait_reason=None)
            self.store.event("release_accepted",
                             {"batch_cap": batch_cap, "window": forward_window,
                              "scope": scope, "start_paused": start_paused,
                              "planned_batches": plan.batches,
                              "chains": chains}, release_id)
            if not plan.batches:
                self.store.set_status(release_id, COMPLETED)
                self.store.set_wait_reason(release_id, None)
                self.store.event("release_completed", {"note": "already at goal"},
                                 release_id)
            elif not start_paused:
                self._start_worker()
            return {"release_id": release_id,
                    "status": initial_status,
                    "scope": scope,
                    "planned_batches": plan.batches}

    def _new_release_id(self) -> str:
        n = len(self.store.list_releases()) + 1
        while self.store.get_release(f"rel-{n}") is not None:
            n += 1
        return f"rel-{n}"

    # ------------------------------------------------------------------ public
    def pause(self, release_id: Optional[str] = None) -> Dict[str, Any]:
        rel = self._require_release(release_id)
        rid = rel["release_id"]
        # Mark paused and confirm under the same lock that guards in-flight
        # registration, so a batch cannot slip in between "status checked" and
        # "confirmed": either it is already in flight (we wait for it) or it
        # re-checks the paused status and never dispatches.
        with self._pause_cond:
            fresh = self.store.get_release(rid)
            if fresh is None or fresh["status"] != RUNNING:
                raise EngineError(
                    f"pause requires status=running "
                    f"(got {fresh['status'] if fresh else 'gone'})")
            self.store.set_status(rid, PAUSED)
            self.store.event("pause_requested", {}, rid)
            deadline = time.time() + PAUSE_CONFIRM_TIMEOUT
            while rid in self._inflight and time.time() < deadline:
                self._pause_cond.wait(timeout=0.1)
            confirmed = rid not in self._inflight
        self.store.event("pause_confirmed", {"confirmed": confirmed}, rid)
        return {"release_id": rid, "status": PAUSED, "confirmed": confirmed}

    def resume(self, release_id: Optional[str] = None,
               release_ids: Optional[List[str]] = None) -> Dict[str, Any]:
        """Resume one release, or several atomically.

        Resuming a list under one lock guarantees the worker's next round sees
        every listed release as runnable, so their pending batches are
        coordinated (jointly or with a wait reason) rather than racing.
        """
        if release_ids:
            rids = list(dict.fromkeys(release_ids))
        else:
            rids = [self._require_release(release_id)["release_id"]]
        with self._lock:
            for rid in rids:
                fresh = self.store.get_release(rid)
                if fresh is None or fresh["status"] != PAUSED:
                    raise EngineError(
                        f"resume of {rid} requires status=paused "
                        f"(got {fresh['status'] if fresh else 'gone'})")
            for rid in rids:
                self.store.set_status(rid, RUNNING)
                self.store.set_wait_reason(rid, None)
                self.store.event("resume_requested", {}, rid)
            self._wake.set()
            self._start_worker()
        return {"status": RUNNING, "release_ids": rids}

    def rollback(self, release_id: Optional[str] = None) -> Dict[str, Any]:
        rel = self._require_release(release_id)
        if rel["status"] not in (RUNNING, PAUSED, COMPLETED, FAILED):
            raise EngineError(
                "rollback requires running/paused/completed/failed "
                f"(got {rel['status']})")
        rid = rel["release_id"]
        topo = load_topology(rel["topology_path"])
        actual = self.reconcile(topo)
        if actual is None:
            raise EngineError("cannot start rollback: fleet currently unreachable")
        try:
            plan = plan_rollback(
                topo, rel["chains"] or self._fallback_chains(rel),
                rel["pre"], actual, rel["batch_cap"], scope=rel["scope"])
        except PlanRejected as exc:
            raise EngineError(f"rollback impossible: {exc.reason}") from exc
        self.store.set_status(rid, ROLLING_BACK)
        self.store.set_wait_reason(rid, None)
        self.store.event("rollback_started",
                         {"batch_cap": rel["batch_cap"],
                          "planned_batches": plan.batches}, rid)
        self._wake.set()
        self._start_worker()
        return {"release_id": rid, "status": ROLLING_BACK,
                "planned_batches": plan.batches}

    def progress(self, release_id: Optional[str] = None) -> Dict[str, Any]:
        releases = self.store.list_releases()
        nodes = self.store.get_versions()
        active = [r for r in releases if r["status"] in ACTIVE_STATUSES]
        if release_id is not None:
            chosen = self.store.get_release(release_id)
            if chosen is None:
                raise EngineError(f"unknown release id {release_id}")
        elif active:
            if len(active) > 1:
                # show the most recently created active release in detail
                chosen = active[-1]
            else:
                chosen = active[0]
        elif releases:
            chosen = releases[-1]
        else:
            chosen = None

        summaries = []
        for r in releases:
            summaries.append({
                "release_id": r["release_id"], "status": r["status"],
                "scope": r["scope"], "batches_used": r["batches_used"],
                "forward_window": r["forward_window"],
                "batch_cap": r["batch_cap"],
                "wait_reason": r["wait_reason"],
                "last_wait_reason": r.get("last_wait_reason"),
            })

        out: Dict[str, Any] = {"release": None, "release_id": None,
                               "releases": summaries, "nodes": nodes}
        if chosen is not None:
            topo = load_topology(chosen["topology_path"])
            verified_map = {n: s["version"] for n, s in nodes.items()
                            if s["verified"]}
            unreachable = (
                unreachable_nodes(topo, verified_map)
                if len(verified_map) == len(topo.nodes)
                else [n for n in topo.node_names
                      if not nodes.get(n, {}).get("verified")])
            info = {k: chosen[k] for k in
                    ("release_id", "status", "batch_cap", "forward_window",
                     "batches_used", "pre", "chains", "spec", "scope",
                     "wait_reason")}
            info["unreachable_or_unverified"] = unreachable
            out["release"] = info
            out["release_id"] = chosen["release_id"]
            out["events"] = self.store.events(20, chosen["release_id"])
        else:
            out["events"] = self.store.events(20)
        return out

    # ------------------------------------------------------------------ worker
    def _worker_loop(self) -> None:
        while True:
            rels = self.store.active_releases()
            if not rels:
                return
            runnable = [r for r in rels if r["status"] in (RUNNING, ROLLING_BACK)]
            if not runnable:
                # everything is paused; freeze and wait for resume/rollback
                self._wake.wait(timeout=1.0)
                self._wake.clear()
                continue
            try:
                self._run_round(rels)
            except Exception as exc:  # keep the worker alive; retry next round
                for r in runnable:
                    self.store.event("worker_error",
                                     {"error": repr(exc)}, r["release_id"])
            time.sleep(BACKOFF)

    def _run_round(self, rels: List[Dict[str, Any]]) -> None:
        by_topo: Dict[str, List[Dict[str, Any]]] = {}
        for r in rels:
            by_topo.setdefault(r["topology_path"], []).append(r)
        for path, group in by_topo.items():
            topo = load_topology(path)
            actual = self.reconcile(topo)
            if actual is None:
                continue
            tasks: List[Dict[str, Any]] = []
            for r in group:
                if r["status"] not in (RUNNING, ROLLING_BACK):
                    continue
                fresh = self.store.get_release(r["release_id"])
                if fresh is None or fresh["status"] not in (RUNNING, ROLLING_BACK):
                    continue
                task = self._plan_task(topo, fresh, actual)
                if task is not None:
                    tasks.append(task)
            if tasks:
                self._coordinate(topo, actual, tasks)

    def _plan_task(self, topo: Topology, rel: Dict[str, Any],
                   actual: Dict[str, str]) -> Optional[Dict[str, Any]]:
        rid = rel["release_id"]
        scope = rel["scope"]
        if rel["status"] == RUNNING:
            goal = {n: rel["spec"][n]["target"] for n in scope}
            if all(actual.get(n) == goal[n] for n in scope):
                self.store.set_status(rid, COMPLETED)
                self.store.set_wait_reason(rid, None)
                self.store.event("release_completed", {"versions": actual}, rid)
                return None
            remaining = rel["forward_window"] - rel["batches_used"]
            if remaining <= 0:
                self.store.set_status(rid, FAILED)
                self.store.set_wait_reason(
                    rid, "forward window exhausted before reaching the goal")
                self.store.event("forward_window_exhausted", {"versions": actual},
                                 rid)
                return None
            try:
                plan = plan_forward(topo, rel["spec"], actual,
                                    rel["batch_cap"], remaining, scope=scope)
            except PlanRejected as exc:
                self.store.set_status(rid, FAILED)
                self.store.set_wait_reason(rid, exc.reason)
                self.store.event("forward_replan_failed", {"reason": exc.reason},
                                 rid)
                return None
            if not plan.batches:
                return None
            return {"release": rel, "batch": plan.batches[0], "direction": "fw"}

        if rel["status"] == ROLLING_BACK:
            pre = rel["pre"]
            if all(actual.get(n) == pre[n] for n in scope):
                self.store.set_status(rid, ROLLED_BACK)
                self.store.set_wait_reason(rid, None)
                self.store.event("rollback_completed", {"versions": actual}, rid)
                return None
            try:
                plan = plan_rollback(
                    topo, rel["chains"] or self._fallback_chains(rel),
                    pre, actual, rel["batch_cap"], scope=scope)
            except PlanRejected as exc:
                self.store.set_wait_reason(rid, f"rollback replan failed: {exc.reason}")
                self.store.event("rollback_replan_failed", {"reason": exc.reason},
                                 rid)
                return None
            if not plan.batches:
                return None
            return {"release": rel, "batch": plan.batches[0], "direction": "rb"}
        return None

    def _coordinate(self, topo: Topology, actual: Dict[str, str],
                    tasks: List[Dict[str, Any]]) -> None:
        # Recheck every batch against the live state: plans may be stale if
        # a peer release switched nodes since the discovery round.
        valid: List[Dict[str, Any]] = []
        for t in tasks:
            rid = t["release"]["release_id"]
            if is_safe_batch(topo, actual, t["batch"]):
                valid.append(t)
            else:
                self.store.set_wait_reason(
                    rid, "batch no longer safe against live state; replanning")
                self.store.event("batch_rescheduled",
                                 {"batch": t["batch"]}, rid)
        if not valid:
            return

        if len(valid) == 1:
            self.store.set_wait_reason(valid[0]["release"]["release_id"], None)
            self._dispatch_task(topo, actual, valid[0], concurrent=False)
            return

        # Union of all pending changes; every completion order must stay
        # connected from the fixed entry for the batches to share a window.
        union: Dict[str, str] = {}
        for t in valid:
            union.update(t["batch"])
        violation = batch_violation(topo, actual, union)
        if violation is None:
            rids = [t["release"]["release_id"] for t in valid]
            self.store.event("joint_batches_dispatched",
                             {"releases": rids, "batch": union,
                              "state": dict(actual)})
            for t in valid:
                self.store.set_wait_reason(t["release"]["release_id"], None)
            with ThreadPoolExecutor(max_workers=len(valid)) as pool:
                futures = [pool.submit(self._dispatch_task, topo, actual, t,
                                       True) for t in valid]
                for f in futures:
                    f.result()
            return

        # Not jointly safe: one release proceeds, the rest record why they
        # are waiting (and cannot be in flight with it).  Prefer an order that
        # keeps every peer plannable afterwards, so a wait is temporary rather
        # than a starvation; fall back to deterministic release-id order when
        # no ordering helps.
        ordered = sorted(valid, key=lambda t: t["release"]["release_id"])
        chosen = ordered[0]
        for candidate in ordered:
            state_after = dict(actual)
            state_after.update(candidate["batch"])
            peers = [t for t in ordered if t is not candidate]
            if all(self._can_still_plan(topo, p["release"], state_after)
                   for p in peers):
                chosen = candidate
                break

        first_rid = chosen["release"]["release_id"]
        for t in ordered:
            if t is chosen:
                continue
            rid = t["release"]["release_id"]
            reason = (
                f"waiting: its pending batch {sorted(t['batch'])} cannot be in "
                f"flight with release {first_rid}'s batch "
                f"{sorted(chosen['batch'])}; applying "
                f"{violation['applied']} would leave "
                f"{violation['unreachable']} unreachable from the entry")
            self.store.set_wait_reason(rid, reason)
            self.store.event("batch_wait_conflict",
                             {"blocked_by": first_rid, "release_id": rid,
                              "batch": t["batch"],
                              "blocked_batch": chosen["batch"],
                              "violation": violation}, rid)
        self.store.set_wait_reason(first_rid, None)
        self.store.event("conflict_resolved",
                         {"proceeds": first_rid,
                          "waiting": [t["release"]["release_id"]
                                      for t in ordered if t is not chosen]},
                         first_rid)
        self._dispatch_task(topo, actual, chosen, concurrent=False)

    def _can_still_plan(self, topo: Topology, rel: Dict[str, Any],
                        state: Mapping[str, str]) -> bool:
        """Would ``rel`` still reach its goal from ``state`` within its budget?"""
        scope = rel["scope"]
        try:
            if rel["status"] == RUNNING:
                goal = {n: rel["spec"][n]["target"] for n in scope}
                if all(state.get(n) == goal[n] for n in scope):
                    return True
                remaining = rel["forward_window"] - rel["batches_used"]
                if remaining <= 0:
                    return False
                plan_forward(topo, rel["spec"], state, rel["batch_cap"],
                             remaining, scope=scope)
                return True
            if rel["status"] == ROLLING_BACK:
                pre = rel["pre"]
                if all(state.get(n) == pre[n] for n in scope):
                    return True
                plan_rollback(topo, rel["chains"] or self._fallback_chains(rel),
                              pre, state, rel["batch_cap"], scope=scope)
                return True
        except PlanRejected:
            return False
        return True

    def _dispatch_task(self, topo: Topology, actual: Dict[str, str],
                       task: Dict[str, Any], concurrent: bool) -> None:
        rid = task["release"]["release_id"]
        direction = task["direction"]
        # Register the in-flight batch and re-check the status under the same
        # lock ``pause`` uses: once pause has set PAUSED and confirmed, no
        # forward batch of this release can start.  Rollbacks are not paused
        # (an operator may still need to undo a paused release).
        with self._pause_cond:
            current = self.store.get_release(rid)
            if current is None:
                return
            if direction == "fw" and current["status"] != RUNNING:
                self.store.event("batch_skipped_before_dispatch",
                                 {"reason": f"status={current['status']}"}, rid)
                return
            if direction == "rb" and current["status"] != ROLLING_BACK:
                return
            self._inflight.add(rid)
        try:
            result = self._dispatch_batch(topo, task["batch"], direction,
                                          task["release"])
        finally:
            with self._pause_cond:
                self._inflight.discard(rid)
                self._pause_cond.notify_all()
        if result is None:
            self.store.event("batch_aborted_will_reconcile",
                             {"batch": task["batch"], "direction": direction},
                             rid)
            if direction == "fw":
                self.store.set_wait_reason(
                    rid, "batch did not complete; reconciling before retry")
            return
        if direction == "fw":
            used = self.store.increment_batches_used(rid)
            self.store.event("batch_completed",
                             {"batch": task["batch"], "batches_used": used,
                              "concurrent": bool(concurrent)}, rid)
        else:
            self.store.event("rollback_batch_completed",
                             {"batch": task["batch"], "concurrent": bool(concurrent)},
                             rid)
        self.store.set_wait_reason(rid, None)

    def _dispatch_batch(self, topo: Topology, batch: Mapping[str, str],
                        direction: str,
                        rel: Dict[str, Any]) -> Optional[Dict[str, str]]:
        """Send one safe batch; return confirmed versions or None on failure."""
        confirmed: Dict[str, str] = {}
        failures: Dict[str, str] = {}
        rid = rel["release_id"]
        epoch = rel["epoch"]

        def send_one(node: str, version: str) -> None:
            # deterministic per (release, epoch, direction, node, version):
            # retries/restarts reuse the id (node-side dedup); forward and
            # rollback passes never collide on it.
            cmd_id = f"sw-{rid}-e{epoch}-{direction}-{node}-{version}"
            for attempt in range(1, DISPATCH_RETRIES + 1):
                if direction == "fw":
                    st = self.store.get_release(rid)
                    if st and st["status"] == PAUSED:
                        failures[node] = "paused before dispatch"
                        return
                actual = self.reconcile(topo)
                if actual is None:
                    time.sleep(BACKOFF)
                    continue
                if actual.get(node) == version:
                    confirmed[node] = version
                    self.store.update_version(node, version, verified=True)
                    try:
                        path = compute_path(topo, node, actual)
                        q = http_get_along_path(topo, path, f"/applied/{cmd_id}")
                        if q.get("applied"):
                            self.store.event("switch_confirmed", {
                                "node": node, "version": version,
                                "cmd_id": cmd_id, "idempotent": True}, rid)
                    except RouteError:
                        pass
                    return
                try:
                    path = compute_path(topo, node, actual)
                except RouteError as exc:
                    self.store.event("route_unavailable",
                                     {"node": node, "error": str(exc),
                                      "attempt": attempt}, rid)
                    time.sleep(BACKOFF)
                    continue
                payload = {"cmd_id": cmd_id, "node": node, "op": "switch",
                           "version": version, "path": path}
                self.store.record_command(cmd_id, node, "switch", payload,
                                          "sent", rid)
                try:
                    resp = http_post("127.0.0.1", topo.entry.port,
                                     "/command", payload)
                except RouteError as exc:
                    self.store.event("command_failed",
                                     {"node": node, "cmd_id": cmd_id,
                                      "error": str(exc), "attempt": attempt}, rid)
                    time.sleep(BACKOFF)
                    continue
                if resp.get("version") == version:
                    confirmed[node] = version
                    self.store.update_version(node, version, verified=True)
                    self.store.event("switch_confirmed",
                                     {"node": node, "version": version,
                                      "cmd_id": cmd_id,
                                      "idempotent": resp.get("status") == "already"},
                                     rid)
                    return
                failures[node] = f"unexpected response {resp}"
                time.sleep(BACKOFF)
            failures.setdefault(node, "retries exhausted")

        with ThreadPoolExecutor(max_workers=max(1, len(batch))) as pool:
            futures = [pool.submit(send_one, n, v) for n, v in batch.items()]
            for f in futures:
                f.result()
        if failures:
            self.store.event("batch_failures", {"failures": failures}, rid)
            return None
        return confirmed

    # ------------------------------------------------------------------ helpers
    def _bootstrap_versions(self, topo: Topology) -> Dict[str, str]:
        for _ in range(RECONCILE_RETRIES):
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

    def _require_release(self, release_id: Optional[str] = None) -> Dict[str, Any]:
        if release_id is not None:
            rel = self.store.get_release(release_id)
            if rel is None:
                raise EngineError(f"unknown release id {release_id}")
            return rel
        act = self.store.active_releases()
        if len(act) > 1:
            raise EngineError(
                "several releases are active "
                f"({[r['release_id'] for r in act]}); pass release_id to "
                "address one of them")
        if len(act) == 1:
            return act[0]
        rel = self.store.get_release()      # newest release row
        if rel is None:
            raise EngineError("no release has been submitted yet")
        return rel
    def shutdown(self) -> None:
        self.store.close()


def _j(obj: Any) -> str:
    import json
    return json.dumps(obj, ensure_ascii=False)
