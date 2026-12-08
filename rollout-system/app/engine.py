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

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Mapping, Optional

from .model import Topology, load_topology, unreachable_nodes
from .planner import Plan, PlanRejected, plan_forward, plan_rollback
from .store import ControllerStore
from .transport import RouteError, compute_path, http_get_along_path, http_post

RECONCILE_RETRIES = 60
DISPATCH_RETRIES = 8
BACKOFF = 0.5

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
                    epoch=prior_epoch + 1)
                raise
            chains = plan.chains
            self.store.save_release(
                status=RUNNING, topology_path=topology_path,
                spec_json=_j(spec), chains_json=_j(chains),
                pre_json=_j(current), batch_cap=batch_cap,
                forward_window=forward_window, batches_used=0,
                epoch=prior_epoch + 1)
            self.store.event("release_accepted",
                             {"batches": plan.batches, "chains": chains,
                              "window": forward_window, "cap": batch_cap})
            if not plan.batches:
                self.store.set_status(COMPLETED)
                self.store.event("release_completed", {"note": "already at goal"})
            else:
                self._start_worker()
            return {"status": RUNNING if plan.batches else COMPLETED,
                    "planned_batches": plan.batches}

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
        # Flip the barrier FIRST, before touching the fleet.  Reconciling can
        # block behind an old in-flight command (e.g. a delayed switch); the
        # durable status must already say "rolling back" so the dispatch loop
        # stops sending new forward batches and the completion check cannot
        # mislabel a rollback as a finished release.
        self.store.set_status(ROLLING_BACK)
        actual = self.reconcile(topo)
        if actual is None:
            # status stays rolling_back; the worker keeps retrying until the
            # fleet is reachable, then the rollback proceeds
            raise EngineError("cannot start rollback: fleet currently unreachable")
        # Any forward command still unconfirmed is possibly late; the plan
        # below accounts for it.
        forward_pending = self._late_switches(topo, rel["epoch"], actual, "fw")
        try:
            plan = plan_rollback(topo, rel["chains"] or self._fallback_chains(rel),
                                 rel["pre"], actual, rel["batch_cap"],
                                 pending=forward_pending)
        except PlanRejected as exc:
            self.store.set_status(rel["status"])
            raise EngineError(f"rollback impossible: {exc.reason}") from exc
        self.store.event("rollback_started", {"batches": plan.batches})
        self._wake.set()
        self._start_worker()
        return {"status": ROLLING_BACK, "planned_batches": plan.batches}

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
        epoch = rel["epoch"]
        if self.store.get_release()["status"] != RUNNING:
            # A rollback (or pause) started while we were reconciling: never
            # dispatch another forward batch past the barrier.
            return

        # ---- takeover of a batch that was already (partially) dispatched ----
        # A batch is durably registered *before* the first command leaves the
        # controller, so a timeout or controller crash can never orphan it.  If
        # one is still in_progress, the same batch is adopted and finished; it
        # is NOT re-planned as a fresh batch that would count twice in the
        # window or push extra nodes through in a new batch.
        for batch in self.store.in_progress_batches(epoch, "fw"):
            if not self._adopt_batch(topo, batch, actual, direction="fw"):
                # An older batch is still unconfirmed; never open a new one
                # alongside it.  Retry adoption next cycle.
                return
            actual = self.reconcile(topo)
            if actual is None:
                return
            if self.store.get_release()["status"] != RUNNING:
                return

        goal = {n: rel["spec"][n]["target"] for n in topo.node_names}
        if all(actual.get(n) == goal[n] for n in topo.node_names):
            self.store.set_status(COMPLETED)
            self.store.event("release_completed", {"versions": actual})
            return

        used = self.store.started_batch_count(epoch, "fw")
        try:
            plan = plan_forward(
                topo, rel["spec"], actual, rel["batch_cap"],
                rel["forward_window"] - used,
                pending=self._late_switches(topo, epoch, actual),
            )
        except PlanRejected as exc:
            self.store.set_status(FAILED)
            self.store.event("forward_replan_failed", {"reason": exc.reason})
            return
        self._execute_batches(topo, plan, rel, is_rollback=False)

    def _run_rollback_cycle(self, rel: Dict[str, Any]) -> None:
        topo = load_topology(rel["topology_path"])
        actual = self.reconcile(topo)
        if actual is None:
            return
        epoch = rel["epoch"]

        for batch in self.store.in_progress_batches(epoch, "rb"):
            if not self._adopt_batch(topo, batch, actual, direction="rb"):
                return
            actual = self.reconcile(topo)
            if actual is None:
                return
            if self.store.get_release()["status"] != ROLLING_BACK:
                return

        pre = rel["pre"]
        # A forward switch may still be in flight while the rollback begins:
        # the rollback plan must stay safe no matter whether it lands, and it
        # must be able to *overwrite* an older forward target (the node-side
        # fence refuses forward, never rollback, commands).
        forward_pending = self._late_switches(topo, epoch, actual, "fw")
        # Durably fence EVERY node against this epoch's forward commands before
        # anything is declared rolled back.  Nodes that do not actually move
        # back (they already run their pre-release version) would otherwise
        # accept a late forward request released after the rollback completed.
        if not self._fence_all_nodes(topo, epoch, actual):
            # not every node is durably fenced yet: don't declare the rollback
            # complete; the worker retries on the next cycle once reachable
            self.store.event("rollback_fence_incomplete", {"epoch": epoch})
            return
        # Every node now rejects this epoch's forward requests.  Any forward
        # command still marked 'sent' is either genuinely parked behind a fault
        # or was bounced by the fence; either way it can no longer change a
        # version, so stop treating it as possibly-late for the rollback plan.
        for cmd in self.store.active_commands(epoch, "fw"):
            self.store.set_command_status(cmd["cmd_id"], "retired")
        if all(actual.get(n) == pre[n] for n in topo.node_names):
            self.store.set_status(ROLLED_BACK)
            self.store.event("rollback_completed", {"versions": actual})
            return
        try:
            plan = plan_rollback(
                topo, rel["chains"] or self._fallback_chains(rel),
                pre, actual, rel["batch_cap"], pending=forward_pending)
        except PlanRejected as exc:
            self.store.event("rollback_replan_failed", {"reason": exc.reason})
            return
        self._execute_batches(topo, plan, rel, is_rollback=True)

    def _fence_all_nodes(self, topo: Topology, epoch: int,
                         actual: Mapping[str, str]) -> bool:
        """Stamp the rollback fence on every node; True once all are durable.

        Control messages keep entering at the fixed entry and use the current
        version-aware paths, so they reach every node as long as the fleet is
        reachable -- even when the forward window is exhausted and an older
        forward request is still delayed.  The fence is idempotent: its command
        id is fixed per (epoch, node), and the node ignores it if it repeats.
        The rollback is not declared complete until every node is fenced, so a
        released forward request can never find an unfenced node.
        """
        complete = True
        applied_now = 0
        for node in topo.node_names:
            cmd_id = f"fence-e{epoch}-{node}"
            existing = self.store.get_command(cmd_id)
            if existing is not None and existing["status"] == "done":
                continue
            try:
                path = compute_path(topo, node, actual)
            except RouteError:
                complete = False
                continue
            payload = {"cmd_id": cmd_id, "node": node, "op": "fence",
                       "version": actual.get(node, ""), "path": path,
                       "epoch": epoch, "direction": "rt", "batch_index": -1}
            self.store.record_command(cmd_id, node, "fence", payload, "sent",
                                      epoch=epoch, direction="rt")
            try:
                resp = http_post("127.0.0.1", topo.entry.port,
                                 "/command", payload)
            except RouteError:
                complete = False
                continue
            if resp.get("status") in ("fenced", "already"):
                self.store.set_command_status(cmd_id, "done")
                applied_now += 1
            else:
                complete = False
        if applied_now:
            self.store.event("rollback_fence_applied",
                             {"epoch": epoch, "nodes": applied_now})
        return complete

    # ---------------------------------------------------- pending / adoption
    def _late_switches(self, topo: Topology, epoch: int,
                       actual: Mapping[str, str],
                       direction: str = "fw") -> List[Dict[str, str]]:
        """In-flight switches that may still change the fleet state.

        A command that was sent but whose node has not confirmed the target
        version can arrive at any moment.  It is not "forgotten" just because
        a retry or a takeover is happening: planning confirms reachability for
        every combination of these possibly-late versions.
        """
        late: List[Dict[str, str]] = []
        for cmd in self.store.active_commands(epoch, direction):
            payload = cmd["payload"]
            node, version = payload.get("node"), payload.get("version")
            if node in topo.node_names and actual.get(node) != version:
                late.append({node: version})
        return late

    def _adopt_batch(self, topo: Topology, batch: Dict[str, Any],
                     actual: Mapping[str, str], *, direction: str) -> bool:
        """Finish a durably registered in-progress batch, counting it once.

        Returns True when the batch is no longer in progress.  A caller must
        NOT open a new batch while an older one is still unconfirmed: that is
        exactly the "re-issue the same switch under a new batch" failure this
        adoption exists to prevent.

        Only the members that have not reached their target are (re)sent, and
        the command ids are the very same ones the interrupted dispatch used,
        so a node that already applied a switch deduplicates it.  If more than
        ``batch_cap`` members were registered (should never happen), the batch
        is split into cap-sized groups but still counted as one window batch,
        and the next dispatch waits until these nodes are no longer pending.
        """
        epoch = int(batch["epoch"])
        idx = int(batch["batch_index"])
        members: Dict[str, str] = dict(batch["members"])
        cap = 1
        rel = self.store.get_release()
        if rel and rel.get("batch_cap"):
            cap = int(rel["batch_cap"])
        remaining = {n: v for n, v in members.items() if actual.get(n) != v}
        if remaining:
            self.store.event("batch_adopted", {"direction": direction,
                                               "batch_index": idx,
                                               "remaining": remaining})
            # honour the cap even when draining a registered batch
            items = list(remaining.items())
            for start in range(0, len(items), cap):
                chunk = dict(items[start:start + cap])
                if not self._dispatch_batch(topo, chunk, direction,
                                            epoch=epoch,
                                            batch_index=idx):
                    self.store.event("batch_adopt_retry",
                                     {"batch_index": idx, "chunk": chunk})
                    return False
        self.store.set_batch_state(epoch, direction, idx, "completed")
        if direction == "fw":
            self.store.save_release(
                batches_used=self.store.started_batch_count(epoch, "fw"))
        self.store.event("batch_completed",
                         {"direction": direction, "batch_index": idx,
                          "adopted": True,
                          "batches_used": self.store.started_batch_count(
                              epoch, "fw")})
        return True

    # ---------------------------------------------------------- batch runner
    def _execute_batches(self, topo: Topology, plan: Plan,
                         rel: Dict[str, Any], *, is_rollback: bool) -> None:
        direction = "rb" if is_rollback else "fw"
        epoch = rel["epoch"]
        start_index = self._next_batch_index(epoch, direction)
        for offset, batch in enumerate(plan.batches):
            status = self.store.get_release()["status"]
            if status == PAUSED and not is_rollback:
                self.store.event("paused_at_batch_boundary", {})
                return
            if is_rollback and status != ROLLING_BACK:
                return
            if not is_rollback and status != RUNNING:
                return
            batch_index = start_index + offset
            sources = {n: self.store.get_versions()[n]["version"]
                       for n in batch}
            self.store.init_batch(epoch, direction, batch_index, batch,
                                  sources)
            if not is_rollback:
                # the window is charged as soon as the batch is durable
                self.store.save_release(
                    batches_used=self.store.started_batch_count(epoch, "fw"))
            result = self._dispatch_batch(topo, batch, direction,
                                          epoch=epoch, batch_index=batch_index)
            if result is None:
                # Keep the batch in_progress: a later cycle (or a restarted
                # controller) adopts it with the same command ids instead of
                # starting an extra batch.
                self.store.event("batch_aborted_will_reconcile",
                                  {"batch_index": batch_index, "batch": batch})
                return
            self.store.set_batch_state(epoch, direction, batch_index, "completed")
            if not is_rollback:
                self.store.event("batch_completed",
                                 {"batch_index": batch_index, "batch": batch,
                                  "batches_used": self.store.started_batch_count(
                                      epoch, "fw")})
            else:
                self.store.event("rollback_batch_completed",
                                  {"batch_index": batch_index, "batch": batch})

    def _next_batch_index(self, epoch: int, direction: str) -> int:
        refs = self.store.batch_refs(epoch, direction)
        return (max((r["batch_index"] for r in refs), default=-1) + 1)

    def _dispatch_batch(self, topo: Topology, batch: Mapping[str, str],
                        direction: str, *, epoch: int,
                        batch_index: int) -> Optional[Dict[str, str]]:
        """Send one safe batch; return confirmed versions or None on failure."""
        confirmed: Dict[str, str] = {}
        failures: Dict[str, str] = {}

        def send_one(node: str, version: str) -> None:
            # deterministic per (epoch, direction, node, version, batch index):
            # retries, duplicates, adoptions and restarts reuse the id so the
            # node-side ledger deduplicates them, while the forward pass and
            # the rollback pass never collide on it.
            cmd_id = f"sw-e{epoch}-{direction}-b{batch_index}-{node}-{version}"
            for attempt in range(1, DISPATCH_RETRIES + 1):
                if direction == "fw" and \
                        self.store.get_release()["status"] != RUNNING:
                    # paused, or a rollback took over: forward is barred
                    failures[node] = "forward barred before dispatch"
                    return
                actual = self.reconcile(topo)
                if actual is None:
                    time.sleep(BACKOFF)
                    continue
                if actual.get(node) == version:
                    confirmed[node] = version
                    # If we recorded this command before, its effect is visible
                    # but its ack never made it back: an idempotent confirmation.
                    prior = self.store.get_command(cmd_id)
                    self._command_done(
                        topo, node, version, cmd_id, actual,
                        idempotent=bool(prior is not None
                                        and prior["status"] != "done"))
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
                           "version": version, "path": path,
                           "epoch": epoch, "direction": direction,
                           "batch_index": batch_index}
                self.store.record_command(cmd_id, node, "switch", payload, "sent",
                                          epoch=epoch, direction=direction)
                try:
                    resp = http_post("127.0.0.1", topo.entry.port,
                                     "/command", payload)
                except RouteError as exc:
                    self.store.event("command_failed",
                                     {"node": node, "cmd_id": cmd_id,
                                      "error": str(exc), "attempt": attempt})
                    time.sleep(BACKOFF)
                    continue
                if resp.get("version") == version:
                    self._command_done(topo, node, version, cmd_id, actual,
                                       idempotent=resp.get("status") == "already")
                    return
                if resp.get("status") == "stale":
                    # the node's durable fence rejected this late/outdated
                    # command; it is no longer in flight for this node
                    self.store.set_command_status(cmd_id, "retired")
                    failures[node] = f"fenced: {resp.get('reason')}"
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

    def _command_done(self, topo: Topology, node: str, version: str,
                      cmd_id: str, actual: Mapping[str, str],
                      *, idempotent: bool) -> None:
        """Confirm a applied switch exactly once and retire its command record.

        A duplicate dispatch (retry, adoption or a second controller) may
        observe the version already applied while the ledger entry for *this*
        command id is not yet marked done.  Confirmation is recorded once per
        command, so positive accounting is never incremented twice.
        """
        prev = self.store.get_command(cmd_id)
        already = bool(prev and prev["status"] == "done")
        if not already:
            self.store.update_version(node, version, verified=True)
            self.store.set_command_status(cmd_id, "done")
            self.store.event("switch_confirmed",
                             {"node": node, "version": version,
                              "cmd_id": cmd_id, "idempotent": idempotent})
        if idempotent or already:
            # distinguish "already applied, ack lost" from a genuine first ack
            try:
                path = compute_path(topo, node, actual)
                q = http_get_along_path(topo, path, f"/applied/{cmd_id}")
                if q.get("applied") and not already:
                    self.store.event("switch_deduplicated",
                                     {"node": node, "cmd_id": cmd_id})
            except RouteError:
                pass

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
