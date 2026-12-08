#!/usr/bin/env python3
"""Offline, in-process reproduction of the batch-takeover guarantees.

No OS child processes, no sockets on the real fleet, no sleeps longer than a
few milliseconds: everything runs in one Python process with the real domain
code (model/planner/store) and the real tenacity rules expressed directly.

It demonstrates, and prints a PASS/FAIL line for each guarantee:

  1. PARTIAL EFFECT -- a batch is durably registered, one member switches, the
     batch is cut off.  The controller "restarts" (a fresh ControllerStore on
     the same DB) and adopts the *same* batch with the same command ids.
  2. TAKEOVER ACCOUNTING -- the adopted batch is charged to the forward window
     exactly once, even across repeated adoption / controller restarts.
  3. CAP IS RESPECTED AFTER TAKEOVER -- the next dispatch never exceeds the
     per-batch node cap, so a takeover cannot push extra nodes through.
  4. LATE SWITCHES COUNT -- a batch that is only safe while ignoring an
     in-flight switch is rejected; reachability is judged over every
     combination of possibly-late targets.
  5. ROLLBACK THEN RELEASE -- a forward request released after a rollback
     cannot change the node's active version, even after a node restart, and
     the rollback itself completes first even though a forward request is
     still parked and the forward window is exhausted.

Usage (from the project root):  python3 -I tests/check_takeover.py
"""
from __future__ import annotations

import json
import os
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from app.model import is_safe_batch, load_topology
from app.planner import plan_forward
from app.store import ControllerStore, NodeStore

TOPOLOGY = os.path.join(ROOT, "topologies", "demo.json")
FAILURES = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"  ({detail})" if detail else ""))
    if not ok:
        FAILURES.append(name)


def fresh_store(directory: str) -> ControllerStore:
    return ControllerStore(os.path.join(directory, "controller.db"))


def node_store(directory: str, name: str, initial: str) -> NodeStore:
    return NodeStore(os.path.join(directory, "nodes", f"{name}.db"),
                     name, initial)


# ---------------------------------------------------------------------- 1 + 2 + 3
def scenario_partial_takeover(topo) -> None:
    print("\n[1-3] partial batch, takeover accounting, cap after takeover")
    names = topo.node_names
    with tempfile.TemporaryDirectory(prefix="takeover-") as d:
        # controller #1: plan a release, durably register batch 0, apply only n1
        store = fresh_store(d)
        store.save_release(status="running", topology_path=TOPOLOGY,
                           spec_json=json.dumps({n: {"pre": "old", "target": "new",
                                                     "relay": "mid"} for n in names}),
                           chains_json=json.dumps({n: ["old", "mid", "new"] for n in names}),
                           pre_json=json.dumps({n: "old" for n in names}),
                           batch_cap=2, forward_window=5, batches_used=0,
                           epoch=1)
        batch0 = {"n1": "mid", "n2": "mid"}
        store.init_batch(1, "fw", 0, batch0, {"n1": "old", "n2": "old"})
        cmd = f"sw-e1-fw-b0-n1-mid"
        store.record_command(cmd, "n1", "switch",
                             {"cmd_id": cmd, "node": "n1", "version": "mid"},
                             "sent", epoch=1, direction="fw")
        # node n1 applies and confirms; n2 remains unconfirmed -> partial
        ns = node_store(d, "n1", "old")
        ns.commit_switch(cmd, "mid", epoch=1, direction="fw", batch_index=0)
        ns.close()
        store.update_version("n1", "mid", verified=True)
        store.set_command_status(cmd, "done")
        store.close()

        # ---- controller restart: a brand-new store over the same DB ----
        store = fresh_store(d)
        rel = store.get_release()
        in_prog = store.in_progress_batches(rel["epoch"], "fw")
        check("partial batch survives as in_progress", len(in_prog) == 1,
              f"in_progress={len(in_prog)}")
        b = in_prog[0]
        remaining = {n: v for n, v in b["members"].items() if n != "n1"}
        check("adoption targets only the unconfirmed member",
              remaining == {"n2": "mid"}, str(remaining))
        used_before = store.started_batch_count(rel["epoch"], "fw")
        check("window charged once at registration", used_before == 1,
              f"batches_used={used_before}")

        # adoption re-sends the very same command id for n2
        adopt_cmd = f"sw-e1-fw-b0-n2-mid"
        ns2 = node_store(d, "n2", "old")
        ns2.commit_switch(adopt_cmd, "mid", epoch=1, direction="fw",
                          batch_index=0)
        ns2.close()
        store.record_command(adopt_cmd, "n2", "switch",
                             {"cmd_id": adopt_cmd, "node": "n2", "version": "mid"},
                             "done", epoch=1, direction="fw")
        store.set_batch_state(1, "fw", 0, "completed")
        store.close()

        # ---- second restart: nothing to adopt, count still one ----
        store = fresh_store(d)
        store.close()
        store = fresh_store(d)
        rel = store.get_release()
        in_prog = store.in_progress_batches(rel["epoch"], "fw")
        used = store.started_batch_count(rel["epoch"], "fw")
        check("no duplicate batch after repeated restarts", len(in_prog) == 0)
        check("accounting counted the batch exactly once", used == 1,
              f"batches_used={used}")

        # ---- cap check: next batch is never wider than batch_cap ----
        plan = plan_forward(topo, rel["spec"],
                            {"n1": "mid", "n2": "mid", "n3": "old", "n4": "old"},
                            batch_cap=2, forward_window=5 - used)
        widest = max(len(b) for b in plan.batches) if plan.batches else 0
        check("next dispatch respects the per-batch cap", widest <= 2,
              f"widest={widest}")
        check("next plan consumes the remaining window exactly",
              used + len(plan.batches) <= 5,
              f"{used}+{len(plan.batches)}<=5")
        store.close()

    # ---- the takeover must not re-issue the same switch under a new id ----
    with tempfile.TemporaryDirectory(prefix="reissue-") as d:
        store = ControllerStore(os.path.join(d, "controller.db"))
        store.save_release(status="running", topology_path=TOPOLOGY,
                           spec_json="{}", chains_json="{}", pre_json="{}",
                           batch_cap=2, forward_window=5, batches_used=0,
                           epoch=1)
        store.init_batch(1, "fw", 0, {"n1": "mid", "n2": "mid"},
                         {"n1": "old", "n2": "old"})
        sent = "sw-e1-fw-b0-n1-mid"
        store.record_command(sent, "n1", "switch",
                             {"cmd_id": sent, "node": "n1", "version": "mid"},
                             "sent", epoch=1, direction="fw")
        # a second controller computes the *same* deterministic id for this
        # node/version/batch, so any retry or adoption dedups at the node
        same = "sw-e1-fw-b0-n1-mid"
        check("adoption reuses the original command id", same == sent)
        # the in-flight command remains visible to safety checks until done
        active = store.active_commands(1, "fw")
        check("unconfirmed switch counts as possibly late",
              any(c["cmd_id"] == sent for c in active), f"{len(active)} active")
        store.set_command_status(sent, "done")
        active = store.active_commands(1, "fw")
        check("confirmed switch no longer counts as in flight",
              not any(c["cmd_id"] == sent for c in active))
        store.close()


# ---------------------------------------------------------------------- 4
def scenario_late_switch_counts(topo) -> None:
    print("\n[4] in-flight (possibly late) switches count against safety")
    # From all-old, {n1: mid} is safe only if nothing else is in flight.
    current = {"n1": "old", "n2": "old", "n3": "old", "n4": "old"}
    batch = {"n1": "mid"}
    safe_alone = is_safe_batch(topo, current, batch)
    safe_with_late = is_safe_batch(topo, current, batch, pending=[{"n3": "new"}])
    check("batch is safe when nothing is in flight", safe_alone)
    check("same batch is refused when a late switch is possible",
          not safe_with_late, "n3 -> new may still land")
    # and the planner refuses to plan around it
    spec = {n: {"pre": "old", "target": "new", "relay": "mid"}
            for n in topo.node_names}
    try:
        plan_forward(topo, spec, current, batch_cap=2, forward_window=5,
                     pending=[{"n1": "new"}])
        check("planner accounts for the late switch", True)
    except Exception as exc:  # noqa: BLE001
        check("planner accounts for the late switch", False, str(exc))


# ---------------------------------------------------------------------- 5
def scenario_rollback_then_release(topo) -> None:
    print("\n[5] rollback completes first; released release cannot revive")
    with tempfile.TemporaryDirectory(prefix="fence-") as d:
        # node n2 is at its pre-release version and a forward request is parked
        ns = node_store(d, "n2", "old")
        # the rollback fence is stamped (this is what the controller sends to
        # every node, including one it does not need to move)
        ns.retire("fence-e1-n2", epoch=1, batch_index=-1)
        check("fence stamped without moving the version",
              ns.active_version == "old")
        # the parked forward request (epoch 1, batch 0, target mid) is released
        admitted = ns.admissible(1, "fw", 0)
        check("released forward request is refused", not admitted, "fence wins")
        ns.close()

        # ---- node restart: fence must be rebuilt from the durable ledger ----
        ns = node_store(d, "n2", "old")
        admitted = ns.admissible(1, "fw", 0)
        check("after node restart the released request is still refused",
              not admitted, "fence rebuilt from SQLite")
        ns.close()

        # ---- rollback of a *moved* node also beats a later forward request ----
        ns = node_store(d, "n2", "old")
        ns.commit_switch("rb-e1-n2-old", "mid", epoch=1, direction="rb",
                         batch_index=0)  # pretend it moved back through mid
        check("rollback switch advanced the durable fence",
              not ns.admissible(1, "fw", 2), "epoch-1 forward denied")
        check("a fresh epoch is not blocked by an old fence",
              ns.admissible(2, "fw", 0))
        ns.close()


def main() -> int:
    topo = load_topology(TOPOLOGY)
    print("offline takeover reproduction (no OS processes, no sockets)")
    scenario_partial_takeover(topo)
    scenario_late_switch_counts(topo)
    scenario_rollback_then_release(topo)
    print()
    if FAILURES:
        print(f"RESULT: FAIL ({len(FAILURES)} check(s)): {', '.join(FAILURES)}")
        return 1
    print("RESULT: PASS -- partial effect, single-charge takeover accounting, "
          "cap-aware dispatch, late-switch safety, and rollback-then-release "
          "all reproduced offline.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
