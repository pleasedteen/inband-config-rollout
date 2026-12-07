"""Ad-hoc planner sanity checks (not the end-to-end test)."""
import sys
import pathlib

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))

from app.model import load_topology
from app.planner import plan_forward, plan_rollback, PlanRejected


def main() -> None:
    topo = load_topology("topologies/demo.json")
    current = {n: "old" for n in topo.node_names}
    spec = {
        "n1": {"pre": "old", "target": "new", "relay": "mid"},
        "n2": {"pre": "old", "target": "new", "relay": "mid"},
        "n3": {"pre": "old", "target": "new", "relay": "mid"},
        "n4": {"pre": "old", "target": "new", "relay": "mid"},
    }
    plan = plan_forward(topo, spec, current, batch_cap=2, forward_window=5)
    print("FORWARD cap=2 window=5:", plan.batches)

    # same goal, tiny window -> must reject before any switch
    try:
        plan_forward(topo, spec, current, batch_cap=2, forward_window=1)
    except PlanRejected as exc:
        print("WINDOW REJECT (expected):", exc.reason)

    # no relays allowed: old->new directly. The demo mesh is dense enough for
    # safe singleton jumps, so this is accepted (the impossible topology below
    # covers the rejection path).
    direct = {n: {"pre": "old", "target": "new"} for n in topo.node_names}
    direct_plan = plan_forward(topo, direct, current, batch_cap=2, forward_window=8)
    print("DIRECT-JUMP PLAN (accepted):", direct_plan.batches)

    # rollback from the goal state back to old
    goal = {n: "new" for n in topo.node_names}
    rb = plan_rollback(topo, plan.chains, {n: "old" for n in topo.node_names},
                       goal, batch_cap=2)
    print("ROLLBACK:", rb.batches)

    # impossible topology: chain topology where old and new never coexist
    bad = load_topology("topologies/impossible.json")
    cur_bad = {n: "old" for n in bad.node_names}
    spec_bad = {n: {"pre": "old", "target": "new"} for n in bad.node_names}
    try:
        plan_forward(bad, spec_bad, cur_bad, batch_cap=2, forward_window=6)
    except PlanRejected as exc:
        print("IMPOSSIBLE REJECT (expected):", exc.reason, exc.unreachable)


if __name__ == "__main__":
    main()
