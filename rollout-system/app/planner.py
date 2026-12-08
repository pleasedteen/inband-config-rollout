"""Batch planners: forward release and rollback.

State is the tuple of per-node chain indices.  A batch moves one or more
nodes exactly one step along their own chain; every intermediate subset of
the batch must keep the whole fleet reachable from the entry (checked by
``model.is_safe_batch``).

Forward planning is depth-limited by the maintenance window (only forward
batches consume it).  Rollback planning uses the same version group but walks
the reverse chains and has NO depth limit, so a rollback can always be
started and finished even when the forward budget is exhausted.
"""
from __future__ import annotations

from dataclasses import dataclass
from itertools import combinations
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from .model import Topology, is_connected, is_safe_batch


class PlanRejected(Exception):
    """Raised when no legal batch sequence reaches the goal."""

    def __init__(self, reason: str, unreachable: Optional[List[str]] = None):
        super().__init__(reason)
        self.reason = reason
        self.unreachable = unreachable or []


@dataclass
class Plan:
    direction: str  # "forward" | "rollback"
    batches: List[Dict[str, str]]
    chains: Dict[str, List[str]]

    @property
    def batch_count(self) -> int:
        return len(self.batches)


def _chains_forward(spec: Mapping[str, Mapping[str, str]]) -> Dict[str, List[str]]:
    chains: Dict[str, List[str]] = {}
    for node, s in spec.items():
        pre, target = s["pre"], s["target"]
        relay = s.get("relay")
        chain = [pre]
        if relay and relay not in chain:
            chain.append(relay)
        if target not in chain:
            chain.append(target)
        if len(set(chain)) != len(chain):
            raise PlanRejected(f"duplicate versions on chain of {node}: {chain}")
        chains[node] = chain
    return chains


def _validate_versions(topo: Topology, chains: Mapping[str, Sequence[str]]) -> None:
    for name, chain in chains.items():
        node = topo.node(name)
        for v in chain:
            if v not in node.accepts:
                raise PlanRejected(f"node {name} has no configuration for version {v!r}")


def _bfs(
    topo: Topology,
    node_order: Sequence[str],
    chains: Mapping[str, Sequence[str]],
    start_indices: Tuple[int, ...],
    goal_indices: Tuple[int, ...],
    *,
    step: int,
    batch_cap: int,
    max_depth: Optional[int],
    direction: str,
    pending: Optional[List[Mapping[str, str]]] = None,
) -> Plan:
    start = tuple(start_indices)
    goal = tuple(goal_indices)
    if start == goal:
        return Plan(direction=direction, batches=[], chains={k: list(v) for k, v in chains.items()})

    start_versions = {n: chains[n][start[i]] for i, n in enumerate(node_order)}
    if not is_connected(topo, start_versions):
        from .model import unreachable_nodes

        raise PlanRejected(
            "starting state is not reachable from the entry",
            unreachable_nodes(topo, start_versions),
        )

    # state -> (previous state, batch dict that led here)
    parents: Dict[Tuple[int, ...], Tuple[Tuple[int, ...], Dict[str, str]]] = {}
    frontier = [start]
    depth = 0
    found: Optional[Tuple[int, ...]] = goal if goal == start else None
    late = list(pending or ())

    while frontier and found is None:
        if max_depth is not None and depth >= max_depth:
            break
        depth += 1
        next_frontier: List[Tuple[int, ...]] = []
        for state in frontier:
            # nodes that still have a legal one-step move in this direction
            movable = []
            for i, idx in enumerate(state):
                new_idx = idx + step
                if 0 <= new_idx < len(chains[node_order[i]]):
                    movable.append(i)
            for size in range(1, min(batch_cap, len(movable)) + 1):
                for picked in combinations(movable, size):
                    new_state = list(state)
                    changes: Dict[str, str] = {}
                    for i in picked:
                        new_idx = state[i] + step
                        new_state[i] = new_idx
                        changes[node_order[i]] = chains[node_order[i]][new_idx]
                    new_state_t = tuple(new_state)
                    if new_state_t in parents or new_state_t == start:
                        continue
                    current_versions = {
                        n: chains[n][state[j]] for j, n in enumerate(node_order)
                    }
                    if not is_safe_batch(topo, current_versions, changes,
                                         pending=late):
                        continue
                    parents[new_state_t] = (state, changes)
                    if new_state_t == goal:
                        found = new_state_t
                        break
                    next_frontier.append(new_state_t)
                if found is not None:
                    break
        frontier = next_frontier

    if found is None:
        window = f" within {max_depth} forward batches" if max_depth is not None else ""
        raise PlanRejected(
            f"no safe batch sequence reaches the goal{window} under the "
            f"per-batch cap of {batch_cap}"
        )

    # reconstruct
    batches: List[Dict[str, str]] = []
    cur = found
    while cur != start:
        prev, changes = parents[cur]
        batches.append(dict(sorted(changes.items())))
        cur = prev
    batches.reverse()
    return Plan(direction=direction, batches=batches,
                chains={k: list(v) for k, v in chains.items()})


def plan_forward(
    topo: Topology,
    spec: Mapping[str, Mapping[str, str]],
    current: Mapping[str, str],
    batch_cap: int,
    forward_window: int,
    pending: Optional[List[Mapping[str, str]]] = None,
) -> Plan:
    """Find a safe forward batch sequence, or reject before any switch.

    ``pending`` are in-flight switches that may still land somewhere along the
    path; every plan step must stay safe no matter which of them arrive.
    """
    if set(spec) != set(topo.node_names):
        raise PlanRejected("release spec must cover every node exactly once")
    if batch_cap < 1 or forward_window < 1:
        raise PlanRejected("batch cap and forward window must be >= 1")

    chains = _chains_forward(spec)
    _validate_versions(topo, chains)
    node_order = topo.node_names

    start_indices, goal_indices = [], []
    for n in node_order:
        chain = chains[n]
        if current[n] not in chain:
            raise PlanRejected(
                f"node {n} currently runs {current[n]!r}, which is not on its "
                f"release chain {chain}"
            )
        start_indices.append(chain.index(current[n]))
        goal_indices.append(len(chain) - 1)

    return _bfs(
        topo, node_order, chains, tuple(start_indices), tuple(goal_indices),
        step=+1, batch_cap=batch_cap, max_depth=forward_window,
        direction="forward", pending=pending,
    )


def plan_rollback(
    topo: Topology,
    forward_chains: Mapping[str, Sequence[str]],
    pre_versions: Mapping[str, str],
    current: Mapping[str, str],
    batch_cap: int,
    pending: Optional[List[Mapping[str, str]]] = None,
) -> Plan:
    """Plan a safe rollback to each node's pre-release version.

    Reuses the same version group as the forward release by reversing the
    stored forward chains, so a node may roll back through its relay version
    when a direct jump would break reachability.  No window limit applies.
    """
    node_order = topo.node_names
    chains: Dict[str, List[str]] = {}
    start_indices, goal_indices = [], []
    for n in node_order:
        if n not in forward_chains:
            raise PlanRejected(f"no stored release chain for node {n}")
        reversed_chain = list(dict.fromkeys(reversed(list(forward_chains[n]))))
        cur_v, pre_v = current[n], pre_versions[n]
        if cur_v not in reversed_chain:
            # node sits on a version outside the release group: allow a direct
            # hop to its pre-release version, validated below
            reversed_chain = [cur_v] + [v for v in reversed_chain]
        if pre_v not in reversed_chain:
            raise PlanRejected(f"pre-release version of {n} not on its chain")
        start = reversed_chain.index(cur_v)
        goal = reversed_chain.index(pre_v)
        if goal < start:  # pre must not be "ahead" of current on the reverse chain
            raise PlanRejected(f"rollback chain inconsistent for node {n}")
        chain = reversed_chain[start: goal + 1]
        _validate_versions(topo, {n: chain})
        chains[n] = chain
        start_indices.append(0)
        goal_indices.append(len(chain) - 1)

    return _bfs(
        topo, node_order, chains, tuple(start_indices), tuple(goal_indices),
        step=+1, batch_cap=batch_cap, max_depth=None, direction="rollback",
        pending=pending,
    )
