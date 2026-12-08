"""Batch planners: forward release and rollback, scoped to a node group.

State is the tuple of per-node chain indices **for the release's own node
group**.  Nodes outside the group are held at their currently discovered
versions (they belong to another release and may themselves be moving); every
candidate batch is rechecked against the live ground truth at dispatch time
and against the other release's pending batch (see
``model.is_jointly_safe``), so a stale plan can never install an unsafe
switch.

Forward planning is depth-limited by the release's remaining maintenance
window (only its own forward batches consume it).  Rollback planning reuses
the same version group but walks the reverse chains and has NO depth limit,
so a rollback can always be started and finished even when the forward budget
is exhausted.  Rollback batches never consume the forward window.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from itertools import combinations
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from .model import Topology, unreachable_nodes

_CHAIN = Sequence[str]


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


def _ordered_scope(topo: Topology, scope: Optional[Sequence[str]]) -> Tuple[str, ...]:
    if scope is None:
        return topo.node_names
    wanted = set(scope)
    unknown = wanted - set(topo.node_names)
    if unknown:
        raise PlanRejected(f"node group references unknown nodes: {sorted(unknown)}")
    if not wanted:
        raise PlanRejected("node group must not be empty")
    return tuple(n for n in topo.node_names if n in wanted)


def _bfs(
    topo: Topology,
    node_order: Sequence[str],
    chains: Mapping[str, Sequence[str]],
    start_indices: Tuple[int, ...],
    goal_indices: Tuple[int, ...],
    base: Mapping[str, str],
    *,
    step: int,
    batch_cap: int,
    max_depth: Optional[int],
    direction: str,
) -> Plan:
    start = tuple(start_indices)
    goal = tuple(goal_indices)

    def versions_of(state: Tuple[int, ...]) -> Dict[str, str]:
        out = dict(base)
        for i, n in enumerate(node_order):
            out[n] = chains[n][state[i]]
        return out

    if start == goal:
        return Plan(direction=direction, batches=[],
                    chains={k: list(v) for k, v in chains.items()})

    if not _connected(topo, versions_of(start)):
        raise PlanRejected("starting state is not reachable from the entry",
                           unreachable_nodes(topo, versions_of(start)))

    # state -> (previous state, batch dict that led here)
    parents: Dict[Tuple[int, ...], Tuple[Tuple[int, ...], Dict[str, str]]] = {}
    frontier = [start]
    depth = 0
    found: Optional[Tuple[int, ...]] = None

    while frontier and found is None:
        if max_depth is not None and depth >= max_depth:
            break
        depth += 1
        next_frontier: List[Tuple[int, ...]] = []
        for state in frontier:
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
                    if not _batch_ok(topo, versions_of(state), changes):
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

    batches: List[Dict[str, str]] = []
    cur = found
    while cur != start:
        prev, changes = parents[cur]
        batches.append(dict(sorted(changes.items())))
        cur = prev
    batches.reverse()
    return Plan(direction=direction, batches=batches,
                chains={k: list(v) for k, v in chains.items()})


def _connected(topo: Topology, versions: Mapping[str, str]) -> bool:
    from .model import is_connected

    return is_connected(topo, versions)


def _batch_ok(topo: Topology, current: Mapping[str, str],
              changes: Mapping[str, str]) -> bool:
    from .model import is_safe_batch

    return is_safe_batch(topo, current, changes)


def plan_forward(
    topo: Topology,
    spec: Mapping[str, Mapping[str, str]],
    current: Mapping[str, str],
    batch_cap: int,
    forward_window: int,
    scope: Optional[Sequence[str]] = None,
) -> Plan:
    """Find a safe forward batch sequence for ``scope``, or reject early.

    ``spec`` must cover exactly the release's node group; every other node is
    held at its currently discovered version while planning.
    """
    node_order = _ordered_scope(topo, scope)
    if set(spec) != set(node_order):
        raise PlanRejected("release spec must cover exactly its node group")
    if batch_cap < 1 or forward_window < 1:
        raise PlanRejected("batch cap and forward window must be >= 1")

    chains = _chains_forward(spec)
    _validate_versions(topo, chains)

    start_indices, goal_indices = [], []
    for n in node_order:
        chain = chains[n]
        if current.get(n) not in chain:
            raise PlanRejected(
                f"node {n} currently runs {current.get(n)!r}, which is not on its "
                f"release chain {chain}")
        start_indices.append(chain.index(current[n]))
        goal_indices.append(len(chain) - 1)

    base = {n: current[n] for n in topo.node_names if n not in node_order}
    return _bfs(
        topo, node_order, chains, tuple(start_indices), tuple(goal_indices),
        base, step=+1, batch_cap=batch_cap, max_depth=forward_window,
        direction="forward",
    )


def plan_rollback(
    topo: Topology,
    forward_chains: Mapping[str, Sequence[str]],
    pre_versions: Mapping[str, str],
    current: Mapping[str, str],
    batch_cap: int,
    scope: Optional[Sequence[str]] = None,
) -> Plan:
    """Plan a safe rollback of ``scope`` to each node's pre-release version.

    Reuses the same version group as the forward release by reversing the
    stored forward chains, so a node may roll back through its relay version
    when a direct jump would break reachability.  No window limit applies.
    """
    node_order = _ordered_scope(topo, scope if scope is not None
                                else list(forward_chains))
    chains: Dict[str, List[str]] = {}
    start_indices, goal_indices = [], []
    for n in node_order:
        if n not in forward_chains:
            raise PlanRejected(f"no stored release chain for node {n}")
        reversed_chain = list(dict.fromkeys(reversed(list(forward_chains[n]))))
        cur_v, pre_v = current[n], pre_versions[n]
        if cur_v not in reversed_chain:
            reversed_chain = [cur_v] + [v for v in reversed_chain]
        if pre_v not in reversed_chain:
            raise PlanRejected(f"pre-release version of {n} not on its chain")
        start = reversed_chain.index(cur_v)
        goal = reversed_chain.index(pre_v)
        if goal < start:
            raise PlanRejected(f"rollback chain inconsistent for node {n}")
        chain = reversed_chain[start: goal + 1]
        _validate_versions(topo, {n: chain})
        chains[n] = chain
        start_indices.append(0)
        goal_indices.append(len(chain) - 1)

    base = {n: current[n] for n in topo.node_names if n not in node_order}
    return _bfs(
        topo, node_order, chains, tuple(start_indices), tuple(goal_indices),
        base, step=+1, batch_cap=batch_cap, max_depth=None, direction="rollback",
    )
