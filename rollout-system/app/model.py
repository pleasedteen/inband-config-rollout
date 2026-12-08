"""Domain model: version-aware links, bidirectional reachability, batch safety.

A *link* between two nodes is up only when BOTH endpoints' currently active
versions accept communication from the other endpoint's active version.  The
entry node has an immutable fixed configuration.

Reachability is computed from the point of view of the fixed entry over the
currently-up links; a state is connected when every node is reachable from the
entry (bidirectionality is guaranteed because links are symmetric: every
acceptance rule is checked on both sides).
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Dict, FrozenSet, Iterable, List, Optional, Sequence, Tuple


class ConfigError(ValueError):
    """Raised when a topology/spec file is malformed."""


@dataclass(frozen=True)
class Node:
    name: str
    port: int
    # version -> accepted versions for every neighbour (version-permissive model)
    accepts: Dict[str, FrozenSet[str]]


@dataclass(frozen=True)
class Entry:
    name: str
    port: int
    fixed_version: str
    # version of the neighbour -> versions the entry accepts from it
    accepts: Dict[str, FrozenSet[str]]


@dataclass(frozen=True)
class Topology:
    entry: Entry
    nodes: Tuple[Node, ...]
    edges: FrozenSet[Tuple[str, str]]

    @property
    def node_names(self) -> Tuple[str, ...]:
        return tuple(n.name for n in self.nodes)

    def node(self, name: str) -> Node:
        for n in self.nodes:
            if n.name == name:
                return n
        raise KeyError(name)

    def neighbours(self, name: str) -> Tuple[str, ...]:
        out: List[str] = []
        for a, b in self.edges:
            if a == name:
                out.append(b)
            elif b == name:
                out.append(a)
        return tuple(sorted(out))

    def all_versions(self) -> Tuple[str, ...]:
        vs = set(self.entry.accepts) | {self.entry.fixed_version}
        for n in self.nodes:
            vs.update(n.accepts)
        return tuple(sorted(vs))


def _freeze_accepts(raw: Dict[str, Iterable[str]]) -> Dict[str, FrozenSet[str]]:
    return {str(v): frozenset(acc) for v, acc in raw.items()}


def load_topology(path: str) -> Topology:
    with open(path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    try:
        entry_raw = data["entry"]
        entry = Entry(
            name=str(entry_raw["name"]),
            port=int(entry_raw["port"]),
            fixed_version=str(entry_raw["fixed_version"]),
            accepts=_freeze_accepts(entry_raw["accepts"]),
        )
        nodes = tuple(
            Node(
                name=str(n["name"]),
                port=int(n["port"]),
                accepts=_freeze_accepts(n["accepts"]),
            )
            for n in data["nodes"]
        )
        names = {n.name for n in nodes}
        if entry.name in names:
            raise ConfigError("entry name must not collide with a node name")
        edges = set()
        for e in data["edges"]:
            a, b = str(e[0]), str(e[1])
            if a == b:
                raise ConfigError(f"self loop on {a}")
            known = names | {entry.name}
            if a not in known or b not in known:
                raise ConfigError(f"edge references unknown node: {a}-{b}")
            edges.add(tuple(sorted((a, b))))
    except KeyError as exc:
        raise ConfigError(f"topology file missing key: {exc}") from exc
    return Topology(entry=entry, nodes=nodes, edges=frozenset(edges))


def link_up(topo: Topology, a: str, b: str, active: MappingLike) -> bool:
    """Is the physical link a<->b usable given each endpoint's active version?

    Both endpoints must accept the other side's currently active version.
    """
    va = topo.entry.fixed_version if a == topo.entry.name else active[a]
    vb = topo.entry.fixed_version if b == topo.entry.name else active[b]

    def accepts(side: str, own_version: str, other_version: str) -> bool:
        if side == topo.entry.name:
            return other_version in topo.entry.accepts.get(own_version, frozenset())
        node = topo.node(side)
        return other_version in node.accepts.get(own_version, frozenset())

    return accepts(a, va, vb) and accepts(b, vb, va)


MappingLike = Dict[str, str]


def up_adjacency(topo: Topology, active: MappingLike) -> Dict[str, List[str]]:
    adj: Dict[str, List[str]] = {n.name: [] for n in topo.nodes}
    adj[topo.entry.name] = []
    for a, b in topo.edges:
        if link_up(topo, a, b, active):
            adj[a].append(b)
            adj[b].append(a)
    for v in adj.values():
        v.sort()
    return adj


def unreachable_nodes(topo: Topology, active: MappingLike) -> List[str]:
    """Nodes not reachable from the entry over currently-up links."""
    adj = up_adjacency(topo, active)
    seen = {topo.entry.name}
    queue = [topo.entry.name]
    while queue:
        cur = queue.pop()
        for nxt in adj[cur]:
            if nxt not in seen:
                seen.add(nxt)
                queue.append(nxt)
    return [n.name for n in topo.nodes if n.name not in seen]


def is_connected(topo: Topology, active: MappingLike) -> bool:
    return not unreachable_nodes(topo, active)


def batch_violation(
    topo: Topology,
    current: MappingLike,
    changes: MappingLike,
) -> Optional[Dict[str, List[str]]]:
    """Return the first unsafe subset of ``changes``, or ``None``.

    A batch is safe when, no matter which subset of the batch members has
    already switched, the entry keeps bidirectional reachability to every
    node.  Enumerating every intermediate subset makes the guarantee explicit
    (batches are small because of the per-batch cap).  Passing the union of
    two concurrently-pending batches therefore performs exactly the
    "both sides' pending changes in any completion order" check.
    """
    members = list(changes)
    for r in range(0, len(members) + 1):
        for done in _combinations(members, r):
            state = dict(current)
            for m in done:
                state[m] = changes[m]
            unreachable = unreachable_nodes(topo, state)
            if unreachable:
                return {"applied": sorted(done), "unreachable": unreachable}
    return None


def is_safe_batch(
    topo: Topology,
    current: MappingLike,
    changes: MappingLike,
) -> bool:
    """Check the every-switch-order safety rule (see ``batch_violation``)."""
    return batch_violation(topo, current, changes) is None


def is_jointly_safe(
    topo: Topology,
    current: MappingLike,
    changes_a: MappingLike,
    changes_b: MappingLike,
) -> bool:
    """Can two releases' pending batches be in flight at the same time?

    Their node groups are disjoint, but their switches interact through the
    links *between* the groups.  The joint batch is safe only when every
    subset of the union can be applied (in any order) while keeping the whole
    fleet bidirectionally reachable from the fixed entry.
    """
    merged = dict(changes_a)
    merged.update(changes_b)
    return batch_violation(topo, current, merged) is None


def joint_violation(
    topo: Topology,
    current: MappingLike,
    changes_a: MappingLike,
    changes_b: MappingLike,
) -> Optional[Dict[str, List[str]]]:
    """Diagnostic form of :func:`is_jointly_safe` used for wait reasons."""
    merged = dict(changes_a)
    merged.update(changes_b)
    return batch_violation(topo, current, merged)


def _combinations(items: Sequence[str], r: int) -> Iterable[Tuple[str, ...]]:
    from itertools import combinations

    return combinations(items, r)
