"""Local rollout node process.

Persists its active version in SQLite, applies idempotent switch commands
(retry-safe via a command-id ledger) and exposes the forwarding endpoints.
"""
from __future__ import annotations

import argparse
import os
import signal
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.model import load_topology
from app.store import NodeStore
from app.transport import Forwarder, make_server, serve_forever_in_thread


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--topology", required=True)
    ap.add_argument("--name", required=True)
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--initial-version", required=True)
    args = ap.parse_args()

    topo = load_topology(args.topology)
    if args.name not in topo.node_names:
        ap.error(f"unknown node {args.name}")
    port = topo.node(args.name).port
    db_path = os.path.join(args.data_dir, "nodes", f"{args.name}.db")
    store = NodeStore(db_path, args.name, args.initial_version)
    lock = threading.RLock()
    fault: dict = {"delay": 0.0, "drop_next": 0, "ackloss_next": 0}

    def own_version() -> str:
        with lock:
            return store.active_version

    def local_switch(cmd_id: str, version: str, gen: int) -> dict:
        if version not in topo.node(args.name).accepts:
            raise ValueError(f"node {args.name} has no config for {version!r}")
        with lock:
            outcome, recorded = store.apply_switch(cmd_id, version, gen)
        if outcome == "applied":
            print(f"[{args.name}] switched -> {version} ({cmd_id}, gen={gen})",
                  flush=True)
        elif outcome == "already":
            print(f"[{args.name}] duplicate {cmd_id} already applied at "
                  f"{recorded}; no new switch", flush=True)
        else:
            print(f"[{args.name}] STALE command {cmd_id} -> {version} "
                  f"(gen={gen} < fence={store.fence()}); rejected, active="
                  f"{store.active_version}", flush=True)
        return {"status": "switched" if outcome == "applied" else outcome,
                "node": args.name,
                "version": recorded if outcome == "already"
                else store.active_version,
                "cmd_id": cmd_id, "gen": gen, "fence": store.fence()}

    fwd = Forwarder(topo, args.name, own_version, local_switch,
                    fault_provider=lambda: fault,
                    applied_provider=store.applied,
                    fence_setter=store.set_fence)
    server = make_server(port, fwd, on_drop=lambda r: print(
        f"[{args.name}] fault drop: {r}", flush=True))
    thread = serve_forever_in_thread(server)
    print(f"[{args.name}] listening on 127.0.0.1:{port} "
          f"active={own_version()}", flush=True)

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    stop.wait()
    server.shutdown()
    store.close()
    print(f"[{args.name}] stopped", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
