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

    def local_switch(cmd_id: str, version: str,
                     meta: dict | None = None) -> dict:
        meta = meta or {}
        op = str(meta.get("op", "switch"))
        already = store.applied(cmd_id)
        if already is not None:
            return {"status": "already", "node": args.name,
                    "version": already, "cmd_id": cmd_id}
        epoch = int(meta.get("epoch", 0))
        direction = str(meta.get("direction", ""))
        batch_index = int(meta.get("batch_index", -1))
        if op == "fence":
            # a rollback has reached this node: durably refuse every older
            # forward switch, whether or not the node itself had to move
            with lock:
                store.retire(cmd_id, epoch=epoch, batch_index=batch_index)
            print(f"[{args.name}] fenced forward epoch {epoch} ({cmd_id})",
                  flush=True)
            return {"status": "fenced", "node": args.name,
                    "version": store.active_version, "cmd_id": cmd_id}
        if version not in topo.node(args.name).accepts:
            raise ValueError(f"node {args.name} has no config for {version!r}")
        with lock:
            if not store.admissible(epoch, direction, batch_index):
                # a rollback (or a newer batch) already moved this node past the
                # command's fence: never let a late request change it again
                print(f"[{args.name}] fenced {cmd_id} (stale {direction}"
                      f"{batch_index})", flush=True)
                return {"status": "stale", "node": args.name,
                        "version": store.active_version, "cmd_id": cmd_id,
                        "reason": "superseded by a newer batch or rollback"}
            store.begin_switch(version)
            store.commit_switch(cmd_id, version, epoch=epoch,
                                direction=direction, batch_index=batch_index)
        print(f"[{args.name}] switched -> {version} ({cmd_id})", flush=True)
        return {"status": "switched", "node": args.name,
                "version": version, "cmd_id": cmd_id}

    fwd = Forwarder(topo, args.name, own_version, local_switch,
                    fault_provider=lambda: fault,
                    applied_provider=store.applied)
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
