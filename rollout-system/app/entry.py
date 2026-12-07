"""Fixed entry process.

The entry never changes configuration.  It is the single ingress for control
messages and runs the same per-hop link checks as ordinary nodes.
"""
from __future__ import annotations

import argparse
import os
import signal
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.model import load_topology
from app.transport import Forwarder, make_server, serve_forever_in_thread


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--topology", required=True)
    args = ap.parse_args()

    topo = load_topology(args.topology)
    entry = topo.entry
    fault: dict = {"delay": 0.0, "drop_next": 0, "ackloss_next": 0}
    fwd = Forwarder(topo, entry.name, lambda: entry.fixed_version,
                    local_switch=None, fault_provider=lambda: fault)
    server = make_server(entry.port, fwd, on_drop=lambda r: print(
        f"[{entry.name}] fault drop: {r}", flush=True))
    serve_forever_in_thread(server)
    print(f"[{entry.name}] listening on 127.0.0.1:{entry.port} "
          f"fixed_version={entry.fixed_version}", flush=True)

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    stop.wait()
    server.shutdown()
    print(f"[{entry.name}] stopped", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
