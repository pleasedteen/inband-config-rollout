"""Controller process: HTTP daemon plus one-shot CLI.

Daemon mode (used by the tests so the controller can be restarted) exposes
the fixed control entry point on localhost.  One-shot mode opens the same
SQLite database directly for simple shell use; the worker always runs inside
a daemon process.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.engine import Controller, EngineError
from app.planner import PlanRejected
from app.transport import RouteError, http_get, http_post

DEFAULT_PORT = 10990


class _Api(BaseHTTPRequestHandler):
    engine: Controller

    def log_message(self, fmt: str, *args: Any) -> None:
        return

    def _body(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        return json.loads(self.rfile.read(length).decode("utf-8")) if length else {}

    def _send(self, code: int, obj: Dict[str, Any]) -> None:
        data = json.dumps(obj, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/progress":
            self._send(200, self.engine.progress())
        elif self.path == "/health":
            self._send(200, {"status": "ok"})
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802
        try:
            body = self._body()
            if self.path == "/release":
                result = self.engine.submit_release(
                    body["topology"], body["spec"],
                    int(body["batch_cap"]), int(body["forward_window"]))
                self._send(202, result)
            elif self.path == "/pause":
                self._send(200, self.engine.pause())
            elif self.path == "/resume":
                self._send(200, self.engine.resume())
            elif self.path == "/rollback":
                self._send(202, self.engine.rollback())
            else:
                self._send(404, {"error": "not found"})
        except (EngineError, PlanRejected) as exc:
            self._send(409, {"error": str(exc),
                             "reason": getattr(exc, "reason", None)})
        except (KeyError, TypeError, json.JSONDecodeError) as exc:
            self._send(400, {"error": f"bad request: {exc}"})


def serve(db_path: str, port: int) -> int:
    engine = Controller(db_path)
    ThreadingHTTPServer.allow_reuse_address = True
    handler = type("ApiHandler", (_Api,), {"engine": engine})
    server = ThreadingHTTPServer(("127.0.0.1", port), handler)
    server.daemon_threads = True
    print(f"[controller] api on 127.0.0.1:{port} db={db_path}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
        engine.shutdown()
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="Rollout controller")
    sub = ap.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("serve")
    s.add_argument("--db", required=True)
    s.add_argument("--port", type=int, default=DEFAULT_PORT)

    rel = sub.add_parser("submit")
    rel.add_argument("--api", default=f"http://127.0.0.1:{DEFAULT_PORT}")
    rel.add_argument("--topology", required=True)
    rel.add_argument("--spec", required=True, help="release spec JSON file")
    rel.add_argument("--batch-cap", type=int, required=True)
    rel.add_argument("--forward-window", type=int, required=True)

    for name in ("pause", "resume", "rollback"):
        p = sub.add_parser(name)
        p.add_argument("--api", default=f"http://127.0.0.1:{DEFAULT_PORT}")

    prog = sub.add_parser("progress")
    prog.add_argument("--api", default=f"http://127.0.0.1:{DEFAULT_PORT}")
    prog.add_argument("--watch", type=float, default=0.0,
                      help="poll until terminal status, at most N seconds")

    args = ap.parse_args()

    try:
        return _dispatch(args)
    except RouteError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


def _dispatch(args: argparse.Namespace) -> int:
    if args.cmd == "serve":
        return serve(args.db, args.port)

    base = args.api.replace("http://", "").replace("https://", "")

    if args.cmd == "submit":
        with open(args.spec, "r", encoding="utf-8") as fh:
            spec = json.load(fh)
        port = int(base.split(":")[1])
        print(json.dumps(http_post("127.0.0.1", port, "/release", {
            "topology": args.topology, "spec": spec,
            "batch_cap": args.batch_cap,
            "forward_window": args.forward_window}), ensure_ascii=False, indent=2))
        return 0

    if args.cmd == "progress":
        port = int(base.split(":")[1])
        terminal = {"completed", "rolled_back", "rejected", "failed"}
        deadline = None
        if args.watch:
            import time as _t
            deadline = _t.time() + args.watch
        while True:
            data = http_get(port, "/progress")
            print(json.dumps(data, ensure_ascii=False, indent=2))
            status = (data.get("release") or {}).get("status")
            if not args.watch or status in terminal or (deadline and __import__("time").time() > deadline):
                return 0 if status in terminal or not args.watch else 2
            __import__("time").sleep(1.0)

    port = int(base.split(":")[1])
    print(json.dumps(http_post("127.0.0.1", port, f"/{args.cmd}", {}),
                     ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
