"""HTTP transport, per-hop routing and version discovery.

Every control message enters the fleet at the fixed entry process and is
forwarded hop by hop along an explicit path computed by the controller.  Each
hop independently re-checks that the physical link to the next hop is up
*right now*: it fetches the neighbour's active version and evaluates both
endpoints' acceptance rules.  A stale path therefore fails at the first hop
whose link went down, and the controller reconciles and retries.

Discovery is a TTL-bounded recursive flood that only crosses currently-up
links; the returned version map is the controller's ground truth after any
fault or restart.
"""
from __future__ import annotations

import json
import os
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, List, Optional, Tuple

from .model import Topology, link_up

# Tunable via environment so the offline acceptance command can keep its total
# runtime well under 80s on slow machines; defaults preserve production timing.
HTTP_TIMEOUT = float(os.environ.get("ROLLOUT_HTTP_TIMEOUT", "2.5"))


class RouteError(RuntimeError):
    def __init__(self, kind: str, message: str, hop: Optional[str] = None):
        super().__init__(message)
        self.kind = kind
        self.hop = hop


def http_post(host: str, port: int, path: str, payload: Dict[str, Any],
              timeout: float = HTTP_TIMEOUT) -> Dict[str, Any]:
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", "replace")
        raise RouteError("http_error", f"HTTP {exc.code} from {host}: {body}") from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise RouteError("unreachable", f"cannot reach {host}:{port}: {exc}") from exc


def http_get(port: int, path: str, timeout: float = HTTP_TIMEOUT) -> Dict[str, Any]:
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raise RouteError("http_error", f"HTTP {exc.code}") from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise RouteError("unreachable", f"cannot reach port {port}: {exc}") from exc


def compute_path(topo: Topology, target: str,
                 active: Dict[str, str]) -> List[str]:
    """BFS from the entry over the currently-up links."""
    start = topo.entry.name
    if target == start:
        return [start]
    prev: Dict[str, str] = {start: start}
    queue = [start]
    while queue:
        cur = queue.pop(0)
        for nxt in topo.neighbours(cur):
            if nxt in prev:
                continue
            if not link_up(topo, cur, nxt, active):
                continue
            prev[nxt] = cur
            if nxt == target:
                path = [nxt]
                while path[-1] != start:
                    path.append(prev[path[-1]])
                path.reverse()
                return path
            queue.append(nxt)
    raise RouteError("no_path", f"no up-link path from {start} to {target}")


def http_get_along_path(topo: Topology, path: List[str],
                        sub_path: str) -> Dict[str, Any]:
    """Issue a GET-style query that enters at the entry and follows ``path``."""
    return http_post("127.0.0.1", topo.entry.port, "/proxy",
                     {"path": path, "sub_path": sub_path})


class Forwarder:
    """Routing/forwarding behaviour shared by the entry and every node."""

    def __init__(self, topo: Topology, name: str,
                 own_version_provider: Callable[[], str],
                 local_switch: Optional[Callable[[str, str, int], Dict[str, Any]]] = None,
                 fault_provider: Optional[Callable[[], Dict[str, Any]]] = None,
                 applied_provider: Optional[Callable[[str], Optional[str]]] = None,
                 fence_setter: Optional[Callable[[int], int]] = None):
        self.topo = topo
        self.name = name
        self.own_version = own_version_provider
        self.local_switch = local_switch
        self.applied_status = applied_provider
        self.set_fence = fence_setter
        self.get_fault = fault_provider or (lambda: {"delay": 0.0,
                                                      "drop_next": 0,
                                                      "ackloss_next": 0})

    def port_of(self, node: str) -> int:
        if node == self.topo.entry.name:
            return self.topo.entry.port
        return self.topo.node(node).port

    def _neighbour_version(self, node: str) -> str:
        return str(http_get(self.port_of(node), "/version")["version"])

    def handle_command(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        cmd_id = payload["cmd_id"]
        target = payload["node"]
        path: List[str] = payload["path"]

        if target == self.name:
            op = payload.get("op", "switch")
            if op == "fence":
                # Generation barrier broadcast by the controller when a phase
                # (notably rollback) supersedes earlier in-flight writers.
                # Read-only/fence traffic is immune to switch fault injection.
                gen = int(payload.get("gen", 0))
                fence = self.set_fence(gen) if self.set_fence else gen
                return {"status": "fenced", "node": self.name,
                        "fence": fence, "version": self.own_version(),
                        "cmd_id": cmd_id}
            if op != "switch":
                return {"status": "ok", "node": self.name,
                        "version": self.own_version(), "cmd_id": cmd_id}

            # Faults are consumed only by switch commands that actually reach
            # the target node (the documented fault contract): delay before the
            # write, drop before it, ack-loss after a committed write.
            fault = self.get_fault()
            if fault.get("delay"):
                time.sleep(float(fault["delay"]))
            if fault.get("drop_next", 0) > 0:
                fault["drop_next"] -= 1
                raise ConnectionDropped("injected receipt loss")
            assert self.local_switch is not None
            result = self.local_switch(cmd_id, str(payload["version"]),
                                       int(payload.get("gen", 0)))
            if fault.get("ackloss_next", 0) > 0:
                fault["ackloss_next"] -= 1
                raise ConnectionDropped("injected acknowledgement loss")
            return result

        # forward to the next hop, after a live link check
        try:
            idx = path.index(self.name)
        except ValueError:
            raise RouteError("bad_path", f"{self.name} not on path {path}")
        if idx == len(path) - 1:
            raise RouteError("bad_path", f"path ends before target {target}")
        nxt = path[idx + 1]
        if nxt not in self.topo.neighbours(self.name):
            raise RouteError("bad_path", f"{nxt} is not a neighbour of {self.name}")
        neighbour_v = self._neighbour_version(nxt)
        active = {self.name: self.own_version(), nxt: neighbour_v}
        if not link_up(self.topo, self.name, nxt, active):
            raise RouteError("link_down",
                             f"link {self.name}({active[self.name]}) <-> "
                             f"{nxt}({neighbour_v}) is down", hop=self.name)
        return http_post("127.0.0.1", self.port_of(nxt), "/command", payload)

    def discover(self, visited: List[str], ttl: int = 12) -> Dict[str, str]:
        versions = {self.name: self.own_version()}
        if ttl <= 0:
            return versions
        for nbr in self.topo.neighbours(self.name):
            if nbr in visited:
                continue
            try:
                nbr_v = self._neighbour_version(nbr)
            except RouteError:
                continue
            active = {self.name: self.own_version(), nbr: nbr_v}
            if not link_up(self.topo, self.name, nbr, active):
                continue
            try:
                sub = http_post(
                    "127.0.0.1", self.port_of(nbr), "/discover",
                    {"visited": visited + [self.name], "ttl": ttl - 1},
                )
            except RouteError:
                continue
            for k, v in sub.get("versions", {}).items():
                versions.setdefault(k, v)
        return versions

    def proxy_get(self, path_here: List[str], sub_path: str) -> Dict[str, Any]:
        """Forward a GET along an explicit path, with live link checks."""
        if len(path_here) == 1:
            return http_get(self.port_of(self.name), sub_path)
        nxt = path_here[1]
        if nxt not in self.topo.neighbours(self.name):
            raise RouteError("bad_path", f"{nxt} is not a neighbour of {self.name}")
        nbr_v = self._neighbour_version(nxt)
        active = {self.name: self.own_version(), nxt: nbr_v}
        if not link_up(self.topo, self.name, nxt, active):
            raise RouteError("link_down",
                             f"link {self.name} <-> {nxt} is down", hop=self.name)
        return http_post("127.0.0.1", self.port_of(nxt), "/proxy",
                         {"path": path_here[1:], "sub_path": sub_path})


class ConnectionDropped(Exception):
    """Raised by fault injection: the handler closes without responding."""


class _Handler(BaseHTTPRequestHandler):
    forwarder: Forwarder

    def log_message(self, fmt: str, *args: Any) -> None:  # quiet
        return

    def _read_json(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def _send(self, code: int, obj: Dict[str, Any]) -> None:
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/health":
            self._send(200, {"status": "ok", "node": self.forwarder.name})
        elif self.path == "/version":
            self._send(200, {"node": self.forwarder.name,
                             "version": self.forwarder.own_version()})
        elif self.path.startswith("/applied/"):
            cmd_id = self.path[len("/applied/"):]
            getter = getattr(self.forwarder, "applied_status", None)
            if getter is None:
                self._send(200, {"cmd_id": cmd_id, "applied": False})
            else:
                self._send(200, {"cmd_id": cmd_id,
                                 "applied": getter(cmd_id) is not None,
                                 "version": getter(cmd_id)})
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802
        try:
            payload = self._read_json()
            if self.path == "/command":
                self._send(200, self.forwarder.handle_command(payload))
            elif self.path == "/discover":
                versions = self.forwarder.discover(list(payload.get("visited", [])),
                                                   int(payload.get("ttl", 12)))
                self._send(200, {"versions": versions})
            elif self.path == "/proxy":
                self._send(200, self.forwarder.proxy_get(
                    list(payload["path"]), str(payload["sub_path"])))
            elif self.path == "/fault":
                fw = self.forwarder.get_fault()
                for key in ("delay", "drop_next", "ackloss_next"):
                    if key in payload:
                        fw[key] = payload[key]
                self._send(200, {"fault": fw})
            else:
                self._send(404, {"error": "not found"})
        except ConnectionDropped as exc:
            # simulate a lost packet: close the socket without any HTTP response
            self.close_connection = True
            try:
                self.wfile.close()
            except OSError:
                pass
            self.forwarder_dropped(str(exc))
        except RouteError as exc:
            self._send(503, {"error": str(exc), "kind": exc.kind,
                             "hop": exc.hop})
        except (KeyError, ValueError, json.JSONDecodeError) as exc:
            self._send(400, {"error": f"bad request: {exc}"})

    # indirection so tests can observe injected drops
    def forwarder_dropped(self, reason: str) -> None:
        return None


def make_server(port: int, forwarder: Forwarder,
                on_drop: Optional[Callable[[str], None]] = None) -> ThreadingHTTPServer:
    ThreadingHTTPServer.allow_reuse_address = True
    handler = type("BoundHandler", (_Handler,),
                   {"forwarder": forwarder,
                    "forwarder_dropped": lambda self, reason: on_drop and on_drop(reason)})
    server = ThreadingHTTPServer(("127.0.0.1", port), handler)
    server.daemon_threads = True
    return server


def serve_forever_in_thread(server: ThreadingHTTPServer) -> threading.Thread:
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return thread
