#!/usr/bin/env python3
"""Fault fixture: process lifecycle and fault injection for the local fleet.

The fixture only orchestrates OS processes and posts to the local /fault
endpoint; the system under test is the code under app/.  All state lives in
the data directory so a restart preserves every node's active version.

Subcommands
  up             start entry + all nodes (persistent state under --data-dir)
  down           stop every process (keeps state)
  restart NAME   stop and start one process again (node or controller)
  ps             show running pids
  fault NODE --drop N / --ackloss N / --delay SECONDS
  clean          remove the data directory (full reset)
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from app.model import load_topology
from app.transport import http_get, http_post

PID_DIR_NAME = "pids"
LOG_DIR_NAME = "logs"


def _pid_file(data_dir: str, name: str) -> str:
    return os.path.join(data_dir, PID_DIR_NAME, f"{name}.pid")


def _log_file(data_dir: str, name: str) -> str:
    return os.path.join(data_dir, LOG_DIR_NAME, f"{name}.log")


def _write_pid(data_dir: str, name: str, proc: subprocess.Popen) -> None:
    os.makedirs(os.path.join(data_dir, PID_DIR_NAME), exist_ok=True)
    with open(_pid_file(data_dir, name), "w", encoding="utf-8") as fh:
        fh.write(str(proc.pid))


def _is_alive(data_dir: str, name: str) -> bool:
    path = _pid_file(data_dir, name)
    if not os.path.exists(path):
        return False
    pid = int(open(path, encoding="utf-8").read().strip())
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def _wait_health(port: int, timeout: float = 10.0) -> None:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            http_get(port, "/health")
            return
        except Exception as exc:  # noqa: BLE001
            last = exc
            time.sleep(0.2)
    raise RuntimeError(f"process on port {port} did not become healthy: {last}")


def _spawn(data_dir: str, log_name: str, argv: list) -> subprocess.Popen:
    os.makedirs(os.path.join(data_dir, LOG_DIR_NAME), exist_ok=True)
    log = open(_log_file(data_dir, log_name), "a", encoding="utf-8")
    # run the script file directly: -I keeps sys.path free of cwd, but each
    # script inserts the project root on its own
    return subprocess.Popen(argv, cwd=ROOT, stdout=log, stderr=log,
                            start_new_session=True)


def _script(rel_path: str) -> str:
    return os.path.join(ROOT, rel_path)


def cmd_up(args: argparse.Namespace) -> None:
    topo = load_topology(args.topology)
    if _is_alive(args.data_dir, topo.entry.name):
        print("fleet already up")
        return
    proc = _spawn(args.data_dir, topo.entry.name,
                  [sys.executable, "-I", _script("app/entry.py"),
                   "--topology", args.topology])
    _write_pid(args.data_dir, topo.entry.name, proc)
    _wait_health(topo.entry.port)
    for node in topo.nodes:
        proc = _spawn(args.data_dir, node.name,
                      [sys.executable, "-I", _script("app/node.py"),
                       "--topology", args.topology, "--name", node.name,
                       "--data-dir", args.data_dir,
                       "--initial-version", args.initial_version])
        _write_pid(args.data_dir, node.name, proc)
        _wait_health(node.port)
    print(f"started entry + {len(topo.nodes)} nodes; data={args.data_dir}")


def cmd_down(args: argparse.Namespace) -> None:
    pid_dir = os.path.join(args.data_dir, PID_DIR_NAME)
    if not os.path.isdir(pid_dir):
        print("nothing to stop")
        return
    for fname in sorted(os.listdir(pid_dir), reverse=True):
        name = fname[:-4]
        if not _is_alive(args.data_dir, name):
            os.unlink(os.path.join(pid_dir, fname))
            continue
        pid = int(open(os.path.join(pid_dir, fname), encoding="utf-8").read())
        os.kill(pid, signal.SIGTERM)
        for _ in range(50):
            try:
                os.kill(pid, 0)
                time.sleep(0.1)
            except OSError:
                break
        os.unlink(os.path.join(pid_dir, fname))
        print(f"stopped {name} (pid {pid})")


def cmd_restart(args: argparse.Namespace) -> None:
    topo = load_topology(args.topology)
    names = [topo.entry.name, *topo.node_names]
    if args.name not in names and args.name != "controller":
        raise SystemExit(f"unknown process {args.name}")
    if not _is_alive(args.data_dir, args.name):
        print(f"{args.name} not running; starting it")
    else:
        pid = int(open(_pid_file(args.data_dir, args.name), encoding="utf-8").read())
        os.kill(pid, signal.SIGTERM)
        for _ in range(50):
            try:
                os.kill(pid, 0)
                time.sleep(0.1)
            except OSError:
                break
        os.unlink(_pid_file(args.data_dir, args.name))
        print(f"stopped {args.name} (pid {pid})")

    if args.name == topo.entry.name:
        proc = _spawn(args.data_dir, args.name,
                      [sys.executable, "-I", _script("app/entry.py"),
                       "--topology", args.topology])
        port = topo.entry.port
    elif args.name == "controller":
        proc = _spawn(args.data_dir, "controller",
                      [sys.executable, "-I", _script("app/controller.py"),
                       "serve",
                       "--db", os.path.join(args.data_dir, "controller.db"),
                       "--port", str(args.port)])
        port = args.port
    else:
        node = topo.node(args.name)
        proc = _spawn(args.data_dir, args.name,
                      [sys.executable, "-I", _script("app/node.py"),
                       "--topology", args.topology, "--name", args.name,
                       "--data-dir", args.data_dir,
                       "--initial-version", args.initial_version])
        port = node.port
    _write_pid(args.data_dir, args.name, proc)
    _wait_health(port)
    print(f"restarted {args.name} (pid {proc.pid})")


def cmd_ps(args: argparse.Namespace) -> None:
    pid_dir = os.path.join(args.data_dir, PID_DIR_NAME)
    if not os.path.isdir(pid_dir):
        return
    for fname in sorted(os.listdir(pid_dir)):
        name = fname[:-4]
        print(f"{name:12s} {'alive' if _is_alive(args.data_dir, name) else 'dead'}")


def cmd_fault(args: argparse.Namespace) -> None:
    topo = load_topology(args.topology)
    port = (topo.entry.port if args.node == topo.entry.name
            else topo.node(args.node).port)
    payload = {}
    if args.drop is not None:
        payload["drop_next"] = args.drop
    if args.ackloss is not None:
        payload["ackloss_next"] = args.ackloss
    if args.delay is not None:
        payload["delay"] = args.delay
    print(json.dumps(http_post("127.0.0.1", port, "/fault", payload), indent=2))


def cmd_clean(args: argparse.Namespace) -> None:
    import shutil
    if os.path.isdir(args.data_dir):
        shutil.rmtree(args.data_dir)
    print(f"removed {args.data_dir}")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--topology", required=True)
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--initial-version", default="old")
    ap.add_argument("--port", type=int, default=10990)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("up")
    sub.add_parser("down")
    r = sub.add_parser("restart"); r.add_argument("name")
    sub.add_parser("ps")
    f = sub.add_parser("fault")
    f.add_argument("node")
    f.add_argument("--drop", type=int)
    f.add_argument("--ackloss", type=int)
    f.add_argument("--delay", type=float)
    sub.add_parser("clean")
    args = ap.parse_args()
    {
        "up": cmd_up, "down": cmd_down, "restart": cmd_restart,
        "ps": cmd_ps, "fault": cmd_fault, "clean": cmd_clean,
    }[args.cmd](args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
