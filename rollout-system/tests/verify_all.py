#!/usr/bin/env python3
"""One offline command to verify the whole rollout system in under 80 s.

Runs the fast planner checks and then BOTH end-to-end suites.  The suites must
run sequentially: each one brings up a fleet on the topology's fixed node
ports (11000-11004), so two fleets cannot coexist.  Each suite still uses a
dynamically-probed API port and its own temporary data directory.

Each suite has a hard time budget, so a hung fleet fails fast (with cleanup)
instead of blowing through the 80 s target.  On any failure the temporary
fleets are stopped before returning.

    python3 -I tests/verify_all.py
"""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PY = sys.executable
BUDGET = 75.0          # overall wall-clock target
PLANNER_BUDGET = 10.0
SUITE_BUDGET = 55.0


def run(argv: list, budget: float) -> tuple:
    """Run with a hard budget; return (returncode, output, killed)."""
    try:
        proc = subprocess.run(argv, cwd=ROOT, text=True, timeout=budget,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        return proc.returncode, proc.stdout, False
    except subprocess.TimeoutExpired as exc:
        _kill_fleets()
        return 124, (exc.stdout or "") if isinstance(exc.stdout, str) else "", True


def _kill_fleets() -> None:
    """Best-effort cleanup of any fleet a timed-out suite left behind."""
    me = os.getpid()
    for kind in ("entry", "node", "controller"):
        for pid in _pids_for(
                os.path.join(ROOT, "app", f"{kind}.py")):
            if pid != me:
                try:
                    os.kill(pid, signal.SIGTERM)
                except OSError:
                    pass


def _pids_for(script: str) -> list:
    import re
    out = subprocess.run(["ps", "-eo", "pid=,args="], text=True,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT).stdout
    pids = []
    for line in out.splitlines():
        line = line.strip()
        if not line:
            continue
        pid_s, _, args = line.partition(" ")
        if script in args and "python" in args:
            try:
                pids.append(int(pid_s))
            except ValueError:
                continue
    return pids


def tail(text: str, lines: int = 6) -> str:
    rows = [ln for ln in text.strip().splitlines() if ln.strip()]
    return "\n".join(rows[-lines:])


def main() -> int:
    start = time.time()
    print("== planner checks ==")
    code, out, killed = run(
        [PY, "-I", os.path.join(ROOT, "tests", "check_planner.py")],
        PLANNER_BUDGET)
    planner_ok = code == 0 and not killed
    print(tail(out, 5) if planner_ok else out)
    print("planner:", "OK" if planner_ok else "FAILED"
          + (" (timed out)" if killed else ""))

    print("\n== end-to-end suites ==")
    code, out, killed = run(
        [PY, "-I", os.path.join(ROOT, "tests", "test_concurrency.py")],
        SUITE_BUDGET)
    print("\n--- test_concurrency.py (two releases) ---")
    print(tail(out, 14))
    conc_ok = code == 0 and not killed
    if killed:
        print("test_concurrency.py: TIMED OUT")

    code, out, killed = run(
        [PY, "-I", os.path.join(ROOT, "tests", "test_e2e.py")],
        SUITE_BUDGET)
    print("\n--- test_e2e.py (single-release regressions) ---")
    print(tail(out, 12))
    e2e_ok = code == 0 and not killed
    if killed:
        print("test_e2e.py: TIMED OUT")

    elapsed = time.time() - start
    ok = planner_ok and conc_ok and e2e_ok
    status = "PASS" if ok else "FAIL"
    note = "" if ok else "  (see failures above)"
    print(f"\n=== {status} in {elapsed:.1f}s "
          f"(planner={'ok' if planner_ok else 'fail'}, "
          f"concurrency={'ok' if conc_ok else 'fail'}, "
          f"e2e={'ok' if e2e_ok else 'fail'}){note} ===")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
