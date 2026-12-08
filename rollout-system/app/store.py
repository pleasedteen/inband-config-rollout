"""SQLite persistence for the controller and the local nodes.

Two small schemas in one module:

* ``ControllerStore`` - one row per *release*.  Each release owns a disjoint
  node group and carries its own state machine, batch budget, plans, wait
  reason and event stream.  Confirmed node versions are shared ground truth.
* ``NodeStore`` - a node's active/desired version and the set of applied
  command ids (deduplication of retried or delayed commands).
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from typing import Any, Dict, List, Optional

RELEASE_FIELDS = (
    "status", "topology_path", "spec_json", "chains_json", "pre_json",
    "scope_json", "batch_cap", "forward_window", "batches_used", "epoch",
    "wait_reason", "last_wait_reason",
)


def _connect(path: str) -> sqlite3.Connection:
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    conn = sqlite3.connect(path, timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=FULL")
    return conn


class ControllerStore:
    def __init__(self, path: str):
        self.path = path
        self._lock = threading.RLock()
        self.conn = _connect(path)
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock, self.conn:
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS releases (
                    id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    topology_path TEXT NOT NULL,
                    spec_json TEXT NOT NULL,
                    chains_json TEXT NOT NULL,
                    pre_json TEXT NOT NULL,
                    scope_json TEXT NOT NULL,
                    batch_cap INTEGER NOT NULL,
                    forward_window INTEGER NOT NULL,
                    batches_used INTEGER NOT NULL DEFAULT 0,
                    epoch INTEGER NOT NULL DEFAULT 1,
                    wait_reason TEXT,
                    last_wait_reason TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS node_state (
                    node TEXT PRIMARY KEY,
                    confirmed_version TEXT,
                    verified INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS commands (
                    cmd_id TEXT PRIMARY KEY,
                    release_id TEXT,
                    node TEXT NOT NULL,
                    op TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS events (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    release_id TEXT,
                    kind TEXT NOT NULL,
                    detail TEXT NOT NULL
                );
                """
            )
            self._migrate_legacy()

    def _migrate_legacy(self) -> None:
        """Upgrade a pre-multi-release ``release`` table in place.

        Older builds stored exactly one release in a ``release`` table with no
        scope.  Move it into ``releases`` under a stable id and treat its
        spec's node set as its group, so an upgrade keeps pending work.
        """
        has_legacy = self.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='release'"
        ).fetchone()
        if not has_legacy:
            return
        cols = {r["name"] for r in
                self.conn.execute("PRAGMA table_info(release)").fetchall()}
        if "status" not in cols:
            return
        row = self.conn.execute("SELECT * FROM release WHERE id=1").fetchone()
        if row is None:
            self.conn.execute("DROP TABLE release")
            return
        legacy = dict(row)
        spec = json.loads(legacy.get("spec_json") or "{}")
        scope = sorted(spec)
        self.conn.execute(
            "INSERT INTO releases (id, status, topology_path, spec_json, "
            "chains_json, pre_json, scope_json, batch_cap, forward_window, "
            "batches_used, epoch, wait_reason, last_wait_reason, created_at, "
            "updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) "
            "DO NOTHING",
            ("legacy-1", legacy["status"], legacy["topology_path"],
             legacy["spec_json"], legacy.get("chains_json") or "{}",
             legacy["pre_json"], json.dumps(scope), legacy["batch_cap"],
             legacy["forward_window"], legacy.get("batches_used", 0),
             legacy.get("epoch", 1), None, None,
             legacy.get("created_at", time.time()),
             legacy.get("updated_at", time.time())))
        # carry node_state/commands/events over: node_state is shared, the
        # other tables gain their new columns via ALTER (NULL release ids).
        for table, column, decl in (
                ("commands", "release_id", "TEXT"),
                ("events", "release_id", "TEXT")):
            tcols = {r["name"] for r in
                     self.conn.execute(f"PRAGMA table_info({table})").fetchall()}
            if column not in tcols:
                self.conn.execute(
                    f"ALTER TABLE {table} ADD COLUMN {column} {decl}")
        self.conn.execute("DROP TABLE release")

    # ---- release rows ----------------------------------------------------
    def save_release(self, release_id: str, **fields: Any) -> None:
        with self._lock, self.conn:
            now = time.time()
            row = self.conn.execute(
                "SELECT id FROM releases WHERE id=?", (release_id,)).fetchone()
            if row is None:
                fields.setdefault("epoch", 1)
                values = {"id": release_id,
                          "batches_used": fields.get("batches_used", 0),
                          "wait_reason": fields.get("wait_reason"),
                          "last_wait_reason": fields.get("wait_reason"),
                          "now": now}
                values.update(fields)
                self.conn.execute(
                    "INSERT INTO releases (id, status, topology_path, spec_json, "
                    "chains_json, pre_json, scope_json, batch_cap, forward_window, "
                    "batches_used, epoch, wait_reason, last_wait_reason, "
                    "created_at, updated_at) "
                    "VALUES (:id,:status,:topology_path,:spec_json,:chains_json,"
                    ":pre_json,:scope_json,:batch_cap,:forward_window,"
                    ":batches_used,:epoch,:wait_reason,:last_wait_reason,"
                    ":now,:now)",
                    values,
                )
            else:
                sets = ", ".join(f"{k}=:{k}" for k in fields if k in RELEASE_FIELDS)
                if sets:
                    self.conn.execute(
                        f"UPDATE releases SET {sets}, updated_at=:now WHERE id=:id",
                        {**{k: v for k, v in fields.items()
                            if k in RELEASE_FIELDS},
                         "id": release_id, "now": now},
                    )

    def get_release(self, release_id: Optional[str] = None) -> Optional[Dict[str, Any]]:
        with self._lock:
            if release_id is None:
                row = self.conn.execute(
                    "SELECT * FROM releases ORDER BY created_at DESC, id DESC "
                    "LIMIT 1").fetchone()
            else:
                row = self.conn.execute(
                    "SELECT * FROM releases WHERE id=?", (release_id,)).fetchone()
        return self._decode(row) if row is not None else None

    def list_releases(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM releases ORDER BY created_at, id").fetchall()
        return [self._decode(r) for r in rows]

    @staticmethod
    def _decode(row: sqlite3.Row) -> Dict[str, Any]:
        d = dict(row)
        for key in ("spec_json", "chains_json", "pre_json", "scope_json"):
            d[key.replace("_json", "")] = json.loads(d.pop(key))
        d["release_id"] = d["id"]
        return d

    def set_status(self, release_id: str, status: str) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "UPDATE releases SET status=?, updated_at=? WHERE id=?",
                (status, time.time(), release_id),
            )

    def set_wait_reason(self, release_id: str, reason: Optional[str]) -> None:
        """Record the release's current wait reason.

        ``wait_reason`` is the live blocker (cleared as soon as the release
        progresses).  ``last_wait_reason`` keeps the most recent non-empty
        value so operators can still explain a wait after it has cleared.
        """
        with self._lock, self.conn:
            if reason:
                self.conn.execute(
                    "UPDATE releases SET wait_reason=?, last_wait_reason=?, "
                    "updated_at=? WHERE id=?",
                    (reason, reason, time.time(), release_id))
            else:
                self.conn.execute(
                    "UPDATE releases SET wait_reason=?, updated_at=? WHERE id=?",
                    (None, time.time(), release_id))

    def increment_batches_used(self, release_id: str, delta: int = 1) -> int:
        with self._lock, self.conn:
            self.conn.execute(
                "UPDATE releases SET batches_used=batches_used+?, updated_at=? "
                "WHERE id=?", (delta, time.time(), release_id))
            row = self.conn.execute(
                "SELECT batches_used FROM releases WHERE id=?", (release_id,)
            ).fetchone()
        return int(row["batches_used"])

    def active_releases(self) -> List[Dict[str, Any]]:
        return [r for r in self.list_releases()
                if r["status"] in ("running", "paused", "rolling_back")]

    # ---- node versions ---------------------------------------------------
    def init_nodes(self, nodes: List[str], versions: Dict[str, str]) -> None:
        with self._lock, self.conn:
            for n in nodes:
                self.conn.execute(
                    "INSERT INTO node_state(node, confirmed_version, verified) "
                    "VALUES (?,?,0) ON CONFLICT(node) DO NOTHING",
                    (n, versions[n]),
                )

    def mark_unverified_all(self) -> None:
        with self._lock, self.conn:
            self.conn.execute("UPDATE node_state SET verified=0")

    def mark_unverified_one(self, node: str) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "UPDATE node_state SET verified=0 WHERE node=?", (node,))

    def update_version(self, node: str, version: str, verified: bool) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT INTO node_state(node, confirmed_version, verified) "
                "VALUES (?,?,?) ON CONFLICT(node) DO UPDATE SET "
                "confirmed_version=excluded.confirmed_version, "
                "verified=excluded.verified",
                (node, version, 1 if verified else 0),
            )

    def get_versions(self) -> Dict[str, Dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute("SELECT * FROM node_state").fetchall()
        return {
            r["node"]: {"version": r["confirmed_version"], "verified": bool(r["verified"])}
            for r in rows
        }

    # ---- commands --------------------------------------------------------
    def record_command(self, cmd_id: str, node: str, op: str,
                       payload: Dict[str, Any], status: str,
                       release_id: Optional[str] = None) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT OR IGNORE INTO commands(cmd_id,release_id,node,op,"
                "payload_json,status,created_at) VALUES (?,?,?,?,?,?,?)",
                (cmd_id, release_id, node, op, json.dumps(payload), status,
                 time.time()),
            )

    def command_exists(self, cmd_id: str) -> bool:
        with self._lock:
            return self.conn.execute(
                "SELECT 1 FROM commands WHERE cmd_id=?", (cmd_id,)
            ).fetchone() is not None

    # ---- events ----------------------------------------------------------
    def event(self, kind: str, detail: Any,
              release_id: Optional[str] = None) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT INTO events(ts, release_id, kind, detail) VALUES (?,?,?,?)",
                (time.time(), release_id, kind, json.dumps(detail, ensure_ascii=False)),
            )

    def events(self, limit: int = 50,
               release_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            if release_id is None:
                rows = self.conn.execute(
                    "SELECT * FROM events ORDER BY seq DESC LIMIT ?", (limit,)
                ).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT * FROM events WHERE release_id=? ORDER BY seq DESC "
                    "LIMIT ?", (release_id, limit)).fetchall()
        out = []
        for r in reversed(rows):
            d = dict(r)
            try:
                d["detail"] = json.loads(d["detail"])
            except (TypeError, json.JSONDecodeError):
                pass
            out.append(d)
        return out

    def close(self) -> None:
        with self._lock:
            self.conn.close()


class NodeStore:
    """Persistent active version + applied-command ledger for one node."""

    def __init__(self, path: str, node_name: str, initial_version: str):
        self.path = path
        self.node_name = node_name
        self._lock = threading.RLock()
        self.conn = _connect(path)
        with self._lock, self.conn:
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS applied (
                    cmd_id TEXT PRIMARY KEY,
                    version TEXT NOT NULL,
                    ts REAL NOT NULL
                );
                """
            )
            cur = self.conn.execute("SELECT v FROM kv WHERE k='active_version'")
            row = cur.fetchone()
            if row is None:
                self.conn.execute(
                    "INSERT INTO kv(k,v) VALUES ('active_version',?)",
                    (initial_version,),
                )
                self.active_version = initial_version
            else:
                self.active_version = row["v"]

    def begin_switch(self, version: str) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT INTO kv(k,v) VALUES ('desired_version',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (version,),
            )

    def commit_switch(self, cmd_id: str, version: str) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT INTO kv(k,v) VALUES ('active_version',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (version,),
            )
            self.conn.execute(
                "INSERT OR IGNORE INTO applied(cmd_id,version,ts) VALUES (?,?,?)",
                (cmd_id, version, time.time()),
            )
            self.conn.execute("DELETE FROM kv WHERE k='desired_version'")
            self.active_version = version

    def applied(self, cmd_id: str) -> Optional[str]:
        with self._lock:
            row = self.conn.execute(
                "SELECT version FROM applied WHERE cmd_id=?", (cmd_id,)
            ).fetchone()
        return row["version"] if row else None

    def close(self) -> None:
        with self._lock:
            self.conn.close()
