"""SQLite persistence for the controller and the local nodes.

Two small schemas in one module:

* ``ControllerStore`` - release state machine, per-node confirmed versions,
  idempotent command records and an append-only event log.
* ``NodeStore`` - a node's active/desired version and the set of applied
  command ids (deduplication of retried or delayed commands).
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from typing import Any, Dict, List, Optional, Tuple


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
                CREATE TABLE IF NOT EXISTS release (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    status TEXT NOT NULL,
                    topology_path TEXT NOT NULL,
                    spec_json TEXT NOT NULL,
                    chains_json TEXT NOT NULL,
                    pre_json TEXT NOT NULL,
                    batch_cap INTEGER NOT NULL,
                    forward_window INTEGER NOT NULL,
                    batches_used INTEGER NOT NULL DEFAULT 0,
                    epoch INTEGER NOT NULL DEFAULT 1,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );                CREATE TABLE IF NOT EXISTS node_state (
                    node TEXT PRIMARY KEY,
                    confirmed_version TEXT,
                    verified INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS commands (
                    cmd_id TEXT PRIMARY KEY,
                    node TEXT NOT NULL,
                    op TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS events (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    kind TEXT NOT NULL,
                    detail TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS batch_log (
                    batch_id TEXT PRIMARY KEY,
                    epoch INTEGER NOT NULL,
                    seq INTEGER NOT NULL,
                    direction TEXT NOT NULL,
                    members_json TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    counted INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                """
            )
            cols = {r["name"] for r in
                    self.conn.execute("PRAGMA table_info(release)").fetchall()}
            if "epoch" not in cols:
                self.conn.execute(
                    "ALTER TABLE release ADD COLUMN epoch INTEGER NOT NULL DEFAULT 1")
            if "write_gen" not in cols:
                # Monotonic write fence: every forward submission and every
                # rollback start bumps it; switch commands carry it and nodes
                # refuse writes from an older generation.
                self.conn.execute(
                    "ALTER TABLE release ADD COLUMN write_gen INTEGER NOT NULL DEFAULT 1")

    # ---- release row -----------------------------------------------------
    def save_release(self, **fields: Any) -> None:
        with self._lock, self.conn:
            now = time.time()
            row = self.conn.execute("SELECT id FROM release WHERE id=1").fetchone()
            if row is None:
                fields.setdefault("epoch", 1)
                self.conn.execute(
                    "INSERT INTO release (id, status, topology_path, spec_json, "
                    "chains_json, pre_json, batch_cap, forward_window, "
                    "batches_used, epoch, created_at, updated_at) "
                    "VALUES (1,:status,:topology_path,:spec_json,:chains_json,"
                    ":pre_json,:batch_cap,:forward_window,:batches_used,"
                    ":epoch,:now,:now)",
                    {**fields, "now": now},
                )
            else:
                allowed = {"status", "topology_path", "spec_json", "chains_json",
                           "pre_json", "batch_cap", "forward_window",
                           "batches_used", "epoch", "write_gen"}
                sets = ", ".join(f"{k}=:{k}" for k in fields if k in allowed)
                if sets:
                    self.conn.execute(
                        f"UPDATE release SET {sets}, updated_at=:now WHERE id=1",
                        {**{k: v for k, v in fields.items() if k in allowed}, "now": now},
                    )

    def get_release(self) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self.conn.execute("SELECT * FROM release WHERE id=1").fetchone()
        if row is None:
            return None
        d = dict(row)
        for key in ("spec_json", "chains_json", "pre_json"):
            d[key.replace("_json", "")] = json.loads(d.pop(key))
        return d

    def set_status(self, status: str) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "UPDATE release SET status=?, updated_at=? WHERE id=1",
                (status, time.time()),
            )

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
                       payload: Dict[str, Any], status: str) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT OR IGNORE INTO commands(cmd_id,node,op,payload_json,"
                "status,created_at) VALUES (?,?,?,?,?,?)",
                (cmd_id, node, op, json.dumps(payload), status, time.time()),
            )

    def command_exists(self, cmd_id: str) -> bool:
        with self._lock:
            return self.conn.execute(
                "SELECT 1 FROM commands WHERE cmd_id=?", (cmd_id,)
            ).fetchone() is not None

    # ---- durable batch attribution --------------------------------------
    def replace_batches(self, direction: str, epoch: int,
                        batches: List[Dict[str, str]]) -> None:
        """Persist the *original* planned batches with stable identities.

        A batch keeps its ``batch_id`` for the whole release lifecycle; timeouts,
        lost receipts, duplicate deliveries and controller/node restarts resume
        the same row instead of inventing a new batch.  Quota is incremented
        only when a row transitions counted 0 -> 1 (see
        :meth:`complete_forward_batch`).
        """
        now = time.time()
        with self._lock, self.conn:
            for seq, batch in enumerate(batches, start=1):
                batch_id = f"{direction}-e{epoch}-b{seq:02d}"
                self.conn.execute(
                    "INSERT INTO batch_log(batch_id, epoch, seq, direction, "
                    "members_json, status, counted, created_at, updated_at) "
                    "VALUES (?,?,?,?,?, 'pending', 0, ?, ?) "
                    "ON CONFLICT(batch_id) DO UPDATE SET "
                    "members_json=excluded.members_json, updated_at=excluded.updated_at",
                    (batch_id, epoch, seq, direction,
                     json.dumps(dict(sorted(batch.items())), ensure_ascii=False),
                     now, now),
                )

    def get_batches(self, direction: Optional[str] = None,
                    epoch: Optional[int] = None) -> List[Dict[str, Any]]:
        sql = "SELECT * FROM batch_log WHERE 1=1"
        args: List[Any] = []
        if direction is not None:
            sql += " AND direction=?"
            args.append(direction)
        if epoch is not None:
            sql += " AND epoch=?"
            args.append(epoch)
        sql += " ORDER BY epoch, seq"
        with self._lock:
            rows = self.conn.execute(sql, args).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["members"] = json.loads(d.pop("members_json"))
            out.append(d)
        return out

    def mark_batch_in_progress(self, batch_id: str) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "UPDATE batch_log SET status='in_progress', updated_at=? "
                "WHERE batch_id=? AND status='pending'",
                (time.time(), batch_id),
            )

    def complete_forward_batch(self, batch_id: str) -> bool:
        """Mark one original forward batch done and charge quota exactly once.

        Returns True only for the transition that actually increments
        ``release.batches_used``; every later/repeated completion is a no-op.
        """
        now = time.time()
        with self._lock, self.conn:
            cur = self.conn.execute(
                "UPDATE batch_log SET status='done', counted=1, updated_at=? "
                "WHERE batch_id=? AND counted=0",
                (now, batch_id),
            )
            if cur.rowcount != 1:
                return False
            self.conn.execute(
                "UPDATE release SET batches_used=batches_used+1, "
                "updated_at=? WHERE id=1", (now,))
            return True

    # ---- events ----------------------------------------------------------
    def event(self, kind: str, detail: Any) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT INTO events(ts, kind, detail) VALUES (?,?,?)",
                (time.time(), kind, json.dumps(detail, ensure_ascii=False)),
            )

    def events(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM events ORDER BY seq DESC LIMIT ?", (limit,)
            ).fetchall()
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

    def fence(self) -> int:
        with self._lock:
            row = self.conn.execute(
                "SELECT v FROM kv WHERE k='fence_gen'").fetchone()
        return int(row["v"]) if row else 0

    def set_fence(self, gen: int) -> int:
        """Advance the local write fence to at least ``gen``; return it."""
        with self._lock, self.conn:
            new_gen = max(self.fence(), int(gen))
            self.conn.execute(
                "INSERT INTO kv(k,v) VALUES ('fence_gen',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (str(new_gen),),
            )
            return new_gen

    def apply_switch(self, cmd_id: str, version: str,
                     gen: int) -> Tuple[str, str]:
        """Idempotent, generation-fenced switch commit.

        Returns ``(outcome, version)`` where outcome is one of:
        ``applied`` (this call performed the switch), ``already`` (the
        deterministic command id was already ledgered - retries and duplicate
        deliveries never switch twice), or ``stale`` (the command carries an
        older write generation than the node's fence, e.g. a late old-batch
        instruction arriving after rollback was fenced - no write happens).
        """
        with self._lock, self.conn:
            row = self.conn.execute(
                "SELECT version FROM applied WHERE cmd_id=?", (cmd_id,)
            ).fetchone()
            if row is not None:
                return "already", row["version"]
            current_fence = self.fence()
            if int(gen) < current_fence:
                return "stale", self.active_version
            now = time.time()
            self.conn.execute(
                "INSERT INTO kv(k,v) VALUES ('active_version',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (version,),
            )
            self.conn.execute(
                "INSERT OR IGNORE INTO applied(cmd_id,version,ts) VALUES (?,?,?)",
                (cmd_id, version, now),
            )
            self.conn.execute(
                "INSERT INTO kv(k,v) VALUES ('fence_gen',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (str(max(current_fence, int(gen))),),
            )
            self.conn.execute("DELETE FROM kv WHERE k='desired_version'")
            self.active_version = version
            return "applied", version

    def applied(self, cmd_id: str) -> Optional[str]:
        with self._lock:
            row = self.conn.execute(
                "SELECT version FROM applied WHERE cmd_id=?", (cmd_id,)
            ).fetchone()
        return row["version"] if row else None

    def close(self) -> None:
        with self._lock:
            self.conn.close()
