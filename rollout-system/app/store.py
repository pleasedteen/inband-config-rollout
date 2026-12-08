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
                CREATE TABLE IF NOT EXISTS batches (
                    epoch INTEGER NOT NULL,
                    direction TEXT NOT NULL,
                    batch_index INTEGER NOT NULL,
                    members_json TEXT NOT NULL,
                    sources_json TEXT DEFAULT '{}',
                    state TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    UNIQUE(epoch, direction, batch_index)
                );
                CREATE TABLE IF NOT EXISTS events (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    kind TEXT NOT NULL,
                    detail TEXT NOT NULL
                );
                """
            )
            cols = {r["name"] for r in
                    self.conn.execute("PRAGMA table_info(release)").fetchall()}
            if "epoch" not in cols:
                self.conn.execute(
                    "ALTER TABLE release ADD COLUMN epoch INTEGER NOT NULL DEFAULT 1")
            cmd_cols = {r["name"] for r in
                        self.conn.execute("PRAGMA table_info(commands)").fetchall()}
            if "epoch" not in cmd_cols:
                self.conn.execute(
                    "ALTER TABLE commands ADD COLUMN epoch INTEGER NOT NULL DEFAULT 0")
            if "direction" not in cmd_cols:
                self.conn.execute(
                    "ALTER TABLE commands ADD COLUMN direction TEXT NOT NULL DEFAULT ''")
            batch_cols = {r["name"] for r in
                          self.conn.execute("PRAGMA table_info(batches)").fetchall()}
            if "sources_json" not in batch_cols:
                self.conn.execute(
                    "ALTER TABLE batches ADD COLUMN sources_json TEXT DEFAULT '{}'")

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
                           "batches_used", "epoch"}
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
                       payload: Dict[str, Any], status: str,
                       epoch: int = 0, direction: str = "") -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT OR IGNORE INTO commands(cmd_id,node,op,payload_json,"
                "status,created_at,epoch,direction) VALUES (?,?,?,?,?,?,?,?)",
                (cmd_id, node, op, json.dumps(payload), status, time.time(),
                 epoch, direction),
            )

    def command_exists(self, cmd_id: str) -> bool:
        with self._lock:
            return self.conn.execute(
                "SELECT 1 FROM commands WHERE cmd_id=?", (cmd_id,)
            ).fetchone() is not None

    def set_command_status(self, cmd_id: str, status: str) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "UPDATE commands SET status=? WHERE cmd_id=?", (status, cmd_id))

    def get_command(self, cmd_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM commands WHERE cmd_id=?", (cmd_id,)
            ).fetchone()
        if row is None:
            return None
        d = dict(row)
        try:
            d["payload"] = json.loads(d.pop("payload_json"))
        except (TypeError, json.JSONDecodeError):
            d["payload"] = {}
        return d

    def active_commands(self, epoch: int, direction: str) -> List[Dict[str, Any]]:
        """Commands of this epoch/direction that may still take effect.

        Only ``sent`` commands are still in flight.  ``done`` (confirmed at the
        node) and ``retired`` (refused by the node's durable fence) are
        terminal: they can never change a version again, so they must not be
        counted as possibly-late when judging reachability.
        """
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM commands WHERE epoch=? AND direction=? "
                "AND status='sent'", (epoch, direction)
            ).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            try:
                d["payload"] = json.loads(d.pop("payload_json"))
            except (TypeError, json.JSONDecodeError):
                d["payload"] = {}
            out.append(d)
        return out

    # ---- batch ledger ----------------------------------------------------
    def init_batch(self, epoch: int, direction: str, batch_index: int,
                   members: Dict[str, str],
                   sources: Optional[Dict[str, str]] = None) -> None:
        """Durably register one batch before any switch is dispatched.

        The row is written (and committed) before the first command leaves the
        controller.  A controller that dies after a partial dispatch therefore
        finds this batch as ``in_progress`` on restart and adopts it instead of
        starting an extra batch on the same nodes.
        """
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT INTO batches(epoch,direction,batch_index,members_json,"
                "sources_json,state,created_at,updated_at) "
                "VALUES (?,?,?,?,?,?,?,?) "
                "ON CONFLICT(epoch,direction,batch_index) DO NOTHING",
                (epoch, direction, batch_index, json.dumps(members),
                 json.dumps(sources or {}), "in_progress",
                 time.time(), time.time()),
            )

    def set_batch_state(self, epoch: int, direction: str, batch_index: int,
                        state: str) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "UPDATE batches SET state=?, updated_at=? WHERE "
                "epoch=? AND direction=? AND batch_index=?",
                (state, time.time(), epoch, direction, batch_index))

    def get_batch(self, epoch: int, direction: str,
                  batch_index: int) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM batches WHERE epoch=? AND direction=? "
                "AND batch_index=?", (epoch, direction, batch_index)
            ).fetchone()
        return _batch_row(row)

    def in_progress_batches(self, epoch: int, direction: str) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM batches WHERE epoch=? AND direction=? "
                "AND state='in_progress' ORDER BY batch_index",
                (epoch, direction),
            ).fetchall()
        return [_batch_row(r) for r in rows]

    def batch_refs(self, epoch: int, direction: str) -> List[Dict[str, Any]]:
        """Members of every batch ever started in this epoch (forward/rollback)."""
        with self._lock:
            rows = self.conn.execute(
                "SELECT batch_index, members_json FROM batches WHERE epoch=? "
                "AND direction=? ORDER BY batch_index", (epoch, direction)
            ).fetchall()
        return [{"batch_index": r["batch_index"],
                 "members": json.loads(r["members_json"])} for r in rows]

    def started_batch_count(self, epoch: int, direction: str) -> int:
        """Distinct batches ever registered in this epoch/direction.

        Forward batches consume the window at *registration*, which happens
        exactly once per batch before the first command leaves the controller.
        Retries, lost receipts and takeovers therefore never charge a second
        time for the same batch.
        """
        with self._lock:
            row = self.conn.execute(
                "SELECT COUNT(*) AS c FROM batches WHERE epoch=? AND "
                "direction=?", (epoch, direction)).fetchone()
        return int(row["c"])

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


def _batch_row(row: Any) -> Optional[Dict[str, Any]]:
    if row is None:
        return None
    d = dict(row)
    d["members"] = json.loads(d.pop("members_json"))
    d["sources"] = json.loads(d.pop("sources_json") or "{}")
    return d


class NodeStore:

    """Persistent active version + applied-command ledger for one node.

    Every applied switch also records the ``(epoch, direction, batch_index)``
    fence it belongs to.  The highest fence is durably remembered, so even if
    the node process is restarted it refuses a *late* forward command from a
    batch that was superseded by a rollback.  The node therefore guarantees
    that once a rollback has moved it, an earlier release request can never
    change its active version again.
    """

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
                    ts REAL NOT NULL,
                    epoch INTEGER NOT NULL DEFAULT 0,
                    direction TEXT NOT NULL DEFAULT '',
                    batch_index INTEGER NOT NULL DEFAULT -1
                );
                """
            )
            cols = {r["name"] for r in
                    self.conn.execute("PRAGMA table_info(applied)").fetchall()}
            for col, decl in (("epoch", "INTEGER NOT NULL DEFAULT 0"),
                              ("direction", "TEXT NOT NULL DEFAULT ''"),
                              ("batch_index", "INTEGER NOT NULL DEFAULT -1")):
                if col not in cols:
                    self.conn.execute(
                        f"ALTER TABLE applied ADD COLUMN {col} {decl}")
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
            # rebuild the fence from what was actually applied (survives restart)
            self.fence = self._load_fence()

    def _load_fence(self) -> Optional[Tuple[int, int, int]]:
        """Highest (epoch, phase, batch_index) ever applied; ``None`` initially.

        ``phase`` is 0 for a forward batch and 1 for a rollback/retire batch,
        so any rollback outranks every forward batch of the same epoch.
        """
        row = self.conn.execute(
            "SELECT epoch, direction, batch_index FROM applied "
            "ORDER BY epoch DESC, "
            "CASE WHEN direction IN ('rb', 'rt') THEN 1 ELSE 0 END DESC, "
            "batch_index DESC LIMIT 1").fetchone()
        if row is None:
            return None
        return (int(row["epoch"]),
                1 if row["direction"] in ("rb", "rt") else 0,
                int(row["batch_index"]))

    def admissible(self, epoch: int, direction: str, batch_index: int) -> bool:
        """Refuse a switch older than one this node already applied.

        This is the fencing rule that makes "release after rollback" impossible:
        once a node has applied a rollback (or any newer batch), a late forward
        command from an earlier batch is rejected no matter how the node was
        restarted in between, because the fence is rebuilt from the durable
        applied ledger at startup.

        A rollback-phase fence is absolute for its epoch: every forward command
        of that epoch is refused, whatever its batch index.  This closes the
        window where a forward batch registered after the fence (but before the
        controller noticed the rollback) could otherwise slip through.
        """
        fence = self.fence
        if fence is None:
            return True
        fence_epoch, fence_phase, fence_index = fence
        phase = 1 if direction in ("rb", "rt") else 0
        if epoch < fence_epoch:
            return False
        if epoch == fence_epoch and fence_phase == 1 and phase == 0:
            return False
        return (epoch, phase, batch_index) > fence

    def begin_switch(self, version: str) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT INTO kv(k,v) VALUES ('desired_version',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (version,),
            )

    def commit_switch(self, cmd_id: str, version: str, *,
                      epoch: int, direction: str, batch_index: int) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT INTO applied(cmd_id,version,ts,epoch,direction,"
                "batch_index) VALUES (?,?,?,?,?,?) "
                "ON CONFLICT(cmd_id) DO NOTHING",
                (cmd_id, version, time.time(), epoch, direction, batch_index),
            )
            self.conn.execute(
                "INSERT INTO kv(k,v) VALUES ('active_version',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (version,),
            )
            self.conn.execute("DELETE FROM kv WHERE k='desired_version'")
            self.active_version = version
            self._advance_fence(epoch, direction, batch_index)

    def retire(self, cmd_id: str, *, epoch: int, batch_index: int = -1) -> None:
        """Stamp the rollback-phase fence without changing the active version.

        Used for nodes a rollback does not need to move (they already run their
        pre-release version).  After this stamp, every forward switch of the
        same epoch is fenced out, so a delayed release request released after
        the rollback can never change the node again -- even across a restart,
        because the stamp lives in the durable applied ledger.
        """
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT INTO applied(cmd_id,version,ts,epoch,direction,"
                "batch_index) VALUES (?,?,?,?,?,?) "
                "ON CONFLICT(cmd_id) DO NOTHING",
                (cmd_id, self.active_version, time.time(), epoch, "rt",
                 batch_index),
            )
            self._advance_fence(epoch, "rt", batch_index)

    def _advance_fence(self, epoch: int, direction: str, batch_index: int) -> None:
        phase = 1 if direction in ("rb", "rt") else 0
        key = (epoch, phase, batch_index)
        if self.fence is None or key > self.fence:
            self.fence = key

    def applied(self, cmd_id: str) -> Optional[str]:
        with self._lock:
            row = self.conn.execute(
                "SELECT version FROM applied WHERE cmd_id=?", (cmd_id,)
            ).fetchone()
        return row["version"] if row else None

    def close(self) -> None:
        with self._lock:
            self.conn.close()
