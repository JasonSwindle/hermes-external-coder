"""SQLite ledger for the pi-runner bridge — the only writer of job state.

One table (``jobs``) and one counter table (``spend``), WAL mode.  Every mutation
runs inside ``BEGIN IMMEDIATE`` so admission (reserve), claim and settlement are
serialised even if a second bridge is started by mistake.

The ledger stores the original job document in ``message`` while a row is queued
or running, because reconcile has to re-run a job after the original MQTT message
is gone (the client is clean-session only).  On completion ``message`` becomes the
human-readable receipt message instead; a finished row never needs the job again.
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
from contextlib import contextmanager

DEFAULT_STATE_DIR = "/opt/data/state/pi-runner"

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
  job_id TEXT PRIMARY KEY, state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
  created_at REAL NOT NULL, claimed_at REAL, lease_expires_at REAL, finished_at REAL,
  exit_code INTEGER, verdict INTEGER, cost_usd REAL DEFAULT 0, tokens_in INTEGER DEFAULT 0,
  tokens_out INTEGER DEFAULT 0, reason TEXT, workdir TEXT, message TEXT, receipt TEXT);
CREATE TABLE IF NOT EXISTS spend (day TEXT PRIMARY KEY, spent_usd REAL NOT NULL DEFAULT 0, reserved_usd REAL NOT NULL DEFAULT 0);
"""

STATES = ("queued", "running", "ok", "error", "dead")
TERMINAL = ("ok", "error", "dead")


def day_key(ts: float) -> str:
    """UTC calendar day, the spend table's primary key."""
    return time.strftime("%Y-%m-%d", time.gmtime(ts))


def state_dir(path: str | None = None) -> str:
    return path or os.environ.get("PI_RUNNER_STATE_DIR") or DEFAULT_STATE_DIR


class Ledger:
    """A connection plus the small set of state transitions the bridge uses."""

    def __init__(self, path: str | None = None, *, clock=time.time):
        self.path = path or os.path.join(state_dir(), "ledger.db")
        self.clock = clock
        self.conn: sqlite3.Connection | None = None

    # -- lifecycle ---------------------------------------------------------

    def open(self) -> "Ledger":
        if self.conn is not None:
            return self
        if self.path != ":memory:":
            parent = os.path.dirname(os.path.abspath(self.path))
            if parent:
                os.makedirs(parent, exist_ok=True)
        conn = sqlite3.connect(self.path, timeout=30.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=30000")
        conn.executescript(SCHEMA)
        self.conn = conn
        return self

    def close(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None

    def __enter__(self) -> "Ledger":
        return self.open()

    def __exit__(self, *exc) -> None:
        self.close()

    def _db(self) -> sqlite3.Connection:
        if self.conn is None:
            self.open()
        assert self.conn is not None
        return self.conn

    @contextmanager
    def _tx(self):
        db = self._db()
        db.execute("BEGIN IMMEDIATE")
        try:
            yield db
        except BaseException:
            db.execute("ROLLBACK")
            raise
        db.execute("COMMIT")

    def _now(self, now: float | None) -> float:
        return float(self.clock() if now is None else now)

    # -- rows --------------------------------------------------------------

    def get(self, job_id: str) -> dict | None:
        row = self._db().execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
        return dict(row) if row is not None else None

    def rows(self) -> list[dict]:
        return [dict(r) for r in self._db().execute("SELECT * FROM jobs ORDER BY created_at")]

    def rows_in(self, *states: str) -> list[dict]:
        marks = ",".join("?" for _ in states)
        return [dict(r) for r in self._db().execute(
            f"SELECT * FROM jobs WHERE state IN ({marks}) ORDER BY created_at", states)]

    def receipt_of(self, job_id: str) -> bytes | None:
        row = self.get(job_id)
        if row is None or not row.get("receipt"):
            return None
        return str(row["receipt"]).encode("utf-8")

    @staticmethod
    def message_meta(row: dict) -> dict:
        """The queued/running ``message`` holds the job document plus runtime metadata."""
        try:
            doc = json.loads(row.get("message") or "{}")
        except (TypeError, ValueError):
            return {}
        return doc if isinstance(doc, dict) else {}

    @staticmethod
    def job_of(row: dict) -> dict | None:
        meta = Ledger.message_meta(row)
        job = meta.get("job")
        return job if isinstance(job, dict) else None

    @staticmethod
    def pid_of(row: dict) -> int:
        try:
            return int(Ledger.message_meta(row).get("pid") or 0)
        except (TypeError, ValueError):
            return 0

    # -- intake ------------------------------------------------------------

    def insert_queued(self, job_id: str, job: dict, workdir: str,
                      now: float | None = None) -> bool:
        """INSERT OR IGNORE by job_id; True means this call created the row."""
        meta = json.dumps({"job": job}, sort_keys=True, separators=(",", ":"))
        cur = self._db().execute(
            "INSERT OR IGNORE INTO jobs (job_id, state, attempts, created_at, message, workdir) "
            "VALUES (?, 'queued', 0, ?, ?, ?)",
            (job_id, self._now(now), meta, workdir))
        return cur.rowcount == 1

    # -- spend -------------------------------------------------------------

    def _spend_row(self, db: sqlite3.Connection, day: str) -> sqlite3.Row:
        db.execute("INSERT OR IGNORE INTO spend (day, spent_usd, reserved_usd) VALUES (?, 0, 0)",
                   (day,))
        return db.execute("SELECT * FROM spend WHERE day = ?", (day,)).fetchone()

    def remaining(self, budget: float, now: float | None = None) -> float:
        day = day_key(self._now(now))
        row = self._db().execute("SELECT * FROM spend WHERE day = ?", (day,)).fetchone()
        spent = float(row["spent_usd"]) if row else 0.0
        reserved = float(row["reserved_usd"]) if row else 0.0
        return float(budget) - spent - reserved

    def reserve(self, cap: float, budget: float, now: float | None = None) -> tuple[bool, float]:
        """Reserve ``cap`` against today's budget.  Returns (admitted, remaining_before)."""
        ts = self._now(now)
        day = day_key(ts)
        cap = float(cap)
        with self._tx() as db:
            row = self._spend_row(db, day)
            remaining = float(budget) - float(row["spent_usd"]) - float(row["reserved_usd"])
            if cap > remaining + 1e-9:
                return False, remaining
            db.execute("UPDATE spend SET reserved_usd = reserved_usd + ? WHERE day = ?",
                       (cap, day))
            return True, remaining

    def settle(self, cap: float, actual: float, now: float | None = None) -> None:
        """Release the hold and book the real cost (which may exceed the cap slightly)."""
        day = day_key(self._now(now))
        cap = max(0.0, float(cap))
        actual = max(0.0, float(actual))
        with self._tx() as db:
            self._spend_row(db, day)
            db.execute(
                "UPDATE spend SET reserved_usd = MAX(0, reserved_usd - ?), "
                "spent_usd = spent_usd + ? WHERE day = ?", (cap, actual, day))

    def release(self, cap: float, now: float | None = None) -> None:
        """Release a hold without booking spend (used when no run happened)."""
        day = day_key(self._now(now))
        with self._tx() as db:
            self._spend_row(db, day)
            db.execute("UPDATE spend SET reserved_usd = MAX(0, reserved_usd - ?) WHERE day = ?",
                       (max(0.0, float(cap)), day))

    def spend_today(self, now: float | None = None) -> dict:
        day = day_key(self._now(now))
        row = self._db().execute("SELECT * FROM spend WHERE day = ?", (day,)).fetchone()
        return dict(row) if row else {"day": day, "spent_usd": 0.0, "reserved_usd": 0.0}

    # -- job transitions ---------------------------------------------------

    def claim(self, job_id: str, lease_expires_at: float,
              now: float | None = None) -> dict | None:
        """queued -> running, attempts += 1, fresh lease.  Clears any old receipt."""
        ts = self._now(now)
        with self._tx() as db:
            cur = db.execute(
                "UPDATE jobs SET state = 'running', attempts = attempts + 1, claimed_at = ?, "
                "lease_expires_at = ?, finished_at = NULL, exit_code = NULL, verdict = NULL, "
                "reason = NULL, receipt = NULL, cost_usd = 0, tokens_in = 0, tokens_out = 0 "
                "WHERE job_id = ?", (ts, float(lease_expires_at), job_id))
            if cur.rowcount != 1:
                return None
        return self.get(job_id)

    def set_pid(self, job_id: str, pid: int) -> None:
        """Record the spawned process so reconcile can prove the tree is gone."""
        with self._tx() as db:
            row = db.execute("SELECT message FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
            if row is None:
                return
            try:
                meta = json.loads(row["message"] or "{}")
            except (TypeError, ValueError):
                meta = {}
            if not isinstance(meta, dict):
                meta = {}
            meta["pid"] = int(pid)
            db.execute("UPDATE jobs SET message = ? WHERE job_id = ?",
                       (json.dumps(meta, sort_keys=True, separators=(",", ":")), job_id))

    def progress(self, job_id: str, cost_usd: float, tokens_in: int, tokens_out: int) -> None:
        self._db().execute(
            "UPDATE jobs SET cost_usd = ?, tokens_in = ?, tokens_out = ? WHERE job_id = ?",
            (max(0.0, float(cost_usd)), int(tokens_in), int(tokens_out), job_id))

    def finish(self, job_id: str, state: str, *, reason: str | None, receipt: str,
               message: str = "", exit_code: int | None = None, verdict: int = 0,
               cost_usd: float = 0.0, tokens_in: int = 0, tokens_out: int = 0,
               now: float | None = None) -> None:
        if state not in STATES:
            raise ValueError(f"unknown job state {state!r}")
        ts = self._now(now)
        with self._tx() as db:
            db.execute(
                "UPDATE jobs SET state = ?, reason = ?, receipt = ?, message = ?, "
                "finished_at = ?, exit_code = ?, verdict = ?, cost_usd = ?, "
                "tokens_in = ?, tokens_out = ?, lease_expires_at = NULL WHERE job_id = ?",
                (state, reason, receipt, message, ts, exit_code, int(verdict),
                 max(0.0, float(cost_usd)), int(tokens_in), int(tokens_out), job_id))

    def requeue(self, job_id: str) -> None:
        """running -> queued.  Keeps attempts; claim() will increment on the retry."""
        with self._tx() as db:
            db.execute(
                "UPDATE jobs SET state = 'queued', claimed_at = NULL, lease_expires_at = NULL, "
                "finished_at = NULL, exit_code = NULL, verdict = NULL, reason = NULL, "
                "receipt = NULL WHERE job_id = ? AND state = 'running'", (job_id,))

    def running_expired(self, now: float | None = None) -> list[dict]:
        ts = self._now(now)
        return [dict(r) for r in self._db().execute(
            "SELECT * FROM jobs WHERE state = 'running' AND lease_expires_at IS NOT NULL "
            "AND lease_expires_at <= ? ORDER BY claimed_at", (ts,))]

    def queued(self) -> list[dict]:
        return self.rows_in("queued")
