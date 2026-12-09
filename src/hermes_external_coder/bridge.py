#!/usr/bin/env python3
"""pi-runner bridge: intake from ``pi/jobs``, run ``pi-run``, publish receipts.

One job is one ``pi-run`` child in its own process group.  The bridge is the only
decision-maker for time and money: it never sets pi-run's own ``PI_TIMEOUT``
(exported as ``0``, which pi-run reads as "no deadline"), signals the whole group
when the job deadline or the cost cap is reached, and lets pi-run clean up.

Deliberately bounded by the client's limits: clean session, QoS 0/1, retain.  A job
published while this process is down is lost; the caller's own deadline is how it
finds out.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import os
import re
import signal
import sys
import time
import traceback
import uuid
from dataclasses import dataclass, field

from . import house
from . import ledger as ledger_mod

JOB_TOPIC = "pi/jobs"
RESULT_PREFIX = "pi/results/"
HEARTBEAT_TOPIC = "pi/worker/status"
INVALID_TOPIC = RESULT_PREFIX + "invalid"

PROJECT_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}(/[a-z0-9][a-z0-9._-]{0,63}){0,2}$")
MAX_TIMEOUT_S = 1800

# Receipt reasons that are intake refusals (the table in the job contract).
INTAKE_REASONS = (
    "bad_json", "bad_version", "bad_job_id", "bad_project", "bad_task",
    "bad_timeout", "bad_cost", "bad_tools", "unauthorized",
    "budget_refused", "attempts_exhausted",
)
RUN_REASONS = (
    "timeout_killed", "cap_killed", "pi_exit", "empty_answer", "no_changes",
    "spawn_failed", "abandoned", "bridge_error",
)

log = logging.getLogger("pi-runner.bridge")

LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
LOG_STYLE = "access"


class _PlainFormatter(logging.Formatter):
    """The action line stays bare; only bad outcomes carry their level."""

    def format(self, record: logging.LogRecord) -> str:
        if record.levelno <= logging.INFO:
            return record.getMessage()
        return f"{record.levelname} {record.getMessage()}"


def setup_logging(level: str = "", fmt: str = "") -> tuple[str, str]:
    """Configure the service logger the way the house's services do.

    Both knobs come from the environment and are validated with a message that names the
    accepted values, because a typo in a compose file should fail at start, not be silently
    rounded to the default.
    """
    lvl = (level or os.environ.get("LOG_LEVEL", "INFO")).upper()
    style = (fmt or os.environ.get("LOG_FORMAT", "access")).lower()
    if lvl not in LOG_LEVELS:
        raise SystemExit(f"LOG_LEVEL={lvl} must be one of {', '.join(LOG_LEVELS)}")
    if style not in ("access", "json"):
        raise SystemExit("LOG_FORMAT must be 'access' or 'json'")
    log.setLevel(lvl)
    log.propagate = False
    for existing in list(log.handlers):
        log.removeHandler(existing)
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(message)s") if style == "json" else _PlainFormatter())
    log.addHandler(handler)
    global LOG_STYLE
    LOG_STYLE = style
    return lvl, style


# ---------------------------------------------------------------------------
# Configuration


def _env(name: str, default=None):
    """Honour the bare name from the contract, then the prefixed spelling."""
    return os.environ.get(name) or os.environ.get("PI_RUNNER_" + name) or default


def _env_float(name: str, default: float) -> float:
    try:
        return float(_env(name, default))
    except (TypeError, ValueError):
        return float(default)


def _env_int(name: str, default: int) -> int:
    try:
        return int(_env(name, default))
    except (TypeError, ValueError):
        return int(default)


def _env_flag(name: str, default: bool = False) -> bool:
    raw = _env(name)
    if raw is None:
        return default
    return str(raw).strip().lower() in ("1", "true", "yes", "on")


@dataclass
class Config:
    work_root: str = "/opt/data/work"
    state_dir: str = ledger_mod.DEFAULT_STATE_DIR
    allowed_tools: tuple[str, ...] = ("read", "bash")
    max_job_cost_usd: float = 10.0
    daily_budget_usd: float = 20.0
    max_attempts: int = 3
    require_token: bool = False
    token: str = ""
    poll_s: float = 2.0
    kill_margin_s: float = 30.0
    reconcile_s: float = 30.0
    heartbeat_s: float = 15.0
    heartbeat_stale_s: float = 45.0
    stale_lock_s: float = 900.0
    pi_run: str = "/opt/data/scripts/pi-run"
    pi_bin: str = ""
    pi_model: str = ""
    env_extra: dict = field(default_factory=dict)
    sweep: bool = True

    @classmethod
    def from_env(cls) -> "Config":
        tools = tuple(t.strip() for t in str(_env("ALLOWED_TOOLS", "read,bash")).split(",")
                      if t.strip())
        return cls(
            work_root=str(_env("WORK_ROOT", "/opt/data/work")),
            state_dir=str(_env("STATE_DIR", ledger_mod.DEFAULT_STATE_DIR)),
            allowed_tools=tools or ("read", "bash"),
            max_job_cost_usd=_env_float("MAX_JOB_COST_USD", 10.0),
            daily_budget_usd=_env_float("DAILY_BUDGET_USD", 20.0),
            max_attempts=_env_int("MAX_ATTEMPTS", 3),
            require_token=_env_flag("REQUIRE_TOKEN", False),
            token=str(_env("TOKEN", "")),
            poll_s=_env_float("POLL_INTERVAL_S", 2.0),
            kill_margin_s=_env_float("KILL_MARGIN_S", 30.0),
            reconcile_s=_env_float("RECONCILE_INTERVAL_S", 30.0),
            heartbeat_s=_env_float("HEARTBEAT_INTERVAL_S", 15.0),
            heartbeat_stale_s=_env_float("HEARTBEAT_STALE_S", 45.0),
            pi_run=str(_env("PI_RUN", "/opt/data/scripts/pi-run")),
            pi_bin=str(_env("PI_BIN", "")),
            pi_model=str(_env("PI_MODEL", "")),
            sweep=_env_flag("SWEEP", True),
        )


# ---------------------------------------------------------------------------
# Job validation


def _inside(root: str, path: str) -> bool:
    try:
        return os.path.commonpath([os.path.realpath(root), os.path.realpath(path)]) == \
            os.path.realpath(root)
    except (ValueError, OSError):
        return False


def _is_uuid4(value) -> bool:
    if not isinstance(value, str) or not value:
        return False
    try:
        parsed = uuid.UUID(value)
    except (ValueError, AttributeError):
        return False
    return parsed.version == 4


def validate_job(raw, cfg: Config) -> tuple[dict | None, str | None, str]:
    """Return (normalised job, rejection reason, job id if one is extractable).

    Reasons are checked in the order of the contract table so a job with two
    defects always gets the same diagnosis.
    """
    try:
        text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
        data = json.loads(text)
    except (UnicodeDecodeError, TypeError, ValueError):
        return None, "bad_json", ""
    if not isinstance(data, dict):
        return None, "bad_json", ""

    job_id = data.get("job_id") if isinstance(data.get("job_id"), str) else ""
    if data.get("v") != 1:
        return None, "bad_version", job_id
    if not _is_uuid4(data.get("job_id")):
        return None, "bad_job_id", job_id

    project = data.get("project")
    project_dir = ""
    if not isinstance(project, str) or not PROJECT_RE.match(project):
        return None, "bad_project", job_id
    project_dir = os.path.join(cfg.work_root, project)
    if not os.path.isdir(project_dir) or not _inside(cfg.work_root, project_dir):
        return None, "bad_project", job_id

    task = data.get("task")
    if not isinstance(task, str) or not task.strip():
        return None, "bad_task", job_id
    task_path = ""
    if task.startswith("@"):
        rel = task[1:]
        if not rel.strip():
            return None, "bad_task", job_id
        # An @path is relative to the project, not to the work root: the task file lives with
        # the code it describes, and resolving it against the root looked one level too high.
        task_path = os.path.realpath(os.path.join(project_dir, rel))
        if not _inside(project_dir, task_path):
            return None, "bad_task", job_id

    timeout_s = data.get("timeout_s")
    if isinstance(timeout_s, bool) or not isinstance(timeout_s, int) \
            or not 1 <= timeout_s <= MAX_TIMEOUT_S:
        return None, "bad_timeout", job_id

    cost = data.get("max_cost_usd")
    if isinstance(cost, bool) or not isinstance(cost, (int, float)) \
            or not math.isfinite(float(cost)) or float(cost) < 0 \
            or float(cost) > cfg.max_job_cost_usd:
        return None, "bad_cost", job_id

    tools_raw = data.get("tools", "")
    if tools_raw is None:
        tools_raw = ""
    if not isinstance(tools_raw, str):
        return None, "bad_tools", job_id
    tools = [t.strip() for t in tools_raw.split(",") if t.strip()]
    if any(t not in cfg.allowed_tools for t in tools):
        return None, "bad_tools", job_id

    if cfg.require_token:
        supplied = data.get("token")
        import hmac
        if not isinstance(supplied, str) or not hmac.compare_digest(supplied, cfg.token):
            return None, "unauthorized", job_id

    job = {
        "v": 1,
        "job_id": str(uuid.UUID(data["job_id"])),
        "project": project,
        "task": task,
        "tools": ",".join(tools) if tools else ",".join(cfg.allowed_tools),
        "timeout_s": int(timeout_s),
        "max_cost_usd": float(cost),
        "task_path": task_path,
    }
    return job, None, job["job_id"]


# ---------------------------------------------------------------------------
# Receipts


def make_receipt(job_id: str, state: str, **kw) -> dict:
    receipt = {
        "v": 1, "job_id": job_id, "state": state, "reason": None, "exit": 0,
        "verdict": 0, "seconds": 0.0, "turns": 0, "model": "", "cost_usd": 0.0,
        "tokens_in": 0, "tokens_out": 0, "attempt": 0, "out": "", "message": "",
    }
    receipt.update(kw)
    return receipt


def encode_receipt(receipt: dict) -> bytes:
    return json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode("utf-8")


# ---------------------------------------------------------------------------
# Process helpers


def read_json(path: str) -> dict | None:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            doc = json.load(fh)
    except (OSError, ValueError):
        return None
    return doc if isinstance(doc, dict) else None


def stat_fields(pid: int):
    try:
        with open(f"/proc/{pid}/stat", "rb") as fh:
            data = fh.read()
    except OSError:
        return None
    rparen = data.rfind(b")")
    if rparen < 0:
        return None
    return data[rparen + 2:].split()


def pid_alive(pid: int) -> bool:
    """A zombie is not alive: it has already exited and cannot hold a lease."""
    fields = stat_fields(pid)
    if not fields:
        return False
    return not fields[0].decode("ascii", "replace").startswith("Z")


def process_children() -> dict[int, list[int]]:
    children: dict[int, list[int]] = {}
    try:
        names = os.listdir("/proc")
    except OSError:
        return children
    for name in names:
        if not name.isdigit():
            continue
        pid = int(name)
        fields = stat_fields(pid)
        if not fields or len(fields) < 2:
            continue
        try:
            ppid = int(fields[1])
        except ValueError:
            continue
        children.setdefault(ppid, []).append(pid)
    return children


def descendants(root: int) -> list[int]:
    children = process_children()
    seen: set[int] = set()
    found: list[int] = []
    frontier = [root]
    while frontier:
        nxt = []
        for parent in frontier:
            for kid in children.get(parent, ()):
                if kid in seen or kid == root:
                    continue
                seen.add(kid)
                found.append(kid)
                nxt.append(kid)
        frontier = nxt
    return found


def ancestors(pid: int) -> list[int]:
    chain: list[int] = []
    current = pid
    for _ in range(64):
        fields = stat_fields(current)
        if not fields or len(fields) < 2:
            break
        try:
            parent = int(fields[1])
        except ValueError:
            break
        if parent <= 1 or parent in chain:
            break
        chain.append(parent)
        current = parent
    return chain


def default_signal(pgid: int, sig: int) -> None:
    try:
        os.killpg(pgid, sig)
    except OSError:
        pass


# ---------------------------------------------------------------------------
# The bridge


class Bridge:
    """Intake, execution and reconciliation.  Every external effect is injectable."""

    def __init__(self, client, cfg: Config | None = None, *, ledger: ledger_mod.Ledger | None = None,
                 clock=time.time, monotonic=time.monotonic, spawn=None, signal_fn=None,
                 pid_alive_fn=None, descendants_fn=None, sweep_filter=None,
                 sweep_root: int = 1, logger: logging.Logger | None = None):
        self.cfg = cfg or Config.from_env()
        self.client = client
        self.ledger = ledger or ledger_mod.Ledger(
            os.path.join(self.cfg.state_dir, "ledger.db"), clock=clock)
        self.ledger.open()
        self.clock = clock
        self.monotonic = monotonic
        self.spawn = spawn or self._spawn_default
        self.signal_fn = signal_fn or default_signal
        self.pid_alive = pid_alive_fn or pid_alive
        self.descendants = descendants_fn or descendants
        self.sweep_filter = sweep_filter
        self.sweep_root = sweep_root
        self._stderr_handles: dict[str, object] = {}
        self.log = logger or log
        self.tasks: dict[str, asyncio.Task] = {}
        self.live: dict[str, int] = {}
        self.actions: list[tuple[str, str | None, dict]] = []
        self.spawn_count = 0
        self.refused = False
        self._messages = None
        self._stop = asyncio.Event()
        self._loops: list[asyncio.Task] = []

    # -- logging -----------------------------------------------------------

    def log_action(self, action: str, job_id: str | None = None, **fields) -> None:
        """One line per bridge action; the list is also what the tests assert on."""
        self.actions.append((action, job_id, dict(fields)))
        if LOG_STYLE == "json":
            payload = {"level": "info", "ts": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                       "event": action, "job": job_id}
            payload.update(fields)
            self.log.info(json.dumps(payload, separators=(",", ":"), default=str))
            return
        detail = " ".join(f"{k}={v}" for k, v in fields.items())
        self.log.info("%s job=%s%s", action, job_id or "-", (" " + detail) if detail else "")

    def action_count(self, action: str) -> int:
        return sum(1 for a, _j, _f in self.actions if a == action)

    # -- receipts ----------------------------------------------------------

    async def publish_receipt(self, receipt: dict) -> None:
        topic = RESULT_PREFIX + str(receipt.get("job_id") or "invalid")
        await self.client.publish(topic, encode_receipt(receipt), qos=1, retain=True)

    async def _receipt_and_log(self, receipt: dict) -> None:
        await self.publish_receipt(receipt)
        self.log_action(f"receipt:{receipt['state']}", receipt.get("job_id") or None,
                        reason=receipt.get("reason"))

    # -- intake ------------------------------------------------------------

    async def handle_message(self, topic: str, payload, retained: bool = False) -> None:
        raw = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        job, reason, job_id = validate_job(raw, self.cfg)
        if retained:
            # A retained job would replay forever after every reconnect.  The contract
            # publishes jobs without retain; treat one as stale noise.
            self.log_action("refused:retained_job", job_id or None)
            return
        if reason is not None:
            await self.reject(job_id, reason)
            return
        assert job is not None
        job_id = job["job_id"]
        workdir = os.path.join(self.cfg.work_root, job["project"])
        inserted = self.ledger.insert_queued(job_id, job, workdir)
        row = self.ledger.get(job_id)
        if row is None:  # pragma: no cover - INSERT OR IGNORE cannot lose the row
            return
        if not inserted:
            await self.replay(row)
            return
        if job_id in self.tasks and not self.tasks[job_id].done():
            return
        await self.admit(job, row)

    async def reject(self, job_id: str, reason: str) -> None:
        """Publish a terminal error receipt; record it when the id is usable."""
        self.log_action(f"refused:{reason}", job_id or None)
        receipt = make_receipt(job_id, "error", reason=reason,
                               message=refusal_message(reason))
        if job_id:
            row = self.ledger.get(job_id)
            if row is None:
                self.ledger.insert_queued(job_id, {"v": 1, "job_id": job_id,
                                                   "rejected": reason}, "")
                row = self.ledger.get(job_id)
            if row is not None and row["state"] not in ("ok", "error", "dead"):
                self.ledger.finish(job_id, "error", reason=reason,
                                   receipt=encode_receipt(receipt).decode("utf-8"),
                                   message=refusal_message(reason))
            elif row is not None and row["state"] == "dead" and row.get("receipt"):
                # A dead row keeps its own receipt; a new refusal does not overwrite it.
                await self.publish_receipt(receipt)
                return
        await self._receipt_and_log(receipt)

    async def replay(self, row: dict) -> None:
        """Duplicate job id: never execute twice."""
        job_id = row["job_id"]
        state = row["state"]
        if state == "running":
            receipt = make_receipt(job_id, "claimed", attempt=int(row["attempts"] or 0),
                                   message="already running")
            await self.publish_receipt(receipt)
            self.log_action("claimed", job_id, duplicate="running")
            return
        if state in ("ok", "error", "dead"):
            stored = self.ledger.receipt_of(job_id)
            if stored is not None:
                await self.client.publish(RESULT_PREFIX + job_id, stored.strip(),
                                          qos=1, retain=True)
            self.log_action(f"receipt:{state}", job_id, replayed="true")
            return
        # queued: a crash between insert and claim, or a rebuild after reconcile.
        if int(row["attempts"] or 0) >= self.cfg.max_attempts:
            receipt = make_receipt(job_id, "error", reason="attempts_exhausted",
                                   attempt=int(row["attempts"] or 0),
                                   message=refusal_message("attempts_exhausted"))
            self.ledger.finish(job_id, "dead", reason="attempts_exhausted",
                               receipt=encode_receipt(receipt).decode("utf-8"),
                               message=refusal_message("attempts_exhausted"),
                               cost_usd=float(row.get("cost_usd") or 0),
                               tokens_in=int(row.get("tokens_in") or 0),
                               tokens_out=int(row.get("tokens_out") or 0))
            self.log_action("refused:attempts_exhausted", job_id)
            await self._receipt_and_log(receipt)
            return
        job = self.ledger.job_of(row)
        if job is not None:
            await self.admit(job, row)

    async def admit(self, job: dict, row: dict) -> None:
        job_id = job["job_id"]
        cap = float(job["max_cost_usd"])
        admitted, remaining = self.ledger.reserve(cap, self.cfg.daily_budget_usd, self.clock())
        if not admitted:
            receipt = make_receipt(job_id, "error", reason="budget_refused",
                                   attempt=int(row["attempts"] or 0),
                                   message=f"cap {cap:.2f} exceeds remaining {remaining:.2f}")
            self.ledger.finish(job_id, "error", reason="budget_refused",
                               receipt=encode_receipt(receipt).decode("utf-8"),
                               message=receipt["message"])
            self.log_action("refused:budget_refused", job_id, cap=cap, remaining=remaining)
            await self._receipt_and_log(receipt)
            return

        lease = self.clock() + float(job["timeout_s"]) + self.cfg.kill_margin_s + 60.0
        claimed = self.ledger.claim(job_id, lease, self.clock())
        if claimed is None:
            self.ledger.release(cap, self.clock())
            return
        receipt = make_receipt(job_id, "claimed", attempt=int(claimed["attempts"] or 0),
                               message="claimed")
        await self.publish_receipt(receipt)
        self.log_action("claimed", job_id, attempt=claimed["attempts"])
        task = asyncio.create_task(self.execute(job, cap), name=f"job-{job_id}")
        self.tasks[job_id] = task
        task.add_done_callback(lambda _t, jid=job_id: self.tasks.pop(jid, None))

    # -- execution ---------------------------------------------------------

    def _task_file(self, job: dict) -> str:
        if job.get("task_path"):
            return str(job["task_path"])
        directory = os.path.join(self.cfg.state_dir, "tasks")
        os.makedirs(directory, exist_ok=True)
        path = os.path.join(directory, f"{job['job_id']}.md")
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write(job["task"] if job["task"].endswith("\n") else job["task"] + "\n")
        os.replace(tmp, path)
        return path

    def _sweep_stale_lock(self, project: str, job: dict) -> None:
        """Remove a lock left behind by a run that never cleaned up.

        pi-run takes a per-project lock directory and removes it in a finally, which a
        SIGKILL skips; every later job then exits 4 until someone removes it by hand. The
        lock records no owner, so age against the job's own limit is the only evidence: a
        live child is necessarily younger than its own deadline plus the kill margin.
        """
        lock = os.path.join(project, ".pi-run.lock")
        try:
            age = self.clock() - os.stat(lock).st_mtime
        except OSError:
            return
        limit = max(self.cfg.stale_lock_s, float(job.get("timeout_s") or 0) + 120.0)
        if age < limit:
            return
        try:
            os.rmdir(lock)
        except OSError:
            return
        self.log_action("lock_swept", job.get("job_id"), age=round(age, 1))

    async def _spawn_default(self, job: dict, project: str, task_file: str):
        env = os.environ.copy()
        env.update(self.cfg.env_extra)
        env["PI_TIMEOUT"] = "0"  # pi-run: <= 0 means no deadline; the bridge owns time
        env["PI_TOOLS"] = str(job.get("tools") or "")
        if self.cfg.pi_bin:
            env["PI_BIN"] = self.cfg.pi_bin
        if self.cfg.pi_model:
            env["PI_MODEL"] = self.cfg.pi_model
        env.pop("PI_REQUIRE_EDITS", None)
        # Keep pi-run's stderr: it is the only place a startup failure explains itself, and
        # discarding it turns every such failure into an unexplained exit code in the receipt.
        err_path = os.path.join(self.cfg.state_dir, f"pi-run-stderr-{job.get('job_id', 'x')}.log")
        try:
            err_fh = open(err_path, "wb")
        except OSError:
            err_fh = None
        proc = await asyncio.create_subprocess_exec(
            self.cfg.pi_run, "run", project, task_file,
            cwd=project, env=env, stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=err_fh if err_fh is not None else asyncio.subprocess.DEVNULL,
            start_new_session=True)
        self._stderr_handles[job.get("job_id", "")] = err_fh
        return proc

    def _status_files(self, project: str) -> set[str]:
        try:
            return {n for n in os.listdir(os.path.join(project, "logs"))
                    if n.startswith("pi-") and n.endswith(".status.json")}
        except OSError:
            return set()

    def _find_status(self, project: str, before: set[str]) -> str | None:
        folder = os.path.join(project, "logs")
        latest, latest_mtime = None, -1.0
        try:
            names = os.listdir(folder)
        except OSError:
            return None
        for name in names:
            if name in before or not name.startswith("pi-") \
                    or not name.endswith(".status.json"):
                continue
            path = os.path.join(folder, name)
            try:
                mtime = os.path.getmtime(path)
            except OSError:
                continue
            if mtime > latest_mtime:
                latest, latest_mtime = path, mtime
        return latest

    @staticmethod
    def _status_cost(doc: dict) -> float:
        for source in (doc, doc.get("usage") if isinstance(doc.get("usage"), dict) else {}):
            for key in ("cost_usd", "cost"):
                value = source.get(key) if isinstance(source, dict) else None
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    return max(0.0, float(value))
        return 0.0

    @staticmethod
    def _usage_tokens(doc: dict) -> tuple[int, int]:
        usage = doc.get("usage") if isinstance(doc.get("usage"), dict) else {}
        def number(key):
            value = usage.get(key)
            return int(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else 0
        return number("input"), number("output")

    async def _terminate(self, proc, pgid: int, kind: str, job_id: str) -> None:
        """Signal the process group (and any snapshot of its descendants), then escalate."""
        self.log_action(kind, job_id)
        victims = []
        try:
            victims = self.descendants(proc.pid)
        except Exception:  # noqa: BLE001 - a /proc race must not block the kill
            victims = []
        self.signal_fn(pgid, signal.SIGTERM)
        for pid in victims:
            try:
                os.kill(pid, signal.SIGTERM)
            except OSError:
                pass
        try:
            await asyncio.wait_for(asyncio.shield(proc.wait()), timeout=self.cfg.kill_margin_s)
            return
        except asyncio.TimeoutError:
            pass
        self.signal_fn(pgid, signal.SIGKILL)
        for pid in victims:
            try:
                os.kill(pid, signal.SIGKILL)
            except OSError:
                pass

    async def _watch(self, proc, pgid: int, project: str, before: set[str],
                     job: dict, cap: float, started: float) -> str | None:
        """Poll status and clock; return the signal reason, or None for a normal exit."""
        job_id = job["job_id"]
        deadline = started + float(job["timeout_s"])
        status_path = None
        cost = 0.0
        while proc.returncode is None:
            if self.monotonic() >= deadline:
                await self._terminate(proc, pgid, "timeout_killed", job_id)
                return "timeout_killed"
            if status_path is None:
                status_path = self._find_status(project, before)
            if status_path is not None:
                doc = read_json(status_path)
                if doc:
                    cost = self._status_cost(doc)
                    tokens_in, tokens_out = self._usage_tokens(doc)
                    self.ledger.progress(job_id, cost, tokens_in, tokens_out)
                    if cost >= cap:
                        await self._terminate(proc, pgid, "cap_killed", job_id)
                        return "cap_killed"
            try:
                await asyncio.wait_for(asyncio.shield(proc.wait()), timeout=self.cfg.poll_s)
            except asyncio.TimeoutError:
                pass
        return None

    async def execute(self, job: dict, cap: float) -> None:
        job_id = job["job_id"]
        project = os.path.join(self.cfg.work_root, job["project"])
        started_wall = self.clock()
        started = self.monotonic()
        before = self._status_files(project)
        proc = None
        kind = None
        try:
            task_file = self._task_file(job)
            self._sweep_stale_lock(project, job)
            try:
                proc = await self.spawn(job, project, task_file)
            except OSError as exc:
                detail = f"{type(exc).__name__}: {exc}"
                self.log.error("spawn_failed job=%s %s", job_id, detail)
                receipt = make_receipt(job_id, "error", reason="spawn_failed",
                                       attempt=self._attempt(job_id), message=detail)
                self.ledger.finish(job_id, "error", reason="spawn_failed",
                                   receipt=encode_receipt(receipt).decode("utf-8"),
                                   message=detail)
                self.ledger.settle(cap, 0.0, self.clock())
                await self._receipt_and_log(receipt)
                return
            self.spawn_count += 1
            try:
                pgid = os.getpgid(proc.pid)
            except OSError:
                pgid = proc.pid
            self.ledger.set_pid(job_id, proc.pid)
            self.live[job_id] = proc.pid
            kind = await self._watch(proc, pgid, project, before, job, cap, started)
            await proc.wait()
            await self.finish_run(job, cap, proc, project, before, kind, started_wall, started)
        except Exception as exc:  # noqa: BLE001 - the bridge must report, not die
            detail = f"{type(exc).__name__}: {exc}"
            self.log.error("bridge_error job=%s %s\n%s", job_id, detail,
                           traceback.format_exc())
            receipt = make_receipt(job_id, "error", reason="bridge_error",
                                   attempt=self._attempt(job_id), message=detail)
            self.ledger.finish(job_id, "error", reason="bridge_error",
                               receipt=encode_receipt(receipt).decode("utf-8"),
                               message=detail)
            self.ledger.settle(cap, 0.0, self.clock())
            await self._receipt_and_log(receipt)
        finally:
            if proc is not None:
                try:
                    if proc.returncode is None:
                        self.signal_fn(os.getpgid(proc.pid), signal.SIGKILL)
                except OSError:
                    pass
            self.live.pop(job_id, None)
            fh = self._stderr_handles.pop(job_id, None)
            if fh is not None:
                try:
                    fh.close()
                except Exception:  # noqa: BLE001
                    pass
            if self.cfg.sweep:
                self.sweep()

    def _attempt(self, job_id: str) -> int:
        row = self.ledger.get(job_id)
        return int(row["attempts"] or 0) if row else 0

    def _run_record(self, status_path: str | None) -> dict | None:
        if not status_path:
            return None
        return read_json(status_path.replace(".status.json", ".run.json"))

    def _job_status_record(self, job_id: str, project: str, before: set[str],
                           proc) -> tuple[str | None, dict | None]:
        """The status/run pair written by this job, never a sibling's by recency alone.

        pi-run names both files after its own pid, so an exact filename match is the
        strongest evidence. A wrapper that starts the worker in a new session writes the
        record under the worker's pid; when no exact record exists, take the newest new
        run record. A new status with no record yet is returned as-is so finish_run can
        wait for that record rather than publishing a receipt from a stopwatch.
        """
        folder = os.path.join(project, "logs")
        try:
            names = os.listdir(folder)
        except OSError:
            return None, None
        pid = getattr(proc, "pid", None)
        exact = None
        candidates = []
        for name in names:
            if name in before or not name.startswith("pi-") \
                    or not name.endswith(".status.json"):
                continue
            path = os.path.join(folder, name)
            if pid is not None and name.endswith(f"-{pid}.status.json"):
                exact = path
            record = self._run_record(path)
            if not record:
                continue
            if str(record.get("job_id") or "") == job_id:
                return path, record
            try:
                mtime = os.path.getmtime(path)
            except OSError:
                mtime = 0.0
            candidates.append((mtime, path, record))
        if exact is not None:
            record = self._run_record(exact)
            if record:
                return exact, record
        if candidates:
            _mtime, path, record = max(candidates, key=lambda item: item[0])
            return path, record
        return exact, None

    async def finish_run(self, job: dict, cap: float, proc, project: str,
                         before: set[str], kind: str | None,
                         started_wall: float, started: float) -> None:
        job_id = job["job_id"]
        deadline = started + float(job.get("timeout_s") or 0) + self.cfg.kill_margin_s
        while True:
            status_path, record = self._job_status_record(job_id, project, before, proc)
            if record is not None:
                break
            if kind is not None:
                # A forced kill can leave no record; the bridge's own verdict is the
                # terminal evidence in that case.
                record = {}
                break
            if self.monotonic() >= deadline:
                self.log.warning("run_record_missing job=%s; leaving the receipt claimed", job_id)
                return
            await asyncio.sleep(min(self.cfg.poll_s, 0.25))
        status = read_json(status_path) if status_path else None
        status = status or {}
        rc = proc.returncode if proc.returncode is not None else -1
        exit_code = 128 + (-rc) if rc < 0 else rc

        reason = kind
        if reason is None:
            if rc == 0:
                reason = None
            elif rc == 7:
                reason = "empty_answer"
            elif rc == 8:
                reason = "no_changes"
            else:
                reason = "pi_exit"
        state = "ok" if reason is None else "error"

        row = self.ledger.get(job_id) or {}
        reported_cost = record.get("cost")
        cost = float(reported_cost) if isinstance(reported_cost, (int, float)) \
            and not isinstance(reported_cost, bool) else float(row.get("cost_usd") or 0)
        usage = record.get("usage") if isinstance(record.get("usage"), dict) else \
            (status.get("usage") if isinstance(status.get("usage"), dict) else {})
        tokens_in = int(usage.get("input") or 0) if isinstance(usage.get("input"), (int, float)) else 0
        tokens_out = int(usage.get("output") or 0) if isinstance(usage.get("output"), (int, float)) else 0
        seconds = record.get("seconds")
        if not isinstance(seconds, (int, float)) or isinstance(seconds, bool):
            seconds = max(0.0, self.monotonic() - started)
        out = ""
        if status_path:
            out = os.path.join("logs", os.path.basename(status_path).replace(
                ".status.json", ".out"))
        attempt = int(row.get("attempts") or self._attempt(job_id))
        model = str(record.get("model") or status.get("model") or "")
        verdict_value = record.get("verdict")
        verdict = int(verdict_value) if isinstance(verdict_value, int) else 0
        record_exit = record.get("exit")
        if isinstance(record_exit, int) and not isinstance(record_exit, bool):
            exit_code = record_exit
        stop_reason = record.get("stop_reason")
        message = reason_message(reason, exit_code)
        if stop_reason not in (None, ""):
            message = f"{message}; stop_reason={stop_reason}"

        receipt = make_receipt(
            job_id, state, reason=reason, exit=exit_code, verdict=verdict,
            seconds=round(float(seconds), 3), turns=int(record.get("turns") or
                                                       status.get("turns") or 0),
            model=model, cost_usd=round(max(0.0, cost), 8), tokens_in=tokens_in,
            tokens_out=tokens_out, attempt=attempt, out=out, message=message,
            stop_reason=stop_reason)

        self.ledger.finish(job_id, state, reason=reason,
                           receipt=encode_receipt(receipt).decode("utf-8"),
                           message=message, exit_code=exit_code, verdict=verdict,
                           cost_usd=cost, tokens_in=tokens_in, tokens_out=tokens_out,
                           now=self.clock())
        # Book the real cost, not the reservation: a cap-kill can overshoot by a few cents.
        self.ledger.settle(cap, cost, self.clock())
        await self._receipt_and_log(receipt)

    # -- reconcile ---------------------------------------------------------

    async def reconcile_once(self) -> list[str]:
        """Expire leases whose process tree is gone; requeue when attempts remain."""
        changed = []
        now = self.clock()
        for row in self.ledger.running_expired(now):
            job_id = row["job_id"]
            pid = self.ledger.pid_of(row)
            if pid and self.pid_alive(pid):
                # The lease is a hold, not a kill order: a live tree keeps its row.
                continue
            changed.append(job_id)
            if int(row["attempts"] or 0) >= self.cfg.max_attempts:
                receipt = make_receipt(
                    job_id, "error", reason="abandoned", exit=0,
                    attempt=int(row["attempts"] or 0),
                    cost_usd=float(row.get("cost_usd") or 0),
                    tokens_in=int(row.get("tokens_in") or 0),
                    tokens_out=int(row.get("tokens_out") or 0),
                    message=reason_message("abandoned", 0))
                self.ledger.finish(job_id, "dead", reason="abandoned",
                                   receipt=encode_receipt(receipt).decode("utf-8"),
                                   message=receipt["message"],
                                   cost_usd=float(row.get("cost_usd") or 0),
                                   tokens_in=int(row.get("tokens_in") or 0),
                                   tokens_out=int(row.get("tokens_out") or 0))
                self.log_action("abandoned", job_id, outcome="dead")
                await self._receipt_and_log(receipt)
            else:
                self.ledger.requeue(job_id)
                self.log_action("abandoned", job_id, outcome="requeued")
        return changed

    async def drain_queued(self) -> None:
        """Start queued rows nobody is running (startup, reconcile, late arrival)."""
        for row in self.ledger.queued():
            job_id = row["job_id"]
            if job_id in self.tasks and not self.tasks[job_id].done():
                continue
            job = self.ledger.job_of(row)
            if job is None:
                receipt = make_receipt(job_id, "error", reason="bridge_error",
                                       message="queued row has no job document")
                self.ledger.finish(job_id, "error", reason="bridge_error",
                                   receipt=encode_receipt(receipt).decode("utf-8"),
                                   message="queued row has no job document")
                await self._receipt_and_log(receipt)
                continue
            if int(row["attempts"] or 0) >= self.cfg.max_attempts:
                await self.replay(row)
                continue
            await self.admit(job, row)

    # -- sweep -------------------------------------------------------------

    def sweep(self, *, root_pid: int | None = None, protected: set[int] | None = None) -> list[int]:
        """Kill orphans under ``root_pid`` that are neither the bridge nor a live job.

        The walk is rooted at PID 1 in production: a double-forked tool child is
        reparented there and would otherwise outlive the job.  The bridge, its
        ancestors, its own process group and every live job's whole tree are protected:
        the wrapper, the session the wrapper starts for the real worker, and that
        worker's tool children.
        """
        root = self.sweep_root if root_pid is None else root_pid
        if root == 1 and os.getpid() != 1:
            # In production the bridge IS pid 1, so a pid-1-rooted walk reaps exactly the
            # orphans it should. Anywhere else — a test run, a developer's shell — the same
            # walk reaches the host's init and kills every process beside it. Refuse loudly
            # rather than silently no-op: a sweep that cannot tell the two apart is a footgun.
            log.warning(
                "refusing to sweep from pid 1: this process is %s, not the container init; "
                "pass sweep_root=<pid> to sweep a subtree", os.getpid())
            self.log_action("sweep_refused", None, reason="not_pid1", root=root)
            return []
        shield = set(protected or ())
        shield.add(os.getpid())
        shield.update(ancestors(os.getpid()))
        live_pids = set(self.live.values())
        shield.update(live_pids)
        # The wrapper starts the real worker with start_new_session=True (pi_run.py), so
        # the wrapper's group says nothing about where the job's processes live. Protect
        # each live job's tree: shielding only the recorded pid and its group classified a
        # running job's worker as an orphan, and any job that finished first SIGKILLed its
        # sibling (exit 137, reason pi_exit).
        live_tree: set[int] = set()
        for pid in live_pids:
            try:
                live_tree.update(self.descendants(pid))
            except Exception:  # noqa: BLE001 - a /proc race must not disarm the shield
                continue
        shield.update(live_tree)
        live_groups: set[int] = set()
        for pid in live_pids | live_tree:
            try:
                live_groups.add(os.getpgid(pid))
            except OSError:
                pass
        try:
            own_group = os.getpgid(0)
        except OSError:
            own_group = None

        victims = []
        for pid in self.descendants(root):
            if pid in shield or pid == root:
                continue
            if self.sweep_filter is not None and not self.sweep_filter(pid):
                continue
            try:
                group = os.getpgid(pid)
            except OSError:
                continue
            if group in live_groups or (own_group is not None and group == own_group):
                continue
            victims.append(pid)
        for pid in victims:
            try:
                os.kill(pid, signal.SIGKILL)
            except OSError:
                pass
        self.log_action("reaped", None, count=len(victims))
        return victims

    # -- heartbeat / main loop --------------------------------------------

    async def heartbeat_once(self) -> None:
        busy = bool(self.live)
        job_id = next(iter(self.live), None) if busy else None
        payload = {"ts": self.clock(), "state": "busy" if busy else "idle",
                   "job_id": job_id, "pid": os.getpid()}
        await self.client.publish(HEARTBEAT_TOPIC,
                                  json.dumps(payload, sort_keys=True).encode("utf-8"),
                                  qos=1, retain=True)

    async def heartbeat_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await self.heartbeat_once()
            except Exception as exc:  # noqa: BLE001 - a heartbeat must not kill the loop
                self.log.warning("heartbeat failed: %s", exc)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.cfg.heartbeat_s)
            except asyncio.TimeoutError:
                pass

    async def reconcile_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.cfg.reconcile_s)
                return
            except asyncio.TimeoutError:
                pass
            await self.reconcile_once()
            await self.drain_queued()

    async def check_incumbent(self, timeout: float = 1.0) -> bool:
        """True when a heartbeat younger than heartbeat_stale_s already exists."""
        await self.client.subscribe(HEARTBEAT_TOPIC, 1)
        iterator = self.client.messages().__aiter__()
        try:
            topic, payload, retained = await asyncio.wait_for(anext(iterator), timeout=timeout)
        except (asyncio.TimeoutError, StopAsyncIteration):
            return False
        if topic != HEARTBEAT_TOPIC or not retained:
            return False
        try:
            doc = json.loads(payload)
            age = self.clock() - float(doc.get("ts"))
        except (TypeError, ValueError, AttributeError):
            return False
        return age < self.cfg.heartbeat_stale_s

    async def run(self, *, force: bool = False) -> int:
        await self.reconcile_once()
        try:
            incumbent = await self.check_incumbent()
        except Exception as exc:  # noqa: BLE001 - broker made it unanswerable
            self.log.warning("heartbeat check failed: %s", exc)
            incumbent = False
        if incumbent and not force:
            # A restart inherits the previous life's retained heartbeat, which stays younger
            # than the stale window for up to heartbeat_stale_s. Wait that window out instead
            # of crash-looping: a real second owner keeps its heartbeat fresh and is still
            # refused, while a restart takes over once the old one has gone quiet.
            deadline = self.clock() + self.cfg.heartbeat_stale_s + 10.0
            while incumbent and self.clock() < deadline:
                await asyncio.sleep(2.0)
                incumbent = await self.check_incumbent()
            if incumbent:
                self.refused = True
                self.log_action("refused:heartbeat", None)
                return 3
            self.log.warning("incumbent heartbeat went stale; taking over")
        if incumbent and force:
            self.log.warning("starting over a fresh heartbeat (--force)")
        await self.client.subscribe(JOB_TOPIC, 1)
        await self.heartbeat_once()
        await self.drain_queued()
        self._loops = [asyncio.create_task(self.heartbeat_loop(), name="heartbeat"),
                       asyncio.create_task(self.reconcile_loop(), name="reconcile")]
        try:
            async for topic, payload, retained in self.client.messages():
                if topic != JOB_TOPIC:
                    continue
                await self.handle_message(topic, payload, retained)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - a dropped session is fatal here
            self.log.error("session ended: %s", exc)
            return 4
        finally:
            self._stop.set()
            for task in self._loops:
                task.cancel()
            for task in list(self.tasks.values()):
                task.cancel()
            try:
                # Clear the retained heartbeat on the way out. Leaving it behind makes the
                # next start wait out the stale window while jobs published in between are
                # lost to a clean session; an empty retained payload removes it outright.
                await self.client.publish(HEARTBEAT_TOPIC, b"", qos=1, retain=True)
            except Exception:  # noqa: BLE001
                pass
            try:
                await self.client.aclose()
            except Exception:  # noqa: BLE001
                pass
        return 0


# ---------------------------------------------------------------------------
# Messages


def refusal_message(reason: str) -> str:
    return {
        "bad_json": "payload is not a JSON object",
        "bad_version": "unsupported job version",
        "bad_job_id": "job_id is not a uuid4",
        "bad_project": "project is not a directory under the work root",
        "bad_task": "task is empty or escapes the work root",
        "bad_timeout": "timeout_s must be an integer in 1..1800",
        "bad_cost": "max_cost_usd missing, non-numeric, negative, or over the job cap",
        "bad_tools": "a requested tool is not allowed",
        "unauthorized": "token missing or wrong",
        "budget_refused": "daily budget cannot cover this job cap",
        "attempts_exhausted": "job id has used all attempts",
        "timeout_killed": "deadline passed; process group signalled",
        "cap_killed": "cost cap reached; process group signalled",
        "pi_exit": "pi-run returned nonzero",
        "spawn_failed": "pi-run could not be started",
        "empty_answer": "pi-run produced no assistant text",
        "no_changes": "pi-run succeeded but changed nothing",
        "abandoned": "lease expired and the run did not report",
        "bridge_error": "the bridge failed after claiming",
    }.get(reason, reason)


def reason_message(reason: str | None, exit_code: int) -> str:
    if reason is None:
        return "completed"
    return f"{refusal_message(reason)} (exit {exit_code})"


# ---------------------------------------------------------------------------
# CLI


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="bridge.py",
        description="Subscribe to pi/jobs, run pi-run, publish receipts.")
    parser.add_argument("--force", action="store_true",
                        help="start even when a fresh heartbeat exists")
    parser.add_argument("--work-root", default=None,
                        help="directory holding the projects (default PI_RUNNER_WORK_ROOT)")
    parser.add_argument("--state-dir", default=None,
                        help="ledger and task files (default PI_RUNNER_STATE_DIR)")
    parser.add_argument("--host", default=None, help="broker host (default MQTT_HOST)")
    parser.add_argument("--port", type=int, default=None, help="broker port (default MQTT_PORT)")
    parser.add_argument("--no-sweep", action="store_true",
                        help="disable the orphan sweep after each job")
    parser.add_argument("--log-level", default="",
                        help="logging level: DEBUG, INFO, WARNING, ERROR, CRITICAL (default LOG_LEVEL or INFO)")
    parser.add_argument("--log-format", default="",
                        help="access (human lines) or json (one object per line); default LOG_FORMAT or access")
    return parser


async def async_main(args) -> int:
    cfg = Config.from_env()
    if args.work_root:
        cfg.work_root = args.work_root
    if args.state_dir:
        cfg.state_dir = args.state_dir
    if args.no_sweep:
        cfg.sweep = False
    lvl, style = setup_logging(args.log_level, args.log_format)
    log.info("starting logs=%s level=%s work=%s state=%s", style, lvl,
             cfg.work_root, cfg.state_dir)
    # Import the plugin only when actually connecting, so --help never needs it.
    client = await house.connect(host=args.host, port=args.port)
    bridge = Bridge(client, cfg)
    return await bridge.run(force=args.force)


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return asyncio.run(async_main(args))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
