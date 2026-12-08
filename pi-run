#!/usr/bin/env python3
"""pi-run v5 — one headless pi (DeepSeek Harness successor on this box) run, invoked by Hermes as
the coding engine. Successor to pi-run v4 (bash): same contract, one language instead of a bash
script with an embedded Python heredoc.

    pi-run run <project-dir> <task-file> [--dry-run]
    printf '%s' "<task>" | pi-run run <project-dir> - [--dry-run]
    pi-run status <project-dir>
    pi-run parse <jsonl-file>

The legacy positional form `pi-run <project-dir> <task-file>` is still accepted: `run` is read as a
subcommand only when it is followed by at least two arguments, so a project directory named `run`
still works as `pi-run run <task-file>` (ambiguous by design, documented rather than guessed).

Per run it writes, in <project>/logs/:
  pi-<stamp>.jsonl        raw --mode json event stream (appended live, line by line)
  pi-<stamp>.status.json  live status record, rewritten atomically (mv) after each event
  pi-<stamp>.out          final assistant text
  pi-<stamp>.diag         stderr / diagnostics
  pi-<stamp>.run.json     summary (model, session, tools, usage, edits, git changes, verdict)

Stop reasons decide success. pi's docs (json.md) are explicit that a failed or aborted assistant
response "does not by itself produce a nonzero exit status", so exit 0 plus non-empty text is not
evidence of a finished answer. The event stream's agent_settled.aborted flag and the last
assistant stopReason are the evidence, and they decide exit 9 (aborted / error) and exit 10
(length: truncated, partial text still kept in .out).

`parse <jsonl-file>` replays an already-finished event stream through the same state machine the
live reader uses and prints the summary line plus the exit code the run would have earned
(0/9/10), exiting with it. It exists so the stop-reason branch is testable without spending a
model call. 5/6/7/8 are the wrapper's own gates and need evidence the stream does not carry, so
`parse` reports 0 for a stream that was killed before it settled even when the run exited 6.

`status <project-dir>` prints the newest .status.json in <project>/logs as short human-readable
lines; no status file there is exit 2.

Env:
  PI_TOOLS=read,bash        allowlist passed as --tools (unset = pi defaults)
  PI_SESSION_MODE=persist   mints a session id, passes --session-id (default; traces are captured)
  PI_SESSION_MODE=resume    PI_SESSION_ID=<id> passes --session-id
  PI_SESSION_MODE=ephemeral passes --no-session (no trace capture)
  PI_REQUIRE_EDITS=1        exit 8 when the run succeeded but changed nothing (git-visible).
                            Needs a git work tree; a project that is not one is refused with
                            exit 2 before pi starts, because unmeasurable change is not "no change".
  PI_TIMEOUT=<seconds>      wall clock limit, default 3600; the whole process group is killed
  PI_MODEL, PI_BIN, HERMES_ENV, PI_KEY_OP_REF  as inherited from the bash version

The run record carries two provenance fields:
  vcs              "git" | "none" — is <project> a git work tree at all
  change_evidence  "git" when changed_paths is non-empty, "tool-edits" when only edited_paths
                   is, "none" when both are empty. pi can also edit through its bash tool,
                   which leaves edited_paths empty; change_evidence keeps that from reading
                   as "nothing was edited".
It also carries `aborted`, `stop_reason` and `verdict` (0/9/10) so the reason a run counts as a
failure survives in the record. Its `exit` stays pi's own exit status; the script's final exit
code is in the status file, which is what a watcher reads while and after the run.

Exit codes: 2 usage (or unreadable parse/status input), 3 no API key, 4 lock held,
            5 timeout, 6 pi failed to run to completion (nonzero exit, incomplete stream, or
            the change measurement failed), 7 empty answer, 8 ran but changed nothing
            (measurable tree), 9 stopped — the run settled aborted, or the last assistant
            stop_reason is error/aborted, 10 truncated — last stop_reason is length.
            9 and 10 outrank 6: where pi names a stop reason, that is the more specific
            diagnosis of why the run is not a success.

Portable pieces (importable without side effects):
  parse_stream(path) -> record      fold an event stream into a record dict
  decide_exit(record) -> int        0 / 9 / 10 from aborted + stop_reason
"""

import json
import os
import select
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import uuid

# ---------------------------------------------------------------------------
# Contract constants (mirroring the v4 defaults)

DEFAULT_PI_BIN = "/opt/data/.tools/pi/node_modules/.bin/pi"
DEFAULT_MODEL = "opencode-go/deepseek-v4.1-flash"
DEFAULT_HERMES_ENV = "/opt/data/.env"
DEFAULT_KEY_REF = "op://Agents - Juno/v2z3yo2otvbl5czlipubxplsqm/credential"
DEFAULT_TIMEOUT = "3600"

USAGE_KEYS = ("input", "output", "cacheRead", "cacheWrite", "reasoning", "totalTokens")
EDIT_TOOLS = ("edit", "write")
STATUS_TEXT_CHARS = 200
DELTA_COALESCE_S = 0.2   # status writes are coalesced for text/thinking deltas only
HEARTBEAT_S = 0.5        # and refreshed on a timer anyway, so elapsed_s moves during a tool call

# bash's `*[![:space:]]*` test uses the POSIX space class; str.isspace() is wider (U+00A0 etc.),
# so the set is spelled out instead.
POSIX_SPACE = " \t\n\v\f\r"

# Characters bash's printf %q leaves bare (verified against bash 5.2: `,` and `^` are escaped,
# `= @ % + : / . - _ ~ #` are not, bytes >= 0x80 print as-is).
SAFE_PUNCT = set("=@%+:/-.~#_")

# git status pathspec: our own artifacts (the lock and every pi-* run record, not just this run's)
# are excluded so the no-op check sees only the agent's work. pi-lens writes an untracked log
# directory into the run's cwd whenever that cwd sits under TMPDIR, which would otherwise read as
# a source change and satisfy PI_REQUIRE_EDITS on a run that touched nothing.
GIT_STATUS_EXCLUDES = (
    ":(exclude).pi-run.lock",
    ":(exclude).pi-run.lock/**",
    ":(exclude)logs/pi-*",
    ":(exclude).pi-lens-probe-home",
    ":(exclude).pi-lens-probe-home/**",
)


class Die(Exception):
    """A contract exit: <prog>: <message> on stderr, then the code."""

    def __init__(self, code, message):
        super().__init__(message)
        self.code = code
        self.message = message


# ---------------------------------------------------------------------------
# Event state machine — the one fold that record, parse and the live reader all use


def iso(epoch):
    try:
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(float(epoch)))
    except (TypeError, ValueError):
        return ""


class State:
    """Folds pi's JSON event stream into the counters record, parse and status all need."""

    def __init__(self):
        self.session_id = ""
        self.tools = {}
        self.edited = []
        self.usage = dict.fromkeys(USAGE_KEYS, 0)
        self.cost = 0.0
        self.turns = 0
        self.last_text = None
        self.stream_text = ""
        self.model = ""
        self.provider = ""
        self.aborted = False
        self.stop_reason = None
        self.last_tool = None
        self.last_tool_ok = None

    def ingest(self, ev):
        """Return True when the event was a delta-only update (safe to coalesce)."""
        kind = ev.get("type")
        if kind == "session":
            self.session_id = ev.get("id") or self.session_id
        elif kind == "tool_execution_start":
            name = ev.get("toolName") or "?"
            self.tools[name] = self.tools.get(name, 0) + 1
            self.last_tool = name
            self.last_tool_ok = None
            args = ev.get("args") or {}
            if name in EDIT_TOOLS:
                path = args.get("path") or args.get("file_path")
                if isinstance(path, str) and path and path not in self.edited:
                    self.edited.append(path)
        elif kind == "tool_execution_end":
            if ev.get("toolName"):
                self.last_tool = ev["toolName"]
            self.last_tool_ok = not bool(ev.get("isError"))
        elif kind == "message_update":
            sub = ev.get("assistantMessageEvent") or {}
            sub_type = sub.get("type")
            if sub_type == "text_start":
                self.stream_text = ""
            elif sub_type == "text_delta":
                self.stream_text += sub.get("delta") or ""
            elif sub_type == "text_end" and isinstance(sub.get("content"), str):
                self.stream_text = sub["content"]
            return True
        elif kind == "turn_end":
            msg = ev.get("message") or {}
            if msg.get("usage"):
                self.turns += 1
                u = msg["usage"]
                for k in USAGE_KEYS:
                    v = u.get(k)
                    if isinstance(v, (int, float)):
                        self.usage[k] += v
                c = u.get("cost")
                if isinstance(c, dict):
                    t = c.get("total", c.get("totalFromProvider"))
                    if isinstance(t, (int, float)):
                        self.cost += t
                elif isinstance(c, (int, float)):
                    self.cost += c
            if msg.get("model"):
                self.model = msg["model"]
                self.provider = msg.get("provider") or ""
            self._stop(msg)
            self.stream_text = ""
        elif kind == "message_end":
            msg = ev.get("message") or {}
            if msg.get("role") == "assistant":
                parts = [p.get("text", "") for p in msg.get("content") or []
                         if isinstance(p, dict) and p.get("type") == "text"]
                text = "\n".join(p for p in parts if p)
                if text:
                    self.last_text = text
                    self.stream_text = text
                self._stop(msg)
        elif kind == "agent_settled":
            self.aborted = bool(ev.get("aborted"))
        return False

    def _stop(self, msg):
        # message_start carries stopReason "pending"; only a finished message is evidence.
        reason = msg.get("stopReason")
        if isinstance(reason, str) and reason and reason != "pending":
            self.stop_reason = reason

    def model_name(self, fallback):
        if self.model:
            return "%s/%s" % (self.provider, self.model) if self.provider else self.model
        return fallback


def state_record(st):
    """The record shape decide_exit() consumes. `parse_stream` returns exactly this."""
    text = st.last_text or ""
    return {
        "session_id": st.session_id,
        "turns": st.turns,
        "tools": dict(st.tools),
        "edited_paths": list(st.edited),
        "usage": dict(st.usage),
        "cost": round(st.cost, 8),
        "aborted": st.aborted,
        "stop_reason": st.stop_reason,
        "model": st.model_name(""),
        "text": text,
        "text_chars": len(text),
    }


def read_stream(path):
    st = State()
    try:
        fh = open(path, "rb")
    except OSError:
        return st
    with fh:
        for raw in fh:
            raw = raw.strip()
            if not raw:
                continue
            try:
                ev = json.loads(raw)
            except ValueError:
                # A truncated tail from a killed process must not lose the rest of the record.
                continue
            if isinstance(ev, dict):
                st.ingest(ev)
    return st


def parse_stream(path):
    """Fold a finished event stream into a record dict (importable; no side effects)."""
    return state_record(read_stream(path))


def decide_exit(record):
    """The exit code the event stream earns on its own: 9 stopped, 10 truncated, else 0."""
    if record.get("aborted") or record.get("stop_reason") in ("error", "aborted"):
        return 9
    if record.get("stop_reason") == "length":
        return 10
    return 0


def verdict(st):
    """decide_exit over live state — one function, so parse and the run cannot disagree."""
    return decide_exit(state_record(st))


# ---------------------------------------------------------------------------
# git: work-tree probe, excluded status, NUL-separated path parsing


def is_git_work_tree(project):
    """True when `git rev-parse --is-inside-work-tree` prints a line `true` (bash: grep -qx)."""
    try:
        proc = subprocess.run(["git", "-C", project, "rev-parse", "--is-inside-work-tree"],
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    except OSError:
        return False
    if proc.returncode != 0:
        return False
    out = proc.stdout.decode("utf-8", "surrogateescape")
    return any(line == "true" for line in out.splitlines())


def git_status_args():
    """`git status --porcelain -z -- . <excludes>` — the exact argv, so a test can pin it."""
    return ["status", "--porcelain", "-z", "--", "."] + list(GIT_STATUS_EXCLUDES)


def parse_git_status_bytes(data):
    """git status --porcelain -z: NUL separated so odd paths survive."""
    changed = []
    tokens = [t for t in data.split(b"\0") if t]
    i = 0
    while i < len(tokens):
        entry = tokens[i].decode("utf-8", "surrogateescape")
        i += 1
        xy, path = entry[:2], entry[3:]
        changed.append(path)
        if xy[:1] in ("R", "C") and i < len(tokens):
            i += 1  # -z emits the original path as its own field; the new path is the change
    return changed


def read_git_status(path):
    """Same parse, from a file (bash wrote git's stdout to one)."""
    try:
        with open(path, "rb") as fh:
            return parse_git_status_bytes(fh.read())
    except OSError:
        return []


def measure_changes(project, diag_path, prog):
    """(changed_paths, git_ok) — git_ok False means unmeasurable, not change-free."""
    try:
        proc = subprocess.run(["git"] + git_status_args(), cwd=project,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    except OSError:
        proc = None
    if proc is None or proc.returncode != 0:
        if proc is not None and proc.stderr:
            diag_note(diag_path, proc.stderr.decode("utf-8", "surrogateescape"))
        diag_note(diag_path,
                  "%s: git status failed in %s; changed_paths unmeasurable\n" % (prog, project))
        return [], False
    if proc.stderr:
        diag_note(diag_path, proc.stderr.decode("utf-8", "surrogateescape"))
    return parse_git_status_bytes(proc.stdout), True


# ---------------------------------------------------------------------------
# Output documents


def status_doc(st, phase, exit_code, started, session_mode, model_fallback, start_epoch, now):
    text = st.stream_text or st.last_text or ""
    return {
        "phase": phase,
        "model": st.model_name(model_fallback),
        "session_id": st.session_id,
        "session_mode": session_mode,
        "started": started,
        "updated": iso(now),
        "elapsed_s": round(max(0.0, now - start_epoch), 1),
        "turns": st.turns,
        "tools": st.tools,
        "last_tool": st.last_tool,
        "last_tool_ok": st.last_tool_ok,
        "usage": st.usage,
        "last_text": text[-STATUS_TEXT_CHARS:],
        "aborted": st.aborted,
        "stop_reason": st.stop_reason,
        "exit": exit_code,
    }


def write_json_atomic(path, doc):
    """Write a temp file in the same directory, then mv: a reader never sees half a record."""
    directory = os.path.dirname(os.path.abspath(path))
    # The temp name keeps the pi- prefix, so a write interrupted by a kill cannot leave a stray
    # untracked file that the run's own git status exclusion (logs/pi-*) would count as a change.
    tmp = os.path.join(directory, "%s.tmp.%d" % (os.path.basename(path), os.getpid()))
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, ensure_ascii=False)
        fh.write("\n")
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def read_json_file(path):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            doc = json.load(fh)
    except (OSError, ValueError):
        return None
    return doc if isinstance(doc, dict) else None


def diag_note(path, text):
    try:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(text)
    except OSError:
        pass


def summary_line(st, text_chars, changed=None, evidence=None, mode=None, vcs=None):
    parts = ["session_id=%s" % (st.session_id or "-")]
    if mode is not None:
        parts.append("mode=%s" % mode)
    parts.append("turns=%d" % st.turns)
    parts.append("text_chars=%d" % text_chars)
    parts.append("tools=%s" % (",".join("%s:%d" % kv for kv in st.tools.items()) or "-"))
    parts.append("edited=%d" % len(st.edited))
    if changed is not None:
        parts.append("changed=%d" % changed)
    if evidence is not None:
        parts.append("evidence=%s" % evidence)
    if vcs is not None:
        parts.append("vcs=%s" % vcs)
    parts.append("aborted=%s" % ("true" if st.aborted else "false"))
    parts.append("stop_reason=%s" % (st.stop_reason or "-"))
    return " ".join(parts)


def shell_quote(word):
    """bash printf %q, near enough for a dry-run line to be re-runnable by hand."""
    if word == "":
        return "''"
    if any(ord(c) < 32 or ord(c) == 127 for c in word):
        esc = []
        for c in word:
            esc.append({"\\": "\\\\", "'": "\\'", "\n": "\\n", "\t": "\\t",
                        "\r": "\\r"}.get(c, c if ord(c) >= 32 and ord(c) != 127
                                         else "\\x%02x" % ord(c)))
        return "$'" + "".join(esc) + "'"
    if all(c.isalnum() or c in SAFE_PUNCT or ord(c) >= 0x80 for c in word):
        return word
    return "".join(c if (c.isalnum() or c in SAFE_PUNCT or ord(c) >= 0x80) else "\\" + c
                   for c in word)


# ---------------------------------------------------------------------------
# The live reader: pi's stdout -> jsonl (append, flush) + status.json (atomic)


class StreamReader:
    def __init__(self, jsonl, status, model, session_mode, started, start_epoch):
        self.st = State()
        self.jsonl = jsonl
        self.status = status
        self.model = model
        self.session_mode = session_mode
        self.started = started
        self.start_epoch = start_epoch
        self.last_write = 0.0
        self.buf = b""
        self.out = open(jsonl, "ab")

    def write_status(self, phase, exit_code):
        write_json_atomic(self.status, status_doc(
            self.st, phase, exit_code, self.started, self.session_mode, self.model,
            self.start_epoch, time.time()))
        self.last_write = time.time()

    def start(self):
        self.write_status("running", None)

    def handle(self, raw):
        raw = raw.rstrip(b"\r")
        if not raw.strip():
            return False
        self.out.write(raw + b"\n")
        self.out.flush()
        try:
            ev = json.loads(raw)
        except ValueError:
            return False
        if isinstance(ev, dict):
            return self.st.ingest(ev)
        return False

    def feed(self, chunk):
        self.buf += chunk
        while True:
            nl = self.buf.find(b"\n")
            if nl < 0:
                break
            line = self.buf[:nl]
            self.buf = self.buf[nl + 1:]
            delta_only = self.handle(line)
            now = time.time()
            if not delta_only or now - self.last_write >= DELTA_COALESCE_S:
                self.write_status("running", None)

    def heartbeat(self):
        if time.time() - self.last_write >= HEARTBEAT_S:
            self.write_status("running", None)

    def finish(self):
        try:
            if self.buf:
                # The stream ended mid-line: keep the bytes (the parsers skip them) and stop.
                self.out.write(self.buf)
                self.out.flush()
        finally:
            self.out.close()
            self.write_status("done", None)


# ---------------------------------------------------------------------------
# Process tree: pi's bash tool detaches each command into its own process group, so signalling
# pi's group is not enough on its own — snapshot the descendants too and signal both. A pid stays
# valid through reparenting, and the whole sequence is over in seconds.


def _stat_fields(pid):
    try:
        with open("/proc/%d/stat" % pid, "rb") as fh:
            data = fh.read()
    except OSError:
        return None
    rparen = data.rfind(b")")
    if rparen < 0:
        return None
    return data[rparen + 2:].split()


def alive(pid):
    """kill -0 is true for a zombie; a reaped-looking process must not hold the grace loop open."""
    fields = _stat_fields(pid)
    if not fields:
        return False
    state = fields[0].decode("ascii", "replace")
    return not state.startswith("Z")


def descendants(root):
    """Every live descendant pid of root, discovery order, each pid once."""
    children = {}
    try:
        names = os.listdir("/proc")
    except OSError:
        names = []
    for name in names:
        if not name.isdigit():
            continue
        pid = int(name)
        fields = _stat_fields(pid)
        if not fields or len(fields) < 2:
            continue
        try:
            ppid = int(fields[1])
        except ValueError:
            continue
        children.setdefault(ppid, []).append(pid)
    seen, found, frontier = set(), [], [root]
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


def kill_tree(sig, pgid, victims):
    if not pgid:
        return
    try:
        os.killpg(pgid, sig)
    except OSError:
        pass
    for victim in victims:
        try:
            os.kill(victim, sig)
        except OSError:
            pass


def wait_status(proc):
    """bash wait convention: 128+N for a signalled child, else the exit status."""
    rc = proc.wait()
    if rc is not None and rc < 0:
        return 128 + (-rc)
    return rc


# ---------------------------------------------------------------------------
# Subcommands


def cmd_parse(path):
    if not os.path.isfile(path):
        sys.stderr.write("no such event stream: %s\n" % path)
        return 2
    st = read_stream(path)
    text = st.last_text or ""
    code = verdict(st)
    print(summary_line(st, len(text)))
    print("would exit %d" % code)
    return code


def cmd_status(project):
    logs = os.path.join(project, "logs")
    try:
        names = os.listdir(logs)
    except OSError:
        names = []
    candidates = []
    for name in names:
        if not name.endswith(".status.json"):
            continue
        path = os.path.join(logs, name)
        try:
            candidates.append((os.path.getmtime(path), path))
        except OSError:
            continue
    if not candidates:
        sys.stderr.write("no .status.json in %s\n" % logs)
        return 2
    candidates.sort()
    path = candidates[-1][1]
    doc = read_json_file(path)
    if doc is None:
        sys.stderr.write("unreadable status file: %s\n" % path)
        return 2

    def show(value):
        return "-" if value is None or value == "" else value

    usage = doc.get("usage") or {}
    tools = doc.get("tools") or {}
    session = show(doc.get("session_mode"))
    if doc.get("session_id"):
        session = "%s (%s)" % (session, doc["session_id"])
    ok = doc.get("last_tool_ok")
    tool_state = "-" if ok is None else ("ok" if ok else "failed")
    last_text = " ".join((doc.get("last_text") or "").split())
    print("phase: %s" % show(doc.get("phase")))
    print("model: %s" % show(doc.get("model")))
    print("session: %s" % session)
    print("started: %s  updated: %s" % (show(doc.get("started")), show(doc.get("updated"))))
    print("elapsed: %ss  turns: %s" % (show(doc.get("elapsed_s")), show(doc.get("turns"))))
    print("tools: %s" % (", ".join("%s:%d" % kv for kv in sorted(tools.items())) or "-"))
    print("last tool: %s (%s)" % (show(doc.get("last_tool")), tool_state))
    print("tokens: in=%s out=%s cacheRead=%s total=%s" % (
        usage.get("input", 0), usage.get("output", 0),
        usage.get("cacheRead", 0), usage.get("totalTokens", 0)))
    print("last text: %s" % (last_text or "-"))
    print("aborted: %s  stop_reason: %s  exit: %s" % (
        "true" if doc.get("aborted") else "false",
        show(doc.get("stop_reason")), show(doc.get("exit"))))
    print("file: %s" % path)
    return 0


def gate_chain(*, status, verdict_code, was_aborted, stop_reason, reader_rc, text_chars,
               changed_count, require_edits, git_ok, timeout_text, project, out, jsonl, diag):
    """One gate chain, one final code. 9 and 10 come before the generic "pi exited N" branch
    because a named stop reason is the specific reason the answer is not a finished one."""
    if status == 124:
        return 5, "timed out after %ss; see %s" % (timeout_text, diag)
    if verdict_code == 9:
        if was_aborted:
            return 9, ("the run settled aborted=true (stopReason %s); an aborted answer is not a "
                       "finished one — partial text in %s" % (stop_reason, out))
        return 9, ("the last assistant response stopped with stopReason %s; a failed answer is not "
                   "a finished one — partial text in %s" % (stop_reason, out))
    if verdict_code == 10:
        return 10, ("the answer was truncated (stopReason length), so the text in %s is partial "
                    "rather than finished" % out)
    if status != 0:
        return 6, "pi exited %s; see %s" % (status, diag)
    if reader_rc not in ("", "0"):
        return 6, "the event reader exited %s, so %s is incomplete; see %s" % (
            reader_rc, jsonl, diag)
    if text_chars <= 0:
        return 7, "pi exited 0 with no assistant text; see %s" % jsonl
    if require_edits and changed_count == 0:
        # The work tree was confirmed before pi started, so a git status failure here is an
        # anomaly (broken index, ownership): the run is unmeasurable, not change-free. Exit 8
        # stays reserved for a measurable tree with nothing in it.
        if not git_ok:
            return 6, ("git status failed in %s after the run, so changed_paths is unmeasurable; "
                       "see %s" % (project, diag))
        return 8, "PI_REQUIRE_EDITS=1 but git status shows no changes in %s" % project
    return 0, ""


def task_text(raw):
    """`task=$(cat)` semantics: decode, then strip every trailing newline (not other spaces)."""
    return raw.decode("utf-8", "surrogateescape").rstrip("\n")


def has_nonspace(text):
    return any(ch not in POSIX_SPACE for ch in text)


# ---------------------------------------------------------------------------
# The run


class Signals:
    """INT/TERM set a flag instead of raising: the run kills its tree, then reports the exit
    status pi died with, exactly as bash's wait did after the trap ran."""

    def __init__(self):
        self.caught = 0
        self._previous = {}

    def install(self):
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                self._previous[sig] = signal.signal(sig, self._handle)
            except (ValueError, OSError):
                pass

    def restore(self):
        for sig, handler in self._previous.items():
            try:
                signal.signal(sig, handler)
            except (ValueError, OSError):
                pass
        self._previous = {}

    def _handle(self, signum, frame):
        self.caught = signum


def cmd_run(project, task_src, dry, prog):
    if not os.path.isdir(project):
        raise Die(2, "no such project dir: %s" % project)
    project = os.path.abspath(project)
    pi_bin = os.environ.get("PI_BIN") or DEFAULT_PI_BIN
    if not os.access(pi_bin, os.X_OK):
        raise Die(2, "pi not executable at %s" % pi_bin)

    model = os.environ.get("PI_MODEL") or DEFAULT_MODEL
    hermes_env = os.environ.get("HERMES_ENV") or DEFAULT_HERMES_ENV
    key_ref = os.environ.get("PI_KEY_OP_REF") or DEFAULT_KEY_REF
    timeout_text = os.environ.get("PI_TIMEOUT") or DEFAULT_TIMEOUT
    tools_env = os.environ.get("PI_TOOLS") or ""
    require_edits = os.environ.get("PI_REQUIRE_EDITS") == "1"

    if task_src == "-":
        raw = sys.stdin.buffer.read()
    else:
        if not os.path.isfile(task_src):
            raise Die(2, "no such task file: %s" % task_src)
        try:
            with open(task_src, "rb") as fh:
                raw = fh.read()
        except OSError:
            raise Die(2, "no such task file: %s" % task_src)
    task = task_text(raw)
    if not has_nonspace(task):
        raise Die(2, "empty task")

    # Session continuity: every run gets a session id so the trace extension can capture it.
    # resume reuses an id; persist mints one; ephemeral keeps --no-session.
    session_mode = os.environ.get("PI_SESSION_MODE") or "persist"
    requested_session = ""
    if session_mode == "resume":
        requested_session = os.environ.get("PI_SESSION_ID") or ""
        if not requested_session:
            raise Die(2, "PI_SESSION_MODE=resume needs PI_SESSION_ID")
    elif session_mode == "persist":
        requested_session = str(uuid.uuid4())
    elif session_mode in ("ephemeral", ""):
        session_mode = "ephemeral"
    else:
        raise Die(2, "PI_SESSION_MODE must be resume, persist, or ephemeral (got: %s)" % session_mode)

    # PI_REQUIRE_EDITS measures change through git, so a project that is not a work tree cannot
    # honour it. Refuse before pi is invoked: a gate that fails a correct artifact is worse than
    # no gate, and the refusal must not cost a model call.
    vcs = "git" if is_git_work_tree(project) else "none"
    if require_edits and vcs != "git":
        raise Die(2, "PI_REQUIRE_EDITS=1 requires a git work tree, and %s is not one (git "
                     "rev-parse --is-inside-work-tree did not report true); unset "
                     "PI_REQUIRE_EDITS to run here" % project)

    stamp = "%s-%d" % (time.strftime("%Y%m%d-%H%M%S", time.gmtime()), os.getpid())
    logdir = os.path.join(project, "logs")
    jsonl = os.path.join(logdir, "pi-%s.jsonl" % stamp)
    statusfile = os.path.join(logdir, "pi-%s.status.json" % stamp)
    out = os.path.join(logdir, "pi-%s.out" % stamp)
    diag = os.path.join(logdir, "pi-%s.diag" % stamp)
    runjson = os.path.join(logdir, "pi-%s.run.json" % stamp)

    # Compose pi's argv once, so --dry-run shows exactly what a real run executes.
    pi_args = ["-p", task, "--mode", "json", "--model", model]
    if tools_env:
        pi_args += ["--tools", tools_env]
    if session_mode in ("resume", "persist"):
        pi_args += ["--session-id", requested_session]
    else:
        pi_args += ["--no-session"]

    if dry:
        sys.stdout.write("dry-run: nothing written\n")
        sys.stdout.write("model=%s\n" % model)
        sys.stdout.write("cwd=%s\n" % project)
        sys.stdout.write("session=%s%s\n" % (
            session_mode, " (%s)" % requested_session if requested_session else ""))
        sys.stdout.write("tools=%s\n" % (tools_env or "<pi default>"))
        sys.stdout.write("vcs=%s\n" % vcs)
        sys.stdout.write("logdir=%s\n" % logdir)
        sys.stdout.write("pi-jsonl=%s\n" % jsonl)
        sys.stdout.write("pi-status=%s\n" % statusfile)
        sys.stdout.write("pi-out=%s\n" % out)
        sys.stdout.write("pi-diag=%s\n" % diag)
        sys.stdout.write("run-record=%s\n" % runjson)
        sys.stdout.write("cmd:")
        sys.stdout.write("".join(" " + shell_quote(a) for a in [pi_bin] + pi_args))
        sys.stdout.write("\n--- task (%d chars) ---\n%s\n" % (len(task), task))
        sys.stdout.flush()
        return 0

    try:
        os.makedirs(logdir, exist_ok=True)
    except OSError as exc:
        raise Die(6, "could not create %s: %s" % (logdir, exc))

    # The DeepSeek key lives in 1Password, and the launch environment wins when it is already
    # exported. Only a DeepSeek-routed model needs it: the OpenCode route authenticates through
    # pi's own store at $HOME/.pi/agent/auth.json, so defaulting to it must not drag a revoked
    # DeepSeek credential into the child's environment.
    if model.split("/", 1)[0] == "deepseek" and not os.environ.get("DEEPSEEK_API_KEY"):
        if not os.environ.get("OP_SERVICE_ACCOUNT_TOKEN"):
            token = read_op_token(hermes_env)
            if token:
                os.environ["OP_SERVICE_ACCOUNT_TOKEN"] = token
        if not os.environ.get("OP_SERVICE_ACCOUNT_TOKEN"):
            raise Die(3, "no 1Password service account token in %s" % hermes_env)
        try:
            op_proc = subprocess.run(["op", "read", key_ref], stdout=subprocess.PIPE,
                                     stderr=subprocess.DEVNULL)
        except OSError:
            op_proc = None
        if op_proc is None or op_proc.returncode != 0:
            raise Die(3, "op read failed for %s" % key_ref)
        key = op_proc.stdout.decode("utf-8", "surrogateescape").rstrip("\n")
        if not key:
            raise Die(3, "1Password returned an empty key")
        os.environ["DEEPSEEK_API_KEY"] = key

    # mkdir is the lock: atomic, and it fails for anyone who is not the first.
    lock = os.path.join(project, ".pi-run.lock")
    try:
        os.mkdir(lock)
    except OSError:
        raise Die(4, "another run holds %s (rmdir it if stale)" % lock)

    try:
        return _run_locked(project=project, prog=prog, pi_bin=pi_bin, pi_args=pi_args,
                           model=model, session_mode=session_mode,
                           requested_session=requested_session, timeout_text=timeout_text,
                           require_edits=require_edits, vcs=vcs, stamp=stamp,
                           jsonl=jsonl, statusfile=statusfile, out=out, diag=diag,
                           runjson=runjson, lock=lock)
    finally:
        # cleanup(): the lock is only ours to remove, and rmdir refuses a non-empty dir anyway.
        try:
            os.rmdir(lock)
        except OSError:
            pass


def read_op_token(hermes_env):
    prefix = "OP_SERVICE_ACCOUNT_TOKEN="
    try:
        with open(hermes_env, "r", encoding="utf-8", errors="surrogateescape") as fh:
            for line in fh:
                if line.startswith(prefix):
                    return line[len(prefix):].rstrip("\n")
    except OSError:
        return ""
    return ""


def _run_locked(**cfg):
    """Everything after the lock: spawn, fold, measure, record, decide."""
    prog = cfg["prog"]
    project = cfg["project"]
    jsonl, statusfile, out = cfg["jsonl"], cfg["statusfile"], cfg["out"]
    diag, runjson = cfg["diag"], cfg["runjson"]
    timeout_text = cfg["timeout_text"]
    require_edits = cfg["require_edits"]

    try:
        timeout_int = int(timeout_text)
    except (TypeError, ValueError):
        timeout_int = None
    if timeout_int is not None and timeout_int <= 0:
        timeout_int = None   # bash: `[ "$RUN_TIMEOUT" -gt 0 ]` failing means no deadline at all

    tmpdir = tempfile.mkdtemp(prefix="pi-run-v5.")
    started_iso = iso(time.time())
    start_epoch = time.time()
    with open(diag, "w", encoding="utf-8") as fh:
        fh.write("%s %s model=%s cwd=%s session=%s%s tools=%s timeout=%ss\n" % (
            prog, cfg["stamp"], cfg["model"], project, cfg["session_mode"],
            " (%s)" % cfg["requested_session"] if cfg["requested_session"] else "",
            os.environ.get("PI_TOOLS") or "<pi default>", timeout_text))

    reader = None
    proc = None
    pgid = 0
    victims = []
    status = 0
    reader_rc = ""
    timed_out = False
    signals = Signals()
    signals.install()
    try:
        diag_fh = open(diag, "ab")
        try:
            # cwd=project is bash's `cd "$project"`: pi's tools resolve relative paths
            # against the project, and a run that edits the harness dir instead is a silent
            # PI_REQUIRE_EDITS false positive.
            proc = subprocess.Popen([cfg["pi_bin"]] + cfg["pi_args"],
                                    stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                    stderr=diag_fh, cwd=project, start_new_session=True)
        except OSError as exc:
            diag_note(diag, "%s: could not start %s: %s\n" % (prog, cfg["pi_bin"], exc))
            proc = None
        finally:
            diag_fh.close()

        if proc is None:
            status = 127
            # No stream at all: the reader still owns the (empty) jsonl and status file.
            reader = StreamReader(jsonl, statusfile, cfg["model"], cfg["session_mode"],
                                  started_iso, start_epoch)
            try:
                reader.start()
            except OSError:
                reader_rc = "1"
        else:
            try:
                pgid = os.getpgid(proc.pid)
            except OSError:
                pgid = proc.pid
            deadline = None if timeout_int is None else start_epoch + timeout_int
            reader = StreamReader(jsonl, statusfile, cfg["model"], cfg["session_mode"],
                                  started_iso, start_epoch)
            try:
                reader.start()
            except OSError:
                reader_rc = "1"

            fd = proc.stdout.fileno()
            interrupted = 0
            while True:
                if signals.caught:
                    interrupted = signals.caught
                    break
                if deadline is not None and time.time() >= deadline:
                    timed_out = True
                    break
                try:
                    ready = select.select([fd], [], [], 0.2)[0]
                except OSError:
                    break
                if not ready:
                    if proc.poll() is not None:
                        # pi is gone: take whatever is still in the pipe, then stop.
                        reader_rc = drain(reader, fd, reader_rc, diag, prog)
                        break
                    try:
                        reader.heartbeat()
                    except (OSError, ValueError) as exc:
                        reader_rc = "1"
                        diag_note(diag, "%s: reader status write failed: %s\n" % (prog, exc))
                    continue
                try:
                    chunk = os.read(fd, 65536)
                except OSError:
                    chunk = b""
                if not chunk:
                    break
                try:
                    reader.feed(chunk)
                except (OSError, ValueError) as exc:
                    reader_rc = "1"
                    diag_note(diag, "%s: reader write failed: %s\n" % (prog, exc))
                    # keep pi from dying on SIGPIPE
                    reader_rc = drain(reader, fd, reader_rc, diag, prog)

            if interrupted or timed_out:
                victims = descendants(pgid)
                if timed_out:
                    diag_note(diag, "%s: timeout after %ss, killing process group %s and %d "
                                    "descendant(s)\n" % (prog, timeout_text, pgid, len(victims)))
                else:
                    diag_note(diag, "%s: signal %d, killing process group %s and %d "
                                    "descendant(s)\n" % (prog, interrupted, pgid, len(victims)))
                kill_tree(signal.SIGTERM, pgid, victims)
                grace_end = time.time() + 5.0
                while time.time() < grace_end:
                    busy = alive(proc.pid) if proc.poll() is None else False
                    if not busy:
                        busy = any(alive(v) for v in victims)
                    if not busy:
                        break
                    time.sleep(0.1)
                kill_tree(signal.SIGKILL, pgid, victims)
                reader_rc = drain(reader, fd, reader_rc, diag, prog)

            status = 124 if timed_out else wait_status(proc)
            pgid = 0
            victims = []

        if reader is not None:
            try:
                reader.finish()
            except (OSError, ValueError) as exc:
                reader_rc = "1"
                diag_note(diag, "%s: reader could not finalise %s: %s\n" % (prog, statusfile, exc))
    finally:
        if pgid:
            leftovers = descendants(pgid)
            kill_tree(signal.SIGTERM, pgid, leftovers)
            time.sleep(0.2)
            kill_tree(signal.SIGKILL, pgid, leftovers)
        signals.restore()
        shutil.rmtree(tmpdir, ignore_errors=True)

    end_epoch = time.time()
    changed, git_ok = measure_changes(project, diag, prog)

    # ---- record: .out, run.json, the counts the gate chain reads, the status file's counters
    try:
        st = read_stream(jsonl)
        text = st.last_text or ""
        with open(out, "w", encoding="utf-8") as fh:
            if text:
                fh.write(text if text.endswith("\n") else text + "\n")

        verdict_code = verdict(st)
        seconds = round(end_epoch - start_epoch, 3)
        model_name = st.model_name(cfg["model"])
        # Tool-level edits miss bash-driven ones, so the two are reported separately and
        # summarised here rather than letting an empty edited_paths read as "nothing changed".
        evidence = "git" if changed else ("tool-edits" if st.edited else "none")
        record = {
            "model": model_name,
            "cwd": project,
            "vcs": cfg["vcs"],
            "session_id": st.session_id,
            "session_mode": cfg["session_mode"],
            "started": iso(start_epoch),
            "ended": iso(end_epoch),
            "seconds": seconds,
            "exit": status,
            "turns": st.turns,
            "aborted": st.aborted,
            "stop_reason": st.stop_reason,
            "verdict": verdict_code,
            "tools": st.tools,
            "edited_paths": st.edited,
            "usage": st.usage,
            "cost": round(st.cost, 8),
            "changed_paths": changed,
            "change_evidence": evidence,
        }
        with open(runjson, "w", encoding="utf-8") as fh:
            json.dump(record, fh, indent=2, sort_keys=False)
            fh.write("\n")

        doc = read_json_file(statusfile)
        if doc is not None:
            doc.update({
                "model": model_name,
                "session_id": st.session_id,
                "turns": st.turns,
                "tools": st.tools,
                "last_tool": st.last_tool,
                "last_tool_ok": st.last_tool_ok,
                "usage": st.usage,
                "last_text": (st.last_text or "")[-STATUS_TEXT_CHARS:],
                "aborted": st.aborted,
                "stop_reason": st.stop_reason,
                "updated": iso(time.time()),
            })
            doc["elapsed_s"] = seconds
            write_json_atomic(statusfile, doc)

        sys.stdout.write(summary_line(st, len(text), changed=len(changed), evidence=evidence,
                                      mode=cfg["session_mode"], vcs=cfg["vcs"]) + "\n")
        sys.stdout.write("exit=%s\nstatus=%s\nout=%s\ndiag=%s\njsonl=%s\nrun=%s\n" % (
            status, statusfile, out, diag, jsonl, runjson))
        sys.stdout.flush()
        text_chars = len(text.encode("utf-8"))
    except Exception as exc:   # the record step must fail as exit 6, not as a traceback
        finalise(statusfile, 6)
        diag_note(diag, "%s: could not build run record: %s\n" % (prog, exc))
        raise Die(6, "could not build run record; see %s" % diag)

    final, msg = gate_chain(
        status=status, verdict_code=verdict_code, was_aborted=st.aborted,
        stop_reason=st.stop_reason or "-", reader_rc=reader_rc, text_chars=text_chars,
        changed_count=len(changed), require_edits=require_edits, git_ok=git_ok,
        timeout_text=timeout_text, project=project, out=out, jsonl=jsonl, diag=diag)

    if not finalise(statusfile, final):
        diag_note(diag, "%s: could not finalise %s\n" % (prog, statusfile))

    refresh_trace_dashboard(diag, prog)

    if final != 0:
        raise Die(final, msg)

    sys.stdout.write("changed=%d\n" % len(changed))
    sys.stdout.flush()
    return 0


def refresh_trace_dashboard(diag, prog):
    """Regenerate the pi-trace dashboard if the extension is installed; never fail the run."""
    home = os.environ.get("HOME") or ""
    renderer = os.path.join(home, ".pi", "agent", "npm", "node_modules",
                            "pi-trace-extension", "extensions", "trace", "trace_to_html.py")
    if not os.path.isfile(renderer):
        return
    try:
        subprocess.run([sys.executable, renderer, "--dashboard"],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                       timeout=30, check=False)
    except (OSError, subprocess.SubprocessError) as exc:
        diag_note(diag, "%s: dashboard refresh failed: %s\n" % (prog, exc))


def drain(reader, fd, reader_rc, diag, prog):
    """Read what is still buffered in the pipe (bounded), folding it into the stream."""
    end = time.time() + 2.0
    while time.time() < end:
        try:
            ready = select.select([fd], [], [], 0.05)[0]
        except OSError:
            return reader_rc
        if not ready:
            continue
        try:
            chunk = os.read(fd, 65536)
        except OSError:
            return reader_rc
        if not chunk:
            return reader_rc
        if reader_rc in ("", "0"):
            try:
                reader.feed(chunk)
            except (OSError, ValueError) as exc:
                reader_rc = "1"
                diag_note(diag, "%s: reader write failed: %s\n" % (prog, exc))
    return reader_rc


def finalise(statusfile, exit_code):
    """phase done/failed plus the final code, so a watcher sees the verdict, not pi's status."""
    doc = read_json_file(statusfile) or {}
    doc["phase"] = "done" if exit_code == 0 else "failed"
    doc["exit"] = exit_code
    doc["updated"] = iso(time.time())
    try:
        write_json_atomic(statusfile, doc)
    except OSError:
        return False
    return True


# ---------------------------------------------------------------------------
# CLI


USAGE_RUN = "usage: %s run <project-dir> <task-file|-> [--dry-run]"


def dispatch(argv, prog):
    if not argv:
        raise Die(2, USAGE_RUN % prog)

    # Subcommands come before the run contract. A first argument of exactly `status` or `parse`
    # is always read as a subcommand, so a project directory cannot be named either of those.
    if argv[0] == "status":
        if len(argv) < 2:
            raise Die(2, "usage: %s status <project-dir>" % prog)
        return cmd_status(argv[1])
    if argv[0] == "parse":
        if len(argv) < 2:
            raise Die(2, "usage: %s parse <jsonl-file>" % prog)
        return cmd_parse(argv[1])

    if argv[0] == "run" and len(argv) >= 3:
        rest = argv[1:]
    else:
        # Legacy positional form: pi-run <project-dir> <task-file> [--dry-run]
        if len(argv) < 2:
            raise Die(2, USAGE_RUN % prog)
        rest = argv
    project, task_src = rest[0], rest[1]
    # bash read only $3 and ignored anything after it; preserved as-is.
    dry = len(rest) >= 3 and rest[2] == "--dry-run"
    return cmd_run(project, task_src, dry, prog)


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    prog = os.path.basename(sys.argv[0]) or "pi-run"
    try:
        return dispatch(argv, prog)
    except Die as exc:
        sys.stdout.flush()
        sys.stderr.write("%s: %s\n" % (prog, exc.message))
        sys.stderr.flush()
        return exc.code
    except KeyboardInterrupt:
        return 6
    except BrokenPipeError:
        return 6


if __name__ == "__main__":
    sys.exit(main())
