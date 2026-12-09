#!/usr/bin/env python3
"""Stub pi-run for the offline suite: writes a status file, sleeps, exits on SIGTERM.

Modes (STUB_MODE):
  ok       write status, sleep STUB_SLEEP, write run record, exit 0
  cap      write a status whose cost is over the cap, sleep; finalise on SIGTERM
  timeout  write status, sleep; finalise on SIGTERM
  never    ignore SIGTERM, sleep forever (the bridge must escalate to SIGKILL)
  fork     double-fork a detached grandchild, record its pid, exit 0
  nested   run the work in a session of its own and wait for it, like pi-run does
  no_changes  write a normal clean run record and exit 8, like pi-run's gate chain

A task file containing ``sleep=<seconds>`` overrides STUB_SLEEP for that job, so one job
can outlive a sibling that finishes and sweeps.
"""

import json
import os
import re
import signal
import sys
import time

MODE = os.environ.get("STUB_MODE", "ok")
SLEEP = float(os.environ.get("STUB_SLEEP", "0.05"))
COST = float(os.environ.get("STUB_COST", "0.0"))
PEAK = float(os.environ.get("STUB_PEAK_COST", "0.0"))


def _argv():
    argv = sys.argv[1:]
    if argv and argv[0] == "run":
        argv = argv[1:]
    return argv


ARGV = _argv()
PROJECT = os.path.abspath(ARGV[0])


def _job_sleep():
    if len(ARGV) < 2:
        return SLEEP
    try:
        with open(ARGV[1], encoding="utf-8") as fh:
            match = re.search(r"sleep=([0-9.]+)", fh.read())
    except OSError:
        return SLEEP
    return float(match.group(1)) if match else SLEEP


SLEEP = _job_sleep()
LOGDIR = os.path.join(PROJECT, "logs")
os.makedirs(LOGDIR, exist_ok=True)
STAMP = f"{time.strftime('%Y%m%d-%H%M%S', time.gmtime())}-{os.getpid()}"
STATUS = os.path.join(LOGDIR, f"pi-{STAMP}.status.json")
RUN = os.path.join(LOGDIR, f"pi-{STAMP}.run.json")
STARTED = time.time()


def write_json(path, doc):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(doc, fh)
        fh.write("\n")
    os.replace(tmp, path)


def write_status(cost):
    write_json(STATUS, {
        "phase": "running", "model": "stub/model", "session_id": "stub",
        "session_mode": "persist", "started": STARTED, "updated": time.time(),
        "elapsed_s": round(time.time() - STARTED, 1), "turns": 1,
        "tools": {"read": 1}, "last_tool": "read", "last_tool_ok": True,
        "usage": {"input": 100, "output": 20, "totalTokens": 120},
        "last_text": "", "aborted": False, "stop_reason": None, "exit": None,
        "cost": cost,
    })


def write_run(cost, exit_code):
    write_json(RUN, {
        "model": "stub/model", "cwd": PROJECT, "vcs": "none", "session_id": "stub",
        "session_mode": "persist", "started": STARTED, "ended": time.time(),
        "seconds": round(time.time() - STARTED, 3), "exit": exit_code,
        "turns": 1, "aborted": False, "stop_reason": "stop", "verdict": 0,
        "tools": {"read": 1}, "edited_paths": [], "usage": {
            "input": 100, "output": 20, "cacheRead": 0, "cacheWrite": 0,
            "reasoning": 0, "totalTokens": 120},
        "cost": cost, "changed_paths": [], "change_evidence": "none",
    })


def on_term(signum, frame):
    write_status(COST if MODE != "cap" else COST)
    write_run(COST, 143)
    sys.exit(143)


if MODE == "never":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
else:
    signal.signal(signal.SIGTERM, on_term)

write_status(PEAK if MODE == "cap" else 0.0)

if MODE == "fork":
    first = os.fork()
    if first == 0:
        os.setsid()
        second = os.fork()
        if second > 0:
            os._exit(0)
        pidfile = os.environ.get("STUB_PIDFILE", "")
        if pidfile:
            with open(pidfile, "w", encoding="utf-8") as fh:
                fh.write(str(os.getpid()))
        time.sleep(30)
        os._exit(0)
    os.waitpid(first, 0)
    pidfile = os.environ.get("STUB_PIDFILE", "")
    for _ in range(200):
        seen = ""
        if pidfile and os.path.exists(pidfile):
            with open(pidfile, encoding="utf-8") as fh:
                seen = fh.read().strip()
        if seen:
            break
        time.sleep(0.005)
    write_run(0.0, 0)
    sys.exit(0)

if MODE == "nested":
    # pi-run starts pi with start_new_session=True, so the worker and its tools live in a
    # process group the wrapper's pid says nothing about. The wrapper waits for it and
    # carries its exit code, which is what the real wrapper does with the real pi.
    kid = os.fork()
    if kid == 0:
        os.setsid()
        write_status(0.0)
        time.sleep(SLEEP)
        write_status(COST)
        write_run(COST, 0)
        os._exit(0)
    _pid, status = os.waitpid(kid, 0)
    sys.exit(os.waitstatus_to_exitcode(status))

if MODE == "never":
    # SIGTERM is ignored above: only SIGKILL ends this run.
    time.sleep(30)
    sys.exit(0)

if MODE == "cap":
    time.sleep(30)
    sys.exit(143)

if MODE == "timeout":
    time.sleep(30)
    sys.exit(143)

time.sleep(SLEEP)
write_status(COST)
write_run(COST, 0)
sys.exit(8 if MODE == "no_changes" else 0)
