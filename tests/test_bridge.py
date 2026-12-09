"""Execution, duplicates, leases, cap, timeout, budget and the sweep."""

import json
import os
import subprocess
import sys
import time

import support
from support import job, make_bridge, receipt_of, receipts, run, settle, wait_until


def send(bridge, doc):
    return run(bridge.handle_message("pi/jobs", json.dumps(doc).encode()))


def test_duplicate_while_running_is_claimed_once(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path, env_extra={"STUB_SLEEP": "0.6"})
    doc = job()
    send(bridge, doc)
    assert run(wait_until(lambda: bridge.spawn_count == 1))
    send(bridge, doc)  # duplicate arrives while the stub sleeps
    states = [r["state"] for r in receipts(client, doc["job_id"])]
    assert states == ["claimed", "claimed"]
    run(settle(bridge))
    assert bridge.spawn_count == 1
    assert receipt_of(client, doc["job_id"])["state"] == "ok"


def test_terminal_receipt_waits_for_run_record_and_matches_it(tmp_path):
    """No terminal receipt while the engine runs, and the receipt is the run record's."""
    bridge, client, work, _state = make_bridge(tmp_path, env_extra={"STUB_SLEEP": "2"})
    doc = job()
    started = time.monotonic()
    send(bridge, doc)
    assert run(wait_until(lambda: bridge.spawn_count == 1))
    time.sleep(1.0)
    early = [r for r in receipts(client, doc["job_id"]) if r["state"] != "claimed"]
    assert early == [], "a terminal receipt was published before the engine exited"

    run(settle(bridge, timeout=10.0))
    assert time.monotonic() - started >= 1.9
    terminal = [r for r in receipts(client, doc["job_id"]) if r["state"] != "claimed"]
    assert len(terminal) == 1
    assert terminal[0]["state"] == "ok", terminal[0]
    run_path = next((work / "proj" / "logs").glob("*.run.json"))
    record = json.loads(run_path.read_text(encoding="utf-8"))
    assert terminal[0]["exit"] == record["exit"]
    assert terminal[0]["stop_reason"] == record["stop_reason"]
    assert abs(terminal[0]["seconds"] - record["seconds"]) <= 0.5


def test_gate_failure_keeps_error_state_with_record_exit(tmp_path):
    """The wrapper's gate exit decides state; the record only supplies receipt data."""
    bridge, client, work, _state = make_bridge(
        tmp_path, env_extra={"STUB_MODE": "no_changes"})
    doc = job()
    send(bridge, doc)
    run(settle(bridge))
    terminal = [r for r in receipts(client, doc["job_id"]) if r["state"] != "claimed"]
    assert len(terminal) == 1
    receipt = terminal[0]
    assert (receipt["state"], receipt["reason"]) == ("error", "no_changes")
    run_path = next((work / "proj" / "logs").glob("*.run.json"))
    record = json.loads(run_path.read_text(encoding="utf-8"))
    assert record["exit"] == 0
    assert receipt["exit"] == record["exit"]


def test_duplicate_after_completion_replays_stored_receipt(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path)
    doc = job()
    send(bridge, doc)
    run(settle(bridge))
    stored = client.payloads(support.bridge_mod.RESULT_PREFIX + doc["job_id"])[-1]
    assert json.loads(stored)["state"] == "ok"
    send(bridge, doc)
    assert client.payloads(support.bridge_mod.RESULT_PREFIX + doc["job_id"])[-1] == stored
    assert bridge.spawn_count == 1


def test_lease_expiry_requeues_then_runs(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path)
    doc = job()
    bridge.ledger.insert_queued(doc["job_id"], doc, str(tmp_path / "work" / "proj"))
    bridge.ledger._db().execute(
        "UPDATE jobs SET state = 'running', attempts = 0, claimed_at = ?, "
        "lease_expires_at = ?, message = ? WHERE job_id = ?",
        (time.time() - 100, time.time() - 1,
         json.dumps({"job": doc, "pid": 0}), doc["job_id"]))

    run(bridge.reconcile_once())
    assert bridge.ledger.get(doc["job_id"])["state"] == "queued"
    run(bridge.drain_queued())
    run(settle(bridge))
    row = bridge.ledger.get(doc["job_id"])
    assert row["state"] == "ok"
    assert row["attempts"] == 1
    assert bridge.spawn_count == 1


def test_lease_expiry_at_max_attempts_is_dead(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path, max_attempts=3)
    doc = job()
    bridge.ledger.insert_queued(doc["job_id"], doc, str(tmp_path / "work" / "proj"))
    bridge.ledger._db().execute(
        "UPDATE jobs SET state = 'running', attempts = 3, claimed_at = ?, "
        "lease_expires_at = ?, message = ? WHERE job_id = ?",
        (time.time() - 100, time.time() - 1,
         json.dumps({"job": doc, "pid": 0}), doc["job_id"]))

    run(bridge.reconcile_once())
    row = bridge.ledger.get(doc["job_id"])
    assert row["state"] == "dead"
    receipt = receipt_of(client, doc["job_id"])
    assert (receipt["state"], receipt["reason"]) == ("error", "abandoned")
    assert bridge.spawn_count == 0


def test_cap_kill_books_real_cost(tmp_path):
    bridge, client, _work, _state = make_bridge(
        tmp_path, env_extra={"STUB_MODE": "cap", "STUB_PEAK_COST": "1.5",
                             "STUB_COST": "1.7"})
    doc = job(max_cost_usd=1.0)
    send(bridge, doc)
    run(settle(bridge))
    receipt = receipt_of(client, doc["job_id"])
    assert receipt["state"] == "error"
    assert receipt["reason"] == "cap_killed"
    assert receipt["cost_usd"] == 1.7
    spend = bridge.ledger.spend_today()
    assert spend["spent_usd"] == 1.7
    assert spend["reserved_usd"] == 0.0
    assert bridge.action_count("cap_killed") == 1


def test_timeout_kill(tmp_path):
    bridge, client, _work, _state = make_bridge(
        tmp_path, env_extra={"STUB_MODE": "timeout"})
    doc = job(timeout_s=1)
    send(bridge, doc)
    run(settle(bridge))
    receipt = receipt_of(client, doc["job_id"])
    assert (receipt["state"], receipt["reason"]) == ("error", "timeout_killed")
    assert bridge.action_count("timeout_killed") == 1


def test_never_settling_stub_hits_deadline_not_a_hang(tmp_path):
    bridge, client, _work, _state = make_bridge(
        tmp_path, env_extra={"STUB_MODE": "never"})
    doc = job(timeout_s=1)
    started = time.monotonic()
    send(bridge, doc)
    run(settle(bridge, timeout=10.0))
    elapsed = time.monotonic() - started
    assert elapsed < 5.0
    receipt = receipt_of(client, doc["job_id"])
    assert receipt["reason"] == "timeout_killed"


def test_daily_budget_refuses_second_job(tmp_path):
    bridge, client, _work, _state = make_bridge(
        tmp_path, daily_budget_usd=1.0, env_extra={"STUB_COST": "0.8"})
    first = job(max_cost_usd=1.0)
    send(bridge, first)
    run(settle(bridge))
    assert receipt_of(client, first["job_id"])["state"] == "ok"

    second = job(max_cost_usd=1.0)
    send(bridge, second)
    receipt = receipt_of(client, second["job_id"])
    assert (receipt["state"], receipt["reason"]) == ("error", "budget_refused")
    row = bridge.ledger.get(second["job_id"])
    assert (row["state"], row["reason"]) == ("error", "budget_refused")
    assert bridge.spawn_count == 1


def test_stale_lock_is_swept_and_fresh_is_kept(tmp_path):
    """A SIGKILL leaves the wrapper's lock behind and every later job exits 4.

    The lock carries no owner, so age against the job's own limit is the only evidence:
    old enough means abandoned, younger means a child of ours is still inside it.
    """
    bridge, _client, work, _state = make_bridge(tmp_path)
    project = work / "proj"
    project.mkdir(exist_ok=True)
    lock = project / ".pi-run.lock"
    lock.mkdir(exist_ok=True)
    old = time.time() - 5000
    os.utime(lock, (old, old))
    bridge._sweep_stale_lock(str(project), {"job_id": "j1", "timeout_s": 900})
    assert not lock.exists(), "an abandoned lock must be removed"
    lock.mkdir()
    bridge._sweep_stale_lock(str(project), {"job_id": "j2", "timeout_s": 900})
    assert lock.exists(), "a lock younger than the job limit must be left alone"
    assert [a[0] for a in bridge.actions].count("lock_swept") == 1


def test_sweep_refuses_to_walk_from_pid1(tmp_path):
    """A pid-1-rooted walk from a process that is not init would kill its neighbours.

    This is the guard that stopped the suite from taking the container down: under pytest
    os.getpid() is not 1, so the production default (sweep_root=1) must refuse.
    """
    bridge, _client, _work, _state = make_bridge(tmp_path)
    victims = bridge.sweep(root_pid=1)
    assert victims == []
    refused = [a for a in bridge.actions if a[0] == "sweep_refused"]
    assert refused and refused[-1][2]["reason"] == "not_pid1"


def _cmdline(pid):
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as fh:
            return fh.read()
    except OSError:
        return b""


def _stub_tree(bridge, job_id):
    """Every process under a live job's wrapper: the wrapper, its worker, and their tools."""
    pid = bridge.live.get(job_id)
    return {pid, *bridge.descendants(pid)} if pid else set()


def test_sweep_spares_a_live_job_whose_worker_runs_in_its_own_session(tmp_path):
    """pi-run starts pi with start_new_session, so the job's work is in a second group.

    The sweep shielded the wrapper pid and the wrapper's group, and pi's group was neither,
    so a sweep triggered by a finishing sibling SIGKILLed a live job: exit 137, reason
    pi_exit, 353 s into one run and 4 s into another.
    """
    bridge, client, _work, _state = make_bridge(
        tmp_path, env_extra={"STUB_MODE": "nested", "STUB_SLEEP": "1.0"})
    doc = job(timeout_s=30)
    send(bridge, doc)
    assert run(wait_until(lambda: len(_stub_tree(bridge, doc["job_id"])) > 1))
    tree = _stub_tree(bridge, doc["job_id"])
    wrapper = bridge.live[doc["job_id"]]
    worker = sorted(tree - {wrapper})
    assert worker, "the stub must start its worker in a session of its own"
    assert os.getpgid(worker[0]) != os.getpgid(wrapper), (
        "the fixture must put the worker in a group the wrapper's pid does not name")

    bridge.sweep_filter = lambda pid: pid in tree
    assert bridge.sweep(root_pid=os.getpid()) == []
    assert all(bridge.pid_alive(pid) for pid in worker), "the sweep killed a live job"

    run(settle(bridge))
    receipt = receipt_of(client, doc["job_id"])
    assert (receipt["state"], receipt["reason"]) == ("ok", None), receipt


def test_two_jobs_published_back_to_back_both_finish_ok(tmp_path):
    """The first job to finish sweeps; the second is a live job and must survive it.

    Two jobs at once is a supported shape, and the sweep is what made it look unsupported.
    """
    bridge, client, _work, _state = make_bridge(tmp_path, env_extra={"STUB_MODE": "nested"})
    # In production the bridge is pid 1 and its walk reaches the whole container; here the
    # same walk is rooted at the test process, narrowed to the stubs so nothing else under
    # pytest is a candidate.
    bridge.sweep_root = os.getpid()
    bridge.sweep_filter = lambda pid: b"stubs/pi_run.py" in _cmdline(pid)
    slow = job(task="take your time sleep=1.2")
    fast = job(task="be quick sleep=0.1")
    send(bridge, slow)
    assert run(wait_until(lambda: bridge.spawn_count == 1))
    send(bridge, fast)
    run(settle(bridge, timeout=15.0))

    assert bridge.spawn_count == 2
    assert bridge.action_count("reaped") >= 1, "the fast job must have swept"
    for doc in (slow, fast):
        receipt = receipt_of(client, doc["job_id"])
        assert (receipt["state"], receipt["reason"]) == ("ok", None), receipt


def test_sweep_reaps_a_live_descendant(tmp_path):
    """Rooted at a pid the test owns, the sweep kills what is under it and nothing else."""
    # Own session, like a real orphan: the sweep protects the bridge's own group.
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"],
                             start_new_session=True)
    try:
        bridge, _client, _work, _state = make_bridge(tmp_path)
        bridge.sweep_filter = lambda pid: pid == child.pid
        victims = bridge.sweep(root_pid=os.getpid())
        assert child.pid in victims
        assert run(wait_until(lambda: child.poll() is not None))
        reaped = [a for a in bridge.actions if a[0] == "reaped"]
        assert reaped and reaped[-1][2]["count"] >= 1
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
