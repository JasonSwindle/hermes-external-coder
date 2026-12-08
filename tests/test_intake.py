"""One test per validation row, plus budget and attempts."""

import json
import uuid

import support
from support import job, make_bridge, receipt_of, run


def send(bridge, doc):
    if isinstance(doc, (dict, list)):
        payload = json.dumps(doc).encode()
    elif isinstance(doc, str):
        payload = doc.encode()
    else:
        payload = doc
    return run(bridge.handle_message("pi/jobs", payload))


def test_bad_json(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path)
    send(bridge, b"{not json")
    receipt = json.loads(client.payloads("pi/results/invalid")[-1])
    assert (receipt["state"], receipt["reason"]) == ("error", "bad_json")


def test_bad_json_array(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path)
    send(bridge, "[1,2,3]")
    receipt = json.loads(client.payloads("pi/results/invalid")[-1])
    assert receipt["reason"] == "bad_json"


def test_bad_version(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path)
    doc = job(v=2)
    send(bridge, doc)
    assert receipt_of(client, doc["job_id"])["reason"] == "bad_version"


def test_bad_job_id(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path)
    doc = job(job_id="not-a-uuid")
    send(bridge, doc)
    assert receipt_of(client, doc["job_id"])["reason"] == "bad_job_id"


def test_bad_project_missing_dir(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path)
    doc = job(project="absent")
    send(bridge, doc)
    assert receipt_of(client, doc["job_id"])["reason"] == "bad_project"


def test_nested_project_is_accepted(tmp_path):
    """Card workspaces are nested, so one or two segments must address them.

    kanban/workspaces/t_xxxx is how every scratch-kind card is laid out on the board; a
    flat-only name made those cards unaddressable from the container.
    """
    bridge, client, work, _state = make_bridge(tmp_path)
    nested = work / "kanban" / "workspaces" / "t_probe1"
    nested.mkdir(parents=True)
    doc = job(project="kanban/workspaces/t_probe1")
    send(bridge, doc)
    receipt = receipt_of(client, doc["job_id"])
    assert receipt["reason"] != "bad_project", receipt


def test_nested_project_escape_is_refused(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path)
    for name in ("kanban/../..", "kanban/workspaces/../../etc", "/etc/passwd"):
        doc = job(project=name)
        send(bridge, doc)
        assert receipt_of(client, doc["job_id"])["reason"] == "bad_project", name


def test_bad_project_traversal(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path)
    doc = job(project="../proj")
    send(bridge, doc)
    assert receipt_of(client, doc["job_id"])["reason"] == "bad_project"


def test_bad_task_empty(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path)
    doc = job(task="   ")
    send(bridge, doc)
    assert receipt_of(client, doc["job_id"])["reason"] == "bad_task"


def test_bad_task_escape(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path)
    doc = job(task="@../../etc/passwd")
    send(bridge, doc)
    assert receipt_of(client, doc["job_id"])["reason"] == "bad_task"


def test_bad_timeout(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path)
    doc = job(timeout_s=0)
    send(bridge, doc)
    assert receipt_of(client, doc["job_id"])["reason"] == "bad_timeout"


def test_bad_cost_missing(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path)
    doc = job()
    del doc["max_cost_usd"]
    send(bridge, doc)
    assert receipt_of(client, doc["job_id"])["reason"] == "bad_cost"


def test_bad_cost_negative(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path)
    doc = job(max_cost_usd=-1)
    send(bridge, doc)
    assert receipt_of(client, doc["job_id"])["reason"] == "bad_cost"


def test_bad_tools(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path)
    doc = job(tools="read,edit")
    send(bridge, doc)
    assert receipt_of(client, doc["job_id"])["reason"] == "bad_tools"


def test_unauthorized(tmp_path):
    bridge, client, _work, _state = make_bridge(
        tmp_path, require_token=True, token="s3cret")
    doc = job(token="wrong")
    send(bridge, doc)
    assert receipt_of(client, doc["job_id"])["reason"] == "unauthorized"


def test_authorized(tmp_path):
    bridge, client, _work, _state = make_bridge(
        tmp_path, require_token=True, token="s3cret")
    doc = job(token="s3cret")
    send(bridge, doc)
    assert receipt_of(client, doc["job_id"])["state"] == "claimed"
    run(support.settle(bridge))


def test_budget_refused_is_in_ledger(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path, daily_budget_usd=1.0)
    bridge.ledger.settle(0.0, 5.0)  # spend today is already over the ceiling
    doc = job(max_cost_usd=1.0)
    send(bridge, doc)
    receipt = receipt_of(client, doc["job_id"])
    assert receipt["reason"] == "budget_refused"
    row = bridge.ledger.get(doc["job_id"])
    assert (row["state"], row["reason"]) == ("error", "budget_refused")
    assert ("refused:budget_refused", doc["job_id"]) in [
        (a[0], a[1]) for a in bridge.actions]
    assert bridge.actions[-1][0] == "receipt:error"


def test_attempts_exhausted(tmp_path):
    bridge, client, _work, _state = make_bridge(tmp_path, max_attempts=2)
    doc = job()
    bridge.ledger.insert_queued(doc["job_id"], doc, ".")
    bridge.ledger._db().execute(
        "UPDATE jobs SET attempts = 2 WHERE job_id = ?", (doc["job_id"],))
    send(bridge, doc)
    receipt = receipt_of(client, doc["job_id"])
    assert receipt["reason"] == "attempts_exhausted"
    row = bridge.ledger.get(doc["job_id"])
    assert row["state"] == "dead"
    assert bridge.spawn_count == 0
