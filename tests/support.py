"""Offline test doubles: an in-memory MQTT client and a bridge factory."""

from __future__ import annotations

import asyncio
import json
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import bridge as bridge_mod  # noqa: E402

STUB = Path(__file__).resolve().parent / "stubs" / "pi_run.py"


class StubClient:
    """In-memory client exposing the same surface the bridge and caller use."""

    def __init__(self):
        self.calls = []
        self.queue: asyncio.Queue = asyncio.Queue()
        self.retained = {}
        self.closed = False

    async def publish(self, topic, payload=b"", qos=1, retain=False):
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        payload = bytes(payload)
        self.calls.append(("publish", topic, payload, qos, retain))
        if retain:
            if payload:
                self.retained[topic] = payload
            else:
                self.retained.pop(topic, None)
        return 1

    async def subscribe(self, topic, qos=1):
        self.calls.append(("subscribe", topic, qos))
        return qos

    async def messages(self):
        while True:
            item = await self.queue.get()
            if item is None:
                return
            yield item

    async def aclose(self):
        self.closed = True

    def deliver(self, topic, payload=b"", retained=False):
        if isinstance(payload, (dict, list)):
            payload = json.dumps(payload).encode("utf-8")
        elif isinstance(payload, str):
            payload = payload.encode("utf-8")
        self.queue.put_nowait((topic, bytes(payload), retained))

    def publications(self, topic=None):
        return [c for c in self.calls if c[0] == "publish" and (topic is None or c[1] == topic)]

    def payloads(self, topic):
        return [c[2] for c in self.publications(topic)]


# One loop for the whole session: the bridge starts a job as an asyncio task and
# expects it to keep running after handle_message returns.  ``asyncio.run`` closes
# its loop and cancels that task, so a claimed job would never spawn.
_LOOP = asyncio.new_event_loop()


def run(coro):
    return _LOOP.run_until_complete(coro)


def job(job_id=None, project="proj", **over):
    doc = {
        "v": 1,
        "job_id": job_id or str(uuid.uuid4()),
        "project": project,
        "task": "do the thing",
        "tools": "read,bash",
        "timeout_s": 30,
        "max_cost_usd": 1.0,
    }
    doc.update(over)
    return doc


def make_workspace(tmp_path):
    work = Path(tmp_path) / "work"
    state = Path(tmp_path) / "state"
    (work / "proj" / "logs").mkdir(parents=True, exist_ok=True)
    state.mkdir(parents=True, exist_ok=True)
    return work, state


def make_bridge(tmp_path, *, work=None, state=None, client=None, **cfg_over):
    work, state = make_workspace(tmp_path)
    cfg = bridge_mod.Config(
        work_root=str(work), state_dir=str(state), poll_s=0.02,
        kill_margin_s=0.25, reconcile_s=0.05, heartbeat_s=0.1,
        pi_run=str(STUB), env_extra={},
    )
    for key, value in cfg_over.items():
        if key == "env_extra":
            cfg.env_extra.update(value)
        else:
            setattr(cfg, key, value)
    client = client or StubClient()
    b = bridge_mod.Bridge(client, cfg)
    return b, client, work, state


async def wait_until(predicate, timeout=5.0, interval=0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        await asyncio.sleep(interval)
    return False


async def settle(bridge, timeout=8.0):
    """Wait for every job task the bridge created (including tasks created by tasks)."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        pending = [t for t in bridge.tasks.values() if not t.done()]
        if not pending:
            return
        await asyncio.gather(*pending, return_exceptions=True)
    raise AssertionError("bridge jobs did not settle")


def receipt_of(client, job_id) -> dict:
    topic = bridge_mod.RESULT_PREFIX + job_id
    payloads = client.payloads(topic)
    assert payloads, f"no receipt published on {topic}"
    doc = json.loads(payloads[-1])
    assert isinstance(doc, dict)
    return doc


def receipts(client, job_id):
    return [json.loads(p) for p in client.payloads(bridge_mod.RESULT_PREFIX + job_id)]
