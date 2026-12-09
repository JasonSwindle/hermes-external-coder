#!/usr/bin/env python3
"""``mqtt-req``: submit one pi job and wait for its retained receipt.

Subscribe first, wait for the SUBACK, then publish: a receipt cannot be missed
between the publish and the subscription.  On a terminal receipt the caller
clears the retained topic so the next job with the same id starts clean.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
import uuid

from . import house

JOB_TOPIC = "pi/jobs"
RESULT_PREFIX = "pi/results/"
DEFAULT_GRACE_S = 60.0
MAX_TIMEOUT_S = 1800


def _grace() -> float:
    try:
        return float(os.environ.get("PI_RUNNER_CALLER_GRACE_S", DEFAULT_GRACE_S))
    except (TypeError, ValueError):
        return DEFAULT_GRACE_S


def build_job(args, base: dict | None = None) -> dict:
    job = dict(base or {})
    if getattr(args, "project", None) is not None:
        job["project"] = args.project
    if getattr(args, "task", None) is not None:
        job["task"] = args.task
    if getattr(args, "tools", None) is not None:
        job["tools"] = args.tools
    if getattr(args, "timeout", None) is not None:
        job["timeout_s"] = args.timeout
    if getattr(args, "max_cost", None) is not None:
        job["max_cost_usd"] = args.max_cost
    if getattr(args, "token", None) is not None:
        job["token"] = args.token
    job.setdefault("v", 1)
    job.setdefault("job_id", str(uuid.uuid4()))
    job.setdefault("tools", "read,bash")
    job.setdefault("timeout_s", 900)
    job.setdefault("max_cost_usd", 3.0)
    return job


def make_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mqtt-req",
        description="Submit a job to pi/jobs and wait for its receipt on pi/results/<job_id>.")
    parser.add_argument("job_file", nargs="?", metavar="JOB.json",
                        help="job document to submit")
    parser.add_argument("--project", help="project directory name under the work root")
    parser.add_argument("--task", help="task text, or @relative path under the work root")
    parser.add_argument("--tools", help="comma-separated tool allowlist (default read,bash)")
    parser.add_argument("--timeout", type=int, help="job timeout in seconds (1..1800)")
    parser.add_argument("--max-cost", type=float, dest="max_cost",
                        help="cost cap in USD for this job")
    parser.add_argument("--token", help="shared secret when the bridge requires one")
    parser.add_argument("--quiet-claimed", action="store_true",
                        help="do not print the claimed receipt")
    parser.add_argument("--host", help="broker host (default MQTT_HOST)")
    parser.add_argument("--port", type=int, help="broker port (default MQTT_PORT)")
    return parser


async def request(client, job: dict, *, timeout_s: float | None = None,
                  grace_s: float | None = None, quiet_claimed: bool = False,
                  out=None, clock=time.monotonic) -> int:
    """Submit, wait, clear and print.  Returns the process exit code."""
    out = out if out is not None else sys.stdout
    topic = RESULT_PREFIX + str(job["job_id"])
    grace = _grace() if grace_s is None else float(grace_s)
    limit = float(timeout_s if timeout_s is not None else job.get("timeout_s", 900))

    # 1. Subscribe and let the client's subscribe() await the SUBACK.
    await client.subscribe(topic, 1)
    # 2. Only now is a publish safe: no receipt can land before the subscription.
    body = json.dumps(job, sort_keys=True, separators=(",", ":")).encode("utf-8")
    await client.publish(JOB_TOPIC, body, qos=1, retain=False)

    deadline = clock() + limit + grace
    iterator = client.messages().__aiter__()
    state_flags = {"claimed": False, "done": False}

    async def _republish_until_claimed() -> None:
        """Re-send the same job id while no claimed receipt has arrived.

        A clean session drops anything published while the runner is down or waiting out a
        stale heartbeat, so a single publish can vanish. The bridge dedupes on job_id, which
        is what makes re-sending safe rather than a second execution.
        """
        for _ in range(6):
            await asyncio.sleep(10.0)
            if state_flags["claimed"] or state_flags["done"]:
                return
            try:
                await client.publish(JOB_TOPIC, body, qos=1, retain=False)
            except Exception:  # noqa: BLE001 - a failed republish is not fatal
                pass

    republisher = asyncio.create_task(_republish_until_claimed())
    while True:
        remaining = deadline - clock()
        if remaining <= 0:
            break
        try:
            got_topic, payload, _retained = await asyncio.wait_for(
                anext(iterator), timeout=remaining)
        except asyncio.TimeoutError:
            continue  # a short poll, not the deadline: the loop re-checks republish and time
        if got_topic != topic:
            continue
        try:
            receipt = json.loads(payload)
        except (TypeError, ValueError):
            continue
        if not isinstance(receipt, dict):
            continue
        state = receipt.get("state")
        if state == "claimed":
            state_flags["claimed"] = True
            if not quiet_claimed:
                print(json.dumps(receipt, sort_keys=True), file=out)
            continue
        if state in ("ok", "error"):
            state_flags["done"] = True
            republisher.cancel()
            await client.publish(topic, b"", qos=1, retain=True)
            print(json.dumps(receipt, indent=2, sort_keys=True), file=out)
            return 0 if state == "ok" else 1
        # Unknown state: keep waiting; the deadline is the authority.

    print(f"no receipt {job['job_id']}", file=out)
    return 3


async def async_main(args) -> int:
    base = None
    if args.job_file:
        try:
            with open(args.job_file, "r", encoding="utf-8") as fh:
                base = json.load(fh)
        except (OSError, ValueError) as exc:
            print(f"mqtt-req: cannot read {args.job_file}: {exc}", file=sys.stderr)
            return 2
        if not isinstance(base, dict):
            print(f"mqtt-req: {args.job_file} is not a JSON object", file=sys.stderr)
            return 2
    elif args.project is None or args.task is None:
        print("mqtt-req: give a job file or both --project and --task", file=sys.stderr)
        return 2

    job = build_job(args, base)
    if not job.get("project") or not job.get("task"):
        print("mqtt-req: project and task are required", file=sys.stderr)
        return 2

    try:
        client = await house.connect(host=args.host, port=args.port)
    except Exception as exc:  # noqa: BLE001 - connection failures are exit 4
        print(f"mqtt-req: cannot connect: {exc}", file=sys.stderr)
        return 4
    try:
        return await request(client, job, timeout_s=job.get("timeout_s"),
                             quiet_claimed=args.quiet_claimed)
    except Exception as exc:  # noqa: BLE001 - publish/subscribe failures are exit 4
        print(f"mqtt-req: {exc}", file=sys.stderr)
        return 4
    finally:
        try:
            await client.aclose()
        except Exception:  # noqa: BLE001
            pass


def main(argv=None) -> int:
    args = make_parser().parse_args(argv)
    try:
        return asyncio.run(async_main(args))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
