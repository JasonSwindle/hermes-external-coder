---
title: First job
description: Start the bridge, submit a job with mqtt-req, and read claimed and terminal receipts.
---

# First job

## Start the bridge

Start the container with your broker settings and the state and work mounts. The
bridge requires `MQTT_HOST` and `MQTT_PORT`; it uses `STATE_DIR=/state` and
`WORK_ROOT=/work` from the image. On startup it creates the state directory,
opens `STATE_DIR/ledger.db`, reconciles old leases, probes the retained heartbeat,
subscribes to the job topic, publishes its own retained heartbeat, and serves.
If a fresh heartbeat already holds the topic, the bridge waits for it to go stale
and exits 3 if it does not; pass `--force` to start over it.

## Put a project under the work root

Create a project directory under the work root, for example `/work/demo`, and use
`demo` as the job's `project`. The bridge requires the resolved path to be a
directory inside `WORK_ROOT`.

## Submit a job

```sh
mqtt-req --project demo --task "Add a README section describing the widget"
# or, using the subcommand form:
external-coder req --project demo --task "Add a README section describing the widget"
```

With no overrides the caller publishes to `coder/jobs` and subscribes to
`coder/results/<job_id>`. It waits for the subscribe acknowledgement, publishes
the job at QoS 1, prints the compact `claimed` receipt unless you pass
`--quiet-claimed`, then waits for a terminal receipt. A terminal receipt is
cleared with a 0-byte retained publish before it is printed.

`req` subscribes before publishing and republishes the same job bytes every 10
seconds until it sees a claimed or terminal receipt, up to 6 republishes (7
publishes total including the first). The wait deadline is the job's `timeout_s`
plus the caller grace (`PI_RUNNER_CALLER_GRACE_S`, default 60 seconds). If no
terminal receipt arrives before the deadline, the caller prints
`no receipt <job_id>` and exits 3.

### Caller exit codes

| Exit | Meaning |
| --- | --- |
| 0 | Success receipt (`state` is `ok`). |
| 1 | Error receipt (`state` is `error`). |
| 2 | Usage error or job-file error (unreadable or non-object JSON, missing project or task). |
| 3 | No terminal receipt arrived before the deadline. |
| 4 | Validation refusal, connect/subscribe/publish failure, or missing or invalid broker configuration. |

A validation refusal prints only `mqtt-req: <reason code>` and publishes nothing.

## Job example

```json
{
  "v": 1,
  "job_id": "0b7d6f1e-3c4a-4d9e-9a1f-2b7c8d9e0f11",
  "project": "demo",
  "task": "Add a README section describing the widget",
  "tools": "read,bash",
  "timeout_s": 120,
  "max_cost_usd": 2.5
}
```

Submit it with `mqtt-req job.json` or `mqtt-req --job-file job.json`. The
`task` field may also be `@task.md`, a path relative to the project directory.

## Receipt example

A claimed receipt is published first, then a terminal receipt:

```json
{
  "v": 1,
  "job_id": "0b7d6f1e-3c4a-4d9e-9a1f-2b7c8d9e0f11",
  "state": "ok",
  "reason": null,
  "exit": 0,
  "verdict": 0,
  "seconds": 12.345,
  "turns": 2,
  "model": "opencode-go/deepseek-v4.1-flash",
  "cost_usd": 0.01234567,
  "tokens_in": 1234,
  "tokens_out": 567,
  "attempt": 1,
  "out": "logs/pi-20261214-120000-1.out",
  "message": "completed",
  "stop_reason": "stop"
}
```

The claimed receipt has `state` set to `claimed` and `message` set to
`claimed` (or `already running` when a duplicate arrives for a live job). Terminal
receipts have `state` `ok` or `error`.

## Submit to the dsh lane

The dsh lane uses the `dsh` namespace. Run the bridge with `HARNESS=dsh` and
`TOPIC_NS=dsh`, then run the caller with `TOPIC_NS=dsh`:

```sh
TOPIC_NS=dsh mqtt-req --project demo --task "Inspect the widget code"
```

The caller publishes to `dsh/jobs` and waits on `dsh/results/<job_id>`. There is
no `--harness` flag on `req`; select the lane with `TOPIC_NS=dsh` on the caller
and `HARNESS=dsh` on the bridge. The retained receipt is still cleared by the
caller with a 0-byte retained publish.
