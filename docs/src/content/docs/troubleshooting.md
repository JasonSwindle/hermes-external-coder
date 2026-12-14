---
title: Troubleshooting
description: Symptom-to-cause checks for caller exit codes, bridge startup, run failures, refusals, and dsh credentials.
---

# Troubleshooting

## Caller exits 3: no terminal receipt

Symptom: `mqtt-req` prints `no receipt <job_id>` and exits 3 after the deadline.

Likely causes:

- Namespace or topic mismatch: the caller publishes to a different job topic than
  the bridge subscribes to, or waits on a different result prefix.
- The bridge is down, crashed, or never started.
- Broker authentication failed, or the caller cannot connect but the error looks
  like a timeout.
- The job was refused and the refusal went to another topic, or the bridge is
  busy past the job timeout plus `PI_RUNNER_CALLER_GRACE_S`.

Confirm the topics on both sides, inspect the bridge log, and check the retained
heartbeat on the heartbeat topic:

```sh
external-coder bridge --help
docker logs external-coder
mosquitto_sub -h "$MQTT_HOST" -p "$MQTT_PORT" -t coder/worker/status -C 1 -v
```

If the bridge and caller use `TOPIC_NS=dsh`, the topics are `dsh/jobs`,
`dsh/results/<job_id>`, and `dsh/worker/status`. A missing heartbeat means the
bridge is not publishing or the topic/namespace differs.

## Caller exits 4: refusal or broker/config error

Symptom: `mqtt-req: <reason>` on stderr and exit 4.

A validation refusal prints only `mqtt-req: <reason code>` (for example
`mqtt-req: bad_project` or `mqtt-req: unauthorized`) and publishes nothing.
Other exit-4 messages are configuration or transport failures:
`mqtt-req: req: <error>` for missing or invalid broker configuration, and
`mqtt-req: cannot connect: <error>` for a connect failure. Subscribe and publish
failures also print `mqtt-req:` followed by the transport error.

Confirm the job fields and the caller broker configuration:

```sh
mqtt-req --help
env | grep -E 'MQTT_HOST|MQTT_PORT|MQTT_USERNAME|MQTT_PASSWORD'
```

For a refusal, compare your job JSON with the validation order in
[jobs-and-receipts](/jobs-and-receipts/): `bad_json`, `bad_version`,
`bad_job_id`, `bad_project`, `bad_task`, `bad_timeout`, `bad_cost`, `bad_tools`,
`unauthorized`. Remember the caller does not require the project directory to
exist locally; the bridge decides `bad_project` and `bad_task` on intake. A
missing `MQTT_HOST` or `MQTT_PORT` is also exit 4 on `req`, even when the env
file fallback is in use.

## Bridge exits 1: bad configuration or token setup

Symptom: `external-coder bridge` prints a readable error and exits 1.

Likely causes:

- Missing `MQTT_HOST` or `MQTT_PORT`, an unparsable port, or port 0.
- `REQUIRE_TOKEN=true` with an empty `TOKEN`; the bridge refuses to start rather
  than failing open.
- Invalid `LOG_LEVEL` or `LOG_FORMAT` spelling.
- Broker connection, subscribe, or ledger open failed.

Confirm the environment and check the error line:

```sh
env | grep -E 'MQTT_HOST|MQTT_PORT|REQUIRE_TOKEN|TOKEN|LOG_LEVEL|LOG_FORMAT'
external-coder bridge --help
```

Fix the named variable. `LOG_LEVEL` accepts DEBUG, INFO, WARNING, ERROR, or
CRITICAL; `LOG_FORMAT` accepts `access` or `json`. For client-side missing broker
configuration, the caller exits 4 with `mqtt-req: req: ...` instead.

## Bridge exits 3: fresh heartbeat refusal

Symptom: the bridge logs `refused:heartbeat` and exits 3.

Cause: another bridge is alive and its retained heartbeat on `HEARTBEAT_TOPIC` is
younger than `HEARTBEAT_STALE_S`. The probe also fails closed and exits 3 when it
cannot reach a decision (subscribe error or no retained message before the probe
timeout) unless `--force` is passed.

Confirm the retained heartbeat on the heartbeat topic:

```sh
mosquitto_sub -h "$MQTT_HOST" -p "$MQTT_PORT" -t coder/worker/status -C 1 -v
```

The payload has `ts`, `state`, `job_id`, and `pid`. Wait for the timestamp to age
past `HEARTBEAT_STALE_S`, or start with `--force` to take over immediately. For a
probe container, use a different `TOPIC_NS` so it does not share the heartbeat
topic.

## `run` failures

The `run` driver writes diagnostics under `<project>/logs/pi-*` and holds
`<project>/.pi-run.lock` while active.

- Exit 3 (credential): `HARNESS=dsh` requires `DEEPSEEK_API_KEY` in the
  environment. For the pi lane with a DeepSeek-routed model, the driver needs an
  `OP_SERVICE_ACCOUNT_TOKEN` (or one in the `HERMES_ENV` file) and a successful
  `op read` of `PI_KEY_OP_REF`. Confirm the environment and read the `.diag`
  file:
  ```sh
  env | grep -E 'DEEPSEEK_API_KEY|OP_SERVICE_ACCOUNT_TOKEN|HARNESS'
  ```
- Exit 4 (lock held): another run holds `.pi-run.lock`, or a `SIGKILL`ed wrapper
  left it behind. Confirm and remove it only after checking no wrapper is still
  running:
  ```sh
  ls -ld "$WORK_ROOT/demo/.pi-run.lock"
  ```
- Exit 5 (timeout): the wrapper reached `PI_TIMEOUT` and killed the process
  group. Confirm the `.diag` file mentions `timeout after` and check `PI_TIMEOUT`.
  The bridge normally spawns the engine with `PI_TIMEOUT=0` and enforces the job's
  `timeout_s` itself; a timeout then appears as reason `timeout_killed`.
- Exit 8 (no changes under `PI_REQUIRE_EDITS=1`): the run completed but `git
  status` reported no changed paths. Confirm the project is a git work tree and
  inspect its status:
  ```sh
  git -C "$WORK_ROOT/demo" status --porcelain
  ```
  A non-git project under `PI_REQUIRE_EDITS=1` fails earlier with exit 2; a failed
  `git status` is unmeasurable and exits 6.
- Exit 6: pi exited nonzero, the stream lacks a completed final event, or changes
  are unmeasurable. Exit 7: no assistant text. Exit 9: aborted or error stop
  reason. Exit 10: stop reason `length`.

## Refusal reason codes

- `bad_project`: the project name violates the segment rules or the resolved path
  is not a directory inside `WORK_ROOT`. Confirm:
  ```sh
  ls -ld "$WORK_ROOT/demo"
  ```
- `bad_tools`: a requested tool is not in `ALLOWED_TOOLS`. Confirm the allowlist
  and the job's `tools` field:
  ```sh
  env | grep '^ALLOWED_TOOLS='
  ```
  The image default is `read,bash`; the compose example may allow more.
- `bad_task`: the task is empty/whitespace, or an `@relative` path is empty,
  contains `..`, or resolves outside the project. Confirm the task file exists
  inside the project:
  ```sh
  ls -l "$WORK_ROOT/demo/task.md"
  ```
- `bad_cost`: `max_cost_usd` is missing, non-numeric, negative, non-finite, or
  larger than `MAX_JOB_COST_USD`. Confirm the job JSON and the configured cap:
  ```sh
  env | grep '^MAX_JOB_COST_USD='
  ```
- `budget_refused`: the daily budget cannot cover the job's cost cap. The refusal
  message reports the cap and remaining amount. Confirm today's spend and
  reservations:
  ```sh
  sqlite3 "$STATE_DIR/ledger.db" "select day, spent_usd, reserved_usd from spend;"
  ```
- `attempts_exhausted`: the job id has already used `MAX_ATTEMPTS` attempts.
  Query its row and submit with a fresh job id or raise the limit:
  ```sh
  sqlite3 "$STATE_DIR/ledger.db" "select job_id, state, attempts, reason from jobs order by created_at desc limit 5;"
  ```

## dsh credential and native cache errors

Symptom: `HARNESS=dsh` runs fail before the first turn, or the bridge exits 1
with `DEEPSEEK_API_KEY resolution failed`.

`HARNESS=dsh` requires `DEEPSEEK_API_KEY` in the environment used by the run
driver; missing it is exit 3. The bridge resolves the key from a non-empty
`DEEPSEEK_API_KEY` or by running `op read` with `OP_SERVICE_ACCOUNT_TOKEN`; if
neither works, it exits 1 at startup. On a container whose `/tmp` is a noexec
tmpfs, dsh's native cache loader fails unless `NARB_DISABLE_NATIVE_CACHE=1` is set
in the bridge environment and forwarded to the dsh child. Confirm:

```sh
env | grep -E 'DEEPSEEK_API_KEY|OP_SERVICE_ACCOUNT_TOKEN|NARB_DISABLE_NATIVE_CACHE|HARNESS'
docker logs external-coder
```

The dsh child also receives `HARNESS`, `DSH_PERMISSION_MODE`, and the resolved
`DEEPSEEK_API_KEY`; broker and 1Password secrets are not passed to it.

## Inspection checklist

- Latest run status for a project (prints the newest `*.status.json`):
  ```sh
  external-coder status "$WORK_ROOT/demo"
  ```
- Replay a saved event stream (prints its summary and verdict, exiting 0, 9, or
  10 for a pi stream, or 6 for an incomplete dsh stream):
  ```sh
  external-coder parse "$WORK_ROOT/demo/logs/pi-20261214-120000-1.jsonl"
  ```
- Run artifacts under the project: `logs/pi-*` includes `.jsonl` events,
  `.status.json`, `.out` answer text, `.diag` diagnostics, and `.run.json` run
  records.
- Ledger state and receipts:
  ```sh
  sqlite3 "$STATE_DIR/ledger.db" "select job_id, state, reason, attempts, cost_usd from jobs order by created_at desc limit 10;"
  ```
- Retained heartbeat on the heartbeat topic (0-byte value when no bridge is
  running):
  ```sh
  mosquitto_sub -h "$MQTT_HOST" -p "$MQTT_PORT" -t coder/worker/status -C 1 -v
  ```
  Clear a stale retained result after a manual test with a 0-byte retained
  publish on the result topic.
