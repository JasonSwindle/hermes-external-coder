---
title: CLI
description: Subcommands, flags, exit codes, harness selection, log formats, and client identifiers.
---

# CLI

One binary provides five subcommands: `bridge`, `req`, `run`, `status`, and
`parse`. A symlink or rename ending in `mqtt-req` selects `req` from `argv[0]`.
A bare `external-coder` or `external-coder --help` prints the dispatch usage and
exits 0; an unknown subcommand exits 2.

## `bridge`

```sh
external-coder bridge [flags]
```

Flags:

- `--force` — start over a fresh retained heartbeat instead of waiting it out.
- `--work-root path` — override `WORK_ROOT`.
- `--state-dir path` — override `STATE_DIR`.
- `--host host` — override `MQTT_HOST`.
- `--port port` — override `MQTT_PORT` (1..65535).
- `--no-sweep` — disable the post-job orphan sweep.
- `--log-level level` — override `LOG_LEVEL` (DEBUG, INFO, WARNING, ERROR, CRITICAL).
- `--log-format format` — override `LOG_FORMAT` (`access` or `json`).
- `-h`, `--help` — print usage and exit 0.

Exit codes:

- 0 — clean shutdown.
- 1 — configuration, connect, subscribe, ledger, or logger error.
- 2 — usage error.
- 3 — refused because a fresh heartbeat still holds the heartbeat topic, or the
  incumbent heartbeat probe failed without `--force`.

The bridge publishes a retained heartbeat on `HEARTBEAT_TOPIC` as JSON with
`ts`, `state` (`idle` or `busy`), `job_id`, and `pid`, and clears it with a
0-byte retained publish on shutdown.

## `req` and `mqtt-req`

```sh
mqtt-req --project <project> --task "..."
external-coder req --project <project> --task "..."
mqtt-req job.json
```

Flags:

- `--project project`
- `--task task` (literal text, or `@relative` path inside the project)
- `--tools tools` (comma-separated list)
- `--timeout timeout` (integer seconds)
- `--max-cost max_cost` (finite number)
- `--job-file job` (JSON object)
- `--token ***`
- `--quiet-claimed` (do not print the claimed receipt)
- `--host host`
- `--port port`
- `-h`, `--help`
- one bare positional job file

There is no `--harness` flag on `req`. The caller defaults are `v` 1, a new
uuid4 `job_id`, `tools` `read,bash`, `timeout_s` 900, and `max_cost_usd` 3.0;
the bridge validates the resulting document against its own limits.

Exit codes:

- 0 — success receipt (`state` `ok`).
- 1 — error receipt (`state` `error`).
- 2 — usage or job-file error.
- 3 — no terminal receipt before the deadline.
- 4 — validation refusal, connect/subscribe/publish error, or missing or invalid
  broker configuration.

A validation refusal prints `mqtt-req: <reason code>` and publishes nothing. For
broker/transport failures the prefix is `mqtt-req:` followed by the error.

## `run`

```sh
external-coder run <project-dir> <task-file|-> [--dry-run]
```

`-` reads the task from stdin. `--dry-run` prints the planned command, files, and
task without writing anything and exits 0. The run writes
`logs/pi-<stamp>.{jsonl,status.json,out,diag,run.json}` under the project and
holds an atomic directory lock at `<project>/.pi-run.lock` for its lifetime.

Exit codes:

- 2 — usage or bad input (missing project directory, unreadable or empty task,
  missing pi executable, invalid session mode, non-git project under
  `PI_REQUIRE_EDITS=1`).
- 3 — credential error.
- 4 — another run holds `.pi-run.lock`.
- 5 — timeout; the process group is signalled and killed.
- 6 — pi failed, the stream is incomplete, or changes are unmeasurable.
- 7 — empty answer.
- 8 — no changes under `PI_REQUIRE_EDITS=1`.
- 9 — aborted or error stop reason.
- 10 — answer truncated with stop reason `length`.

`SIGINT` and `SIGTERM` kill the engine process group and descendants and let the
lock guard remove `.pi-run.lock`; `SIGKILL` cannot be caught and leaves the lock
behind.

## `status`

```sh
external-coder status <project-dir>
```

Finds the newest `*.status.json` file under `<project-dir>/logs` by modification
time and prints its phase, model, session, timestamps, elapsed time, turns,
tools, last tool, tokens, last text, aborted/stop reason, and exit. It exits 2
with no argument, no status file, or an unreadable status file.

## `parse`

```sh
external-coder parse <jsonl-file>
```

Replays a saved event stream, detects whether it is a pi or dsh stream, and
prints the summary line and `would exit <code>`, exiting with that verdict:
0 success, 9 aborted/error, 10 truncated (`length`). A dsh stream that lacks a
completed `final` event exits 6; a missing stream file exits 2.

## Harness selection

`HARNESS` selects the engine for the bridge and the `run` driver. The default is
`pi`.

- `HARNESS=pi` invokes pi as `pi -p <task> --mode json --model <model>`, adding
  `--tools <PI_TOOLS>` when `PI_TOOLS` is non-empty, then `--session-id <id>`
  for `persist` or `resume` sessions, or `--no-session` for `ephemeral`. Its
  run-driver defaults are `PI_BIN` `/opt/data/.tools/pi/node_modules/.bin/pi`,
  `PI_MODEL` `opencode-go/deepseek-v4.1-flash`, `PI_TIMEOUT` 3600,
  `PI_SESSION_MODE` `persist`, and the compiled `PI_KEY_OP_REF` and
  `HERMES_ENV` defaults.
- `HARNESS=dsh` invokes
  `dsh --profile headless --json --permission-mode <preset> -`, writing the task
  to stdin. Its model is `deepseek-flash` and the permission preset defaults to
  `workspace-write`. The run driver requires `DEEPSEEK_API_KEY` in the
  environment and exits 3 otherwise; the bridge resolves that key from
  `DEEPSEEK_API_KEY` or with `op read` using `OP_SERVICE_ACCOUNT_TOKEN` before
  spawning.

The pi lane uses the default topic namespace `coder`. The dsh lane runs with
`HARNESS=dsh` and `TOPIC_NS=dsh`.

## Log formats and client identifiers

`LOG_FORMAT` is `access` or `json`. `access` prints a bare
`<event> job=<id-or-dash>` plus `key=value` fields, prefixing WARNING and ERROR;
`json` prints one object per line with `level`, `ts`, `event`, `job`, and any
fields. Action lines go to stdout; warnings and errors go to stderr.

- Bridge client id: `ec-bridge-<namespace>-<pid>-<8-hex>`.
- `req` client id: `ec-req-<namespace>-<pid>-<8-hex>`.

The namespace is derived from the first segment of the resolved job topic and
sanitized to `[A-Za-z0-9_-]` with a length cap.
