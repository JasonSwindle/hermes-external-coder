---
title: Configuration
description: Environment variables, defaults, topic derivation, client env files, and the engine child allowlist.
---

# Configuration

Configuration is read once at startup. For the `bridge`, a missing `MQTT_HOST` or
`MQTT_PORT` is a readable error and exits 1, and an invalid log level or format
also exits 1. `REQUIRE_TOKEN=true` with an empty `TOKEN` refuses to start rather
than failing open. The `req` client reports missing or invalid broker
configuration as a client error and exits 4.

Bridge flags `--host`, `--port`, `--work-root`, `--state-dir`, `--no-sweep`,
`--log-level`, and `--log-format` override the environment values for that
process.

## Broker and transport

| Variable | Default | Effect |
| --- | --- | --- |
| `MQTT_HOST` | required, no default | Broker host. Missing or empty is a readable startup error. |
| `MQTT_PORT` | required, no default | Broker port, parsed as an integer in 1..65535; 0 and invalid values are errors. |
| `MQTT_USERNAME` | unset | Optional MQTT username; when set, credentials are sent with the password. |
| `MQTT_PASSWORD` | unset | Optional MQTT password. |
| `BRIDGE_CLIENT` | unset | Set to `stub` to select the in-process stub client instead of connecting to a broker. |
| `BRIDGE_STUB_JOB` | unset | Path to the one job payload delivered when the stub client is selected. |
| `BRIDGE_STUB_EVENTS` | unset | Path to the JSON-lines event log the stub client writes (subscribe, publish, ack). |

## Topics

`TOPIC_NS` derives all four topic names. Each per-topic variable overrides its
derived value individually; an empty per-topic value falls back to the derived
name.

| Variable | Default | Effect |
| --- | --- | --- |
| `TOPIC_NS` | `coder` | Topic namespace. Must not be empty, whitespace, or contain `/`, `+`, or `#`. |
| `JOB_TOPIC` | `{TOPIC_NS}/jobs` (`coder/jobs`) | Topic the bridge subscribes to and `req` publishes jobs to. |
| `RESULT_PREFIX` | `{TOPIC_NS}/results/` (`coder/results/`) | Prefix for receipt topics: `<RESULT_PREFIX><job_id>`. |
| `INVALID_RESULT_TOPIC` | `{TOPIC_NS}/results/invalid` (`coder/results/invalid`) | Receipt topic used when a payload has no usable job id. |
| `HEARTBEAT_TOPIC` | `{TOPIC_NS}/worker/status` (`coder/worker/status`) | Retained idle/busy heartbeat and the startup incumbent probe topic. |
| `PI_RUNNER_TOPIC_NS` | unset | Explicit prefixed spelling for `TOPIC_NS`; used when the canonical name is not set. |

The dsh lane uses namespace `dsh`: `dsh/jobs`, `dsh/results/<job_id>`,
`dsh/results/invalid`, and `dsh/worker/status`.

## Paths and runtime

| Variable | Default | Effect |
| --- | --- | --- |
| `WORK_ROOT` | `/opt/data/work` compiled; `/work` in the image | Root under which a job's `project` directory must resolve. |
| `STATE_DIR` | `/state` in the image; the bare binary uses a legacy compiled fallback | Holds `ledger.db`, materialized task files, and engine stderr logs. Created at bridge startup. |
| `SWEEP` | `true` | After a job finishes, sweep orphan processes under the bridge's process tree. Truthy values are `1`, `true`, `yes`, `on`; other values disable it. `--no-sweep` also disables it. |
| `STALE_LOCK_S` | 900.0 | Age threshold after which the bridge treats a leftover `.pi-run.lock` directory as stale and clears it. |
| `MAX_ATTEMPTS` | 3 | Maximum claim attempts for one job id before it is finished as `attempts_exhausted` or `abandoned`. |
| `ALLOWED_TOOLS` | `read,bash` | Comma-separated tool allowlist enforced by the bridge. An absent value in client mode means the bridge decides; an empty value on the bridge falls back to `read,bash`. |
| `REQUIRE_TOKEN` | false | When true, every job must supply a matching `token`. Refuses to start if `TOKEN` is empty. |
| `TOKEN` | empty | Shared job token checked in constant time when `REQUIRE_TOKEN` is true. |
| `PATH` | inherited from the process environment | Forwarded to engine children and used to locate the `op` CLI; not a broker setting. |
| `HOME` | inherited from the process environment (`/home/pi` in the image) | Forwarded to engine children. |

## Budgets and deadlines

| Variable | Default | Effect |
| --- | --- | --- |
| `MAX_JOB_COST_USD` | 10.0 | Maximum allowed `max_cost_usd` in a job document. |
| `DAILY_BUDGET_USD` | 20.0 | Daily budget; admission reserves the job's `max_cost_usd` and refuses with `budget_refused` when the remaining amount cannot cover it. |
| `POLL_INTERVAL_S` | 2.0 | Bridge polling interval used while waiting for status and run records. |
| `KILL_MARGIN_S` | 30.0 | Wait between `SIGTERM` and `SIGKILL` when terminating a job, and part of the lease length. |
| `RECONCILE_INTERVAL_S` | 30.0 | Interval of the background reconciliation and queued-job drain loop. |
| `HEARTBEAT_INTERVAL_S` | 15.0 | Cadence of the retained heartbeat while the bridge is running. |
| `HEARTBEAT_STALE_S` | 45.0 | A retained heartbeat younger than this holds the topic and makes a second bridge refuse to start; it is also the basis of the startup wait budget. |

## Engine and harness

| Variable | Default | Effect |
| --- | --- | --- |
| `HARNESS` | `pi` | Engine selector. `pi` (or unset) selects the built-in pi engine; `dsh` and other manifest modules are selected by name from `HARNESS_DIR`. The bridge trims and lowercases the value. |
| `HARNESS_DIR` | `/etc/external-coder/harnesses` | Directory scanned for `*.toml` harness manifests by `external-coder harness list` and by the `run` driver when `HARNESS` selects a manifest module. A non-empty value overrides the default; unset or empty uses the default. |
| `DSH_PERMISSION_MODE` | `workspace-write` | Permission preset passed to `dsh --permission-mode`. |
| `DEEPSEEK_API_KEY` | empty | DeepSeek credential for dsh. The bridge resolves it from this variable or with `op read`; the run driver requires it in the environment for `HARNESS=dsh` and exits 3 otherwise. Forwarded to the dsh child. |
| `NARB_DISABLE_NATIVE_CACHE` | unset | No compiled default. Forwarded to the dsh child when set; set it to `1` when `/tmp` is a noexec tmpfs. |
| `OP_SERVICE_ACCOUNT_TOKEN` | unset | 1Password service-account token used by the bridge parent (with `op read`) to resolve the dsh key. Never passed to the bridge's engine child. |
| `PI_RUN` | current executable path (image `/opt/external-coder/bin/external-coder`) | Engine entry point spawned as `PI_RUN run <project_dir> <task_file>`. |
| `PI_BIN` | empty in the bridge; image `/opt/external-coder/pi/pi` | Pi executable path passed to the engine child when set. The run driver's compiled fallback is `/opt/data/.tools/pi/node_modules/.bin/pi`. |
| `PI_MODEL` | empty in the bridge | Pi model passed to the engine child when set. The run driver's compiled fallback is `opencode-go/deepseek-v4.1-flash`; dsh runs model `deepseek-flash`. |

## Pi run driver

| Variable | Default | Effect |
| --- | --- | --- |
| `PI_TIMEOUT` | `3600` in the run driver | Run timeout in seconds. The bridge spawns the engine with `PI_TIMEOUT=0` and enforces the job's own deadline. |
| `PI_TOOLS` | empty (pi default) | Tools passed to pi with `--tools` when non-empty. The bridge sets it to the job's validated tool list. |
| `PI_REQUIRE_EDITS` | unset (false) | Only the value `1` enables it; then the project must be a git work tree and the run must change files. No change exits 8. The bridge removes it from spawned engine environments. |
| `PI_SESSION_MODE` | `persist` | One of `resume`, `persist`, `ephemeral`. `persist` generates a session id, `resume` requires `PI_SESSION_ID`, and `ephemeral` passes `--no-session`. |
| `PI_SESSION_ID` | empty | Session id used when `PI_SESSION_MODE=resume`; missing or empty is a usage error (exit 2). |
| `HERMES_ENV` | `/opt/data/.env` | File searched for `OP_SERVICE_ACCOUNT_TOKEN=` when a DeepSeek-routed pi model has no credential in the environment. |
| `PI_KEY_OP_REF` | `op://Agents - Juno/v2z3yo2otvbl5czlipubxplsqm/credential` | 1Password reference read by `op read` for the DeepSeek-routed pi model. |
| `PI_RUNNER_CALLER_GRACE_S` | 60.0 | Caller grace in seconds added to the job timeout before `req` gives up with exit 3. |

## Logging

| Variable | Default | Effect |
| --- | --- | --- |
| `LOG_LEVEL` | INFO | One of DEBUG, INFO, WARNING, ERROR, CRITICAL. An unknown value is a startup error for the bridge. |
| `LOG_FORMAT` | `access` | `access` writes human action lines; `json` writes one JSON object per line. An unknown value is a startup error for the bridge. |

`access` lines are `<event> job=<id-or-dash>` plus `key=value` fields, with
WARNING and ERROR prefixes. Action lines go to stdout; warnings and errors go to
stderr.

## Client and env file

| Variable | Default | Effect |
| --- | --- | --- |
| `EXTERNAL_CODER_ENV_FILE` | `/opt/data/.env` | Path to the env file the client reads for broker settings when no host is present in the process environment. |
| `PI_RUNNER_MQTT_HOST` | unset | Explicit prefixed spelling for `MQTT_HOST`; counts as a host and is used when the canonical name is absent or empty. |
| `MQTT_HERMES_URL` | unset | Legacy env-file spelling, a `tcp://host:port` URL. Canonical `MQTT_HOST` and `MQTT_PORT` win when present. |
| `MQTT_HERMES_USER` | unset | Legacy env-file spelling for the MQTT username. Canonical `MQTT_USERNAME` wins. |
| `MQTT_HERMES_PASSWORD` | unset | Legacy env-file spelling for the MQTT password. Canonical `MQTT_PASSWORD` wins. |

The client reads broker settings from the process environment or, when
`MQTT_HOST` is absent, from `/opt/data/.env` (override the path with
`EXTERNAL_CODER_ENV_FILE`). The process environment wins over the file. In the
file, the canonical names win over the legacy spellings `MQTT_HERMES_URL`,
`MQTT_HERMES_USER`, and `MQTT_HERMES_PASSWORD`. `PI_RUNNER_MQTT_HOST` and
`PI_RUNNER_TOPIC_NS` are the explicit prefixed spellings. Help resolves only
topic variables, so it works without broker credentials.

## Stub client

`BRIDGE_CLIENT=stub` selects the in-process stub instead of MQTT. It delivers the
payload from `BRIDGE_STUB_JOB` and records subscribe, publish, and ack events in
memory and, when `BRIDGE_STUB_EVENTS` is set, to that JSON-lines file.
`MQTT_HOST` and `MQTT_PORT` are still required by configuration, but no broker
connection is made.

## Engine child environment allowlist

The bridge clears the environment before spawning `PI_RUN run ...`. The engine
child receives only `PATH`, `HOME`, `PI_TIMEOUT` (set to `0` by the bridge),
`PI_TOOLS` (the job's validated tool list), and `PI_BIN` and `PI_MODEL` when
configured. For `HARNESS=dsh` it also receives `HARNESS`, `DSH_PERMISSION_MODE`,
`DEEPSEEK_API_KEY`, and `NARB_DISABLE_NATIVE_CACHE` when their values are set.
Broker and 1Password secrets never enter the child: `MQTT_*` variables,
`TOKEN`, and `OP_SERVICE_ACCOUNT_TOKEN` are excluded, and `PI_REQUIRE_EDITS` is
removed from the bridge-spawned environment.
