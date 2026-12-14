---
title: Jobs and receipts
description: Job document schema, validation order, topics, receipt fields, ledger guarantees, and redelivery behavior.
---

# Jobs and receipts

## Job document

A job is a JSON object published to the job topic. `req` builds one for you or
accepts a job file.

| Field | Rules |
| --- | --- |
| `v` | Must be the number 1. |
| `job_id` | A uuid4. Accepted spellings are canonicalized to lowercase hyphenated form (leading/trailing whitespace, `urn:uuid:`, braces, and hyphens are normalised, and the version nibble must be 4). |
| `project` | A relative directory under `WORK_ROOT`: 1 to 3 segments, each 1 to 64 characters, starting with a lowercase letter or digit and continuing with lowercase letters, digits, `.`, `_`, or `-`. The bridge also requires the resolved real path to be a directory inside `WORK_ROOT`. |
| `task` | A non-empty inline string, or `@relative` naming a task file relative to the project directory. The path must be relative, free of `..`, and resolve inside the project. |
| `tools` | Comma-separated tool names; default `read,bash` (or the bridge allowlist when empty). Every requested tool must be a subset of `ALLOWED_TOOLS`. The client enforces `ALLOWED_TOOLS` only when it is set; the bridge always enforces its own allowlist. |
| `timeout_s` | An integer in 1..1800. |
| `max_cost_usd` | A finite number from 0 through `MAX_JOB_COST_USD`. |
| `token` | Required when `REQUIRE_TOKEN` is true and must equal `TOKEN` in constant time; otherwise ignored. |

## Validation order and refusals

The first failure wins, in this order:

1. `bad_json` — payload is not UTF-8, not JSON, or not a JSON object.
2. `bad_version` — `v` is missing or not the number 1.
3. `bad_job_id` — `job_id` is not a uuid4.
4. `bad_project` — project is invalid or, on the bridge, is not a directory under `WORK_ROOT`.
5. `bad_task` — task is missing/empty or the `@` path is empty or escapes the project.
6. `bad_timeout` — `timeout_s` is not an integer in 1..1800.
7. `bad_cost` — `max_cost_usd` is missing, non-numeric, non-finite, negative, or over `MAX_JOB_COST_USD`.
8. `bad_tools` — tools is not a string or requests a tool outside `ALLOWED_TOOLS`.
9. `unauthorized` — `REQUIRE_TOKEN` is true and the token is missing or wrong.

A refusal publishes a retained receipt with `state` `error`, the reason code,
and the canonical refusal message. It goes to `<RESULT_PREFIX><job_id>` when
the payload supplied a usable job id, or to `INVALID_RESULT_TOPIC` otherwise.
The echoed id is bounded: a valid uuid4 is canonicalized, while any other string
is trimmed, lowercased, sanitized, and capped at 64 bytes. A refused id with a
usable row also gets a durable ledger row before the acknowledgement.

## Topics

Topics derive from `TOPIC_NS`, which defaults to `coder`:

- Jobs: `coder/jobs`.
- Receipts: `coder/results/<job_id>`.
- Receipts without a usable id: `coder/results/invalid`.
- Retained heartbeat: `coder/worker/status`.

The four per-topic overrides are `JOB_TOPIC`, `RESULT_PREFIX`,
`INVALID_RESULT_TOPIC`, and `HEARTBEAT_TOPIC`. For the dsh lane the namespace is
`dsh`, giving `dsh/jobs`, `dsh/results/<job_id>`, `dsh/results/invalid`, and
`dsh/worker/status`.

The heartbeat is a retained JSON object with `ts`, `state` (`idle` or `busy`),
`job_id`, and `pid`. It is cleared with a 0-byte retained publish on shutdown.
A retained inbound message on the job topic is logged and dropped rather than
treated as new work.

## Receipt JSON

The receipt field order is fixed and `stop_reason` is always last:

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

| Field | Meaning |
| --- | --- |
| `v` | Receipt schema version, always 1. |
| `job_id` | Canonical job id, or the bounded echo for a refusal. |
| `state` | `claimed`, `ok`, or `error`. |
| `reason` | Null on success and for `claimed`; otherwise the refusal or terminal reason code. |
| `exit` | Engine or wrapper exit code. |
| `verdict` | Run verdict from the event stream (0 success, 9 aborted/error, 10 length, 6 incomplete/unmeasurable where applicable). |
| `seconds` | Run duration in seconds, rounded to 3 decimal places. |
| `turns` | Number of recorded turns. |
| `model` | Reported model name, or the configured fallback. |
| `cost_usd` | Reported cost in USD, rounded to 8 decimal places. |
| `tokens_in` | Input tokens recorded for the run. |
| `tokens_out` | Output tokens recorded for the run. |
| `attempt` | Claim attempt number; 1 on the first claim. |
| `out` | Relative path to the run's `.out` file under the project, or empty when there is none. |
| `message` | Human-readable status: `claimed`, `already running`, `completed`, or a reason message; a non-empty `stop_reason` is appended as `; stop_reason=<value>`. |
| `stop_reason` | Last field; null or the stream stop reason. |

Claimed receipts have `state` `claimed` and `message` `claimed` (or
`already running` for a duplicate of a live job). Terminal receipts have
`state` `ok` or `error`. Terminal reason codes include `pi_exit`,
`timeout_killed`, `spawn_failed`, `bridge_error`, `budget_refused`,
`attempts_exhausted`, `empty_answer`, `no_changes`, `abandoned`, and
`cap_killed`. A successful run has a null reason and message `completed`.

## Ledger, acknowledgement order, and redelivery

The ledger is SQLite at `STATE_DIR/ledger.db` with one row per job id in the
jobs table (states `queued`, `running`, `ok`, `error`, and `dead`), plus a
daily spend table. Row creation uses SQLite INSERT OR IGNORE dedupe on the job
id primary key. The row stores the job document while queued or running, its
attempt count, process identity, cost and token totals, and the receipt bytes
after a terminal finish. Admission reserves the job cap against the daily
budget; settlement releases the hold and books the actual cost.

Every inbound job follows the same acknowledgement order:

1. Intake validates the payload and writes the durable ledger row (the job row
   or a refusal row) in a transaction.
2. The ledger is synced to disk (database and WAL).
3. The inbound message is acknowledged (PUBACK).
4. Only then does the first outbound publish leave (claimed receipt, refusal
   receipt, or stored receipt replay).

If the ledger sync fails, the bridge logs a warning but still acknowledges, so
the broker's packet pump is never parked.

A redelivery of an existing job id never spawns a second run: INSERT OR IGNORE
reports no insert, so the bridge answers from the stored row. A duplicate of a
running job replays a claimed receipt with message `already running`. A duplicate
of a terminal job republishes the stored terminal receipt bytes trimmed,
retained, on the result topic. A queued row below `MAX_ATTEMPTS` is re-admitted
and claimed; a queued row that has used all attempts is finished as
`attempts_exhausted`. The bridge also reconciles expired leases in the
background, requeueing rows below the attempt limit and finishing abandoned rows
as `abandoned`.
