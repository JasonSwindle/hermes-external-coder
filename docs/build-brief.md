# Build the pi-runner bridge and its caller

## Goal

Two programs and a test suite that move pi work from a Hermes card to a separate container over the house MQTT broker. No container is built, no broker config changes, no model call is made.

Deliver in `/opt/data/work/pi-runner`: `ledger.py` (SQLite schema and the only writer of job state), `bridge.py` (subscribes, validates, records, spawns, bounds cost and time, publishes receipts), `caller.py` plus an executable `mqtt-req` shim, `tests/` (pytest, offline, stubbed client and stubbed pi-run), and `README.md`.

## Hard constraints

- Standard library only. The MQTT client is the house plugin at `/opt/data/plugins/mqtt/mqtt_client.py`; import it by path, do not copy it, do not modify it. That client is clean-session-only, cannot set a will and refuses a resumed session, so nothing here may assume a durable subscription.[65]
- Clean session, no protocol-5 dependence, no session expiry: a job published while the bridge is down is lost, and the caller learns that from its own deadline.
- No test may open a socket, contact the broker, spawn real pi, or spend anything.
- Do not touch `/opt/data/config.yaml`, the compose file, the broker config, or any running container.
- The box runs Python 3.14, observed with `python3 -V` on moose-prime.

## Job contract

Published to `pi/jobs` at QoS 1, JSON object:

```json
{"v":1,"job_id":"<uuid4>","project":"<dir name under the work root>","task":"<text or @relative path>","tools":"read,bash","timeout_s":900,"max_cost_usd":3.0,"token":"<optional shared secret>"}
```

Validation, each rejecting with a terminal `error` receipt and a distinct reason:

| reason | condition |
|---|---|
| `bad_json` | not JSON, not an object |
| `bad_version` | `v` is not 1 |
| `bad_job_id` | not a uuid4 string |
| `bad_project` | not `^[a-z0-9][a-z0-9._-]{0,63}$`, or the directory does not exist under the work root |
| `bad_task` | empty, or `@path` resolving outside the work root |
| `bad_timeout` | `timeout_s` not an integer in 1..1800 |
| `bad_cost` | `max_cost_usd` missing, non-numeric, negative, or above `MAX_JOB_COST_USD` |
| `bad_tools` | any tool not in `ALLOWED_TOOLS` |
| `unauthorized` | `REQUIRE_TOKEN` is on and `token` does not match |
| `budget_refused` | `max_cost_usd` exceeds the remaining daily budget |
| `attempts_exhausted` | this job id has reached `MAX_ATTEMPTS` |

`ALLOWED_TOOLS` defaults to `read,bash`, `MAX_JOB_COST_USD` to 10.00, `MAX_ATTEMPTS` to 3, all overridable by environment.

## Receipt contract

Published to `pi/results/<job_id>` at QoS 1 with retain, and cleared by the caller after it reads one.

```json
{"v":1,"job_id":"...","state":"claimed|ok|error","reason":null,"exit":0,"verdict":0,"seconds":0.0,"turns":0,"model":"...","cost_usd":0.0,"tokens_in":0,"tokens_out":0,"attempt":1,"out":"logs/pi-<stamp>.out","message":"..."}
```

`reason` is null for `ok`, otherwise one of the intake reasons above plus `timeout_killed`, `cap_killed`, `pi_exit` (carrying pi-run's code), `empty_answer`, `no_changes`, `abandoned` (a lease expired without the run reporting), `bridge_error`.

## Ledger

`ledger.db` in the state directory, WAL mode:

```sql
CREATE TABLE IF NOT EXISTS jobs (
  job_id TEXT PRIMARY KEY, state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
  created_at REAL NOT NULL, claimed_at REAL, lease_expires_at REAL, finished_at REAL,
  exit_code INTEGER, verdict INTEGER, cost_usd REAL DEFAULT 0, tokens_in INTEGER DEFAULT 0,
  tokens_out INTEGER DEFAULT 0, reason TEXT, workdir TEXT, message TEXT, receipt TEXT);
CREATE TABLE IF NOT EXISTS spend (day TEXT PRIMARY KEY, spent_usd REAL NOT NULL DEFAULT 0, reserved_usd REAL NOT NULL DEFAULT 0);
```

States are `queued`, `running`, `ok`, `error`, `dead`. A job reaching `MAX_ATTEMPTS` lands in `dead` and never retries.

Decision, not a fact: the lease is a hold rather than an execution, `lease_expires_at = claimed_at + timeout_s + KILL_MARGIN_S + 60`. At startup and every `RECONCILE_INTERVAL_S`, a `running` row past its lease becomes `error`/`abandoned` with a receipt unless attempts remain, in which case it returns to `queued` — but only once its recorded process tree is gone.

Spend accounting is a decision too: reserve the clamped cap at admission, move it to `spent_usd` at completion using the real cost, release the remainder. Daily ceiling `DAILY_BUDGET_USD`, default 20.00.

## Bridge behaviour, in order

1. Open the ledger, reconcile, then connect and subscribe `pi/jobs` at QoS 1.
2. On a message: decode, validate, then `INSERT OR IGNORE` by `job_id`. If the row exists, a `running` row republishes `claimed`, and an `ok`/`error`/`dead` row republishes its stored receipt verbatim, so nothing executes twice.
3. Admit against the daily budget and attempts, claim with a lease, publish `claimed`, then spawn `pi-run` in its own process group with `PI_TIMEOUT`, `PI_TOOLS`, `PI_BIN` and `PI_MODEL` exported, which are the wrapper's own documented knobs.[61]
4. Tail `<work>/<project>/logs/pi-<stamp>.status.json` every `POLL_INTERVAL_S` (2s) and update the row's cost, tokens and turns; that file is rewritten atomically after each event and accumulates usage and cost per event, with nothing in the wrapper comparing either to a limit.[61] On `cost_usd >= max_cost_usd` signal the process group as `cap_killed`; on the deadline signal it as `timeout_killed`. Decision: the bridge is the only killer, so pi-run's own timer is left unset for a bridge job and pi-run only cleans up.[64]
5. On exit, read the run record, decide `ok` or `error`, write the row, publish the retained receipt, release the reservation, mapping exit 7 to `empty_answer` and exit 8 to `no_changes`.[61]
6. Sweep after every job: root a descendant walk at PID 1 and kill anything that is neither the bridge nor a known live job, logging the count reaped. This exists because namespace creation is unavailable under the target posture.[66]
7. Publish a retained heartbeat to `pi/worker/status` every 15s (`{"ts":...,"state":"idle|busy","job_id":...,"pid":...}`), and refuse to start while a heartbeat younger than 45s exists unless `--force`, which logs why.
8. One log line per bridge action: `claimed`, `cap_killed`, `timeout_killed`, `abandoned`, `reaped`, `refused:<reason>`, `receipt:<state>`.

## Caller behaviour

`mqtt-req job.json`, and `mqtt-req --project X --task Y [--timeout S] [--max-cost USD]`:

1. Subscribe `pi/results/<job_id>` at QoS 1 and wait for the SUBACK before publishing the job, since the measured round trip on this broker is under a millisecond and a fast receipt would otherwise land in a void.[60]
2. Publish, then wait `timeout_s + 60`.
3. On `claimed`, keep waiting unless `--quiet-claimed`. On `ok` or `error`, publish a zero-length retained message to clear the topic, print the receipt, and exit 0 for `ok`, 1 for `error`.
4. If the deadline passes, print `no receipt` with the job id and exit 3; a retry is the same command, because idempotency belongs to the bridge.

## Tests required

Stub the client with an in-memory object exposing `publish`, `subscribe`, `messages` and `aclose`, and stub `pi-run` with a script that writes a status file, sleeps and exits on SIGTERM.

- one test per row of the intake table
- duplicate while running returns `claimed` with no second execution; duplicate after completion replays the stored receipt
- lease expiry with the process gone requeues with attempts incremented; at the maximum it lands `dead` with a receipt
- cap-kill: the status file crosses the cap, the group is signalled, the receipt is `cap_killed`, spend is booked at the real cost
- timeout-kill with no status progress yields `timeout_killed`
- a stub that never settles hits the deadline path rather than hanging
- the daily budget refuses the second job with `budget_refused` and the refusal is in the ledger
- sweep: a stub that double-forks and exits leaves a grandchild that is reaped, and the count is logged
- caller: subscribe precedes publish (assert call order), `claimed` then `ok` exits 0, deadline exits 3, the retained message is cleared

## Acceptance

`python -m pytest -q` green with no network access, `python bridge.py --help` and `./mqtt-req --help` working, and a short README with the exit codes. Report the diff summary, the test count, and every place the spec was ambiguous enough that you had to choose.

## Sources

[60] /opt/data/state/evidence/pi-mqtt/mqtt-roundtrip.txt — MQTT round trip probe, hermes-juno, 2026-12-07
[61] /opt/data/state/evidence/pi-mqtt/pi-run-contract.txt — pi-run contract and exit codes, captured 2026-12-07
[64] /opt/data/state/evidence/pi-mqtt/pi-run-ops.txt — pi-run operational behaviour, captured 2026-12-07
[65] /opt/data/state/evidence/pi-mqtt/client-limits.txt — house MQTT client limits, captured 2026-12-07
[66] /opt/data/state/evidence/pi-mqtt/namespace-probe.txt — namespace creation unavailable, hermes-juno posture, 2026-12-07
