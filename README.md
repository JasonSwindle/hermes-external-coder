# hermes-external-coder

Runs a coding agent in its own container, fed by MQTT jobs, so the work never happens inside the Hermes gateway's process or its memory cap.

Built on [pi](https://docs.pi.dev) as the engine. The design is engine-agnostic: the bridge knows a runner, not pi. The image follows pi's own containerization guide: a pinned node base, the packages needed to run shell tooling, and the engine installed from npm rather than vendored.[100]

## Why

A coding agent run is memory-hungry and, in the usual setup, it is a child of the same process tree as the gateway that supervises it. A loaded task board plus one large run is enough to put that tree against its cap, and on a host without swap the failure is a wedge rather than a clean kill. Moving the engine into its own container with its own cap separates the two: the gateway can be capped tightly because the expensive part no longer lives there.

## Shape

```mermaid
flowchart TB
  subgraph G["gateway container"]
    CARD["card worker"] --> REQ["mqtt-req"]
  end
  subgraph P["pi-runner container - 2 GiB"]
    BR["bridge"] --> LED[("ledger.db")]
    BR --> WRAP["pi-run"] --> PI["pi"]
  end
  REQ -- "job / QoS 1" --> BROKER[("mosquitto")]
  BROKER --> BR
  BR -- "receipt, retained" --> BROKER
  BROKER --> REQ
```

The caller subscribes to its result topic, waits for the subscription acknowledgement, then publishes. The bridge records the job, runs it, and answers on `pi/results/<job_id>` with a retained receipt the caller clears when it has read one.

## Layout

```text
src/hermes_external_coder/   bridge.py  ledger.py  caller.py  house.py
bin/mqtt-req                 script shim; resolves src/ and calls caller.main()
vendor/                      third-party code, copied verbatim (see vendor/README.md)
  pi-run
  mqtt/mqtt_client.py  mqtt/mqtt_codec.py
docker/                      Dockerfile and the compose service block
tests/  scripts/  docs/
pyproject.toml               package metadata; console script mqtt-req -> caller:main
```

`pip install -e .` gives the `mqtt-req` console script; `bin/mqtt-req` exists because the deployed container runs the package from `src/` without installing it. `pytest` run from the repository root needs no `PYTHONPATH`: the root `conftest.py` puts `src/` on `sys.path`.

## Contract

Job, published to `pi/jobs`:

```json
{"v":1,"job_id":"<uuid4>","project":"kanban/workspaces/example","task":"@.pi-task.md",
 "tools":"read,bash,edit","timeout_s":900,"max_cost_usd":3.0}
```

`project` is a directory under the work root; `task` is text or `@<path>` relative to that project.

Receipt, published to `pi/results/<job_id>` and retained:

```json
{"v":1,"job_id":"...","state":"claimed|ok|error","reason":null,"exit":0,"verdict":0,
 "seconds":1.8,"turns":1,"model":"...","cost_usd":0.00013,"tokens_in":866,"tokens_out":3}
```

`reason` is `null` on success, otherwise one of the intake refusals (`bad_json`, `bad_version`, `bad_job_id`, `bad_project`, `bad_task`, `bad_timeout`, `bad_cost`, `bad_tools`, `unauthorized`, `budget_refused`, `attempts_exhausted`) or a run outcome (`timeout_killed`, `cap_killed`, `pi_exit`, `empty_answer`, `no_changes`, `abandoned`, `bridge_error`).

## Ledger

SQLite, WAL, in the state directory. States are `queued`, `running`, `ok`, `error`, `dead`. A claim is a **lease** — `claimed_at + timeout + kill margin` — not an execution: a run whose lease expires is reconciled rather than trusted, and a job that keeps failing lands in `dead` instead of retrying forever. Spend is reserved at admission, settled at completion, and the daily counter lives in the ledger so a restart cannot reset it.

## Running it

```sh
docker build -t pi-runner:dev -f docker/Dockerfile .
```

The service block is in `docker/pi-runner-service.yml`. It expects the broker credentials in the compose environment, a work root at `/work`, a state directory at `/state`, and a read-only credential at `/home/pi/.pi/agent/auth.json`.

```sh
mqtt-req --project kanban/workspaces/example --task @.pi-task.md --tools read,bash,edit
```

`mqtt-req` exits 0 on `ok`, 1 on `error`, 3 when no receipt arrives, 4 when the broker refuses the connection.

## Safety properties, and what they are worth

- **The sweep refuses to walk from PID 1 unless it *is* PID 1.** In production the bridge is the container's init, where a pid-1-rooted walk reaps exactly the orphans. Anywhere else the same walk would kill the host's neighbours — it did, repeatedly, before the guard existed.
- **The bridge is the only killer.** pi-run's own timer is disabled for a bridge job; the bridge signals on the deadline or the cost cap and the wrapper cleans up.
- **A stale project lock is swept** when it is older than the job's own limit, because a hard kill skips the wrapper's lock cleanup and every later job on that project then exits 4.
- **Tools are allowlisted** by the service, not by the caller.

## Known limits

- The broker has **no ACL**: any authenticated client can publish a job, and a job is model spend. A shared secret in the payload is the intended mitigation and is not enforced by default.
- **Clean session.** A job published while the bridge is down is lost; the caller republishes the same job id for a minute, and the bridge dedupes on it.
- Scratch workspaces are deleted when their card completes, so run artifacts do not survive. Card-owned directories keep theirs.
- Untested through this path, and marked [unverified] for that reason: a **git-backed project** (every run so far had `vcs=none`), and **two jobs at once**.

## Provenance

Every claim above can be checked against the code in this repository:

| claim | where |
|---|---|
| job and receipt schema, reason enum | `src/hermes_external_coder/bridge.py` — `INTAKE_REASONS`, `RUN_REASONS`, `handle_message` |
| lease, attempts, dead-letter, spend counter | `src/hermes_external_coder/ledger.py` |
| pid-1 sweep guard | `src/hermes_external_coder/bridge.py` — `sweep()`, and `tests/test_bridge.py::test_sweep_refuses_to_walk_from_pid1` |
| stale lock sweep | `src/hermes_external_coder/bridge.py` — `_sweep_stale_lock`, `tests/test_bridge.py::test_stale_lock_is_swept_and_fresh_is_kept` |
| bridge is the only killer | `src/hermes_external_coder/bridge.py` — `_spawn_default` sets `PI_TIMEOUT=0`; `_terminate` signals |
| tools allowlisted by the service | `src/hermes_external_coder/bridge.py` — `ALLOWED_TOOLS`, and `docker/pi-runner-service.yml` |
| logging contract | `src/hermes_external_coder/bridge.py` — `setup_logging`, `_PlainFormatter` |
| engine container recipe | `docker/Dockerfile`, following the pi containerization guide[100] |
| exit codes | `src/hermes_external_coder/caller.py` — `request()` |

Two claims are marked **unverified** because nothing in this repository can back them: that a git-backed project works through this path, and that two jobs run correctly at once. Neither has been exercised.

## License

Not yet chosen.

## Sources

[100] https://docs.pi.dev/latest/containerization — pi containerization guide
