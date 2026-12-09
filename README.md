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
src/hermes_external_coder/   bridge.ts  ledger.ts  caller.ts  mqtt.ts  config.ts  json.ts
bin/mqtt-req                 shell shim for the extensionless deployed name
bin/mqtt-req.ts              Node entry point; loads broker settings and calls the caller
vendor/                      third-party code, copied verbatim (see vendor/README.md)
  pi_run.py
  mqtt/mqtt_client.py  mqtt/mqtt_codec.py
docker/                      Dockerfile and the compose service block
tests/  scripts/  docs/
package.json                 the one dependency (mqtt); `npm test` and `npm run typecheck`
```

`node --test tests/` runs the suite from the repository root with no build step and no `PYTHONPATH` — Node 24 strips the types when it loads a `.ts` file. `npm run typecheck` is the check that Node does *not* perform: it runs `tsc --noEmit`, because passing tests say nothing about type correctness when the runtime ignores the annotations.

The Python implementation (`bridge.py`, `ledger.py`, `caller.py`, `house.py`) is still in the tree on this branch as the behavioural reference. It is not what runs, and it goes away once the TypeScript bridge has held in production.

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
 "seconds":1.8,"turns":1,"model":"...","cost_usd":0.00013,"tokens_in":866,"tokens_out":3,
 "stop_reason":"stop"}
```

`reason` is `null` on success, otherwise one of the intake refusals (`bad_json`, `bad_version`, `bad_job_id`, `bad_project`, `bad_task`, `bad_timeout`, `bad_cost`, `bad_tools`, `unauthorized`, `budget_refused`, `attempts_exhausted`) or a run outcome (`timeout_killed`, `cap_killed`, `pi_exit`, `spawn_failed`, `empty_answer`, `no_changes`, `abandoned`, `bridge_error`).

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
- Untested through this path: **two live jobs at once** against the same project, and the ledger's spend accounting under contention. Both bridges now carry a suite proof that a finishing job's sweep does not kill its sibling (`tests/bridge.test.ts`, and `tests/test_bridge.py` for the reference implementation); what that proof does not cover is a real container run of two jobs.

## Provenance

Every claim above can be checked against the code in this repository:

| claim | where |
|---|---|
| job and receipt schema, reason enum | `src/hermes_external_coder/bridge.ts` — the intake and run reason lists, `handleMessage` |
| lease, attempts, dead-letter, spend counter | `src/hermes_external_coder/ledger.ts` |
| pid-1 sweep guard | `src/hermes_external_coder/bridge.ts` — `sweep()`, and `tests/bridge.test.ts` |
| stale lock sweep | `src/hermes_external_coder/bridge.ts` — the stale-lock sweep, and `tests/bridge.test.ts` |
| the sweep spares a live job's whole tree | `src/hermes_external_coder/bridge.ts` — `sweep()` shields each live job's descendants and their groups, and `tests/bridge.test.ts` |
| bridge is the only killer | `src/hermes_external_coder/bridge.ts` — the spawn sets `PI_TIMEOUT=0`; termination signals the group |
| tools allowlisted by the service | `src/hermes_external_coder/config.ts`, and `docker/pi-runner-service.yml` |
| logging contract | `src/hermes_external_coder/bridge.ts` and `config.ts` — level and format validation, JSON lines |
| protocol 5 and deferred acks | `src/hermes_external_coder/mqtt.ts` — `protocolVersion: 5`, `customHandleAcks` |
| engine container recipe | `docker/Dockerfile`, following the pi containerization guide[100] |
| exit codes | `src/hermes_external_coder/caller.ts` |

Two jobs at once was listed here as **[unverified]**, and the sweep was why: a job that finished first killed its sibling's worker, because the shield named the wrapper's process group and pi runs in a session of its own. Both implementations now shield each live job's whole process tree, and the suites assert the outcome rather than the mechanism — two jobs published back to back both return `state: ok`, and a sweep triggered while a job is live leaves that job's tree alive. What is still unverified is a *live* container run of two jobs against the same project, and the ledger's spend accounting under contention. The git-backed path, previously listed here as unproven, has a proof: a card ran pi against a real repository, the run record carried `vcs: git` with a non-empty `changed_paths`, and the project's own gate passed afterwards.

## License

Not yet chosen.

## Sources

[100] https://docs.pi.dev/latest/containerization — pi containerization guide
