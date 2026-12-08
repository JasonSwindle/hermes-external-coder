# Port the bridge to TypeScript

This repository is Python. Port it to TypeScript on a branch, at parity, so that the deployed image carries one runtime instead of two.

## Ground rules

- Work on a branch named `ts-port`, created from `main`. **Do not commit. Do not push. Do not touch `main`.**
- The Python implementation is the specification. Read it before writing anything: `src/hermes_external_coder/{bridge,ledger,caller,house}.py` and `tests/`.
- One dependency, `mqtt@5.17.0`. Everything else is Node built-in: `node:sqlite`, `node:test`, `node:readline`, `node:child_process`, `node:fs`.[113]
- Node 24 runs TypeScript directly by stripping types, so there is **no build step and no `tsc` in the run path**. `tsconfig.json` exists for editor and type-check only, with `"noEmit": true`. Do not add a bundler.[113]
- Use ES modules (`"type": "module"`).
- Nothing may print without `LOG_FORMAT`/`LOG_LEVEL` being honoured the same way Python does: `access` keeps INFO bare and prefixes warnings, `json` emits one object per line, and both reject an unknown value with a message naming the accepted ones.

## Layout

```
src/hermes_external_coder/bridge.ts
src/hermes_external_coder/ledger.ts
src/hermes_external_coder/caller.ts
src/hermes_external_coder/mqtt.ts        the client wrapper, replacing house.py
src/hermes_external_coder/config.ts
bin/mqtt-req                             node shim, same flags and exit codes
tests/*.test.ts                          node:test, mirroring the Python cases
package.json  tsconfig.json  .gitignore
```

## Behaviour to reproduce exactly

**Intake.** Every rejection with its own reason string: `bad_json`, `bad_version`, `bad_job_id`, `bad_project`, `bad_task`, `bad_timeout`, `bad_cost`, `bad_tools`, `unauthorized`, `budget_refused`, `attempts_exhausted`. Project names accept one or two path segments and must resolve inside the work root; traversal is `bad_project`. An `@path` task resolves **inside the project**, not the work root.

**Receipt.** `{v, job_id, state: claimed|ok|error, reason, exit, verdict, seconds, turns, model, cost_usd, tokens_in, tokens_out, attempt, out, message}`, published to `pi/results/<job_id>` at QoS 1 with retain, cleared by the caller with a zero-length retained publish.

**Ledger.** SQLite with `jobs` and `spend` tables, WAL. States `queued`, `running`, `ok`, `error`, `dead`. A claim is a lease: `claimed_at + timeout_s + kill_margin_s + 60`. Reconcile treats an expired `running` row as `abandoned` unless attempts remain, in which case it requeues. Spend is reserved at admission and settled at completion against the real cost.

**Execution.** Spawn `PI_RUN run <project> <taskfile>` with `PI_TIMEOUT=0` (the bridge owns time), `PI_TOOLS`, `PI_BIN`, `PI_MODEL`, its own process group, and stderr to a per-job file in the state directory. Poll the run's `logs/pi-*.status.json` every 2s for cost and tokens; kill the process group at the cap or the deadline. The bridge is the only killer.

**Sweep.** After every job, walk descendants from PID 1 and kill anything that is neither the bridge nor a live job — **but refuse when the root is PID 1 and the process is not init**, logging `sweep_refused`. This guard is load-bearing: without it a test run kills the host's neighbours.

**Stale lock.** Before spawning, remove the project's `.pi-run.lock` if it is older than `max(900, timeout_s + 120)` seconds, logging `lock_swept` with the age.

**Heartbeat.** Retained on `pi/worker/status` every 15s, stale after 45s. On start, an incumbent heartbeat younger than the window is waited out (up to the window plus 10s) rather than exiting. On clean exit, publish a zero-length retained message to clear it.

**Caller.** Subscribe to the result topic, await SUBACK, publish, then wait `timeout_s + 60`. Republish the same job id every 10s while no `claimed` has arrived, up to six times — the bridge dedupes, so a repeat cannot run twice. Exit 0 on `ok`, 1 on `error`, 3 when no receipt arrives, 4 when the broker refuses.

**MQTT specifics `mqtt.js` gets wrong by default.** Set `protocolVersion: 5` explicitly; it defaults to 4, where session expiry does not exist. Use `customHandleAcks` and call `done()` only after the ledger write is fsynced, because the library otherwise acknowledges before the handler returns.[113]

## Tests

Mirror the 29 Python cases with `node:test`, offline, against a stubbed client and a stub runner script. Run them with `node --test tests/`. Add one case the Python suite lacks: a job whose publish is refused by the broker exits 4 rather than hanging.

`npm run typecheck` (`tsc --noEmit`) is part of the definition of done. Node strips types without checking them, so a green test run alone does not prove the port is type-correct.

## Report

The files written, the test count and the command, every behaviour you could not reproduce and why, and anything in the Python you judged a bug rather than a specification — say what you did instead and why.

## Sources

[113] /opt/data/state/evidence/pi-runner/node-capabilities.txt — Node capabilities in the pi-runner image, 2026-12-08
