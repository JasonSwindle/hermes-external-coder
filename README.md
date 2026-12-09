# pi-mqtt-bridge (Rust spike)

A time-boxed proof that a Rust bridge can take over the TypeScript bridge's job
intake: subscribe to `pi/jobs` over MQTT v5, validate, write a ledger row, spawn
the engine under a deadline, publish a receipt. Sweep, budget, leases, retries, a
CLI shim, images and cutover are deliberately **not** implemented.

## Layout

```
Cargo.toml          exact `=` pins only
src/lib.rs          shared constants
src/config.rs       env parsing, fail-at-startup
src/validate.rs     port of TypeScript validateJob + canonicalUuid4
src/receipt.rs      makeReceipt shape, reason messages, result topics
src/ledger.rs       one SQLite row per job id; INSERT OR IGNORE dedupe
src/intake.rs       validate + ledger decision, no broker or engine
src/engine.rs       task file + pi-run spawn + deadline kill
src/bridge.rs       MQTT publishes and the per-job task
src/main.rs         v5 connect, subscribe, event-loop poll
tests/intake.rs     one test per reason code, orderings, redelivery
tests/ledger.rs     in-memory ledger behaviour
tests/receipt.rs    receipt shape, messages, topics
```

Line counts (hand-written, `wc -l`): `src/` 1196, `tests/` 711, total 1907.

## Crates and why

| Crate | Why |
|---|---|
| `rumqttc =0.24.0` | MQTT v5 client and externally-polled event loop. `default-features = false` drops rustls because this spike is plain TCP. |
| `rusqlite =0.32.1` (`bundled`) | The ledger. `bundled` means the host needs no system libsqlite3. |
| `tokio =1.41.1` | Runtime for the rumqttc event loop, the per-job task and the child process deadline. |
| `serde =1.0.215` | `Serialize` for the receipt struct, which also pins key order. |
| `serde_json =1.0.133` | Job documents and receipt JSON. |
| `uuid =1.11.0` | The TS `canonicalUuid4` is parse + version-nibble + lowercase-hyphenated output. `Uuid::parse_str`, `get_version_num` and `Display` do exactly that in three lines and reject the same malformed spellings; a hand-rolled hex parser would be ~30 lines of the same check. |

`Cargo.lock` now exists: the operator's host `cargo build` wrote it, and it is
committed. It was not generated here (the authoring container has no cargo), so
this tree cannot regenerate or inspect it locally. The exact `=` pins are what
made that first lock deterministic.

## Configuration

Read once at startup. Missing host/port is a readable error and exit 1.

| Variable | Default | Notes |
|---|---|---|
| `MQTT_HOST` | required | broker host |
| `MQTT_PORT` | required | 1..65535 |
| `MQTT_USERNAME` | unset | if set, credentials are sent (empty password allowed) |
| `MQTT_PASSWORD` | unset | |
| `PI_RUN` | `/opt/pi-runner/pi_run.py` | argv[0] of the engine |
| `PI_BIN` | inherited | passed to the engine when set |
| `PI_MODEL` | inherited | passed to the engine when set |
| `WORK_ROOT` | `/work` | canonicalised; projects must resolve under it |
| `BRIDGE_TOKEN` | unset | if non-empty, jobs must carry the same `token` |
| `MAX_JOB_COST_USD` | `10.0` | per-job cap |
| `STATE_DIR` | `/opt/data/state/pi-runner` | ledger, task files, engine stderr |
| `ALLOWED_TOOLS` | `read,bash` | not in the card's list; the card's "default allowlist" is configurable here |

## Behaviour

1. Connect over MQTT v5 with clean start and session expiry 0; subscribe
   `pi/jobs` at QoS 1. The event loop is polled forever. Because clean start
   discards the session, a CONNACK after the first re-sends the SUBSCRIBE.
2. Validate. The first failure wins, in the order: `bad_json`, `bad_version`,
   `bad_job_id`, `bad_project`, `bad_task`, `bad_timeout`, `bad_cost`,
   `bad_tools`, `unauthorized`.
3. A refusal publishes `state: "error"` with the reason and the TypeScript
   `refusalMessage`, to `pi/results/<job_id>` or `pi/results/invalid` when the
   payload gave no usable id.
4. A valid job is inserted as `state = "running"` (with the `claimed` receipt)
   **before** anything is spawned. `INSERT OR IGNORE` on the `job_id` primary key
   is the dedupe.
5. Spawn `PI_RUN run <project_dir> <task_file>` with cwd in the project,
   `PI_TIMEOUT=0`, `PI_TOOLS=<tools>`, `PI_REQUIRE_EDITS` removed, `PI_BIN` /
   `PI_MODEL` set when configured, stdout ignored and stderr in the state dir.
   An inline task is written to `STATE_DIR/tasks/<job_id>.md`; an `@rel` task is
   passed through as the resolved path, as `_task_file` does.
6. Wait under `timeout_s`; on the deadline kill the child and reap it. The
   terminal receipt is published retained on `pi/results/<job_id>` with
   `state` (`ok` / `error`), `exit`, `reason` (`null`, `pi_exit`,
   `timeout_killed`, `spawn_failed`, `bridge_error`), then the row is updated.
   Terminal receipts set `attempt = 1` and leave `model` / `cost_usd` / token
   fields at their `makeReceipt` defaults; reading the engine's run record is out
   of scope for this spike.

All publishes mirror the TS `publish_receipt`: QoS 1 and retained, including
refusals. The caller clears the retained topic after reading it.

### Redelivery, including during a live run

The row is written before the spawn. A duplicate delivery of a job that has a
row therefore gets `INSERT OR IGNORE` = 0 and is answered **from the row**:

- `state = running` (the live-run case): the stored `claimed` receipt is
  republished and nothing is spawned a second time.
- terminal (`ok` / `error`): the stored terminal receipt is republished
  byte-for-byte.

The terminal receipt is published before the row is updated (the card's stated
order), so a crash in that narrow window leaves the row `running`; a redelivery
then replays `claimed` rather than spawning again.

## Tests

`cargo test` needs no broker and no engine: 49 tests across validation, receipt
shape, ledger dedupe and the intake decision. Temp directories are made by hand
under `std::env::temp_dir()` (no `tempfile` dependency) and removed on drop.
Ledger tests use `Connection::open_in_memory()`.

The case list follows `/work/repo/tests/intake.test.ts`, including
`bad_version` winning over a bad job id, empty/absent `tools` defaulting to the
allowlist, `@rel` inside the project being accepted, and `../` escaping being
refused.

## Operator gates — observed on the host

The authoring container has no rustc or cargo, so **nothing here was compiled by
the author.** The operator's gate ran the commands on the host with
rustc/cargo/clippy 1.83.0 and observed:

```
$ cargo test
   test result: ok. 33 passed; 0 failed        (tests/intake.rs)
   test result: ok.  7 passed; 0 failed        (tests/ledger.rs)
   test result: ok.  9 passed; 0 failed        (tests/receipt.rs)
   -> exit 0, 49 tests, no compiler warnings

$ cargo build --release
   Finished `release` profile [optimized] target(s) in 1m 05s   -> exit 0

$ cargo clippy --all-targets -- -D warnings
error: deref which would be done by auto-deref
  --> src/bridge.rs:37:57
   |
37 |             admit(payload, retained, self.cfg.as_ref(), &*ledger)
   |                                                         ^^^^^^^^ help: try: `&ledger`
   = note: `-D clippy::explicit-auto-deref` implied by `-D warnings`
   -> exit 101
```

Run 1: the test suite and release build were green, with one `explicit-auto-deref` lint.
The clippy fix for `src/main.rs` broke the build (`Bytes::as_bytes`, caught on the host); the revert restored it.
Run 3: tests and build were green, with one `field_reassign_with_default` lint, fixed as suggested.
No broker, engine or receipt round trip ran in any of this.

`cargo fmt --check` has also **not** been run (no rustfmt here), so treat
formatting as hand-written rather than rustfmt-clean. `Cargo.lock` was written by
the host build and is committed; later gates can use `--locked`.

## What could not be verified here

- **A local compile/test/clippy run.** The gate above ran on the host, not here;
  the lint fix made after that report has not itself been compiled. Signatures
  were read from the real crate sources, not guessed.
- **v5 broker interaction**: CONNECT properties, SUBACK, QoS 1 PUBACK, and the
  retained publish/replay round trip. None of it ran.
- **The engine spawn**: argv, cwd, env, stderr redirection, timeout kill and exit
  code mapping. `/opt/pi-runner/pi_run.py` is not present here.
- **The receipt round trip**: publish, retain, caller read and clear.
- **WAL on a real ledger file** (only in-memory SQLite was reasoned about).
- `cargo fmt` in practice; clippy was run by the operator's gate, not here.

## Verified against the crate source, and rough edges

- The card's suggested `rumqttc::v5::mqttbytes::v5::connect::ConnectProperties`
  path does not work in 0.24.0: `connect` is a private module
  (`mod connect;`). The public re-export
  `rumqttc::v5::mqttbytes::v5::ConnectProperties` is used instead.
- `QoS` is `rumqttc::v5::mqttbytes::QoS`, not the distinct root
  `rumqttc::QoS` (that one is the v4 type).
- The deadline kill signals the direct child only. Signalling the whole process
  group needs `libc`/`nix`, which the card did not allow; `sweep` is out of
  scope, so orphaned descendants are a known gap.
- `serde_json` rejects numeric literals that overflow to infinity (e.g. `1e400`)
  as a parse error, so that becomes `bad_json`; JavaScript's `JSON.parse` yields
  `Infinity`, which the TS validator calls `bad_cost`. Extremely unlikely in
  intake traffic, but it is a divergence.
- The event loop calls `publish().await` directly from the handler with a request
  channel of 64. A burst larger than that while the loop is the only poller could
  block; the job task also publishes, so the cap is ample for a spike but is not
  a queue.
- A retained inbound job message is ignored, matching the TS comment that a
  retained job would replay forever.
- `ALLOWED_TOOLS` and the `STATE_DIR` default are choices made here: the card
  named neither a default state directory nor an allowlist variable.
