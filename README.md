# external-coder

The box's coding lane, as one self-contained binary. It subscribes to the configured job topic over MQTT v5 (default `coder/jobs`), validates, writes a ledger row, spawns the pi engine under a deadline and publishes a receipt; the same file is the `req` client callers use to submit work, and the `run` engine driver that replaces `vendor/pi_run.py`. No Python, no Node, no runtime libc.

Status: deployed. The container `external-coder` has run `hermes-external-coder:0.1.0` since 2026-12-10, serving cards. What stays behind as the revert is named under [Rollback](#rollback).

## Documentation

The published documentation site is at
[https://jasonswindle.github.io/hermes-external-coder/](https://jasonswindle.github.io/hermes-external-coder/install/).
Its source lives in this repository under [`docs/`](docs/) and is built with
Astro and Starlight.

## Layout

```
Cargo.toml          exact `=` pins only
src/lib.rs          shared limits
src/config.rs       env parsing, fail-at-startup
src/logging.rs      access/JSON action lines for the container
src/validate.rs     port of TypeScript validateJob + canonicalUuid4
src/receipt.rs      makeReceipt shape, reason messages, result topics
src/ledger.rs       one SQLite row per job id; INSERT OR IGNORE dedupe
src/intake.rs       validate + ledger decision, no broker or engine
src/engine.rs       task file + pi-run spawn + deadline kill
src/bridge.rs       MQTT publishes and the per-job task
src/bridge_run.rs   v5 connect, subscribe, event-loop poll
src/caller.rs       mqtt-req client, argv parsing, transport abstraction
src/run.rs          pi-run v5 port: lock, spawn, status/run/trace, gates
src/main.rs         argv[0] and subcommand dispatch
tests/intake.rs     one test per reason code, orderings, redelivery
tests/bridge.rs     daemon loop: ack order, refusals, duplicates, stub smoke
tests/ledger.rs     in-memory ledger behaviour
tests/receipt.rs    receipt shape, messages, topics
tests/req.rs        client exit codes, ordering, republish cap, retained clear
tests/run.rs        run argv/env/files, event fold, gates, lock and signals
```

## Image

`docker/Dockerfile.rust` builds the deployable image. The build context is the
repository root:

```sh
docker build -f docker/Dockerfile.rust -t hermes-external-coder:0.1.0 .
```

The final stage is `gcr.io/distroless/cc-debian12:nonroot`: Debian 12 with glibc,
but no shell, no Python and no Node. The container runs as uid/gid 1000 with
`HOME=/home/pi`. `docker run --entrypoint sh` fails there, which is the gate we
want; `bash` is still present because pi's `bash` tool needs a shell, and `sh` is
deliberately not shipped.

`pi` is the one executable in the image that is not built from this repository.
It is not the npm package (that is JavaScript run by Node); it is the
bun-compiled standalone binary from the v1.8.0 release, so it ships its own
runtime and needs the image's glibc, not Node. The whole `pi/` tree is copied to
`/opt/external-coder/pi` so the binary's `assets/`, `theme/`, `export-html/`,
`native/`, `docs/` and `examples/` directories and its WASM asset stay beside it.

`git` is present because `src/run.rs` measures `changed_paths` with
`git status --porcelain`. A static git does not exist, so Debian's git and its
`ldd` closure are copied; the same applies to `/bin/bash`. `ripgrep` backs pi's
search and bash tooling.

The Rust binary is built for `x86_64-unknown-linux-musl`, which is statically linked. That is a product choice — one file, no runtime libc, nothing to match against the base and nothing to patch — not a toolchain limitation: the build stage and the runtime base are both Debian 12 / glibc 2.36, so a gnu build would work, and the constraint it would bring back is that builder and runtime must stay on the same Debian release. `rusqlite` is `bundled`, so the musl C toolchain is installed in the build stage.

| measured | value |
|---|---|
| Rust binary (`external-coder`, musl) | 5,577,784 bytes |
| `pi/pi` | 123,492,528 bytes |
| image `hermes-external-coder:0.1.0` | 174,576,397 bytes |
| previous TypeScript image `pi-runner:dev` | 589,863,273 bytes |
| idle RSS, deployed container | 15.0 MB (previous TypeScript bridge: 67 MB; Python bridge: 26 MB) |

## Invocation

The single binary is installed as `external-coder`, with a compatibility symlink
named `mqtt-req`:

```
external-coder bridge                 # the long-running MQTT bridge
external-coder req --project P --task T
external-coder run P task.md [--dry-run]
external-coder status P
external-coder parse stream.jsonl
mqtt-req --project P --task T         # argv[0] selects client mode
mqtt-req job.json
```

A bare `external-coder`, `external-coder --help` / `-h` prints the dispatch usage
and exits 0. A bare `mqtt-req` (or `external-coder req`) and its `--help` print
the client usage and exit 0. Usage is handled before any broker configuration is
read; help resolves only the topic variables, so it works without credentials.
Configuration errors name both the variable and the mode that needed it.

`req` accepts `--project`, `--task` (literal or `@file`), `--tools`, `--timeout`,
`--max-cost`, `--job-file`, `--token`, `--quiet-claimed`, `--host`, `--port`,
`-h/--help`, and one bare positional job file. It validates before connecting,
subscribes to `<RESULT_PREFIX><canonical job_id>` (waiting for the SUBACK), then
publishes to `JOB_TOPIC` at QoS 1. With no overrides those are
`coder/results/<id>` and `coder/jobs`. The same bytes are republished every 10 s, at
most **6** times (7 publishes total), until a claimed or terminal receipt arrives.
A terminal receipt is cleared with a 0-byte retained publish before it is printed.

Exit codes: `0` success receipt, `1` error receipt, `2` usage or job-file error,
`3` no terminal receipt before the deadline, `4` validation refusal, connect /
subscribe / publish failure, or missing broker configuration. A validation
refusal prints only `mqtt-req: <reason code>` and publishes nothing.

Line counts (hand-written, `wc -l`): `src/` 4525, `tests/` 2429, total 6954.

## Running it on the box

`/opt/data/scripts/mqtt-req` is a symlink to the installed `external-coder`. The
binary dispatches on `argv[0]`, so a card's invocation and the daemon are one
artifact.

Because a symlink cannot export environment, client mode reads the broker from
the process environment and, when `MQTT_HOST` is absent, from `/opt/data/.env`
(override the path with `EXTERNAL_CODER_ENV_FILE`). `MQTT_HERMES_URL`
(`tcp://host:port`), `MQTT_HERMES_USER` and `MQTT_HERMES_PASSWORD` are accepted
as legacy spellings. The process environment wins over the file.

Client mode validates only what the caller can know: it does not require
`WORK_ROOT` to exist, it does not resolve `@task` paths against the caller's
filesystem, and it enforces `ALLOWED_TOOLS` only when that variable is set. The
bridge remains the authority that decides `bad_project`, `bad_task` and
`bad_tools` on intake.

The image ships `bash` but not `sh`, and no coreutils: jobs get `bash` builtins,
`git` and `rg`, not `ls`, `cat` or `head`.

## `external-coder bridge`

`external-coder bridge [flags]` is the long-running service. It reads the broker
from `MQTT_HOST` / `MQTT_PORT` (or `--host` / `--port`), applies the flags over
the environment config, creates `STATE_DIR`, opens the ledger, repairs a previous
life's reservations, refuses to fight a fresh heartbeat, subscribes, publishes
`idle`, and serves.

Flags:

```
--force                start over a fresh heartbeat instead of waiting it out
--work-root PATH       override WORK_ROOT
--state-dir PATH       override STATE_DIR
--host HOST            override MQTT_HOST
--port PORT            override MQTT_PORT (1..65535)
--no-sweep             never sweep orphan processes after a job
--log-level LEVEL      DEBUG, INFO, WARNING, ERROR or CRITICAL
--log-format FORMAT    access (default) or json
-h, --help             print the usage and exit 0
```

`access` writes one human line per action, `<event> job=<id-or-dash>` followed by
` key=value`; INFO/DEBUG have no prefix, WARNING and above get a
`WARNING `/`ERROR ` prefix. `json` writes one object per line at every level,
`{"level":"info","ts":"2026-12-10T02:11:32+0000","event":"claimed","job":"<id>",...}`,
with local time and a numeric offset. Action lines go to stdout; warnings and
errors go to stderr so the stdout stream stays the action log.

The heartbeat is retained on `HEARTBEAT_TOPIC`: `idle` (or `busy` with the live
job id), every `HEARTBEAT_INTERVAL_S` (15 s by default). On exit the retained
topic is cleared with a 0-byte publish. At startup the bridge probes that topic;
if a heartbeat younger than `HEARTBEAT_STALE_S` is there, it waits (in 2 s steps)
for it to go stale before taking over, and with `--force` it starts immediately.

`TOPIC_NS` names the wire namespace and defaults to `coder`; it derives the job
topic, result prefix, invalid-result topic and heartbeat topic. The four
per-topic variables `JOB_TOPIC`, `RESULT_PREFIX`, `INVALID_RESULT_TOPIC` and
`HEARTBEAT_TOPIC` override those derived values individually. That lets a second bridge run beside the deployed one without stealing its jobs or fighting over its retained status. With the default namespace the names are `coder/jobs`, `coder/results/`, `coder/results/invalid` and `coder/worker/status`.

Each bridge identifies itself to the broker as `ec-bridge-<namespace>-<pid>-<8-hex random>` (the namespace is sanitized to `[A-Za-z0-9_-]` and capped at 24 characters). That replaces the old `pi-bridge-<pid>` format, which collided because both lane containers run as PID 1 [326].

Exit codes: `0` clean shutdown, `1` configuration or connect/subscribe error,
`2` usage error, `3` refused because a fresh heartbeat still holds the topic.

## `run`: the pi-run v5 port

`external-coder run <project> <task-file|-> [--dry-run]` is a behavioural port of
`vendor/pi_run.py`. It writes the same `logs/pi-<stamp>.{jsonl,status.json,out,diag,run.json}`
files, passes the same argv to `pi` (`-p`, task, `--mode json`, model, optional
`--tools`, session flag), and uses the same preflight order, DeepSeek credential
rule, atomic-mkdir lock, event fold, usage/cost arithmetic, git change
measurement, status cadence and gate chain. The status document deliberately has
no `cost` key, exactly like the reference, so the bridge's live-cost reader sees
0 until the run record lands.

Exit codes are the wrapper's: 2 usage/bad input, 3 credential, 4 lock held,
5 timeout, 6 pi failed/incomplete/unmeasurable, 7 empty answer, 8 no change under
`PI_REQUIRE_EDITS=1`, 9 aborted/error, 10 length. `status` prints the newest
status file; `parse` replays a stream and exits with its verdict (0/9/10).

SIGINT/SIGTERM set an atomic flag; the loop kills pi's process group and the
descendant snapshot, finishes the record, and the lock guard removes the lock in
`Drop`. SIGKILL cannot be caught, so a SIGKILLed wrapper leaves `.pi-run.lock`
behind, as the reference does.

**Accepted delta:** `refresh_trace_dashboard` is not ported. The reference runs
`$HOME/.pi/.../trace_to_html.py` through `sys.executable`; doing that here would
reintroduce the Python dependency. The operator decides whether to port the
renderer separately. This is the only intentional behavioural difference.

## Crates and why

| Crate | Why |
|---|---|
| `rumqttc =0.25.1` | MQTT v5 client and externally-polled event loop. `default-features = false` drops rustls because this spike is plain TCP. `set_outgoing_inflight_upper_limit(64)` bounds `outgoing_pub`, which otherwise defaults to 65,536 slots of `Option<Publish>` (14,336 kB resident). |
| `rusqlite =0.32.1` (`bundled`) | The ledger. `bundled` means the host needs no system libsqlite3. |
| `tokio =1.41.1` | Runtime for the rumqttc event loop, the per-job task and the child process deadline. |
| `serde =1.0.215` | `Serialize` for the receipt struct, which also pins key order. |
| `serde_json =1.0.133` | Job documents and receipt JSON. |
| `uuid =1.11.0` | The TS `canonicalUuid4` is parse + version-nibble + lowercase-hyphenated output. `Uuid::parse_str`, `get_version_num` and `Display` do exactly that in three lines and reject the same malformed spellings; a hand-rolled hex parser would be ~30 lines of the same check. |
| `libc =0.2` | The `run` driver needs `kill`/`killpg`, `gmtime_r`, `poll` and `access`; 0.2.191 was already in the lockfile as a transitive dependency. No other crate was added. |

`Cargo.lock` now exists: the operator's host `cargo build` wrote it, and it is
committed. The exact `=` pins are what made that first lock deterministic. A
later re-resolve selected the highest versions compatible with the Rust 1.83
gate (for example `backtrace 0.3.76`, `ahash 0.8.11`, `addr2line 0.25.1`), because
the first lock had picked transitive releases whose manifests require newer
cargo/edition features. Every version in the lock remains exact.

## Configuration

Read once at startup. Missing host/port is a readable error and exit 1.

| Variable | Default | Notes |
|---|---|---|
| `MQTT_HOST` | required | broker host |
| `MQTT_PORT` | required | 1..65535 |
| `MQTT_USERNAME` | unset | if set, credentials are sent (empty password allowed) |
| `MQTT_PASSWORD` | unset | |
| `PI_RUN` | `/opt/external-coder/bin/external-coder` in the image | argv[0] of the engine |
| `PI_BIN` | inherited | passed to the engine when set (`/opt/external-coder/pi/pi` in the image) |
| `PI_MODEL` | inherited | passed to the engine when set |
| `WORK_ROOT` | `/work` | canonicalised; projects must resolve under it |
| `BRIDGE_TOKEN` | unset | if non-empty, jobs must carry the same `token` |
| `MAX_JOB_COST_USD` | `10.0` | per-job cap |
| `STATE_DIR` | `/state` in the image | ledger, task files, engine stderr |
| `ALLOWED_TOOLS` | `read,bash` | not in the card's list; the card's "default allowlist" is configurable here |
| `TOPIC_NS` | `coder` | namespace that derives all four topic names |
| `JOB_TOPIC` | `{TOPIC_NS}/jobs` | where the bridge subscribes and `req` publishes |
| `RESULT_PREFIX` | `{TOPIC_NS}/results/` | prefix for `<RESULT_PREFIX><job_id>` receipts |
| `INVALID_RESULT_TOPIC` | `{TOPIC_NS}/results/invalid` | receipts whose payload gave no usable job id |
| `HEARTBEAT_TOPIC` | `{TOPIC_NS}/worker/status` | retained idle/busy status and the incumbent probe |

### Harness modules

Harness modules are TOML manifests loaded from `HARNESS_DIR` (default
`/etc/external-coder/harnesses`). `HARNESS` selects a module by name; unset
(or `pi`) selects the built-in `pi`, which is implemented in code and is **not**
a TOML manifest. `docker/harnesses/dsh.toml` ships the dsh module.
`external-coder harness list [--json]` lists manifest modules. Known argv
placeholders are `{perms}`, `{model}`, `{task}` (`stdin = "none"` only),
`{tools}` (`stream = "pi-jsonl"` only), and `{project}`; placeholders are whole
argv elements and are never split or interpolated.

## Behaviour

1. Connect over MQTT v5 with clean start and session expiry 0; subscribe
   `JOB_TOPIC` at QoS 1. The event loop is polled forever. Because clean start
   discards the session, a CONNACK after the first re-sends the SUBSCRIBE.
2. Validate. The first failure wins, in the order: `bad_json`, `bad_version`,
   `bad_job_id`, `bad_project`, `bad_task`, `bad_timeout`, `bad_cost`,
   `bad_tools`, `unauthorized`.
3. A refusal publishes `state: "error"` with the reason and the TypeScript
   `refusalMessage`, to `<RESULT_PREFIX><job_id>` or `INVALID_RESULT_TOPIC` when
   the payload gave no usable id.
4. A valid job is inserted as `state = "running"` (with the `claimed` receipt)
   **before** anything is spawned. `INSERT OR IGNORE` on the `job_id` primary key
   is the dedupe.
5. Spawn `PI_RUN run <project_dir> <task_file>` with cwd in the project,
   `PI_TIMEOUT=0`, `PI_TOOLS=<tools>`, `PI_REQUIRE_EDITS` removed, `PI_BIN` /
   `PI_MODEL` set when configured, stdout ignored and stderr in the state dir.
   An inline task is written to `STATE_DIR/tasks/<job_id>.md`; an `@rel` task is
   passed through as the resolved path, as `_task_file` does.
6. Wait under `timeout_s`; on the deadline kill the child and reap it. The
   terminal receipt is published retained on `<RESULT_PREFIX><job_id>` with
   `state` (`ok` / `error`), `exit`, `reason` (`null`, `pi_exit`,
   `timeout_killed`, `spawn_failed`, `bridge_error`), after the terminal row is
   written and synced.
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

`Bridge::finish` writes the terminal row (`settle_job`, `ledger.finish`) and
syncs it before publishing the retained terminal receipt. A crash in that window
leaves a terminal row whose stored receipt a redelivery replays rather than
spawning again.

## Daemon loop, acknowledgement order and the stub client

`external-coder bridge` builds a client, hands it to `Bridge`, and runs
`Bridge::serve`: poll `Client::next_message`, handle each inbound `JOB_TOPIC`
message, and keep polling after a timeout. `None` is a timeout, not a shutdown;
a reconnecting broker may deliver work later. A claimed job is spawned on its own
task so the event loop keeps polling while the engine runs.

The acknowledgement order is fixed for every arm of `handle_message`:

1. `intake` validates and writes the durable ledger row (or the refusal row).
2. `Ledger::sync` flushes it.
3. The inbound message is acked.
4. Only then does the first outbound publish (claimed, refusal, or stored
   receipt replay) leave.

A sync error is logged but never suppresses the ack: holding the PUBACK would
park the broker's packet pump. In tests `Ledger::sync` is a no-op for `:memory:`,
so the ordering is asserted through the ack probe and the stub's event log.

`BRIDGE_CLIENT=stub` selects the deterministic in-process `StubClient` instead of
the MQTT connector. The bridge smoke test (and `tests/bridge.rs`) drives the same
`serve` loop with a shell stub as `PI_RUN`. The environment is:

| Variable | Purpose |
|---|---|
| `BRIDGE_CLIENT=stub` | select the stub client |
| `BRIDGE_STUB_JOB` | path to the one job JSON payload to deliver |
| `BRIDGE_STUB_EVENTS` | path to the JSON-lines event log (subscribe/publish/ack) |
| `MQTT_HOST`, `MQTT_PORT` | required by `Config`; no connection is made in stub mode |
| `WORK_ROOT` | must contain the job's `project` directory |
| `STATE_DIR` | ledger, task files and engine stderr |
| `PI_RUN` | engine stub, invoked as `PI_RUN run <project_dir> <task_file>` |
| `ALLOWED_TOOLS` | tool allowlist; the smoke test uses `read,bash` |

In-process tests also use `StubClient::push_message` / `push_retained` to queue
duplicates and `StubClient::deliver_retained` for a retained job, so retained and
redelivery cases still go through `serve` rather than a private shortcut.

## Tests

`cargo test` needs no broker and no engine: 185 tests across the validation,
receipt shape, ledger dedupe, intake, run and client suites, plus the daemon-loop
cases in `tests/bridge.rs` (in-process stub client and shell `PI_RUN`, so the ack order,
redelivery and the stub smoke run are asserted from an observed event log). The
24 client acceptance tests in `tests/req.rs` use an in-memory broker. Temp directories are made by hand
under `std::env::temp_dir()` (no `tempfile` dependency) and removed on drop.
Ledger tests use `Connection::open_in_memory()`.

The case list follows `/work/repo/tests/intake.test.ts`, including
`bad_version` winning over a bad job id, empty/absent `tools` defaulting to the
allowlist, `@rel` inside the project being accepted, and `../` escaping being
refused.

## Operator gates — host compile/tests, then a live local smoke run

The authoring container has no rustc or cargo, so **nothing here was compiled by
the author.** Two things ran elsewhere: the operator's compile/test gate, then a
live smoke run against a local broker.

### Compile/test gate (host)

The operator's gate ran the commands on the host with rustc/cargo/clippy 1.83.0
and observed:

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
The compile/test gate involved no broker, engine or receipt round trip.

`cargo fmt --check` has also **not** been run (no rustfmt here), so treat
formatting as hand-written rather than rustfmt-clean. `Cargo.lock` was written by
the host build and is committed; later gates can use `--locked`.

### Live smoke run (local mosquitto)

A local mosquitto 2.0.20, built from source and listening on plain TCP at
`127.0.0.1:18883` with anonymous access, stood in for the production broker. The
release binary ran against it; the Python `caller` in `/opt/work/pi-runner` was
the client, and `PI_RUN` pointed at a stand-in binary. The broker log (`-v`, MQTT
5 enabled) showed below. The topic spellings in that recorded capture predate
the configurable namespace and are not current defaults.

```
New client connected from 127.0.0.1:59950 as pi-bridge-255827 (p5, c1, k30).
Sending CONNACK to pi-bridge-255827 (0, 0)
Received SUBSCRIBE from pi-bridge-255827
	pi/jobs (QoS 1)
Sending SUBACK to pi-bridge-255827
Received PUBLISH from pi-bridge-255827 (d0, q1, r1, m2, 'pi/results/<id>', ... (228 bytes))
Received PINGREQ from pi-bridge-255827 / Sending PINGRESP
```

`p5` is protocol level 5 and `c1` is clean start, so the v5 connect worked
against a real broker. Every terminal receipt went out retained (`r1`), and the
caller cleared each with a 0-byte retained publish, as the TS contract expects.

Five jobs, five receipts read by the caller (client = `/opt/work/pi-runner`
caller, engine = `PI_RUN` pointed at a stand-in binary):

| case | PI_RUN | receipt |
|---|---|---|
| success | `/bin/true` (exit 0) | `state ok, reason null, exit 0, message "completed"` |
| engine failed | `/bin/false` (exit 1) | `state error, reason pi_exit, exit 1, "pi-run returned nonzero (exit 1)"` |
| deadline | `/usr/bin/yes` (never exits), `timeout_s=3` | `state error, reason timeout_killed, exit 137, "deadline passed; process group signalled (exit 137)", seconds 3.005` |
| spawn failed | `/opt/nope/pi_run.py` | `state error, reason spawn_failed, exit 0, "spawn /opt/nope/pi_run.py: No such file or directory (os error 2)"` |
| refusal | project dir absent | `state error, reason bad_project, exit 0, "project is not a directory under the work root"` |

No `yes` process survived the kill (checked with `pgrep`). The ledger after all
five rows read:

```
ok               None              0
error            bad_project       0
error            pi_exit           1
error            timeout_killed    137
error            spawn_failed      0
```

The task file was materialised at `STATE_DIR/tasks/<job_id>.md` with the job's
task text. So the smoke did exercise v5 connect and subscribe, QoS 1 publishes
and the retained receipt round trip, all five receipt outcomes above, the
deadline kill of the direct child, and task-file materialisation. It did **not**
exercise the rest of the bridge; the next section is explicit about that.

## What is still unverified

- **Real pi-run.** The smoke's engine was a stand-in binary, so pi's own argv
  semantics, its run record, and how it behaves under the bridge's kill remain
  unexercised.
- **argv / cwd / env of the child.** A stand-in that ignores them cannot make
  them observable; only the task file on disk and the exit codes were observed.
- **Session expiry 0.** It is set in the CONNECT properties (and the broker
  accepted the connection), but mosquitto's log does not show the property, so
  *that it was zero* is asserted by the code, not observed on the wire.
- **Redelivery** (both live-row and terminal). It is covered by
  `tests/intake.rs` only; the live run used the caller once per job, so no
  duplicate was replayed against the broker.
- **The real production broker.** The smoke used a local mosquitto, not
  `mqtt.intra.swindle.casa`; auth, ACLs and the deployed bridge's concurrent
  subscription were not involved.
- **A local compile/test/clippy run.** The gate was re-run on this final tree on
  the host, after the `field_reassign_with_default` fix: `cargo test` passed all
  49 tests (33 + 7 + 9, no warnings), `cargo build --release` succeeded, and
  `cargo clippy -- -D warnings` and `cargo clippy --all-targets -- -D warnings`
  both exited 0. Those results were observed on the host, not here; only
  `cargo fmt` remains unobserved here. Signatures were read from the real crate
  sources, not guessed.
- `cargo fmt` in practice; clippy was run by the operator's gate, not here.

## Verified against the crate source, and rough edges

- The card's suggested `rumqttc::v5::mqttbytes::v5::connect::ConnectProperties`
  path does not work in 0.24.0: `connect` is a private module
  (`mod connect;`). The public re-export
  `rumqttc::v5::mqttbytes::v5::ConnectProperties` is used instead.
- `QoS` is `rumqttc::v5::mqttbytes::QoS`, not the distinct root
  `rumqttc::QoS` (that one is the v4 type).
- The deadline kill signals the job's process group, and `supervisor.rs` sweeps live jobs' descendants while shielding every other live job's tree. Earlier revisions of this file described the direct-child-only kill as a known gap; that was true of the first port and is not true of this tree.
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

## Running it

`docker/compose.example.yml` is a runnable example: every value that must be supplied is `${VAR:?message}`, so a missing one stops the start with a readable error. It mounts the state dir, the work root, and pi's credentials and extensions read-only, runs as uid 1000 with `no-new-privileges`, and caps memory at 2 GiB.

For a probe container that must not touch the live lane, set `TOPIC_NS=probe` (or override any of `JOB_TOPIC`, `RESULT_PREFIX`, `INVALID_RESULT_TOPIC` and `HEARTBEAT_TOPIC`). The bridge publishes and subscribes on whatever those name, so a second container on `probe/jobs` is invisible to the deployed one.

## Rollback

What is left on the box to revert to, and what each piece is for:

| artefact | what it is | how it is used |
|---|---|---|
| `pi-runner:prev` (580 MB) | the Python bridge image that served cards until 2026-12-10 | point the compose service back at it and recreate; the mounts are unchanged, so the ledger at `/state/ledger.db` carries over |
| `/opt/data/profiles/pi-runner/` | the old lane profile, SOUL, skills and `pi-shim-gate` | assign a card to `pi-runner` to put one unit of work back on the old lane without moving the service |
| `/opt/data/work/pi-runner` | the TypeScript and Python implementation, branch `ts-port` | read-only reference; nothing builds it any more |

The rollback is not a history rewrite: service name, container name and mounts are the same in both directions, so reverting is an image change plus a recreate, and going forward again is the same change back.

Not kept: `vendor/pi_run.py`, which the `run` subcommand replaces. `spec/pi_run.py` is a different file and stays — it is the reference the Rust driver is checked against, and deleting it would delete the oracle.

## Sources

[326] /opt/data/state/evidence/external-coder-dsh-gate2-2026-12-14/evidence-v2.txt
