---
title: Install
description: Build the image, understand the layout, and mount state and work directories.
---

# Install

`external-coder` is one statically linked musl binary with five subcommands:
`bridge`, `req`, `run`, `status`, and `parse`. A compatibility symlink named
`mqtt-req` points at the same binary; when `argv[0]` ends in `mqtt-req` the binary
selects the `req` client. Cards and the daemon therefore share a single artifact.

## Build the image

From the binary repository root:

```sh
docker build -f docker/Dockerfile.rust -t hermes-external-coder:0.1.0 .
```

The default image is based on `gcr.io/distroless/cc-debian12:nonroot`. It has
`bash`, `git`, and `rg` because pi's tools need them, but no `sh`, no Python, and
no Node. `bash` is present as the shell pi's bash tool invokes; `sh` is not
shipped. The image runs as uid/gid 1000 with `HOME=/home/pi`.

Image layout:

- `/opt/external-coder/bin/external-coder` — the static binary.
- `/opt/external-coder/pi/pi` — the bundled pi executable, with its assets and
  support directories beside it under `/opt/external-coder/pi`.
- `git` is present because the run driver measures changes with `git status`.

## Run the compose example

`docker/compose.example.yml` is runnable as shipped:

```sh
docker compose -f docker/compose.example.yml up -d
```

Values that must be supplied use compose's required-value syntax, so a missing
one stops the start with a readable error. The binary requires both `MQTT_HOST`
and `MQTT_PORT` at startup; configuration has no default port. The example
compose file selects 1883 for `MQTT_PORT` when you leave the shell variable
unset.

The example mounts:

- `STATE_DIR=/state` from a host directory. This is the only writable path the
  bridge needs; it holds `ledger.db`, materialized task files, and engine stderr
  logs.
- `WORK_ROOT=/work` from a host directory. A job's `project` must resolve under
  this work root.
- pi credentials and extensions read-only under `/home/pi/.pi`.

The container runs as uid/gid 1000, sets
`security_opt: no-new-privileges:true`, and caps memory at 2 GiB.

## dsh lane image

The dsh lane image additionally ships Node and the `dsh` executable. Run that
lane with `HARNESS=dsh` and `TOPIC_NS=dsh`; the topic defaults become
`dsh/jobs`, `dsh/results/<job_id>`, `dsh/results/invalid`, and
`dsh/worker/status`. Supply `DEEPSEEK_API_KEY` directly or supply
`OP_SERVICE_ACCOUNT_TOKEN` so the bridge can resolve the key with `op read`.
On a noexec `/tmp`, also set `NARB_DISABLE_NATIVE_CACHE=1`.
