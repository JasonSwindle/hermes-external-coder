# Restructure into a package with vendored third-party code

This repository currently has Python modules, executables and vendored third-party files all in the root. Give it a shape a stranger can read.

## Target layout

```
src/hermes_external_coder/__init__.py
src/hermes_external_coder/bridge.py
src/hermes_external_coder/ledger.py
src/hermes_external_coder/caller.py
src/hermes_external_coder/house.py
bin/mqtt-req
vendor/pi-run
vendor/mqtt/mqtt_client.py
vendor/mqtt/mqtt_codec.py
vendor/README.md
pyproject.toml
docker/Dockerfile
docker/pi-runner-service.yml
tests/  docs/  scripts/  README.md
```

## What matters

- **Imports become package-relative.** `bridge.py` does `import house`, `import ledger`; those become `from . import house, ledger`. Tests import the package, so `tests/` must get `src` on `sys.path` through the package install or a `conftest.py` that inserts it. Whichever you choose, `pytest` must run from the repository root with no `PYTHONPATH` set.
- **`pyproject.toml`** declares the package, requires Python 3.11 or newer, and exposes a `mqtt-req` console script pointing at `hermes_external_coder.caller:main`. Keep `bin/mqtt-req` as the shell shim that resolves the broker environment, because the deployed container does not install the package.
- **`vendor/`** holds code this project did not write: `pi-run` copied from `/opt/data/scripts/pi-run`, and the house MQTT client from `/opt/data/plugins/mqtt/`. `vendor/README.md` states each file's origin path, and records its SHA-256, taken with `sha256sum` before and after the move so the move is proven byte-identical.
- **`docker/Dockerfile`** must still produce a working image: it copies `src/`, `vendor/` and `bin/`, sets `PI_BIN`, and its entry point becomes `python3 -m hermes_external_coder.bridge`. `house.py` must resolve the vendored client by default (a path inside the image), still overridable by `PI_RUNNER_MQTT_CLIENT`.
- **`docker/pi-runner-service.yml`** keeps `PI_RUN=/opt/pi-runner/pi-run` working only if the image still puts the wrapper there; if you move it, update both.

## Rules

- Do not change behaviour. No new features, no renamed topics, no altered receipt fields. This is a move.
- Do not touch `.venv/`, `.git/`, or `tests/stubs/` semantics.
- Run `/opt/data/work/pi-runner/.venv/bin/python -m pytest tests/ -q` and require 29 passed.
- Do not commit; leave the working tree dirty. Do not push.

## Report

List the files moved, the SHA-256 of each vendored file before and after, the test count, and anything you had to change that was not a pure move.
