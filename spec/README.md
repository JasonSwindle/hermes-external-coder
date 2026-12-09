# `spec/pi_run.py` — pinned parity reference

This file is a byte-identical copy of `vendor/pi_run.py` from the pi-runner
repository (`/opt/data/work/pi-runner`), taken 2026-12-09.

    md5  dcb0a4e536a0de6aab8563fe38159d52
    wc -l 1236

`src/run.rs` is a behavioural port of this file, and `scripts/differential.py`
uses this copy as its default `--reference`. Do not edit it: the differential
gate is only meaningful while it is unchanged. To move to a newer reference,
replace the file in both repositories and re-run the gate.
