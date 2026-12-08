# Fix the failing bridge tests

## Context

`/opt/data/work/pi-runner` is a bridge that takes jobs from MQTT and runs them through `pi-run`. The intake tests pass. Seven tests in `tests/test_bridge.py` fail because a job is accepted and then never spawned.

Run the suite with the interpreter that has pytest, and never with `uvx`:

```
cd /opt/data/work/pi-runner && /tmp/t1/bin/python -m pytest tests/ -q
```

Failing now:

- `test_duplicate_while_running_is_claimed_once` — `bridge.spawn_count` never reaches 1
- `test_duplicate_after_completion_replays_stored_receipt`
- `test_lease_expiry_requeues_then_runs`
- `test_cap_kill_books_real_cost`
- `test_timeout_kill`
- `test_never_settling_stub_hits_deadline_not_a_hang`
- `test_daily_budget_refuses_second_job`

## Rules for this task

- Do not touch `sweep()` or its guard in `bridge.py`, and do not touch `test_sweep_refuses_to_walk_from_pid1`. That guard exists because a pid-1-rooted sweep run outside a container kills the host's neighbours; it already took this container down three times.[67]
- Never pass `sweep_root=1` anywhere in tests.
- Do not change the public contract: the job schema, the receipt schema, the reason enum, the ledger states.
- Standard library only, no new dependencies, no network.
- Keep the suite under a minute.

## What to do

Find why a claimed job never spawns. Check the order in `handle_message` and the execution path: the claim, the `asyncio` task that runs the job, the spawn of `cfg.pi_run`, and whether `spawn_count` is incremented anywhere. Then fix the code, not the assertions — unless an assertion contradicts the documented contract, in which case say so in your report and change it deliberately.

## Acceptance

`/tmp/t1/bin/python -m pytest tests/ -q` green, with the count reported. Then report: what was broken, what you changed, the test count, and anything you left failing or did not exercise.

## Sources

[67] /opt/data/state/evidence/pi-runner/sweep-guard.txt — pid-1 sweep killed hermes-juno, captured 2026-12-07
