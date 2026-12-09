#!/usr/bin/env python3
"""Differential gate: spec/pi_run.py versus the Rust `run` driver.

Both wrappers are driven with the same deterministic pi stub, the same task file
and identical environments.  For every scenario the harness compares the exit
code, the stub's recorded argv/env/cwd/stdin, the logs file set, and the bytes or
parsed documents that make up the wrapper's contract.

Usage:
    python3 scripts/differential.py [--rust target/release/external-coder]
                                    [--reference spec/pi_run.py]
                                    [--work-dir DIR]
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_RUST = REPO_ROOT / "target" / "release" / "external-coder"
DEFAULT_REFERENCE = REPO_ROOT / "spec" / "pi_run.py"
DEFAULT_STUB = REPO_ROOT / "scripts" / "stub-pi"

STAMP_RE = re.compile(r"\b\d{8}-\d{6}-\d+\b")
PGID_RE = re.compile(r"process group \d+")
SECONDS_RE = re.compile(r"\bseconds=\d+(?:\.\d+)?")

SUFFIXES = (".status.json", ".run.json", ".jsonl", ".out", ".diag")


# ---------------------------------------------------------------------------
# Normalisation and type-strict comparison


def normalize_common(text, prog, project, rust=None):
    if rust is not None:
        text = text.replace(str(rust), "<RUST>")
    text = text.replace(str(project), "<PROJECT>")
    text = STAMP_RE.sub("<STAMP>", text)
    if prog:
        # The wrapper prints its own name as the first token of a diagnostic/diag
        # line or as a usage prefix -- never as a bare substring of a path.
        text = re.sub(
            r"(?m)^%s(?=[: ])" % re.escape(prog),
            "<PROG>",
            text,
        )
        text = text.replace("usage: %s" % prog, "usage: <PROG>")
    return text


def normalize_stdout(text, prog, project, rust=None):
    text = normalize_common(text, prog, project, rust)
    return SECONDS_RE.sub("seconds=<SECONDS>", text)


def normalize_stderr(text, prog, project, rust=None):
    return normalize_common(text, prog, project, rust)


def normalize_diag(text, prog, project, rust=None):
    text = normalize_common(text, prog, project, rust)
    return PGID_RE.sub("process group <PGID>", text)


def type_name(value):
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "float"
    if isinstance(value, str):
        return "str"
    if isinstance(value, list):
        return "list"
    if isinstance(value, dict):
        return "object"
    return type(value).__name__


def diff_values(path, left, right):
    """Yield (path, left, right) for every difference; bool/int/float stay distinct."""
    if type(left) is not type(right):
        yield (path, f"{type_name(left)} {left!r}", f"{type_name(right)} {right!r}")
        return
    if isinstance(left, dict):
        left_keys = list(left.keys())
        right_keys = list(right.keys())
        if left_keys != right_keys:
            yield (path + ".<keys>", left_keys, right_keys)
        for key in left_keys:
            if key in right:
                yield from diff_values(f"{path}.{key}", left[key], right[key])
        return
    if isinstance(left, list):
        if len(left) != len(right):
            yield (path + ".<len>", len(left), len(right))
        for index, (left_item, right_item) in enumerate(zip(left, right)):
            yield from diff_values(f"{path}[{index}]", left_item, right_item)
        return
    if left != right:
        yield (path, left, right)


def diff_lines(label, left_text, right_text):
    if left_text == right_text:
        return
    left_lines = left_text.splitlines(keepends=True)
    right_lines = right_text.splitlines(keepends=True)
    for index in range(max(len(left_lines), len(right_lines))):
        left = left_lines[index] if index < len(left_lines) else "<missing>"
        right = right_lines[index] if index < len(right_lines) else "<missing>"
        if left != right:
            yield (f"{label}[{index + 1}]", left, right)
    if len(left_lines) != len(right_lines):
        yield (f"{label}.<lines>", len(left_lines), len(right_lines))


def diff_bytes_lines(label, left_bytes, right_bytes):
    if left_bytes == right_bytes:
        return
    left_lines = left_bytes.splitlines(keepends=True)
    right_lines = right_bytes.splitlines(keepends=True)
    left_text = [line.decode("utf-8", "surrogateescape") for line in left_lines]
    right_text = [line.decode("utf-8", "surrogateescape") for line in right_lines]
    yield from diff_lines(label, "".join(left_text), "".join(right_text))


def read_json(path):
    with open(path, "r", encoding="utf-8", errors="surrogateescape") as fh:
        return json.load(fh)


# ---------------------------------------------------------------------------
# Project and process fixtures


def git(project, *args):
    completed = subprocess.run(
        ["git", "-C", str(project), *args],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if completed.returncode != 0:
        raise RuntimeError(
            f"git {' '.join(args)} failed in {project}: "
            f"{completed.stderr.decode('utf-8', 'surrogateescape')}"
        )


def make_project(path, git_tree):
    path.mkdir(parents=True, exist_ok=True)
    if not git_tree:
        return
    git(path, "init", "-q")
    git(path, "config", "user.email", "differential@example.invalid")
    git(path, "config", "user.name", "Differential")
    (path / "tracked.txt").write_text("base\n", encoding="utf-8")
    git(path, "add", "tracked.txt")
    git(path, "commit", "-q", "-m", "base")


def base_environment(scenario_dir, stub, non_executable):
    env = os.environ.copy()
    for name in (
        "PI_BIN",
        "PI_MODEL",
        "PI_TOOLS",
        "PI_SESSION_MODE",
        "PI_SESSION_ID",
        "PI_TIMEOUT",
        "PI_REQUIRE_EDITS",
        "PI_KEY_OP_REF",
        "HERMES_ENV",
        "DEEPSEEK_API_KEY",
        "OP_SERVICE_ACCOUNT_TOKEN",
        "STUB_MODE",
        "STUB_DUMP",
        "STUB_DELAY",
        "STUB_TAIL",
    ):
        env.pop(name, None)
    home = scenario_dir / "home"
    home.mkdir(parents=True, exist_ok=True)
    env.update(
        {
            "PI_BIN": str(non_executable if non_executable else stub),
            "PI_MODEL": "opencode-go/deepseek-v4.1-flash",
            "PI_TOOLS": "read,bash",
            "PI_SESSION_MODE": "resume",
            "PI_SESSION_ID": "11111111-2222-4333-8444-555555555555",
            "PI_TIMEOUT": "0",
            "HERMES_ENV": str(scenario_dir / "missing-hermes.env"),
            "HOME": str(home),
        }
    )
    return env


def suffix_of(name):
    for suffix in SUFFIXES:
        if name.endswith(suffix):
            return suffix
    return "<other>"


def log_files(project):
    logs = project / "logs"
    if not logs.is_dir():
        return []
    return sorted(path for path in logs.iterdir() if path.is_file())


def status_observation(project):
    logs = project / "logs"
    if not logs.is_dir():
        return None
    candidates = sorted(logs.glob("*.status.json"))
    if not candidates:
        return None
    try:
        doc = read_json(candidates[-1])
    except (OSError, ValueError):
        return None
    return (
        doc.get("phase"),
        doc.get("turns"),
        doc.get("last_tool"),
        doc.get("last_tool_ok"),
    )


class Result:
    def __init__(self, code, stdout, stderr, observations=None):
        self.code = code
        self.stdout = stdout
        self.stderr = stderr
        self.observations = observations or []


def execute(command, env, project, sample):
    if not sample:
        completed = subprocess.run(
            command,
            cwd=REPO_ROOT,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=120,
        )
        return Result(completed.returncode, completed.stdout, completed.stderr)

    started = time.monotonic()
    process = subprocess.Popen(
        command,
        cwd=REPO_ROOT,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    observations = []
    deadline = started + 120.0
    while True:
        observation = status_observation(project)
        if observation is not None:
            observations.append(observation)
        if process.poll() is not None:
            break
        if time.monotonic() >= deadline:
            process.kill()
            break
        time.sleep(0.02)
    final = status_observation(project)
    if final is not None:
        observations.append(final)
    stdout, stderr = process.communicate()
    return Result(process.returncode, stdout, stderr, observations)


def compressed(observations):
    out = []
    for observation in observations:
        if not out or out[-1] != observation:
            out.append(observation)
    return out


# ---------------------------------------------------------------------------
# Scenario definitions


SCENARIOS = [
    {"name": "ok", "mode": "ok", "sample": True},
    {"name": "changes", "mode": "changes"},
    {"name": "length", "mode": "length"},
    {"name": "aborted", "mode": "aborted"},
    {"name": "error_stop", "mode": "error_stop"},
    {"name": "notext", "mode": "notext"},
    {"name": "exit6", "mode": "exit6"},
    {"name": "timeout", "mode": "slow", "timeout": "1"},
    {"name": "lock-held", "mode": "ok", "pre_lock": True},
    {"name": "missing-task", "mode": "ok", "task": "missing"},
    {"name": "empty-task", "mode": "ok", "task": "empty"},
    {"name": "bad-project", "mode": "ok", "project": "missing"},
    {"name": "dry-run", "mode": "ok", "dry": True},
    {"name": "require-edits-no-change", "mode": "ok", "require_edits": "1"},
    {
        "name": "require-edits-nonrepo",
        "mode": "ok",
        "require_edits": "1",
        "git_tree": False,
    },
    {"name": "pi-not-executable", "mode": "ok", "pi_not_exec": True},
]


def run_scenario(scenario, work_dir, rust, reference, stub):
    name = scenario["name"]
    scenario_dir = work_dir / name
    shutil.rmtree(scenario_dir, ignore_errors=True)
    scenario_dir.mkdir(parents=True, exist_ok=True)

    py_project = scenario_dir / "py"
    rs_project = scenario_dir / "rs"
    git_tree = scenario.get("git_tree", True)
    make_project(py_project, git_tree)
    make_project(rs_project, git_tree)

    task_path = scenario_dir / "task.md"
    task_kind = scenario.get("task")
    if task_kind == "missing":
        actual_task = scenario_dir / "missing-task.md"
    elif task_kind == "empty":
        task_path.write_text(" \n\t\n", encoding="utf-8")
        actual_task = task_path
    else:
        task_path.write_text("do the differential thing\n", encoding="utf-8")
        actual_task = task_path

    if scenario.get("pre_lock"):
        (py_project / ".pi-run.lock").mkdir()
        (rs_project / ".pi-run.lock").mkdir()

    non_executable = None
    if scenario.get("pi_not_exec"):
        non_executable = scenario_dir / "pi-not-executable"
        non_executable.write_text("not an executable program\n", encoding="utf-8")
        non_executable.chmod(0o644)

    dump_dir = scenario_dir / "dump"
    shutil.rmtree(dump_dir, ignore_errors=True)
    dump_file = dump_dir / "pi-call.json"

    env = base_environment(scenario_dir, stub, non_executable)
    env["STUB_MODE"] = scenario["mode"]
    env["STUB_DUMP"] = str(dump_dir)
    env["STUB_DELAY"] = scenario.get("stub_delay", "0.02")
    env["STUB_TAIL"] = scenario.get("stub_tail", "0.10")
    if "timeout" in scenario:
        env["PI_TIMEOUT"] = scenario["timeout"]
    if "require_edits" in scenario:
        env["PI_REQUIRE_EDITS"] = scenario["require_edits"]

    extra = ["--dry-run"] if scenario.get("dry") else []

    if scenario.get("project") == "missing":
        py_target = scenario_dir / "missing-project"
        rs_target = scenario_dir / "missing-project"
    else:
        py_target = py_project
        rs_target = rs_project

    reference_command = [
        "python3",
        str(reference),
        "run",
        str(py_target),
        str(actual_task),
        *extra,
    ]
    rust_command = [
        str(rust),
        "run",
        str(rs_target),
        str(actual_task),
        *extra,
    ]

    if dump_file.exists():
        dump_file.unlink()
    py_result = execute(reference_command, env, py_target, scenario.get("sample", False))
    py_call = read_json(dump_file) if dump_file.exists() else None
    if dump_file.exists():
        dump_file.unlink()
    rs_result = execute(rust_command, env, rs_target, scenario.get("sample", False))
    rs_call = read_json(dump_file) if dump_file.exists() else None

    diffs = []

    def add(path, left, right):
        diffs.append((path, left, right))

    if py_result.code != rs_result.code:
        add("exit", py_result.code, rs_result.code)

    py_stdout = normalize_stdout(
        py_result.stdout.decode("utf-8", "surrogateescape"),
        reference.name,
        py_target,
        rust,
    )
    rs_stdout = normalize_stdout(
        rs_result.stdout.decode("utf-8", "surrogateescape"),
        rust.name,
        rs_target,
        rust,
    )
    diffs.extend(diff_lines("stdout", py_stdout, rs_stdout))

    py_stderr = normalize_stderr(
        py_result.stderr.decode("utf-8", "surrogateescape"),
        reference.name,
        py_target,
        rust,
    )
    rs_stderr = normalize_stderr(
        rs_result.stderr.decode("utf-8", "surrogateescape"),
        rust.name,
        rs_target,
        rust,
    )
    diffs.extend(diff_lines("stderr", py_stderr, rs_stderr))

    if (py_call is None) != (rs_call is None):
        add("pi-call.present", py_call is not None, rs_call is not None)
    elif py_call is not None:
        diffs.extend(diff_values("pi-call.argv", py_call.get("argv"), rs_call.get("argv")))
        diffs.extend(
            diff_values("pi-call.stdin_len", py_call.get("stdin_len"), rs_call.get("stdin_len"))
        )
        if py_call.get("stdin_len") != 0:
            add("pi-call.stdin_len.py", py_call.get("stdin_len"), 0)
        if rs_call.get("stdin_len") != 0:
            add("pi-call.stdin_len.rs", rs_call.get("stdin_len"), 0)
        py_cwd = os.path.basename(str(py_call.get("cwd")))
        rs_cwd = os.path.basename(str(rs_call.get("cwd")))
        if py_cwd != "py":
            add("pi-call.cwd.py", py_cwd, "py")
        if rs_cwd != "rs":
            add("pi-call.cwd.rs", rs_cwd, "rs")
        diffs.extend(diff_values("pi-call.env", py_call.get("env"), rs_call.get("env")))

    py_files = log_files(py_target)
    rs_files = log_files(rs_target)
    py_logs_exist = (py_target / "logs").is_dir()
    rs_logs_exist = (rs_target / "logs").is_dir()
    if py_logs_exist != rs_logs_exist:
        add("logs.exists", py_logs_exist, rs_logs_exist)

    py_suffixes = Counter(suffix_of(path.name) for path in py_files)
    rs_suffixes = Counter(suffix_of(path.name) for path in rs_files)
    if py_suffixes != rs_suffixes:
        add(
            "logs.suffixes",
            sorted(py_suffixes.items()),
            sorted(rs_suffixes.items()),
        )

    py_by_suffix = {suffix_of(path.name): path for path in py_files}
    rs_by_suffix = {suffix_of(path.name): path for path in rs_files}

    if ".jsonl" in py_by_suffix and ".jsonl" in rs_by_suffix:
        diffs.extend(
            diff_bytes_lines(
                ".jsonl",
                py_by_suffix[".jsonl"].read_bytes(),
                rs_by_suffix[".jsonl"].read_bytes(),
            )
        )
    if ".out" in py_by_suffix and ".out" in rs_by_suffix:
        diffs.extend(
            diff_bytes_lines(
                ".out",
                py_by_suffix[".out"].read_bytes(),
                rs_by_suffix[".out"].read_bytes(),
            )
        )
    if ".diag" in py_by_suffix and ".diag" in rs_by_suffix:
        py_diag = normalize_diag(
            py_by_suffix[".diag"].read_text(encoding="utf-8", errors="surrogateescape"),
            reference.name,
            py_target,
            rust,
        )
        rs_diag = normalize_diag(
            rs_by_suffix[".diag"].read_text(encoding="utf-8", errors="surrogateescape"),
            rust.name,
            rs_target,
            rust,
        )
        diffs.extend(diff_lines(".diag", py_diag, rs_diag))

    if ".status.json" in py_by_suffix and ".status.json" in rs_by_suffix:
        try:
            py_status = read_json(py_by_suffix[".status.json"])
            rs_status = read_json(rs_by_suffix[".status.json"])
        except (OSError, ValueError) as exc:
            add(".status.json.parse", str(exc), "")
        else:
            if "cost" in py_status or "cost" in rs_status:
                add(
                    ".status.json.cost",
                    "cost" in py_status,
                    "cost" in rs_status,
                )
            py_final = {
                key: value
                for key, value in py_status.items()
                if key not in ("started", "updated", "elapsed_s")
            }
            rs_final = {
                key: value
                for key, value in rs_status.items()
                if key not in ("started", "updated", "elapsed_s")
            }
            diffs.extend(diff_values(".status.json", py_final, rs_final))

    if ".run.json" in py_by_suffix and ".run.json" in rs_by_suffix:
        try:
            py_record = read_json(py_by_suffix[".run.json"])
            rs_record = read_json(rs_by_suffix[".run.json"])
        except (OSError, ValueError) as exc:
            add(".run.json.parse", str(exc), "")
        else:
            py_final = {
                key: value
                for key, value in py_record.items()
                if key not in ("started", "ended", "seconds")
            }
            rs_final = {
                key: value
                for key, value in rs_record.items()
                if key not in ("started", "ended", "seconds")
            }
            if "cwd" in py_final:
                py_final["cwd"] = "<PROJECT>"
            if "cwd" in rs_final:
                rs_final["cwd"] = "<PROJECT>"
            diffs.extend(diff_values(".run.json", py_final, rs_final))

    lock_taking = name not in {
        "dry-run",
        "lock-held",
        "missing-task",
        "empty-task",
        "bad-project",
        "pi-not-executable",
        "require-edits-nonrepo",
    }
    if lock_taking:
        for label, project in (("py", py_target), ("rs", rs_target)):
            if not (project / "logs").is_dir():
                add(f"{label}.logs.exists", False, True)
            if (project / ".pi-run.lock").exists():
                add(f"{label}.lock.removed", True, False)
    elif name == "lock-held":
        for label, project in (("py", py_target), ("rs", rs_target)):
            if not (project / ".pi-run.lock").exists():
                add(f"{label}.lock.preserved", False, True)
    else:
        for label, project in (("py", py_target), ("rs", rs_target)):
            if (project / ".pi-run.lock").exists():
                add(f"{label}.lock.unexpected", True, False)

    cadence_ok = True
    if scenario.get("sample"):
        py_observations = py_result.observations
        rs_observations = rs_result.observations
        print(f"  status cadence py ({len(set(py_observations))} distinct):")
        print(f"    {json.dumps(compressed(py_observations), ensure_ascii=False)}")
        print(f"  status cadence rs ({len(set(rs_observations))} distinct):")
        print(f"    {json.dumps(compressed(rs_observations), ensure_ascii=False)}")
        for label, observations, project in (
            ("py", py_observations, py_target),
            ("rs", rs_observations, rs_target),
        ):
            if len(set(observations)) < 3:
                add(f"cadence.{label}.distinct", len(set(observations)), ">=3")
                cadence_ok = False
            if not any(observation[0] == "running" for observation in observations):
                add(f"cadence.{label}.running", observations, "running before done")
                cadence_ok = False
            final = status_observation(project)
            if final is None or final[0] != "done":
                add(f"cadence.{label}.final", final, ("done", "..."))
                cadence_ok = False

    return py_result, rs_result, diffs, cadence_ok


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rust", default=str(DEFAULT_RUST))
    parser.add_argument("--reference", default=str(DEFAULT_REFERENCE))
    parser.add_argument("--work-dir", default=None)
    args = parser.parse_args(argv)

    rust = Path(args.rust).resolve()
    reference = Path(args.reference).resolve()
    stub = DEFAULT_STUB.resolve()

    if not rust.is_file():
        print(f"rust binary not found: {rust}", file=sys.stderr)
        return 2
    if not reference.is_file():
        print(f"reference not found: {reference}", file=sys.stderr)
        return 2
    if not stub.is_file():
        print(f"stub not found: {stub}", file=sys.stderr)
        return 2

    if args.work_dir:
        work_dir = Path(args.work_dir).resolve()
        work_dir.mkdir(parents=True, exist_ok=True)
    else:
        work_dir = Path(tempfile.mkdtemp(prefix="pi-run-differential."))
    print(f"work dir: {work_dir}")

    results = []
    for scenario in SCENARIOS:
        name = scenario["name"]
        print(f"\n[{name}]")
        py_result, rs_result, diffs, cadence_ok = run_scenario(
            scenario, work_dir, rust, reference, stub
        )
        passed = not diffs and cadence_ok
        results.append((name, passed, py_result.code, rs_result.code, diffs))
        print(
            f"  exit: py={py_result.code} rs={rs_result.code}  "
            f"{'PASS' if passed else 'FAIL'}"
        )
        if diffs:
            for path, left, right in diffs:
                print(f"  DIFF {path}:")
                print(f"    py: {left!r}")
                print(f"    rs: {right!r}")

    print("\nscenario                         result  py  rs")
    print("-------------------------------- ------------")
    for name, passed, py_code, rs_code, _diffs in results:
        print(f"{name:<32} {'PASS' if passed else 'FAIL':<6} {py_code:>2}  {rs_code:>2}")

    failed = [name for name, passed, _py, _rs, _diffs in results if not passed]
    print(f"\n{len(results) - len(failed)} passed, {len(failed)} failed")
    if failed:
        print("failed: " + ", ".join(failed))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
