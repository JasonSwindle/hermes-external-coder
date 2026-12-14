#![cfg(unix)]
//! Integration tests for the Rust `run` driver. No network and no real pi: each
//! test writes a shell stub as `PI_BIN` and observes argv, cwd, env, the status
//! document, the run record and the wrapper's exit code.

use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;

const BIN: &str = env!("CARGO_BIN_EXE_external-coder");

struct TempRoot(PathBuf);

impl TempRoot {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "pi-run-rs-{}-{tag}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        fs::create_dir_all(&path).expect("create temp root");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }

    fn project(&self, name: &str) -> PathBuf {
        let path = self.0.join(name);
        fs::create_dir_all(&path).expect("create project");
        path
    }

    fn write(&self, relative: &str, contents: &str) -> PathBuf {
        let path = self.0.join(relative);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("create parent");
        }
        fs::write(&path, contents).expect("write fixture");
        path
    }

    fn stub(&self, name: &str, body: &str) -> PathBuf {
        let path = self.0.join(name);
        fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("write stub");
        let mut permissions = fs::metadata(&path).expect("stat stub").permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&path, permissions).expect("chmod stub");
        path
    }
}

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn command() -> Command {
    let mut command = Command::new(BIN);
    for name in [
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
        "HARNESS",
        "DSH_PERMISSION_MODE",
        "HARNESS_DIR",
    ] {
        command.env_remove(name);
    }
    command.env(
        "HARNESS_DIR",
        concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/harnesses"),
    );
    command
}

fn run(mut command: Command) -> Output {
    command.output().expect("run external-coder")
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn logs(project: &Path) -> PathBuf {
    project.join("logs")
}

fn one_log(project: &Path, suffix: &str) -> PathBuf {
    let mut found: Vec<PathBuf> = fs::read_dir(logs(project))
        .expect("read logs")
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .map(|name| name.ends_with(suffix))
                .unwrap_or(false)
        })
        .collect();
    found.sort();
    assert_eq!(
        found.len(),
        1,
        "expected one {suffix} in {:?}",
        logs(project)
    );
    found.remove(0)
}

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).expect("read json")).expect("parse json")
}

fn wait_for(path: &Path, millis: u64) -> bool {
    let end = SystemTime::now() + Duration::from_millis(millis);
    while SystemTime::now() < end {
        if path.exists() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    path.exists()
}

fn wait_for_status(project: &Path, millis: u64) -> PathBuf {
    let end = SystemTime::now() + Duration::from_millis(millis);
    loop {
        if let Ok(entries) = fs::read_dir(logs(project)) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                if name.to_string_lossy().ends_with(".status.json") {
                    return entry.path();
                }
            }
        }
        if SystemTime::now() >= end {
            panic!("no status file appeared in {:?}", logs(project));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn sh_fixture(body: &str) -> String {
    format!("cat <<'PIEOF'\n{body}\nPIEOF\n")
}

const TEXT_STREAM: &str = concat!(
    "{\"type\":\"session\",\"id\":\"sess-1\"}\n",
    "{\"type\":\"message_end\",\"message\":{\"role\":\"assistant\",",
    "\"content\":[{\"type\":\"text\",\"text\":\"finished\"}],",
    "\"stopReason\":\"stop\"}}\n",
    "{\"type\":\"agent_settled\",\"aborted\":false}\n"
);

fn succeeding_stub(root: &TempRoot) -> PathBuf {
    root.stub("pi-stub", &sh_fixture(TEXT_STREAM))
}

fn assert_no_lock(project: &Path) {
    assert!(
        !project.join(".pi-run.lock").exists(),
        "lock must be removed"
    );
}

#[test]
fn argv_env_cwd_and_stdin_with_tools() {
    let root = TempRoot::new("argv-tools");
    let project = root.project("project");
    let task = root.write("task.md", "do the thing\n");
    let argv_log = root.path().join("argv");
    let cwd_log = root.path().join("cwd");
    let stdin_log = root.path().join("stdin");
    let tools_log = root.path().join("tools");
    let model_log = root.path().join("model");
    let stub = root.stub(
        "pi-stub",
        &format!(
            "printf '%s\\n' \"$@\" >\"{}\"\npwd >\"{}\"\ncat >\"{}\"\nprintf '%s' \"${{PI_TOOLS-<unset>}}\" >\"{}\"\nprintf '%s' \"${{PI_MODEL-<unset>}}\" >\"{}\"\n{}",
            argv_log.display(),
            cwd_log.display(),
            stdin_log.display(),
            tools_log.display(),
            model_log.display(),
            sh_fixture(TEXT_STREAM)
        ),
    );

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_TOOLS", "read,bash")
        .env("PI_SESSION_MODE", "persist")
        .env("PI_TIMEOUT", "0");
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));

    let argv: Vec<String> = fs::read_to_string(&argv_log)
        .expect("argv")
        .lines()
        .map(str::to_string)
        .collect();
    assert_eq!(argv[0], "-p");
    assert_eq!(argv[1], "do the thing");
    assert_eq!(argv[2], "--mode");
    assert_eq!(argv[3], "json");
    assert_eq!(argv[4], "--model");
    assert_eq!(argv[5], "test/model");
    assert_eq!(argv[6], "--tools");
    assert_eq!(argv[7], "read,bash");
    assert_eq!(argv[8], "--session-id");
    assert_eq!(argv.len(), 10);
    let status = read_json(&one_log(&project, ".status.json"));
    assert_eq!(status["session_id"], "sess-1");
    assert_eq!(argv[9].len(), 36);
    assert!(argv[9].contains('-'));

    assert_eq!(
        fs::read_to_string(cwd_log).unwrap().trim(),
        project.display().to_string()
    );
    assert_eq!(fs::read(stdin_log).unwrap(), Vec::<u8>::new());
    assert_eq!(fs::read_to_string(tools_log).unwrap(), "read,bash");
    assert_eq!(fs::read_to_string(model_log).unwrap(), "test/model");
    assert_no_lock(&project);
}

#[test]
fn tools_unset_and_ephemeral_session() {
    let root = TempRoot::new("argv-ephemeral");
    let project = root.project("project");
    let task = root.write("task.md", "ephemeral task");
    let argv_log = root.path().join("argv");
    let tools_log = root.path().join("tools");
    let stub = root.stub(
        "pi-stub",
        &format!(
            "printf '%s\\n' \"$@\" >\"{}\"\nprintf '%s' \"${{PI_TOOLS-<unset>}}\" >\"{}\"\n{}",
            argv_log.display(),
            tools_log.display(),
            sh_fixture(TEXT_STREAM)
        ),
    );

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0");
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));

    let argv: Vec<String> = fs::read_to_string(argv_log)
        .unwrap()
        .lines()
        .map(str::to_string)
        .collect();
    assert!(!argv.iter().any(|arg| arg == "--tools"));
    assert!(!argv.iter().any(|arg| arg == "--session-id"));
    assert_eq!(argv.last().map(String::as_str), Some("--no-session"));
    assert_eq!(fs::read_to_string(tools_log).unwrap(), "<unset>");
    let status = read_json(&one_log(&project, ".status.json"));
    assert_eq!(status["session_mode"], "ephemeral");
    assert_eq!(status["session_id"], "sess-1");
    assert_no_lock(&project);
}

#[test]
fn status_running_then_done_and_has_no_cost_key() {
    let root = TempRoot::new("status");
    let project = root.project("project");
    let task = root.write("task.md", "status task");
    let started = root.path().join("started");
    let stub = root.stub(
        "pi-stub",
        &format!(
            "printf started >\"{}\"\nsleep 1.5\n{}",
            started.display(),
            sh_fixture(TEXT_STREAM)
        ),
    );

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0");
    let child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    assert!(wait_for(&started, 5_000), "stub did not start");
    let status_path = wait_for_status(&project, 2_000);
    let running = fs::read_to_string(&status_path).unwrap();
    assert!(running.contains("\"phase\":\"running\""), "{running}");
    let output = child.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));

    let raw = fs::read_to_string(one_log(&project, ".status.json")).unwrap();
    assert!(raw.contains("\"phase\":\"done\""), "{raw}");
    let keys = [
        "\"phase\"",
        "\"model\"",
        "\"session_id\"",
        "\"session_mode\"",
        "\"started\"",
        "\"updated\"",
        "\"elapsed_s\"",
        "\"turns\"",
        "\"tools\"",
        "\"last_tool\"",
        "\"last_tool_ok\"",
        "\"usage\"",
        "\"last_text\"",
        "\"aborted\"",
        "\"stop_reason\"",
        "\"exit\"",
    ];
    let mut from = 0;
    for key in keys {
        let found = raw[from..]
            .find(key)
            .unwrap_or_else(|| panic!("missing {key} in {raw}"));
        from += found + key.len();
    }
    assert!(!raw.contains("\"cost\""));
    for entry in fs::read_dir(logs(&project)).unwrap().flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        assert!(!name.contains(".tmp."), "stray atomic temp {name}");
    }
}

#[test]
fn run_record_folds_usage_cost_edits_and_text() {
    let root = TempRoot::new("record");
    let project = root.project("project");
    let task = root.write("task.md", "record task");
    let stream = concat!(
        "{\"type\":\"session\",\"id\":\"sess-record\"}\n",
        "{\"type\":\"tool_execution_start\",\"toolName\":\"edit\",\"args\":{\"path\":\"a.txt\"}}\n",
        "{\"type\":\"tool_execution_start\",\"toolName\":\"write\",\"args\":{\"file_path\":\"b.txt\"}}\n",
        "{\"type\":\"tool_execution_start\",\"toolName\":\"edit\",\"args\":{\"path\":\"a.txt\"}}\n",
        "{\"type\":\"tool_execution_end\",\"toolName\":\"bash\",\"isError\":false}\n",
        "{\"type\":\"message_update\",\"assistantMessageEvent\":{\"type\":\"text_start\"}}\n",
        "{\"type\":\"message_update\",\"assistantMessageEvent\":{\"type\":\"text_delta\",\"delta\":\"hel\"}}\n",
        "{\"type\":\"message_update\",\"assistantMessageEvent\":{\"type\":\"text_delta\",\"delta\":\"lo\"}}\n",
        "{\"type\":\"turn_end\",\"message\":{\"role\":\"assistant\",\"usage\":{\"input\":10,\"output\":5,\"cost\":0.01},\"model\":\"m1\",\"provider\":\"p\",\"stopReason\":\"stop\"}}\n",
        "{\"type\":\"turn_end\",\"message\":{\"role\":\"assistant\",\"usage\":{\"input\":2,\"output\":3,\"cacheRead\":4,\"cacheWrite\":5,\"reasoning\":6,\"totalTokens\":12,\"cost\":{\"total\":0.02}},\"stopReason\":\"pending\"}}\n",
        "{\"type\":\"message_end\",\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"hello\"},{\"type\":\"text\",\"text\":\"world\"}],\"stopReason\":\"stop\"}}\n",
        "{\"type\":\"agent_settled\",\"aborted\":false}\n"
    );
    let stub = root.stub("pi-stub", &sh_fixture(stream));

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0");
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));

    let record = read_json(&one_log(&project, ".run.json"));
    assert_eq!(record["model"], "p/m1");
    assert_eq!(record["session_id"], "sess-record");
    assert_eq!(record["turns"], 2);
    assert_eq!(record["exit"], 0);
    assert_eq!(record["verdict"], 0);
    assert_eq!(record["aborted"], false);
    assert_eq!(record["stop_reason"], "stop");
    assert_eq!(record["usage"]["input"], 12);
    assert_eq!(record["usage"]["output"], 8);
    assert_eq!(record["usage"]["cacheRead"], 4);
    assert_eq!(record["usage"]["cacheWrite"], 5);
    assert_eq!(record["usage"]["reasoning"], 6);
    assert_eq!(record["usage"]["totalTokens"], 12);
    let cost = record["cost"].as_f64().unwrap();
    assert!((cost - 0.03).abs() < 1e-12, "cost {cost}");
    assert_eq!(record["tools"]["edit"], 2);
    assert_eq!(record["tools"]["write"], 1);
    assert!(record["tools"].get("bash").is_none());
    assert_eq!(
        record["edited_paths"],
        serde_json::json!(["a.txt", "b.txt"])
    );
    assert_eq!(record["changed_paths"], serde_json::json!([]));
    assert_eq!(record["change_evidence"], "tool-edits");
    assert_eq!(record["vcs"], "none");
    assert_eq!(
        fs::read_to_string(one_log(&project, ".out")).unwrap(),
        "hello\nworld\n"
    );

    let status = read_json(&one_log(&project, ".status.json"));
    assert_eq!(status["last_text"], "hello\nworld");
    assert_eq!(status["last_tool"], "bash");
    assert_eq!(status["last_tool_ok"], true);
    assert_eq!(status["turns"], 2);
    assert_eq!(status["phase"], "done");
    assert_eq!(status["exit"], 0);
    assert_no_lock(&project);
}

#[test]
fn exit_two_for_bad_project_bad_task_and_empty_task() {
    let root = TempRoot::new("exit2");
    let project = root.project("project");
    let stub = succeeding_stub(&root);

    let mut bad_project = command();
    bad_project
        .arg("run")
        .arg(root.path().join("missing"))
        .arg(root.write("task.md", "task"))
        .env("PI_BIN", &stub);
    let output = run(bad_project);
    assert_eq!(output.status.code(), Some(2));
    assert!(
        stderr(&output).contains("no such project dir:"),
        "{}",
        stderr(&output)
    );

    let mut bad_task = command();
    bad_task
        .arg("run")
        .arg(&project)
        .arg(root.path().join("missing-task"))
        .env("PI_BIN", &stub);
    let output = run(bad_task);
    assert_eq!(output.status.code(), Some(2));
    assert!(
        stderr(&output).contains("no such task file:"),
        "{}",
        stderr(&output)
    );

    let empty = root.write("empty.md", " \n\n");
    let mut empty_task = command();
    empty_task
        .arg("run")
        .arg(&project)
        .arg(&empty)
        .env("PI_BIN", &stub);
    let output = run(empty_task);
    assert_eq!(output.status.code(), Some(2));
    assert!(
        stderr(&output).contains("empty task"),
        "{}",
        stderr(&output)
    );
}

#[test]
fn exit_four_when_lock_is_held() {
    let root = TempRoot::new("lock-held");
    let project = root.project("project");
    let lock = project.join(".pi-run.lock");
    fs::create_dir(&lock).unwrap();
    let task = root.write("task.md", "locked task");
    let stub = succeeding_stub(&root);

    let mut cmd = command();
    cmd.arg("run").arg(&project).arg(&task).env("PI_BIN", &stub);
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(4));
    assert!(stderr(&output).contains("another run holds"));
    assert!(lock.exists(), "a foreign lock must be left alone");
}

#[test]
fn exit_five_on_timeout_and_lock_is_released() {
    let root = TempRoot::new("timeout");
    let project = root.project("project");
    let task = root.write("task.md", "slow task");
    let stub = root.stub("pi-stub", "sleep 5");

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "1");
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(5), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("timed out after 1s"),
        "{}",
        stderr(&output)
    );
    let status = read_json(&one_log(&project, ".status.json"));
    assert_eq!(status["phase"], "failed");
    assert_eq!(status["exit"], 5);
    let record = read_json(&one_log(&project, ".run.json"));
    assert_eq!(record["exit"], 124);
    assert_no_lock(&project);
}

#[test]
fn exit_six_on_nonzero_stub_exit() {
    let root = TempRoot::new("exit6");
    let project = root.project("project");
    let task = root.write("task.md", "fail task");
    let stub = root.stub("pi-stub", "exit 3");

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0");
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(6), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("pi exited 3"),
        "{}",
        stderr(&output)
    );
    let record = read_json(&one_log(&project, ".run.json"));
    assert_eq!(record["exit"], 3);
    let status = read_json(&one_log(&project, ".status.json"));
    assert_eq!(status["phase"], "failed");
    assert_eq!(status["exit"], 6);
}

#[test]
fn exit_seven_when_there_is_no_assistant_text() {
    let root = TempRoot::new("exit7");
    let project = root.project("project");
    let task = root.write("task.md", "quiet task");
    let stub = root.stub(
        "pi-stub",
        &sh_fixture("{\"type\":\"session\",\"id\":\"no-text\"}"),
    );

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0");
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(7), "{}", stderr(&output));
    assert!(stderr(&output).contains("no assistant text"));
    assert_eq!(fs::read_to_string(one_log(&project, ".out")).unwrap(), "");
}

fn git_repo(root: &TempRoot, name: &str) -> PathBuf {
    let project = root.project(name);
    let git = |args: &[&str]| {
        let status = Command::new("git")
            .arg("-C")
            .arg(&project)
            .args(args)
            .status()
            .expect("run git");
        assert!(status.success(), "git {args:?} failed");
    };
    git(&["init", "-q"]);
    git(&["config", "user.email", "test@example.invalid"]);
    git(&["config", "user.name", "Test"]);
    fs::write(project.join("tracked.txt"), "base\n").unwrap();
    git(&["add", "tracked.txt"]);
    git(&["commit", "-q", "-m", "base"]);
    project
}

#[test]
fn exit_eight_when_require_edits_sees_no_change() {
    let root = TempRoot::new("exit8");
    let project = git_repo(&root, "project");
    let task = root.write("task.md", "no changes");
    let stub = root.stub("pi-stub", &sh_fixture(TEXT_STREAM));

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0")
        .env("PI_REQUIRE_EDITS", "1");
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(8), "{}", stderr(&output));
    assert!(stderr(&output).contains("PI_REQUIRE_EDITS=1 but git status shows no changes"));
    let record = read_json(&one_log(&project, ".run.json"));
    assert_eq!(record["vcs"], "git");
    assert_eq!(record["changed_paths"], serde_json::json!([]));
    assert_eq!(record["change_evidence"], "none");
}

#[test]
fn exit_nine_for_aborted_and_for_stop_reason_error() {
    let root = TempRoot::new("exit9");
    let task = root.write("task.md", "aborted task");

    let aborted = concat!(
        "{\"type\":\"message_end\",\"message\":{\"role\":\"assistant\",",
        "\"content\":[{\"type\":\"text\",\"text\":\"partial\"}],",
        "\"stopReason\":\"aborted\"}}\n",
        "{\"type\":\"agent_settled\",\"aborted\":true}\n"
    );
    let project = root.project("aborted-project");
    let stub = root.stub("pi-aborted", &sh_fixture(aborted));
    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0");
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(9), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("settled aborted=true"),
        "{}",
        stderr(&output)
    );

    let errored = concat!(
        "{\"type\":\"message_end\",\"message\":{\"role\":\"assistant\",",
        "\"content\":[{\"type\":\"text\",\"text\":\"partial\"}],",
        "\"stopReason\":\"error\"}}\n",
        "{\"type\":\"agent_settled\",\"aborted\":false}\n"
    );
    let project = root.project("error-project");
    let stub = root.stub("pi-error", &sh_fixture(errored));
    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0");
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(9), "{}", stderr(&output));
    assert!(stderr(&output).contains("stopped with stopReason error"));
}

#[test]
fn exit_ten_for_stop_reason_length() {
    let root = TempRoot::new("exit10");
    let project = root.project("project");
    let task = root.write("task.md", "long task");
    let stub = root.stub(
        "pi-stub",
        &sh_fixture(concat!(
            "{\"type\":\"message_end\",\"message\":{\"role\":\"assistant\",",
            "\"content\":[{\"type\":\"text\",\"text\":\"truncated\"}],",
            "\"stopReason\":\"length\"}}\n",
            "{\"type\":\"agent_settled\",\"aborted\":false}\n"
        )),
    );

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0");
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(10), "{}", stderr(&output));
    assert!(stderr(&output).contains("truncated"));
    let record = read_json(&one_log(&project, ".run.json"));
    assert_eq!(record["verdict"], 10);
    assert_eq!(record["stop_reason"], "length");
}

#[test]
fn parse_folds_the_same_stream_and_returns_its_verdict() {
    let root = TempRoot::new("parse");
    let fixture = root.write(
        "stream.jsonl",
        concat!(
            "{\"type\":\"session\",\"id\":\"parse-session\"}\n",
            "{\"type\":\"tool_execution_start\",\"toolName\":\"edit\",\"args\":{\"path\":\"x\"}}\n",
            "{\"type\":\"turn_end\",\"message\":{\"usage\":{\"input\":2,\"output\":3,\"cost\":{\"totalFromProvider\":0.5}},\"model\":\"m\",\"provider\":\"p\",\"stopReason\":\"stop\"}}\n",
            "{\"type\":\"message_end\",\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"parsed\"}],\"stopReason\":\"length\"}}\n",
            "{not json}\n"
        ),
    );
    let mut cmd = command();
    cmd.arg("parse").arg(&fixture);
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(10), "{}", stderr(&output));
    let text = stdout(&output);
    assert!(text.contains("session_id=parse-session"), "{text}");
    assert!(text.contains("turns=1"), "{text}");
    assert!(text.contains("text_chars=6"), "{text}");
    assert!(text.contains("tools=edit:1"), "{text}");
    assert!(text.contains("edited=1"), "{text}");
    assert!(text.contains("stop_reason=length"), "{text}");
    assert!(text.contains("would exit 10"), "{text}");

    let mut missing = command();
    missing.arg("parse").arg(root.path().join("nope"));
    let output = run(missing);
    assert_eq!(output.status.code(), Some(2));
    assert!(stderr(&output).contains("no such event stream:"));
}

#[test]
fn dry_run_writes_nothing_and_quotes_the_command() {
    let root = TempRoot::new("dry");
    let project = root.project("project");
    let task = root.write("task.md", "dry task");
    let stub = succeeding_stub(&root);

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .arg("--dry-run")
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TOOLS", "read,bash");
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let text = stdout(&output);
    assert!(text.starts_with("dry-run: nothing written\n"), "{text}");
    assert!(text.contains("model=test/model\n"), "{text}");
    assert!(text.contains("session=ephemeral\n"), "{text}");
    assert!(text.contains("tools=read,bash\n"), "{text}");
    assert!(text.contains("vcs=none\n"), "{text}");
    assert!(text.contains("cmd:"), "{text}");
    assert!(
        text.contains(" --tools read\\,bash --no-session\n"),
        "{text}"
    );
    assert!(
        text.contains("--- task (8 chars) ---\ndry task\n"),
        "{text}"
    );
    assert!(!logs(&project).exists(), "dry run must not create logs");
    assert!(!project.join(".pi-run.lock").exists());
    assert_eq!(fs::read_dir(&project).unwrap().count(), 0);
}

#[test]
fn git_changed_paths_and_excludes() {
    let root = TempRoot::new("git-changes");
    let project = git_repo(&root, "project");
    let task = root.write("task.md", "change things");
    let stub = root.stub(
        "pi-stub",
        &format!(
            "mkdir -p .pi-lens-probe-home\nprintf x > .pi-lens-probe-home/probe\nprintf x > logs/pi-manual\nprintf x > .pi-run.lock/inside\nprintf change >> tracked.txt\nprintf new > new.txt\n{}",
            sh_fixture(TEXT_STREAM)
        ),
    );

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0");
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let record = read_json(&one_log(&project, ".run.json"));
    let changed: Vec<String> = record["changed_paths"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap().to_string())
        .collect();
    assert!(changed.contains(&"tracked.txt".to_string()), "{changed:?}");
    assert!(changed.contains(&"new.txt".to_string()), "{changed:?}");
    for excluded in [
        ".pi-run.lock",
        ".pi-lens-probe-home",
        ".pi-lens-probe-home/probe",
        "logs/pi-manual",
    ] {
        assert!(!changed.iter().any(|path| path == excluded), "{changed:?}");
    }
    assert_eq!(record["vcs"], "git");
    assert_eq!(record["change_evidence"], "git");
    let text = stdout(&output);
    assert!(text.contains("changed=2\n"), "{text}");
    assert!(text.contains("evidence=git"), "{text}");
    assert!(text.contains("vcs=git"), "{text}");
}

#[test]
fn lock_is_removed_after_sigterm() {
    let root = TempRoot::new("signal");
    let project = root.project("project");
    let task = root.write("task.md", "signal task");
    let started = root.path().join("started");
    let stub = root.stub(
        "pi-stub",
        &format!("printf started >\"{}\"\nsleep 10", started.display()),
    );

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    assert!(wait_for(&started, 5_000), "stub did not start");
    let pid = child.id() as libc::pid_t;
    assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);

    let end = SystemTime::now() + Duration::from_secs(8);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if SystemTime::now() >= end {
            let _ = child.kill();
            panic!("wrapper did not exit after SIGTERM");
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let _ = child.wait_with_output();
    assert_eq!(status.code(), Some(6));
    assert_no_lock(&project);
    let record = read_json(&one_log(&project, ".run.json"));
    assert!(record["exit"].as_i64().unwrap() != 0);
}

#[test]
fn deepseek_credential_failure_is_exit_three_and_holds_no_lock() {
    let root = TempRoot::new("deepseek");
    let project = root.project("project");
    let task = root.write("task.md", "key task");
    let stub = succeeding_stub(&root);
    let hermes = root.write("hermes.env", "SOMETHING=else\n");

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "deepseek/test-model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("HERMES_ENV", &hermes)
        .env("PI_TIMEOUT", "0");
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(3), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("no 1Password service account token"),
        "{}",
        stderr(&output)
    );
    assert!(!project.join(".pi-run.lock").exists());
    assert_eq!(fs::read_dir(logs(&project)).unwrap().count(), 0);
}

#[test]
fn status_subcommand_reports_the_newest_status_file() {
    let root = TempRoot::new("status-cmd");
    let project = root.project("project");
    let task = root.write("task.md", "status command");
    let stub = succeeding_stub(&root);

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0");
    assert_eq!(run(cmd).status.code(), Some(0));

    let mut cmd = command();
    cmd.arg("status").arg(&project);
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let text = stdout(&output);
    assert!(text.contains("phase: done\n"), "{text}");
    assert!(text.contains("model: test/model\n"), "{text}");
    assert!(text.contains("session: ephemeral (sess-1)\n"), "{text}");
    assert!(
        text.contains("aborted: false  stop_reason: stop  exit: 0\n"),
        "{text}"
    );
    assert!(
        text.contains(&format!(
            "file: {}",
            one_log(&project, ".status.json").display()
        )),
        "{text}"
    );

    let mut missing = command();
    missing.arg("status").arg(root.path().join("nope"));
    let output = run(missing);
    assert_eq!(output.status.code(), Some(2));
    assert!(stderr(&output).contains("no .status.json in"));
}

#[test]
fn require_edits_outside_a_git_tree_is_refused_before_pi_starts() {
    let root = TempRoot::new("require-nongit");
    let project = root.project("project");
    let task = root.write("task.md", "require edits");
    let started = root.path().join("started");
    let stub = root.stub(
        "pi-stub",
        &format!(
            "printf started >\"{}\"\n{}",
            started.display(),
            sh_fixture(TEXT_STREAM)
        ),
    );

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_REQUIRE_EDITS", "1");
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(2), "{}", stderr(&output));
    assert!(stderr(&output).contains("requires a git work tree"));
    assert!(!started.exists(), "pi must not start");
    assert!(!logs(&project).exists());
}

#[test]
fn stdin_task_is_read_and_trailing_newlines_are_stripped() {
    let root = TempRoot::new("stdin");
    let project = root.project("project");
    let argv_log = root.path().join("argv");
    let stub = root.stub(
        "pi-stub",
        &format!(
            "printf '%s\\n' \"$@\" >\"{}\"\n{}",
            argv_log.display(),
            sh_fixture(TEXT_STREAM)
        ),
    );

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg("-")
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"task from stdin\n\n")
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let argv: Vec<String> = fs::read_to_string(argv_log)
        .unwrap()
        .lines()
        .map(str::to_string)
        .collect();
    assert_eq!(argv[1], "task from stdin");
}

#[test]
fn logs_creation_failure_is_exit_six_before_the_lock() {
    let root = TempRoot::new("logs-failure");
    let project = root.project("project");
    fs::write(project.join("logs"), "not a directory").unwrap();
    let task = root.write("task.md", "logs task");
    let stub = succeeding_stub(&root);

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("PI_BIN", &stub)
        .env("PI_MODEL", "test/model")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0");
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(6), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("could not create"),
        "{}",
        stderr(&output)
    );
    assert!(!project.join(".pi-run.lock").exists());
}

const DSH_READY_STREAM: &str = include_str!("fixtures/dsh-probe-ready.jsonl");

fn run_dsh_stub(root: &TempRoot, tag: &str, body: &str, timeout: &str) -> (Output, PathBuf) {
    let project = root.project(tag);
    let task = root.write(&format!("{tag}.md"), "dsh task\n");
    let bin = root.path().join(format!("{tag}-bin"));
    fs::create_dir_all(&bin).expect("create dsh bin dir");
    let stub = bin.join("dsh");
    fs::write(&stub, format!("#!/bin/sh\n{body}\n")).expect("write dsh stub");
    let mut permissions = fs::metadata(&stub).expect("stat dsh stub").permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&stub, permissions).expect("chmod dsh stub");

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("HARNESS", "dsh")
        .env("DEEPSEEK_API_KEY", "test-deepseek-key")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", timeout);
    let current = std::env::var("PATH").unwrap_or_default();
    cmd.env("PATH", format!("{}:{current}", bin.display()));
    (run(cmd), project)
}

#[test]
fn dsh_ready_probe_produces_artifacts_usage_and_cost() {
    let root = TempRoot::new("dsh-ready");
    let project = root.project("project");
    let task = root.write("task.md", "say READY\n");
    let stream = root.write("ready.jsonl", DSH_READY_STREAM);
    let argv_log = root.path().join("argv");
    let stdin_log = root.path().join("stdin");
    let bin = root.path().join("bin");
    fs::create_dir_all(&bin).unwrap();
    let stub = bin.join("dsh");
    fs::write(
        &stub,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" >\"{}\"\ncat >\"{}\"\ncat \"{}\"\n",
            argv_log.display(),
            stdin_log.display(),
            stream.display()
        ),
    )
    .unwrap();
    let mut permissions = fs::metadata(&stub).unwrap().permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&stub, permissions).unwrap();

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("HARNESS", "dsh")
        .env("DEEPSEEK_API_KEY", "test-deepseek-key")
        .env("DSH_PERMISSION_MODE", "danger-full-access")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0");
    let current = std::env::var("PATH").unwrap_or_default();
    cmd.env("PATH", format!("{}:{current}", bin.display()));
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));

    let argv: Vec<String> = fs::read_to_string(&argv_log)
        .expect("argv log")
        .lines()
        .map(str::to_string)
        .collect();
    assert_eq!(
        argv,
        vec![
            "--profile",
            "headless",
            "--json",
            "--permission-mode",
            "danger-full-access",
            "-"
        ]
    );
    assert_eq!(fs::read_to_string(&stdin_log).unwrap(), "say READY");
    assert_eq!(
        fs::read_to_string(one_log(&project, ".out")).unwrap(),
        "READY\n"
    );

    let record = read_json(&one_log(&project, ".run.json"));
    assert_eq!(record["model"], "deepseek-flash");
    assert_eq!(record["session_id"], "session-a594b96f-abc6-41c2-aae4-f636c2f93a2d");
    assert_eq!(record["exit"], 0);
    assert_eq!(record["verdict"], 0);
    assert_eq!(record["stop_reason"], "completed");
    assert_eq!(record["turns"], 1);
    assert_eq!(record["usage"]["input"], 6130);
    assert_eq!(record["usage"]["output"], 22);
    assert_eq!(record["usage"]["totalTokens"], 6152);
    let cost = record["cost"].as_f64().expect("cost");
    assert!((cost - 0.0018654).abs() < 1e-12, "cost {cost}");

    let status = read_json(&one_log(&project, ".status.json"));
    assert_eq!(status["phase"], "done");
    assert_eq!(status["exit"], 0);
    assert_eq!(status["usage"]["input"], 6130);
    assert_no_lock(&project);
}

#[test]
fn dsh_missing_api_key_is_exit_three_and_holds_no_lock() {
    let root = TempRoot::new("dsh-key");
    let project = root.project("project");
    let task = root.write("task.md", "key task");

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("HARNESS", "dsh")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0");
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(3), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("HARNESS=dsh requires DEEPSEEK_API_KEY"),
        "{}",
        stderr(&output)
    );
    assert_no_lock(&project);
}

#[test]
fn dsh_exit_code_mapping_covers_nonzero_and_final_reasons() {
    let root = TempRoot::new("dsh-exits");

    let (output, project) = run_dsh_stub(
        &root,
        "nonzero",
        &format!("{}exit 1", sh_fixture(DSH_READY_STREAM)),
        "0",
    );
    assert_eq!(output.status.code(), Some(6), "{}", stderr(&output));
    assert!(stderr(&output).contains("dsh exited 1"), "{}", stderr(&output));
    let record = read_json(&one_log(&project, ".run.json"));
    assert_eq!(record["exit"], 1);
    assert_eq!(record["verdict"], 0);
    assert_no_lock(&project);

    let (output, project) = run_dsh_stub(
        &root,
        "error-final",
        &sh_fixture(concat!(
            "{\"type\":\"final\",\"sessionId\":\"s\",\"reason\":{\"kind\":\"error\"},",
            "\"text\":\"oops\"}\n"
        )),
        "0",
    );
    assert_eq!(output.status.code(), Some(6), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("did not finish with a completed final event"),
        "{}",
        stderr(&output)
    );
    let record = read_json(&one_log(&project, ".run.json"));
    assert_eq!(record["verdict"], 6);
    assert_eq!(record["stop_reason"], "error");

    let (output, project) = run_dsh_stub(
        &root,
        "empty-final",
        &sh_fixture(concat!(
            "{\"type\":\"final\",\"sessionId\":\"s\",",
            "\"reason\":{\"kind\":\"completed\"},\"text\":\"\"}\n"
        )),
        "0",
    );
    assert_eq!(output.status.code(), Some(7), "{}", stderr(&output));
    assert!(stderr(&output).contains("no assistant text"), "{}", stderr(&output));
    assert_eq!(
        fs::read_to_string(one_log(&project, ".out")).unwrap(),
        ""
    );
    assert_no_lock(&project);

    let (output, project) = run_dsh_stub(
        &root,
        "aborted-final",
        &sh_fixture(concat!(
            "{\"type\":\"final\",\"sessionId\":\"s\",",
            "\"reason\":{\"kind\":\"aborted\"},\"text\":\"partial\"}\n"
        )),
        "0",
    );
    assert_eq!(output.status.code(), Some(9), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("settled aborted=true"),
        "{}",
        stderr(&output)
    );
    let record = read_json(&one_log(&project, ".run.json"));
    assert_eq!(record["verdict"], 9);
    assert_eq!(record["aborted"], true);
    assert_no_lock(&project);

    let (output, project) = run_dsh_stub(&root, "timeout", "sleep 5", "1");
    assert_eq!(output.status.code(), Some(5), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("timed out after 1s"),
        "{}",
        stderr(&output)
    );
    let record = read_json(&one_log(&project, ".run.json"));
    assert_eq!(record["exit"], 124);
    assert_no_lock(&project);
}

#[test]
fn stub_raw_fixture_runs_through_the_driver() {
    let root = TempRoot::new("stub-raw");
    let project = root.project("project");
    let task = root.write("task.md", "raw task\n");
    let bin = root.path().join("bin");
    fs::create_dir_all(&bin).expect("create bin dir");
    let stub = bin.join("stub");
    fs::write(&stub, "#!/bin/sh\nprintf 'stub raw output\\n'\n").expect("write stub");
    let mut permissions = fs::metadata(&stub).expect("stat stub").permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&stub, permissions).expect("chmod stub");

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("HARNESS", "stub")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0");
    let current = std::env::var("PATH").unwrap_or_default();
    cmd.env("PATH", format!("{}:{current}", bin.display()));
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert_eq!(
        fs::read_to_string(one_log(&project, ".out")).unwrap(),
        "stub raw output\n"
    );
    let record = read_json(&one_log(&project, ".run.json"));
    assert_eq!(record["exit"], 0);
    assert_eq!(record["verdict"], 0);
    assert_no_lock(&project);
}

#[test]
fn placeholder_is_a_whole_argv_element() {
    let root = TempRoot::new("placeholder-argv");
    let project = root.project("project");
    let task = root.write("task.md", "two words\n");
    let argv_log = root.path().join("argv");
    let bin = root.path().join("bin");
    fs::create_dir_all(&bin).expect("create bin dir");
    let stub = bin.join("ph-stub");
    fs::write(
        &stub,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" >\"{}\"\nprintf 'ok\\n'\n",
            argv_log.display()
        ),
    )
    .expect("write ph-stub");
    let mut permissions = fs::metadata(&stub).expect("stat ph-stub").permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&stub, permissions).expect("chmod ph-stub");
    root.write(
        "harnesses/ph.toml",
        concat!(
            "schema = 1\n",
            "name = \"ph\"\n",
            "command = \"ph-stub\"\n",
            "argv = [\"--model\", \"{model}\", \"--project\", \"{project}\", ",
            "\"--perms\", \"{perms}\", \"--task\", \"{task}\"]\n",
            "stdin = \"none\"\n",
            "stream = \"raw\"\n",
            "capabilities = {}\n"
        ),
    );

    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("HARNESS", "ph")
        .env("HARNESS_DIR", root.path().join("harnesses"))
        .env("PI_MODEL", "test/model")
        .env("DSH_PERMISSION_MODE", "danger-full-access")
        .env("PI_SESSION_MODE", "ephemeral")
        .env("PI_TIMEOUT", "0");
    let current = std::env::var("PATH").unwrap_or_default();
    cmd.env("PATH", format!("{}:{current}", bin.display()));
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));

    let argv: Vec<String> = fs::read_to_string(&argv_log)
        .expect("argv log")
        .lines()
        .map(str::to_string)
        .collect();
    assert_eq!(
        argv,
        vec![
            "--model".to_string(),
            "test/model".to_string(),
            "--project".to_string(),
            project.display().to_string(),
            "--perms".to_string(),
            "danger-full-access".to_string(),
            "--task".to_string(),
            "two words".to_string(),
        ]
    );
}

#[test]
fn unknown_schema_major_is_refused() {
    let root = TempRoot::new("schema-major");
    let harnesses = root.path().join("harnesses");
    root.write(
        "harnesses/bad.toml",
        concat!(
            "schema = 2\n",
            "name = \"bad\"\n",
            "command = \"x\"\n",
            "argv = []\n",
            "stdin = \"none\"\n",
            "stream = \"raw\"\n",
            "capabilities = {}\n"
        ),
    );
    let mut cmd = command();
    cmd.arg("harness")
        .arg("list")
        .env("HARNESS_DIR", &harnesses);
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    let errors = stderr(&output);
    assert!(errors.contains("schema"), "{errors}");
    assert!(errors.contains('2'), "{errors}");
    assert!(errors.contains("supported"), "{errors}");
    assert!(errors.contains('1'), "{errors}");
    assert!(errors.contains("bad"), "{errors}");
}

#[test]
fn duplicate_name_is_refused() {
    let root = TempRoot::new("duplicate");
    let harnesses = root.path().join("harnesses");
    let manifest = concat!(
        "schema = 1\n",
        "name = \"dup\"\n",
        "command = \"x\"\n",
        "argv = []\n",
        "stdin = \"none\"\n",
        "stream = \"raw\"\n",
        "capabilities = {}\n"
    );
    root.write("harnesses/dup.toml", manifest);
    root.write("harnesses/dup2.toml", manifest);
    let mut cmd = command();
    cmd.arg("harness")
        .arg("list")
        .env("HARNESS_DIR", &harnesses);
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    let errors = stderr(&output);
    assert!(errors.contains("duplicate"), "{errors}");
    assert!(errors.contains("dup"), "{errors}");
}

#[test]
fn unknown_stream_names_the_supported_list() {
    let root = TempRoot::new("unknown-stream");
    let harnesses = root.path().join("harnesses");
    root.write(
        "harnesses/streamless.toml",
        concat!(
            "schema = 1\n",
            "name = \"streamless\"\n",
            "command = \"x\"\n",
            "argv = []\n",
            "stdin = \"none\"\n",
            "stream = \"bogus\"\n",
            "capabilities = {}\n"
        ),
    );
    let mut cmd = command();
    cmd.arg("harness")
        .arg("list")
        .env("HARNESS_DIR", &harnesses);
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    let errors = stderr(&output);
    assert!(errors.contains("bogus"), "{errors}");
    assert!(errors.contains("pi-jsonl"), "{errors}");
    assert!(errors.contains("dsh-ndjson"), "{errors}");
    assert!(errors.contains("raw"), "{errors}");
}

#[test]
fn missing_module_exits_three_and_lists_discovered() {
    let root = TempRoot::new("unknown-module");
    let project = root.project("project");
    let task = root.write("task.md", "ghost task\n");
    let mut cmd = command();
    cmd.arg("run")
        .arg(&project)
        .arg(&task)
        .env("HARNESS", "ghost")
        .env(
            "HARNESS_DIR",
            concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/harnesses"),
        )
        .env("PI_TIMEOUT", "0");
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(3), "{}", stderr(&output));
    let errors = stderr(&output);
    assert!(errors.contains("ghost"), "{errors}");
    assert!(errors.contains("dsh"), "{errors}");
    assert!(errors.contains("stub"), "{errors}");
    assert!(!project.join(".pi-run.lock").exists());
}

#[test]
fn harness_list_json_supports_validation_and_reports_capabilities() {
    let root = TempRoot::new("harness-json");
    let bin = root.path().join("bin");
    fs::create_dir_all(&bin).expect("create bin dir");
    let stub = bin.join("stub");
    fs::write(&stub, "#!/bin/sh\nprintf 'stub\\n'\n").expect("write stub");
    let mut permissions = fs::metadata(&stub).expect("stat stub").permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&stub, permissions).expect("chmod stub");

    let mut cmd = command();
    cmd.arg("harness").arg("list").arg("--json");
    let current = std::env::var("PATH").unwrap_or_default();
    cmd.env("PATH", format!("{}:{current}", bin.display()));
    let output = run(cmd);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let document: Value =
        serde_json::from_str(&stdout(&output)).expect("harness list JSON must parse");
    let entries = document.as_array().expect("JSON array");
    let dsh = entries
        .iter()
        .find(|entry| entry["name"] == "dsh")
        .expect("dsh entry");
    assert_eq!(dsh["stream"], "dsh-ndjson");
    assert_eq!(dsh["capabilities"]["tools"], "refuses-requested");
    let stub = entries
        .iter()
        .find(|entry| entry["name"] == "stub")
        .expect("stub entry");
    assert_eq!(stub["stream"], "raw");
    assert_eq!(stub["capabilities"]["fixture"], "third");
}
