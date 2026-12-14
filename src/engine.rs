//! Task-file materialisation and the engine spawn primitive.
//!
//! Mirrors `_spawn_default` and `_task_file` from bridge.ts: an `@rel` task is
//! passed through untouched, an inline task is written under the state dir, and
//! `pi-run run <project> <task-file>` runs with `cwd` in the project.
//!
//! [`spawn`] is deliberately synchronous: `tokio::process::Command::spawn` forks
//! before it returns, so the child pid is registered by the caller before its first
//! `await`. That window is what a sibling's sweep must not mistake for an orphan.

use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use tokio::process::{Child, Command};

use crate::config::Config;
use crate::supervisor;
use crate::validate::Job;

/// The 1Password CLI used to resolve the dsh credential.
pub const OP_CLI: &str = "op";
/// The 1Password reference holding the dsh DeepSeek API key.
pub const DSH_DEEPSEEK_KEY_REF: &str =
    "op://Agents - Juno/DeepSeek API - DSH/credential";

#[derive(Debug)]
pub struct SpawnError(pub String);

impl fmt::Display for SpawnError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for SpawnError {}

/// The live child, registered by the caller, plus the identity evidence reconcile
/// needs to tell this engine from a reused pid.
pub struct Spawned {
    pub child: Child,
    pub pid: i32,
    pub pgid: i32,
    pub start_time: Option<i64>,
}

/// Resolve the dsh credential in the bridge parent process.
///
/// A non-empty parent `DEEPSEEK_API_KEY` wins. Otherwise `op read` runs with
/// only the parent's `PATH` and `OP_SERVICE_ACCOUNT_TOKEN`, and its output is
/// trimmed. Errors never include command output or secret material.
pub fn resolve_dsh_deepseek_key() -> Result<String, String> {
    if let Ok(value) = std::env::var("DEEPSEEK_API_KEY") {
        if !value.is_empty() {
            return Ok(value);
        }
    }
    resolve_dsh_deepseek_key_with_op()
}

fn resolve_dsh_deepseek_key_with_op() -> Result<String, String> {
    const FAILED: &str = "DEEPSEEK_API_KEY resolution failed";
    let path = std::env::var("PATH").unwrap_or_default();
    let token = std::env::var("OP_SERVICE_ACCOUNT_TOKEN").ok();
    let mut command = std::process::Command::new(OP_CLI);
    command
        .arg("read")
        .arg(DSH_DEEPSEEK_KEY_REF)
        .env_clear()
        .env("PATH", path)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    if let Some(token) = token {
        command.env("OP_SERVICE_ACCOUNT_TOKEN", token);
    }
    let output = command.output().map_err(|_| FAILED.to_string())?;
    if !output.status.success() {
        return Err(FAILED.to_string());
    }
    let key = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if key.is_empty() {
        return Err(FAILED.to_string());
    }
    Ok(key)
}

/// The environment allow-list for one engine child.
///
/// Pure so tests can inspect it without spawning. Everything not listed here is
/// dropped by `env_clear`; `OP_SERVICE_ACCOUNT_TOKEN` and every `MQTT_*`
/// variable are explicitly forbidden from the operator allow-list too.
pub fn child_env(
    job: &Job,
    cfg: &Config,
    parent: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    env.insert(
        "PATH".to_string(),
        parent.get("PATH").cloned().unwrap_or_default(),
    );
    env.insert(
        "HOME".to_string(),
        parent.get("HOME").cloned().unwrap_or_default(),
    );
    for (name, value) in &cfg.env_extra {
        if !forbidden_child_env(name) {
            env.insert(name.clone(), value.clone());
        }
    }
    env.insert("PI_TIMEOUT".to_string(), "0".to_string());
    env.insert("PI_TOOLS".to_string(), job.tools.clone());
    if !cfg.pi_bin.is_empty() {
        env.insert("PI_BIN".to_string(), cfg.pi_bin.clone());
    }
    if !cfg.pi_model.is_empty() {
        env.insert("PI_MODEL".to_string(), cfg.pi_model.clone());
    }
    if cfg.harness != "pi" {
        env.insert("HARNESS".to_string(), cfg.harness.clone());
    }
    if cfg.harness == "dsh" {
        if !cfg.dsh_permission_mode.is_empty() {
            env.insert(
                "DSH_PERMISSION_MODE".to_string(),
                cfg.dsh_permission_mode.clone(),
            );
        }
        let key = if !cfg.deepseek_api_key.is_empty() {
            Some(cfg.deepseek_api_key.as_str())
        } else {
            parent
                .get("DEEPSEEK_API_KEY")
                .map(String::as_str)
                .filter(|value| !value.is_empty())
        };
        if let Some(key) = key {
            env.insert("DEEPSEEK_API_KEY".to_string(), key.to_string());
        }
        // node-addon-native-custom-loader materialises its native binding into
        // os.tmpdir() unless NARB_DISABLE_NATIVE_CACHE=1; the lane container's
        // /tmp is a noexec tmpfs, so env_clear dropping this flag makes dsh's
        // host preparation fail before the first turn. Forward the bridge's
        // value (the image ENV carries it) into the run child.
        if let Some(value) = parent.get("NARB_DISABLE_NATIVE_CACHE") {
            if !value.is_empty() {
                env.insert("NARB_DISABLE_NATIVE_CACHE".to_string(), value.clone());
            }
        }
    }
    env
}

fn forbidden_child_env(name: &str) -> bool {
    name == "OP_SERVICE_ACCOUNT_TOKEN"
        || name == "TOKEN"
        || name == "BRIDGE_TOKEN"
        || name.starts_with("MQTT_")
}

fn parent_env_snapshot() -> BTreeMap<String, String> {
    [
        "PATH",
        "HOME",
        "NARB_DISABLE_NATIVE_CACHE",
        "DEEPSEEK_API_KEY",
    ]
    .into_iter()
    .filter_map(|name| std::env::var(name).ok().map(|value| (name.to_string(), value)))
    .collect()
}

/// The file handed to `pi-run` as its second argument.
pub fn task_file(job: &Job, cfg: &Config) -> io::Result<PathBuf> {
    if let Some(path) = &job.task_path {
        // The TypeScript bridge passes the resolved @rel path directly.
        return Ok(path.clone());
    }

    let directory = cfg.state_dir.join("tasks");
    std::fs::create_dir_all(&directory)?;
    let file = directory.join(format!("{}.md", job.job_id));
    let temporary = file.with_extension("md.tmp");
    let body = if job.task.ends_with('\n') {
        job.task.clone()
    } else {
        format!("{}\n", job.task)
    };
    std::fs::write(&temporary, body)?;
    std::fs::rename(&temporary, &file)?;
    Ok(file)
}

/// Fork the engine in its own process group and return immediately.
///
/// The caller registers `pid`/`pgid`/`start_time` before it awaits anything, so a
/// concurrent sweep sees the fresh wrapper as a live job.
pub fn spawn(job: &Job, cfg: &Config, task_file: &Path) -> Result<Spawned, SpawnError> {
    let mut command = Command::new(cfg.pi_run.as_str());
    // The engine and every tool it runs are a separate trust domain: never inherit
    // the bridge's environment, which carries MQTT_PASSWORD/MQTT_USERNAME/TOKEN.
    // PATH and HOME are the only ambient values a toolchain needs; cfg.env_extra is
    // the operator's explicit allow-list.
    command
        .arg("run")
        .arg(&job.project_dir)
        .arg(task_file)
        .current_dir(&job.project_dir)
        .env_clear();
    let parent_env = parent_env_snapshot();
    for (name, value) in child_env(job, cfg, &parent_env) {
        command.env(name, value);
    }
    command
        // A no-op after env_clear; kept because pi-run gives this name meaning.
        .env_remove("PI_REQUIRE_EDITS")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .kill_on_drop(true)
        // `detached: true` in the TypeScript bridge: the wrapper leads its own group.
        .process_group(0);

    match stderr_log(job, cfg) {
        Some(file) => {
            command.stderr(Stdio::from(file));
        }
        None => {
            command.stderr(Stdio::null());
        }
    }

    let child = command
        .spawn()
        .map_err(|error| SpawnError(format!("spawn {}: {error}", cfg.pi_run)))?;

    let pid = child.id().map(|id| id as i32).unwrap_or(0);
    let start_time = supervisor::process_start_time(pid);
    let pgid = supervisor::pgid_of(pid);
    Ok(Spawned {
        child,
        pid,
        pgid,
        start_time,
    })
}

fn stderr_log(job: &Job, cfg: &Config) -> Option<std::fs::File> {
    std::fs::create_dir_all(&cfg.state_dir).ok()?;
    let path = cfg
        .state_dir
        .join(format!("pi-run-stderr-{}.log", job.job_id));
    std::fs::File::create(path).ok()
}

/// The bridge's exit convention: a signalled child becomes `128 + signo`.
pub fn exit_code(status: std::process::ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        return code;
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            return 128 + signal;
        }
    }
    -1
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_job() -> Job {
        Job {
            job_id: "00000000-0000-4000-8000-000000000001".to_string(),
            project: "proj".to_string(),
            project_dir: PathBuf::from("/tmp/proj"),
            task: "do the thing".to_string(),
            task_path: None,
            tools: "read,bash".to_string(),
            timeout_s: 30,
            max_cost_usd: 1.0,
        }
    }

    fn parent_env() -> BTreeMap<String, String> {
        let mut parent = BTreeMap::new();
        parent.insert("PATH".to_string(), "/usr/bin".to_string());
        parent.insert("HOME".to_string(), "/home/tester".to_string());
        parent.insert("DEEPSEEK_API_KEY".to_string(), "parent-key".to_string());
        parent.insert(
            "OP_SERVICE_ACCOUNT_TOKEN".to_string(),
            "op-service-token".to_string(),
        );
        parent.insert("MQTT_PASSWORD".to_string(), "broker-password".to_string());
        parent.insert("MQTT_USERNAME".to_string(), "broker-user".to_string());
        parent.insert("MQTT_HOST".to_string(), "broker.local".to_string());
        parent.insert("NARB_DISABLE_NATIVE_CACHE".to_string(), "1".to_string());
        parent.insert("BRIDGE_TOKEN".to_string(), "bridge-secret".to_string());
        parent
    }

    #[test]
    fn dsh_child_env_has_deepseek_key_and_no_secret_parent_vars() {
        let job = test_job();
        let mut cfg = Config::for_tests(PathBuf::from("/tmp/work"));
        cfg.harness = "dsh".to_string();
        cfg.deepseek_api_key = "resolved-deepseek-key".to_string();
        cfg.env_extra
            .insert("OP_SERVICE_ACCOUNT_TOKEN".to_string(), "leak".to_string());
        cfg.env_extra
            .insert("MQTT_PASSWORD".to_string(), "leak".to_string());
        cfg.env_extra
            .insert("MQTT_USERNAME".to_string(), "leak".to_string());

        let env = child_env(&job, &cfg, &parent_env());
        assert_eq!(
            env.get("DEEPSEEK_API_KEY").map(String::as_str),
            Some("resolved-deepseek-key")
        );
        assert_eq!(env.get("PATH").map(String::as_str), Some("/usr/bin"));
        assert_eq!(env.get("HOME").map(String::as_str), Some("/home/tester"));
        assert_eq!(env.get("HARNESS").map(String::as_str), Some("dsh"));
        assert_eq!(
            env.get("DSH_PERMISSION_MODE").map(String::as_str),
            Some("workspace-write")
        );
        assert_eq!(env.get("PI_TIMEOUT").map(String::as_str), Some("0"));
        assert_eq!(env.get("PI_TOOLS").map(String::as_str), Some("read,bash"));
        assert_eq!(
            env.get("NARB_DISABLE_NATIVE_CACHE").map(String::as_str),
            Some("1")
        );
        for forbidden in ["OP_SERVICE_ACCOUNT_TOKEN", "MQTT_PASSWORD", "MQTT_USERNAME"] {
            assert!(
                !env.contains_key(forbidden),
                "{forbidden} must not reach the dsh child"
            );
        }
        assert!(
            env.keys().all(|name| !name.starts_with("MQTT_")),
            "an MQTT_* variable reached the dsh child: {:?}",
            env.keys().collect::<Vec<_>>()
        );
        assert!(
            !env.contains_key("BRIDGE_TOKEN"),
            "BRIDGE_TOKEN must not reach the dsh child"
        );

        // Without a resolved cfg key, the parent's non-empty value is the fallback.
        cfg.deepseek_api_key.clear();
        let env = child_env(&job, &cfg, &parent_env());
        assert_eq!(
            env.get("DEEPSEEK_API_KEY").map(String::as_str),
            Some("parent-key")
        );

        // The pi path never receives dsh's credential or any broker/op secret.
        cfg.harness = "pi".to_string();
        let env = child_env(&job, &cfg, &parent_env());
        assert!(!env.contains_key("DEEPSEEK_API_KEY"));
        assert!(!env.contains_key("OP_SERVICE_ACCOUNT_TOKEN"));
        assert!(!env.contains_key("MQTT_PASSWORD"));
        assert!(!env.contains_key("MQTT_USERNAME"));
        assert!(!env.contains_key("BRIDGE_TOKEN"));
        assert!(env.keys().all(|name| !name.starts_with("MQTT_")));

        // A selected non-pi/non-dsh module still receives its HARNESS name, but
        // none of the dsh-specific credential or permission variables.
        cfg.harness = "stub".to_string();
        let env = child_env(&job, &cfg, &parent_env());
        assert_eq!(env.get("HARNESS").map(String::as_str), Some("stub"));
        assert!(!env.contains_key("DEEPSEEK_API_KEY"));
        assert!(!env.contains_key("DSH_PERMISSION_MODE"));
        assert!(!env.contains_key("NARB_DISABLE_NATIVE_CACHE"));
        assert!(!env.contains_key("BRIDGE_TOKEN"));
        assert!(env.keys().all(|name| !name.starts_with("MQTT_")));
    }
}
