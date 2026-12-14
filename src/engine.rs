//! Task-file materialisation and the engine spawn primitive.
//!
//! Mirrors `_spawn_default` and `_task_file` from bridge.ts: an `@rel` task is
//! passed through untouched, an inline task is written under the state dir, and
//! `pi-run run <project> <task-file>` runs with `cwd` in the project.
//!
//! [`spawn`] is deliberately synchronous: `tokio::process::Command::spawn` forks
//! before it returns, so the child pid is registered by the caller before its first
//! `await`. That window is what a sibling's sweep must not mistake for an orphan.

use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use tokio::process::{Child, Command};

use crate::config::Config;
use crate::supervisor;
use crate::validate::Job;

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
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("HOME", std::env::var("HOME").unwrap_or_default());
    for (name, value) in &cfg.env_extra {
        command.env(name, value);
    }
    command
        // pi-run: <= 0 means no deadline; the bridge owns time.
        .env("PI_TIMEOUT", "0")
        .env("PI_TOOLS", job.tools.as_str())
        // A no-op after env_clear; kept because pi-run gives this name meaning.
        .env_remove("PI_REQUIRE_EDITS")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .kill_on_drop(true)
        // `detached: true` in the TypeScript bridge: the wrapper leads its own group.
        .process_group(0);

    if !cfg.pi_bin.is_empty() {
        command.env("PI_BIN", cfg.pi_bin.as_str());
    }
    if !cfg.pi_model.is_empty() {
        command.env("PI_MODEL", cfg.pi_model.as_str());
    }
    if cfg.harness == "dsh" {
        command.env("HARNESS", cfg.harness.as_str());
        if !cfg.dsh_permission_mode.is_empty() {
            command.env("DSH_PERMISSION_MODE", cfg.dsh_permission_mode.as_str());
        }
        if !cfg.deepseek_api_key.is_empty() {
            command.env("DEEPSEEK_API_KEY", cfg.deepseek_api_key.as_str());
        }
        // node-addon-native-custom-loader materialises its native binding into
        // os.tmpdir() unless NARB_DISABLE_NATIVE_CACHE=1; the lane container's
        // /tmp is a noexec tmpfs, so env_clear dropping this flag makes dsh's
        // host preparation fail before the first turn. Forward the bridge's
        // value (the image ENV carries it) into the run child.
        if let Ok(value) = std::env::var("NARB_DISABLE_NATIVE_CACHE") {
            if !value.is_empty() {
                command.env("NARB_DISABLE_NATIVE_CACHE", value);
            }
        }
    }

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
