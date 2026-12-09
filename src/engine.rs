//! Task-file materialisation and the engine spawn.
//!
//! Mirrors `_spawn_default` and `_task_file` from bridge.ts: an `@rel` task is
//! passed through untouched, an inline task is written under the state dir, and
//! `pi-run run <project> <task-file>` runs with `cwd` in the project.

use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use tokio::process::Command;

use crate::config::Config;
use crate::validate::Job;

/// What the engine did, once it has stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Outcome {
    pub exit_code: i32,
    /// True when the bridge killed the child at the job's deadline.
    pub timed_out: bool,
}

#[derive(Debug)]
pub struct SpawnError(pub String);

impl fmt::Display for SpawnError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for SpawnError {}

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

/// Spawn the engine and wait for it under the job's own deadline.
pub async fn run(job: &Job, cfg: &Config, task_file: &Path) -> Result<Outcome, SpawnError> {
    let mut command = Command::new(cfg.pi_run.as_str());
    command
        .arg("run")
        .arg(&job.project_dir)
        .arg(task_file)
        .current_dir(&job.project_dir)
        // pi-run: <= 0 means no deadline; the bridge owns time.
        .env("PI_TIMEOUT", "0")
        .env("PI_TOOLS", job.tools.as_str())
        .env_remove("PI_REQUIRE_EDITS")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .kill_on_drop(true);

    if let Some(pi_bin) = &cfg.pi_bin {
        command.env("PI_BIN", pi_bin.as_str());
    }
    if let Some(pi_model) = &cfg.pi_model {
        command.env("PI_MODEL", pi_model.as_str());
    }

    match stderr_log(job, cfg) {
        Some(file) => {
            command.stderr(Stdio::from(file));
        }
        None => {
            command.stderr(Stdio::null());
        }
    }

    let mut child = command
        .spawn()
        .map_err(|error| SpawnError(format!("spawn {}: {error}", cfg.pi_run)))?;

    let deadline = Duration::from_secs(job.timeout_s);
    match tokio::time::timeout(deadline, child.wait()).await {
        Ok(Ok(status)) => Ok(Outcome {
            exit_code: exit_code(status),
            timed_out: false,
        }),
        Ok(Err(error)) => Err(SpawnError(format!("wait for {}: {error}", cfg.pi_run))),
        Err(_) => {
            // Deadline: kill the direct child, then reap it so the ledger has an exit.
            let _ = child.kill().await;
            let status = child.wait().await.ok();
            Ok(Outcome {
                exit_code: status.map(exit_code).unwrap_or(-1),
                timed_out: true,
            })
        }
    }
}

fn stderr_log(job: &Job, cfg: &Config) -> Option<std::fs::File> {
    std::fs::create_dir_all(&cfg.state_dir).ok()?;
    let path = cfg
        .state_dir
        .join(format!("pi-run-stderr-{}.log", job.job_id));
    std::fs::File::create(path).ok()
}

fn exit_code(status: std::process::ExitStatus) -> i32 {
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
