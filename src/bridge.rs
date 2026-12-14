//! MQTT plumbing and job supervision.
//!
//! The acknowledgement discipline lives here: the intake decision and the ledger
//! sync happen before the inbound message is acked, and the ack happens before the
//! first outbound publish in every arm. On top of that sits supervision: the live
//! pid registry, the orphan sweep, lease reconciliation, the budget settlement and
//! the signal-driven shutdown.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::process::Child;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::client::{Client, Message};
use crate::config::Config;
use crate::engine;
use crate::intake::{self, Intake, Outbound};
use crate::ledger::{self, FinishOptions, JobRow, Ledger};
use crate::logging::{self, Logger};
use crate::receipt::Receipt;
use crate::supervisor;
use crate::validate::Job;

/// A live job's process identity, recorded at the fork.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Live {
    pub pid: i32,
    pub pgid: i32,
    pub start_time: Option<i64>,
}

/// One `_terminate` call, kept so a test can observe the victims it signalled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Termination {
    pub kind: String,
    pub job_id: String,
    pub pgid: i32,
    pub victims: Vec<i32>,
}

/// The test seam that narrows a sweep to one subtree.
pub type SweepFilter = Arc<dyn Fn(i32) -> bool + Send + Sync>;

pub struct Bridge {
    pub cfg: Arc<Config>,
    pub ledger: Arc<Mutex<Ledger>>,
    pub client: Arc<dyn Client>,

    /// job id -> the process registered at its fork.
    pub live: Mutex<HashMap<String, Live>>,
    /// job ids whose execution task is still alive.
    pub tasks: Mutex<HashSet<String>>,
    /// Every terminate call, with the victims collected before signalling.
    pub terminations: Mutex<Vec<Termination>>,
    /// A test hook: no sweep candidate outside this filter is touched.
    pub sweep_filter: Mutex<Option<SweepFilter>>,
    /// The tree a sweep walks after a job finishes (pid 1 in production).
    pub sweep_root: AtomicI32,
    /// A test seam: park a matching task after the fork/registration and before watch.
    pub spawn_park: Mutex<Option<(String, Duration)>>,
    /// The container log: replaced by `bridge_run` with the configured logger.
    pub log: logging::Logger,

    spawn_count: AtomicUsize,
    sync_count: AtomicUsize,
    stop: AtomicBool,
    stop_notify: Notify,
    shutting_down: AtomicBool,
    /// Serialises shutdown so a second caller waits for the first to finish.
    shutdown_gate: tokio::sync::Mutex<()>,
}

impl Bridge {
    pub fn new(cfg: Arc<Config>, ledger: Arc<Mutex<Ledger>>, client: Arc<dyn Client>) -> Self {
        Self {
            cfg,
            ledger,
            client,
            live: Mutex::new(HashMap::new()),
            tasks: Mutex::new(HashSet::new()),
            terminations: Mutex::new(Vec::new()),
            sweep_filter: Mutex::new(None),
            sweep_root: AtomicI32::new(1),
            spawn_park: Mutex::new(None),
            log: Logger::new("INFO", "access").expect("default logger"),
            spawn_count: AtomicUsize::new(0),
            sync_count: AtomicUsize::new(0),
            stop: AtomicBool::new(false),
            stop_notify: Notify::new(),
            shutting_down: AtomicBool::new(false),
            shutdown_gate: tokio::sync::Mutex::new(()),
        }
    }

    // -- test seams --------------------------------------------------------

    pub fn set_sweep_filter<F>(&self, filter: F)
    where
        F: Fn(i32) -> bool + Send + Sync + 'static,
    {
        let filter: SweepFilter = Arc::new(filter);
        *lock(&self.sweep_filter) = Some(filter);
    }

    pub fn set_sweep_root(&self, root: i32) {
        self.sweep_root.store(root, Ordering::SeqCst);
    }

    /// Park every job whose task contains `needle` after its pid is registered.
    pub fn set_spawn_park(&self, needle: &str, delay: Duration) {
        *lock(&self.spawn_park) = Some((needle.to_string(), delay));
    }

    pub fn spawn_count(&self) -> usize {
        self.spawn_count.load(Ordering::SeqCst)
    }

    pub fn sync_count(&self) -> usize {
        self.sync_count.load(Ordering::SeqCst)
    }

    pub fn live_pid(&self, job_id: &str) -> Option<i32> {
        lock(&self.live).get(job_id).map(|live| live.pid)
    }

    pub fn is_busy(&self) -> bool {
        !lock(&self.live).is_empty()
    }

    pub fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
        self.stop_notify.notify_waiters();
    }

    pub fn stopped(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }

    // -- intake ------------------------------------------------------------

    /// Handle one inbound job-topic message. `self` is an `Arc` because a job that
    /// needs to run is handed to a task; the event loop must keep polling.
    pub async fn handle_message(self: Arc<Self>, message: Message) {
        let decision = {
            let ledger = lock(&self.ledger);
            intake::intake(&message.payload, message.retained, self.cfg.as_ref(), &ledger)
        };

        // The row (if any) must be durable before the QoS 1 acknowledgement leaves.
        // A sync failure is logged, but it must never suppress the ack: holding the
        // PUBACK would park the broker's packet pump.
        if let Err(error) = self.sync() {
            self.log.warning(&format!("ledger: sync: {error}"));
        }
        self.client.ack(&message);

        self.dispatch(decision).await;
    }

    async fn dispatch(self: &Arc<Self>, decision: Intake) {
        match decision {
            Intake::Ignore => {}
            Intake::Retained { job_id } => {
                self.log
                    .info_action("refused:retained_job", Some(job_id_or_dash(&job_id)), &[]);
            }
            Intake::Refused {
                job_id,
                reason,
                receipt,
                ..
            } => {
                self.log.info_action(
                    &format!("refused:{reason}"),
                    Some(job_id_or_dash(&job_id)),
                    &[],
                );
                let outbound = Outbound::from_receipt(&receipt, self.cfg.as_ref());
                self.publish(&outbound).await;
            }
            Intake::Replay { outbound } => {
                self.publish(&outbound).await;
            }
            Intake::Claimed {
                job,
                attempt,
                receipt,
            } => {
                let outbound = Outbound::from_receipt(&receipt, self.cfg.as_ref());
                self.publish(&outbound).await;
                self.log.info_action(
                    "claimed",
                    Some(&job.job_id),
                    &[("attempt", json!(attempt))],
                );
                lock(&self.tasks).insert(job.job_id.clone());
                let bridge = Arc::clone(self);
                tokio::spawn(async move {
                    bridge.run_job(job).await;
                });
            }
        }
    }

    /// Poll the client until the bridge is stopped. `None` is a timeout, not a reason
    /// to stop: a real broker may reconnect and deliver work later.
    pub async fn serve(self: Arc<Self>, poll: Duration) {
        let poll_ms = poll.as_millis().min(u128::from(u64::MAX)) as u64;
        loop {
            if self.stopped() {
                return;
            }
            tokio::select! {
                _ = self.stop_notify.notified() => return,
                message = self.client.next_message(poll_ms) => {
                    match message {
                        Some(message) => {
                            // The bridge subscribes to its own heartbeat topic; those
                            // messages are not jobs and must not reach `intake`.
                            if message.topic != self.cfg.job_topic {
                                self.client.ack(&message);
                            } else {
                                Arc::clone(&self).handle_message(message).await;
                            }
                        }
                        None => continue,
                    }
                }
            }
        }
    }

    /// Start the periodic heartbeat and reconcile loops.
    pub fn spawn_background(self: &Arc<Self>) -> Vec<JoinHandle<()>> {
        let heartbeat = Arc::clone(self);
        let reconcile = Arc::clone(self);
        vec![
            tokio::spawn(async move { heartbeat.heartbeat_loop().await }),
            tokio::spawn(async move { reconcile.reconcile_loop().await }),
        ]
    }

    fn sync(&self) -> std::io::Result<()> {
        self.sync_count.fetch_add(1, Ordering::SeqCst);
        let ledger = lock(&self.ledger);
        ledger.sync()
    }

    async fn publish(&self, outbound: &Outbound) {
        if let Err(error) = self
            .client
            .publish(
                outbound.topic.clone(),
                outbound.payload.as_bytes().to_vec(),
                1,
                outbound.retain,
            )
            .await
        {
            self.log
                .warning(&format!("mqtt: publish {}: {error}", outbound.topic));
        }
    }

    // -- execution ---------------------------------------------------------

    async fn run_job(self: Arc<Self>, job: Job) {
        let job_id = job.job_id.clone();
        self.execute(&job).await;
        lock(&self.tasks).remove(&job_id);
    }

    async fn execute(&self, job: &Job) {
        let job_id = job.job_id.clone();
        let project = job.project_dir.clone();
        let started = Instant::now();
        let cap = job.max_cost_usd;

        let task_file = match engine::task_file(job, &self.cfg) {
            Ok(path) => path,
            Err(error) => {
                self.finish_simple(
                    job,
                    cap,
                    "error",
                    Some("bridge_error"),
                    0,
                    started,
                    format!("task file: {error}"),
                )
                .await;
                return;
            }
        };

        supervisor::sweep_stale_lock(
            &project,
            job.timeout_s,
            self.cfg.stale_lock_s,
            ledger::now_seconds(),
        );

        // Snapshot before the fork so a status file written by a sibling is not
        // attributed to this job.
        let before = supervisor::status_file_names(&project);

        let spawned = match engine::spawn(job, &self.cfg, &task_file) {
            Ok(spawned) => spawned,
            Err(error) => {
                self.finish_simple(
                    job,
                    cap,
                    "error",
                    Some("spawn_failed"),
                    0,
                    started,
                    error.to_string(),
                )
                .await;
                return;
            }
        };
        self.spawn_count.fetch_add(1, Ordering::SeqCst);
        let engine::Spawned {
            mut child,
            pid,
            pgid,
            start_time,
        } = spawned;

        // Register the fork's pid before any await: a sweeping sibling must see this
        // wrapper as a live job while the bridge is still setting up.
        lock(&self.live).insert(
            job_id.clone(),
            Live {
                pid,
                pgid,
                start_time,
            },
        );
        {
            let ledger = lock(&self.ledger);
            if let Err(error) =
                ledger.set_process(&job_id, i64::from(pid), start_time, Some(i64::from(pgid)))
            {
                self.log
                    .warning(&format!("ledger: set_process job={job_id}: {error}"));
            }
        }

        if let Some(delay) = self.park_delay(job) {
            tokio::time::sleep(delay).await;
        }

        let mut known: HashSet<i32> = HashSet::new();
        if pid > 0 {
            known.insert(pid);
        }
        let kind = self
            .watch(
                &mut child,
                pid,
                pgid,
                &project,
                &before,
                job,
                cap,
                started,
                &mut known,
            )
            .await;

        let exit = child.wait().await.ok().map(engine::exit_code);
        self.finish_run(
            job, cap, pid, &project, &before, kind, started, &known, exit,
        )
        .await;

        lock(&self.live).remove(&job_id);
        if self.cfg.sweep {
            let root = self.sweep_root.load(Ordering::SeqCst);
            let victims = self.sweep(root);
            if !victims.is_empty() {
                self.log
                    .info_action("reaped", None, &[("count", json!(victims.len()))]);
            }
        }
    }

    fn park_delay(&self, job: &Job) -> Option<Duration> {
        let park = lock(&self.spawn_park);
        let (needle, delay) = park.as_ref()?;
        if job.task.contains(needle.as_str()) {
            Some(*delay)
        } else {
            None
        }
    }

    /// Watch the live tree until the child exits, the deadline passes or the cap is hit.
    #[allow(clippy::too_many_arguments)]
    async fn watch(
        &self,
        child: &mut Child,
        pid: i32,
        pgid: i32,
        project: &Path,
        before: &BTreeSet<String>,
        job: &Job,
        cap: f64,
        started: Instant,
        known: &mut HashSet<i32>,
    ) -> Option<String> {
        let deadline = started + duration_from_secs(job.timeout_s as f64);
        let mut status_path: Option<PathBuf> = None;
        loop {
            if child.try_wait().ok().flatten().is_some() {
                return None;
            }
            if pid > 0 {
                known.insert(pid);
                for kid in supervisor::descendants(pid) {
                    known.insert(kid);
                }
            }
            if Instant::now() >= deadline {
                self.terminate(child, pgid, pid, "timeout_killed", &job.job_id)
                    .await;
                return Some("timeout_killed".to_string());
            }
            if status_path.is_none() {
                status_path = supervisor::find_status(project, before, Some(known));
            }
            let status_doc = status_path
                .as_ref()
                .and_then(|path| supervisor::read_json(path));
            if let Some(doc) = status_doc {
                let cost = supervisor::status_cost(&doc);
                let (tokens_in, tokens_out) = supervisor::usage_tokens(&doc);
                {
                    let ledger = lock(&self.ledger);
                    if let Err(error) = ledger.progress(&job.job_id, cost, tokens_in, tokens_out) {
                        self.log.warning(&format!(
                            "ledger: progress job={}: {error}",
                            job.job_id
                        ));
                    }
                }
                if cost >= cap {
                    self.terminate(child, pgid, pid, "cap_killed", &job.job_id)
                        .await;
                    return Some("cap_killed".to_string());
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// TERM the group and the recorded victims, then KILL them after the margin.
    async fn terminate(
        &self,
        child: &mut Child,
        pgid: i32,
        pid: i32,
        kind: &str,
        job_id: &str,
    ) {
        let root = if pid > 0 { pid } else { pgid };
        let victims = supervisor::descendants(root);
        supervisor::signal_group(pgid, libc::SIGTERM);
        for victim in &victims {
            supervisor::signal_pid(*victim, libc::SIGTERM);
        }
        lock(&self.terminations).push(Termination {
            kind: kind.to_string(),
            job_id: job_id.to_string(),
            pgid,
            victims: victims.clone(),
        });
        self.log.info_action(kind, Some(job_id), &[]);

        let margin = duration_from_secs(self.cfg.kill_margin_s);
        let deadline = Instant::now() + margin;
        loop {
            if child.try_wait().ok().flatten().is_some() {
                return;
            }
            if Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        supervisor::signal_group(pgid, libc::SIGKILL);
        for victim in &victims {
            supervisor::signal_pid(*victim, libc::SIGKILL);
        }
    }

    /// Attribute the job's run record, book the real cost and finish the row.
    #[allow(clippy::too_many_arguments)]
    async fn finish_run(
        &self,
        job: &Job,
        cap: f64,
        pid: i32,
        project: &Path,
        before: &BTreeSet<String>,
        kind: Option<String>,
        started: Instant,
        known: &HashSet<i32>,
        exit: Option<i32>,
    ) {
        let job_id = job.job_id.as_str();
        let deadline = started
            + duration_from_secs(job.timeout_s as f64 + self.cfg.kill_margin_s);
        let (status_path, found) = loop {
            let (path, record) = self.job_status_record(job_id, project, before, pid, known);
            if record.is_some() {
                break (path, record);
            }
            // A forced kill can leave no record, and a wrapper can exit before writing
            // one. The process's own exit is terminal evidence in either case; waiting
            // for the deadline here only wedges the row and holds its budget.
            if kind.is_some() || exit.is_some() {
                break (path, Some(json!({})));
            }
            if Instant::now() >= deadline {
                self.log.warning(&format!(
                    "run_record_missing job={job_id}; finishing from the process exit"
                ));
                break (path, Some(json!({})));
            }
            tokio::time::sleep(duration_from_secs(self.cfg.poll_s.min(0.25))).await;
        };
        let record = found.unwrap_or_else(|| json!({}));
        let status_doc = status_path
            .as_ref()
            .and_then(|path| supervisor::read_json(path))
            .unwrap_or_else(|| json!({}));

        let mut exit_code = exit.unwrap_or(-1);
        if exit_code < 0 {
            exit_code = 128 + (-exit_code);
        }

        let mut reason = kind;
        if reason.is_none() {
            reason = if exit_code == 0 {
                None
            } else if exit_code == 7 {
                Some("empty_answer".to_string())
            } else if exit_code == 8 {
                Some("no_changes".to_string())
            } else {
                Some("pi_exit".to_string())
            };
        }
        let state = if reason.is_none() { "ok" } else { "error" };

        let row = {
            let ledger = lock(&self.ledger);
            ledger.get(job_id).ok().flatten()
        };
        let row_cost = row
            .as_ref()
            .and_then(|row| row.cost_usd)
            .filter(|cost| cost.is_finite())
            .unwrap_or(0.0);
        let cost = record
            .get("cost")
            .and_then(Value::as_f64)
            .filter(|value| value.is_finite())
            .map(|value| value.max(0.0))
            .or_else(|| {
                let has_status = status_doc
                    .as_object()
                    .map(|status| !status.is_empty())
                    .unwrap_or(false);
                if has_status {
                    Some(supervisor::status_cost(&status_doc))
                } else {
                    None
                }
            })
            .unwrap_or(row_cost)
            .max(0.0);
        let (tokens_in, tokens_out) = {
            let record_usage = record.get("usage").filter(|value| value.is_object());
            if record_usage.is_some() {
                supervisor::usage_tokens(&record)
            } else {
                supervisor::usage_tokens(&status_doc)
            }
        };
        let seconds = record
            .get("seconds")
            .and_then(Value::as_f64)
            .filter(|value| value.is_finite())
            .unwrap_or_else(|| started.elapsed().as_secs_f64());
        let out = status_path
            .as_ref()
            .map(|path| {
                let name = path
                    .file_name()
                    .map(|name| name.to_string_lossy().into_owned())
                    .unwrap_or_default();
                format!("logs/{}", name.replace(".status.json", ".out"))
            })
            .unwrap_or_default();
        let attempt = row.as_ref().map(|row| row.attempts).unwrap_or(0);
        let model = record
            .get("model")
            .or_else(|| status_doc.get("model"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let verdict = record
            .get("verdict")
            .and_then(Value::as_i64)
            .unwrap_or(0) as i32;
        if let Some(record_exit) = record.get("exit").and_then(Value::as_i64) {
            exit_code = record_exit as i32;
        }
        let stop_reason = record
            .get("stop_reason")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let turns = record
            .get("turns")
            .or_else(|| status_doc.get("turns"))
            .and_then(Value::as_i64)
            .unwrap_or(0) as i32;

        let receipt = Receipt::terminal_record(
            job_id,
            state,
            reason.as_deref(),
            exit_code,
            seconds,
            verdict,
            turns,
            &model,
            cost,
            tokens_in,
            tokens_out,
            attempt,
            &out,
            stop_reason.as_deref(),
        );
        let now = ledger::now_seconds();
        self.finish(
            job_id,
            state,
            receipt,
            cap,
            cost,
            tokens_in,
            tokens_out,
            exit_code,
            verdict,
            reason.as_deref(),
            now,
        )
        .await;
    }

    /// Find the run record belonging to this job, ignoring a sibling's files.
    fn job_status_record(
        &self,
        job_id: &str,
        project: &Path,
        before: &BTreeSet<String>,
        pid: i32,
        known: &HashSet<i32>,
    ) -> (Option<PathBuf>, Option<Value>) {
        let folder = project.join("logs");
        let Ok(entries) = std::fs::read_dir(&folder) else {
            return (None, None);
        };
        let mut exact: Option<PathBuf> = None;
        let mut candidates: Vec<(f64, PathBuf, Value)> = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if before.contains(&name)
                || !name.starts_with("pi-")
                || !name.ends_with(".status.json")
            {
                continue;
            }
            let file = folder.join(&name);
            let file_pid = supervisor::status_file_pid(&name);
            if pid > 0 && file_pid == Some(pid) {
                exact = Some(file.clone());
            }
            let run_path = run_record_path(&file);
            let Some(record) = supervisor::read_json(&run_path) else {
                continue;
            };
            if record.get("job_id").and_then(Value::as_str) == Some(job_id) {
                return (Some(file), Some(record));
            }
            let attributed = match file_pid {
                Some(file_pid) => known.contains(&file_pid),
                None => false,
            };
            if !attributed {
                continue;
            }
            let mtime = entry
                .metadata()
                .ok()
                .and_then(|meta| meta.modified().ok())
                .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|duration| duration.as_secs_f64())
                .unwrap_or(0.0);
            candidates.push((mtime, file, record));
        }
        if let Some(record) =
            exact
                .as_ref()
                .and_then(|path| supervisor::read_json(&run_record_path(path)))
        {
            return (exact, Some(record));
        }
        if !candidates.is_empty() {
            candidates.sort_by(|left, right| {
                left.0
                    .partial_cmp(&right.0)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
            if let Some((_, path, record)) = candidates.pop() {
                return (Some(path), Some(record));
            }
        }
        (exact, None)
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_simple(
        &self,
        job: &Job,
        cap: f64,
        state: &str,
        reason: Option<&str>,
        exit: i32,
        started: Instant,
        detail: String,
    ) {
        let seconds = started.elapsed().as_secs_f64();
        let mut receipt = Receipt::terminal(&job.job_id, state, reason, exit, seconds);
        if !detail.is_empty() {
            receipt.message = detail;
        }
        let now = ledger::now_seconds();
        self.finish(
            &job.job_id,
            state,
            receipt,
            cap,
            0.0,
            0,
            0,
            exit,
            0,
            reason,
            now,
        )
        .await;
    }

    /// Record the terminal row and release its reservation exactly once, then publish.
    #[allow(clippy::too_many_arguments)]
    async fn finish(
        &self,
        job_id: &str,
        state: &str,
        receipt: Receipt,
        cap: f64,
        cost: f64,
        tokens_in: i64,
        tokens_out: i64,
        exit: i32,
        verdict: i32,
        reason: Option<&str>,
        now: f64,
    ) {
        let outbound = Outbound::from_receipt(&receipt, self.cfg.as_ref());
        let options = FinishOptions {
            reason: reason.map(str::to_string),
            receipt: outbound.payload.clone(),
            message: receipt.message.clone(),
            exit_code: Some(i64::from(exit)),
            verdict: Some(i64::from(verdict)),
            cost_usd: Some(cost),
            tokens_in: Some(tokens_in),
            tokens_out: Some(tokens_out),
            now: Some(now),
        };
        {
            let ledger = lock(&self.ledger);
            if let Err(error) = ledger.settle_job(job_id, cap, cost, Some(now)) {
                self.log
                    .warning(&format!("ledger: settle job={job_id} {error}"));
            }
            if let Err(error) = ledger.finish(job_id, state, options) {
                self.log
                    .warning(&format!("ledger: finish job={job_id} {error}"));
            }
            if let Err(error) = ledger.sync() {
                self.log
                    .warning(&format!("ledger: sync finish job={job_id} {error}"));
            }
        }
        self.publish(&outbound).await;
        self.log.info_action(
            &format!("receipt:{state}"),
            Some(job_id),
            &[("reason", json!(reason))],
        );
    }

    // -- leases ------------------------------------------------------------

    /// Repair reservations, release abandoned leases and requeue what can be retried.
    pub async fn reconcile_once(self: &Arc<Self>) -> Vec<String> {
        let now = ledger::now_seconds();
        let expired = {
            let ledger = lock(&self.ledger);
            if let Err(error) = ledger.reconcile_reservations(Some(now)) {
                self.log
                    .warning(&format!("ledger: reconcile reservations: {error}"));
            }
            ledger.running_expired(Some(now)).unwrap_or_default()
        };

        let mut changed: Vec<String> = Vec::new();
        for row in expired {
            let pid = ledger::pid_of(&row) as i32;
            if pid > 0 && supervisor::pid_alive(pid) && same_engine(&row, pid) {
                // The lease is a hold, not a kill order: this exact live engine keeps it.
                continue;
            }
            changed.push(row.job_id.clone());
            let cap = row_cap(&row);
            if row.attempts >= self.cfg.max_attempts {
                let receipt = abandoned_receipt(&row);
                let outbound = Outbound::from_receipt(&receipt, self.cfg.as_ref());
                let cost = row.cost_usd.unwrap_or(0.0).max(0.0);
                let tokens_in = row.tokens_in.unwrap_or(0);
                let tokens_out = row.tokens_out.unwrap_or(0);
                let options = FinishOptions {
                    reason: Some("abandoned".to_string()),
                    receipt: outbound.payload.clone(),
                    message: receipt.message.clone(),
                    exit_code: Some(0),
                    cost_usd: Some(cost),
                    tokens_in: Some(tokens_in),
                    tokens_out: Some(tokens_out),
                    now: Some(now),
                    ..FinishOptions::default()
                };
                {
                    let ledger = lock(&self.ledger);
                    // Release before finish: the dead branch must not leave a hold.
                    if let Err(error) = ledger.release_job(&row.job_id, Some(now), cap) {
                        self.log.warning(&format!(
                            "ledger: release job={} {error}",
                            row.job_id
                        ));
                    }
                    if let Err(error) = ledger.finish(&row.job_id, "dead", options) {
                        self.log.warning(&format!(
                            "ledger: finish dead job={} {error}",
                            row.job_id
                        ));
                    }
                    if let Err(error) = ledger.sync() {
                        self.log.warning(&format!(
                            "ledger: sync dead job={} {error}",
                            row.job_id
                        ));
                    }
                }
                self.publish(&outbound).await;
                self.log.info_action(
                    "abandoned",
                    Some(&row.job_id),
                    &[("outcome", json!("dead"))],
                );
            } else {
                let ledger = lock(&self.ledger);
                // The retry reserves again at admission; keeping this hold across the
                // requeue would make the job compete with its own ghost for budget.
                if let Err(error) = ledger.release_job(&row.job_id, Some(now), cap) {
                    self.log.warning(&format!(
                        "ledger: release job={} {error}",
                        row.job_id
                    ));
                }
                if let Err(error) = ledger.requeue(&row.job_id) {
                    self.log.warning(&format!(
                        "ledger: requeue job={} {error}",
                        row.job_id
                    ));
                }
                if let Err(error) = ledger.sync() {
                    self.log.warning(&format!(
                        "ledger: sync requeue job={} {error}",
                        row.job_id
                    ));
                }
                self.log.info_action(
                    "abandoned",
                    Some(&row.job_id),
                    &[("outcome", json!("requeued"))],
                );
            }
        }
        changed
    }

    /// Admit queued rows that no task owns; at max attempts replay their outcome.
    pub async fn drain_queued(self: &Arc<Self>) {
        let rows = {
            let ledger = lock(&self.ledger);
            ledger.queued().unwrap_or_default()
        };
        for row in rows {
            if lock(&self.tasks).contains(&row.job_id) {
                continue;
            }
            let decision = {
                let ledger = lock(&self.ledger);
                intake::rehydrate(&row, self.cfg.as_ref(), &ledger)
            };
            if let Err(error) = self.sync() {
                self.log.warning(&format!(
                    "ledger: sync drain job={}: {error}",
                    row.job_id
                ));
            }
            self.dispatch(decision).await;
        }
    }

    // -- sweep -------------------------------------------------------------

    /// Kill orphans under `root`, sparing this bridge and every live job's tree.
    pub fn sweep(&self, root: i32) -> Vec<i32> {
        let own = std::process::id() as i32;
        if root == 1 && own != 1 {
            // In production the bridge IS pid 1, so a pid-1-rooted walk reaps exactly
            // the orphans it should. Anywhere else it reaches the host's init.
            self.log.warning(&format!(
                "refusing to sweep from pid 1: this process is {own}, not the container init"
            ));
            return Vec::new();
        }

        let mut shield: HashSet<i32> = HashSet::new();
        shield.insert(own);
        for parent in supervisor::ancestors(own) {
            shield.insert(parent);
        }

        let live: Vec<Live> = lock(&self.live).values().cloned().collect();
        let live_pids: HashSet<i32> = live.iter().map(|live| live.pid).collect();
        for pid in &live_pids {
            shield.insert(*pid);
        }
        // The wrapper may start its worker in a new session (start_new_session), so the
        // wrapper's group says nothing about where the job's processes live. Protect
        // each live job's whole tree and every group in it.
        let mut live_tree: HashSet<i32> = HashSet::new();
        for pid in &live_pids {
            for kid in supervisor::descendants(*pid) {
                live_tree.insert(kid);
            }
        }
        for pid in &live_tree {
            shield.insert(*pid);
        }
        let mut live_groups: HashSet<i32> = HashSet::new();
        for pid in live_pids.iter().chain(live_tree.iter()) {
            live_groups.insert(supervisor::pgid_of(*pid));
        }
        let own_group = supervisor::pgid_of(own);
        let filter = (*lock(&self.sweep_filter)).clone();

        let mut victims: Vec<i32> = Vec::new();
        for pid in supervisor::descendants(root) {
            if pid == root || shield.contains(&pid) {
                continue;
            }
            let shielded_by_filter = match filter.as_ref() {
                Some(filter) => !filter(pid),
                None => false,
            };
            if shielded_by_filter {
                continue;
            }
            let group = supervisor::pgid_of(pid);
            if live_groups.contains(&group) || group == own_group {
                continue;
            }
            victims.push(pid);
        }
        for pid in &victims {
            supervisor::signal_pid(*pid, libc::SIGKILL);
        }
        victims
    }

    // -- heartbeat and shutdown -------------------------------------------

    /// Publish a retained `{ts,state,job_id,pid}` heartbeat.
    pub async fn heartbeat_once(&self) {
        let (busy, job_id) = {
            let live = lock(&self.live);
            let first = live.keys().next().cloned();
            (!live.is_empty(), first)
        };
        let state = if busy { "busy" } else { "idle" };
        let pid = std::process::id();
        let payload = json!({
            "ts": ledger::now_seconds(),
            "state": state,
            "job_id": job_id.clone(),
            "pid": pid,
        });
        if let Err(error) = self
            .client
            .publish(
                self.cfg.heartbeat_topic.clone(),
                payload.to_string().into_bytes(),
                1,
                true,
            )
            .await
        {
            self.log.warning(&format!("mqtt: heartbeat: {error}"));
            return;
        }
        self.log.action(
            logging::Level::Debug,
            "heartbeat",
            Some(job_id_or_dash(job_id.as_deref().unwrap_or_default())),
            &[("state", json!(state)), ("pid", json!(pid))],
        );
    }

    /// Probe the retained heartbeat on `cfg.heartbeat_topic`.
    ///
    /// Returns `Ok(true)` when a fresh retained heartbeat holds the topic,
    /// `Ok(false)` when a received heartbeat is stale, non-retained, on another
    /// topic, malformed, or has no finite `ts`, and `Err` when the probe could
    /// not reach a decision (subscribe error or no message before timeout).
    /// Callers must treat `Err` as an incumbent being present: failing closed is
    /// what stops a broken broker from letting a second bridge start.
    pub async fn check_incumbent(&self, timeout_ms: u64) -> Result<bool, String> {
        if let Err(error) = self
            .client
            .subscribe(self.cfg.heartbeat_topic.clone(), 1)
            .await
        {
            let message = format!(
                "mqtt: subscribe {}: {error}",
                self.cfg.heartbeat_topic
            );
            self.log.warning(&message);
            return Err(message);
        }
        let Some(message) = self.client.next_message(timeout_ms).await else {
            return Err(format!(
                "timed out after {timeout_ms}ms waiting for a retained heartbeat on {}",
                self.cfg.heartbeat_topic
            ));
        };
        // The retained heartbeat is a status replay, not work: ack it either way.
        self.client.ack(&message);
        if message.topic != self.cfg.heartbeat_topic || !message.retained {
            return Ok(false);
        }
        let Ok(value) = serde_json::from_slice::<Value>(&message.payload) else {
            return Ok(false);
        };
        let Some(ts) = value.get("ts").and_then(Value::as_f64) else {
            return Ok(false);
        };
        if !ts.is_finite() {
            return Ok(false);
        }
        // A future timestamp is a clock skew, not a stale incumbent.
        Ok(ledger::now_seconds() - ts < self.cfg.heartbeat_stale_s)
    }

    pub async fn heartbeat_loop(self: Arc<Self>) {
        loop {
            self.heartbeat_once().await;
            if self.wait_stop(self.cfg.heartbeat_s).await {
                return;
            }
        }
    }

    pub async fn reconcile_loop(self: Arc<Self>) {
        loop {
            if self.wait_stop(self.cfg.reconcile_s).await {
                return;
            }
            self.reconcile_once().await;
            self.drain_queued().await;
        }
    }

    async fn wait_stop(&self, seconds: f64) -> bool {
        if self.stopped() {
            return true;
        }
        tokio::select! {
            _ = self.stop_notify.notified() => true,
            _ = tokio::time::sleep(duration_from_secs(seconds)) => false,
        }
    }

    /// Install SIGTERM/SIGINT handling; the returned task owns the shutdown.
    pub fn install_signal_handlers(self: &Arc<Self>, exit: bool) -> JoinHandle<()> {
        let mut signals = supervisor::install_signals();
        let bridge = Arc::clone(self);
        tokio::spawn(async move {
            if let Some(signal) = signals.rx.recv().await {
                bridge.shutdown(signal, exit).await;
            }
        })
    }

    /// TERM every live tree, flush the ledger and clear the retained heartbeat.
    pub async fn shutdown(self: &Arc<Self>, signal: i32, exit: bool) {
        // A second caller (for example the connector noticing the stop flag) waits
        // for the first to finish instead of racing it to process exit.
        let _gate = self.shutdown_gate.lock().await;
        if self.shutting_down.swap(true, Ordering::SeqCst) {
            return;
        }
        self.log
            .warning(&format!("received signal {signal}; stopping live jobs"));
        self.stop();
        self.terminate_live().await;
        if let Err(error) = self.sync() {
            self.log
                .warning(&format!("shutdown ledger sync failed: {error}"));
        }
        if let Err(error) = self
            .client
            .publish(self.cfg.heartbeat_topic.clone(), Vec::new(), 1, true)
            .await
        {
            self.log
                .error(&format!("shutdown heartbeat clear failed: {error}"));
        }
        self.client.close().await;
        if exit {
            std::process::exit(128 + signal);
        }
    }

    #[allow(clippy::collapsible_if)]
    async fn terminate_live(&self) {
        let mut roots: HashSet<i32> = lock(&self.live)
            .values()
            .map(|live| live.pid)
            .filter(|pid| *pid > 0)
            .collect();
        // As pid 1, orphans reparent to this process; anywhere else only the live
        // jobs' own trees are ours to stop.
        if std::process::id() == 1 {
            for pid in supervisor::descendants(1) {
                roots.insert(pid);
            }
        }
        let mut all: HashSet<i32> = roots.clone();
        for pid in &roots {
            for kid in supervisor::descendants(*pid) {
                all.insert(kid);
            }
        }

        let own = std::process::id() as i32;
        let own_group = supervisor::pgid_of(own);
        let mut groups: HashSet<i32> = HashSet::new();
        let mut direct: Vec<i32> = Vec::new();
        for pid in &all {
            let group = supervisor::pgid_of(*pid);
            if group == own_group {
                if *pid != own {
                    direct.push(*pid);
                }
            } else if group > 0 {
                groups.insert(group);
            }
        }

        for group in &groups {
            supervisor::signal_group(*group, libc::SIGTERM);
        }
        for pid in &direct {
            supervisor::signal_pid(*pid, libc::SIGTERM);
        }

        let grace = self.cfg.kill_margin_s.clamp(0.1, 5.0);
        let deadline = Instant::now() + duration_from_secs(grace);
        while Instant::now() < deadline {
            let any_alive = all.iter().any(|pid| supervisor::pid_alive(*pid));
            if !any_alive {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        // Re-scan once: a wrapper that handled TERM can have spawned a last child.
        for pid in &roots {
            for kid in supervisor::descendants(*pid) {
                if all.insert(kid) {
                    let group = supervisor::pgid_of(kid);
                    if group == own_group {
                        if kid != own {
                            direct.push(kid);
                        }
                    } else if group > 0 {
                        groups.insert(group);
                    }
                }
            }
        }
        if std::process::id() == 1 {
            for kid in supervisor::descendants(1) {
                if all.insert(kid) {
                    let group = supervisor::pgid_of(kid);
                    if group == own_group {
                        if kid != own {
                            direct.push(kid);
                        }
                    } else if group > 0 {
                        groups.insert(group);
                    }
                }
            }
        }

        for group in &groups {
            supervisor::signal_group(*group, libc::SIGKILL);
        }
        for pid in &direct {
            supervisor::signal_pid(*pid, libc::SIGKILL);
        }
        for pid in &all {
            supervisor::signal_pid(*pid, libc::SIGKILL);
        }
    }
}

fn run_record_path(status: &Path) -> PathBuf {
    PathBuf::from(status.to_string_lossy().replace(".status.json", ".run.json"))
}

fn duration_from_secs(seconds: f64) -> Duration {
    if !seconds.is_finite() || seconds <= 0.0 {
        return Duration::from_millis(0);
    }
    // A config typo must not ask for a multi-year sleep.
    Duration::from_secs_f64(seconds.min(86_400.0))
}

/// A live pid is only this job's engine when the recorded identity still matches.
pub fn same_engine(row: &JobRow, pid: i32) -> bool {
    let meta = Ledger::message_meta(row);
    if let Some(value) = meta.get("pid_start_time").filter(|value| !value.is_null()) {
        let Some(recorded) = value.as_i64() else {
            return false;
        };
        return supervisor::process_start_time(pid) == Some(recorded);
    }
    if let Some(value) = meta.get("pgid").filter(|value| !value.is_null()) {
        let Some(recorded) = value.as_i64() else {
            return false;
        };
        return i64::from(supervisor::pgid_of(pid)) == recorded;
    }
    false
}

fn row_cap(row: &JobRow) -> f64 {
    ledger::job_of(row)
        .and_then(|job| job.get("max_cost_usd").and_then(Value::as_f64))
        .filter(|cap| cap.is_finite())
        .map(|cap| cap.max(0.0))
        .unwrap_or(0.0)
}

fn abandoned_receipt(row: &JobRow) -> Receipt {
    let mut receipt = Receipt::terminal(
        &row.job_id,
        "error",
        Some("abandoned"),
        0,
        0.0,
    );
    receipt.attempt = row.attempts as i32;
    receipt.cost_usd = row.cost_usd.unwrap_or(0.0).max(0.0);
    receipt.tokens_in = row.tokens_in.unwrap_or(0);
    receipt.tokens_out = row.tokens_out.unwrap_or(0);
    receipt
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn job_id_or_dash(job_id: &str) -> &str {
    if job_id.is_empty() {
        "-"
    } else {
        job_id
    }
}
