//! MQTT plumbing: publish intake decisions, run one job, publish its receipt.
//!
//! This is the run-A adapter over the foundation modules. Run B replaces the simple
//! poll loop with the supervised daemon (watcher, reconcile, sweep, heartbeat and
//! graceful shutdown); the decision layer it calls is already the real one.

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use rumqttc::v5::mqttbytes::QoS;
use rumqttc::v5::AsyncClient;

use crate::config::Config;
use crate::engine;
use crate::intake::{intake, Intake, Outbound};
use crate::ledger::{FinishOptions, Ledger};
use crate::receipt::Receipt;
use crate::validate::Job;

pub struct Bridge {
    pub cfg: Arc<Config>,
    pub ledger: Arc<Mutex<Ledger>>,
    pub client: AsyncClient,
}

impl Bridge {
    pub fn new(cfg: Arc<Config>, ledger: Arc<Mutex<Ledger>>, client: AsyncClient) -> Self {
        Self {
            cfg,
            ledger,
            client,
        }
    }

    /// Handle one inbound `pi/jobs` message. `self` is an `Arc` because a job that
    /// needs to run is handed to a task; the event loop must keep polling.
    pub async fn handle(self: Arc<Self>, payload: &[u8], retained: bool) {
        let decision = {
            let ledger = lock(self.ledger.as_ref());
            intake(payload, retained, self.cfg.as_ref(), &ledger)
        };

        match decision {
            Intake::Ignore => {}
            Intake::Retained { job_id } => {
                eprintln!("refused:retained_job job={}", job_id_or_dash(&job_id));
            }
            Intake::Refused {
                job_id,
                reason,
                receipt,
                row_durable,
            } => {
                if row_durable {
                    if let Err(error) = self.sync() {
                        eprintln!("ledger: sync refusal job={job_id}: {error}");
                    }
                }
                eprintln!("refused:{reason} job={}", job_id_or_dash(&job_id));
                let outbound = Outbound::from_receipt(&receipt);
                if let Err(error) = self.publish(&outbound).await {
                    eprintln!("mqtt: publish {}: {error}", outbound.topic);
                }
            }
            Intake::Replay { outbound } => {
                if let Err(error) = self.publish(&outbound).await {
                    eprintln!("mqtt: publish {}: {error}", outbound.topic);
                }
            }
            Intake::Claimed {
                job,
                attempt,
                receipt,
            } => {
                let outbound = Outbound::from_receipt(&receipt);
                if let Err(error) = self.publish(&outbound).await {
                    eprintln!("mqtt: publish {}: {error}", outbound.topic);
                }
                eprintln!("claimed job={} attempt={attempt}", job.job_id);
                let bridge = Arc::clone(&self);
                tokio::spawn(async move {
                    bridge.run_job(job).await;
                });
            }
        }
    }

    fn sync(&self) -> std::io::Result<()> {
        let ledger = lock(self.ledger.as_ref());
        ledger.sync()
    }

    async fn publish(&self, outbound: &Outbound) -> Result<(), rumqttc::v5::ClientError> {
        self.client
            .publish(
                outbound.topic.as_str(),
                QoS::AtLeastOnce,
                outbound.retain,
                outbound.payload.clone().into_bytes(),
            )
            .await
    }

    async fn run_job(self: Arc<Self>, job: Job) {
        let started = Instant::now();
        let task_file = match engine::task_file(&job, self.cfg.as_ref()) {
            Ok(path) => path,
            Err(error) => {
                self.finish(
                    &job,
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

        match engine::run(&job, self.cfg.as_ref(), &task_file).await {
            Ok(outcome) if outcome.timed_out => {
                self.finish(
                    &job,
                    "error",
                    Some("timeout_killed"),
                    outcome.exit_code,
                    started,
                    String::new(),
                )
                .await;
            }
            Ok(outcome) if outcome.exit_code == 0 => {
                self.finish(&job, "ok", None, 0, started, String::new())
                    .await;
            }
            Ok(outcome) => {
                self.finish(
                    &job,
                    "error",
                    Some("pi_exit"),
                    outcome.exit_code,
                    started,
                    String::new(),
                )
                .await;
            }
            Err(error) => {
                self.finish(
                    &job,
                    "error",
                    Some("spawn_failed"),
                    0,
                    started,
                    error.to_string(),
                )
                .await;
            }
        }
    }

    /// Record the terminal row (releasing its reservation), then publish it.
    async fn finish(
        &self,
        job: &Job,
        state: &str,
        reason: Option<&str>,
        exit: i32,
        started: Instant,
        detail: String,
    ) {
        let seconds = started.elapsed().as_secs_f64();
        let mut receipt = Receipt::terminal(&job.job_id, state, reason, exit, seconds);
        if !detail.is_empty() {
            receipt.message = detail.clone();
        }
        let outbound = Outbound::from_receipt(&receipt);
        let options = FinishOptions {
            reason: reason.map(str::to_string),
            receipt: outbound.payload.clone(),
            message: receipt.message.clone(),
            exit_code: Some(i64::from(exit)),
            cost_usd: Some(receipt.cost_usd),
            tokens_in: Some(receipt.tokens_in),
            tokens_out: Some(receipt.tokens_out),
            ..FinishOptions::default()
        };

        {
            let ledger = lock(self.ledger.as_ref());
            if let Err(error) = ledger.settle_job(&job.job_id, job.max_cost_usd, 0.0, None) {
                eprintln!("ledger: settle job={} {error}", job.job_id);
            }
            if let Err(error) = ledger.finish(&job.job_id, state, options) {
                eprintln!("ledger: finish job={} {error}", job.job_id);
            }
        }

        if let Err(error) = self.publish(&outbound).await {
            eprintln!("mqtt: publish {}: {error}", outbound.topic);
        }
        eprintln!("receipt:{state} job={} reason={:?}", job.job_id, reason);
    }
}

fn lock(ledger: &Mutex<Ledger>) -> MutexGuard<'_, Ledger> {
    ledger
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
