//! MQTT plumbing: publish decisions, run one job, publish the terminal receipt.

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use rumqttc::v5::mqttbytes::QoS;
use rumqttc::v5::AsyncClient;

use crate::config::Config;
use crate::engine;
use crate::intake::{admit, Action, Outbound};
use crate::ledger::Ledger;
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

    /// Handle one inbound `pi/jobs` message. `self` is an `Arc` because a job
    /// that needs to run is handed to a task; the event loop must keep polling.
    pub async fn handle(self: Arc<Self>, payload: &[u8], retained: bool) {
        // The ledger guard is dropped before any await below.
        let action = {
            let ledger = lock(self.ledger.as_ref());
            admit(payload, retained, self.cfg.as_ref(), &ledger)
        };

        match action {
            Action::Ignore => {}
            Action::Reply(outbound) => {
                if let Err(error) = self.publish(&outbound).await {
                    eprintln!("mqtt: publish {}: {error}", outbound.topic);
                }
            }
            Action::Run { job, claimed } => {
                if let Err(error) = self.publish(&claimed).await {
                    eprintln!("mqtt: publish {}: {error}", claimed.topic);
                }
                let bridge = Arc::clone(&self);
                tokio::spawn(async move {
                    bridge.run_job(*job).await;
                });
            }
        }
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

    /// Publish the terminal receipt, retained, then update the row.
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
            receipt.message = detail;
        }
        let outbound = Outbound::from_receipt(&receipt);

        if let Err(error) = self.publish(&outbound).await {
            eprintln!("mqtt: publish {}: {error}", outbound.topic);
        }

        let ledger = lock(self.ledger.as_ref());
        if let Err(error) = ledger.finish(&job.job_id, state, reason, exit, &outbound.payload) {
            eprintln!("ledger: finish job={} {error}", job.job_id);
        }
    }
}

fn lock(ledger: &Mutex<Ledger>) -> MutexGuard<'_, Ledger> {
    ledger
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
