//! Intake decisions, factored out of the MQTT plumbing so they are testable.
//!
//! [`intake`] is synchronous and has no broker or engine in it: validate, write the
//! durable ledger row, decide whether to spawn. The caller publishes and runs; the
//! `row_durable` flag tells it when a QoS 1 acknowledgement may leave.

use serde_json::json;

use crate::config::Config;
use crate::ledger::{day_key, job_of, now_seconds, FinishOptions, JobRow, Ledger, TERMINAL};
use crate::receipt::{result_topic, Receipt};
use crate::validate::{echo_job_id_from_payload, safe_echo_job_id, validate_job, Job, Reason};

/// An MQTT publish the caller should make.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outbound {
    pub topic: String,
    pub payload: String,
    pub retain: bool,
}

impl Outbound {
    pub fn from_receipt(receipt: &Receipt, cfg: &Config) -> Self {
        Self {
            topic: receipt.topic(cfg),
            payload: receipt.to_json(),
            retain: true,
        }
    }
}

/// What the caller must do with one inbound job-topic message.
#[derive(Debug, Clone, PartialEq)]
pub enum Intake {
    /// A retained job: log and drop (the caller still acks).
    Retained { job_id: String },
    /// A refusal. `row_durable` says a row was written and must be fsync'd before
    /// the acknowledgement.
    Refused {
        job_id: String,
        reason: String,
        receipt: Receipt,
        row_durable: bool,
    },
    /// A duplicate: publish this from the row, never spawn.
    Replay { outbound: Outbound },
    /// A new job, claimed (budget reserved, row now `running`). Publish `claimed`
    /// then spawn.
    Claimed {
        job: Job,
        attempt: u32,
        receipt: Receipt,
    },
    /// Nothing to do (an unusable payload with no id was already answered, etc.).
    Ignore,
}

/// Validate one payload and make the durable decision.
pub fn intake(raw: &[u8], retained: bool, cfg: &Config, ledger: &Ledger) -> Intake {
    // Retained first: a retained job would replay on every reconnect, so it must not
    // even write a row or reserve budget.
    if retained {
        return Intake::Retained {
            job_id: echo_job_id_from_payload(raw),
        };
    }

    let job = match validate_job(raw, cfg) {
        Ok(job) => job,
        Err(refusal) => return refuse(refusal.job_id, refusal.reason, ledger),
    };

    let job_id = job.job_id.clone();
    let workdir = job.project_dir.to_string_lossy().into_owned();
    let document = job.document();
    let inserted = match ledger.insert_queued(&job_id, &document, &workdir, None) {
        Ok(inserted) => inserted,
        Err(error) => {
            eprintln!("ledger: insert job={job_id}: {error}");
            return Intake::Ignore;
        }
    };
    let row = match ledger.get(&job_id) {
        Ok(Some(row)) => row,
        Ok(None) => return Intake::Ignore,
        Err(error) => {
            eprintln!("ledger: read job={job_id}: {error}");
            return Intake::Ignore;
        }
    };
    if !inserted {
        return replay(&row, cfg, ledger);
    }
    admit(job, &row, cfg, ledger)
}

/// A validation refusal. A usable id gets a durable rejected row before the ack.
fn refuse(job_id: String, reason: Reason, ledger: &Ledger) -> Intake {
    let receipt = Receipt::refusal(&job_id, reason);
    if job_id.is_empty() {
        return Intake::Refused {
            job_id,
            reason: reason.code().to_string(),
            receipt,
            row_durable: false,
        };
    }

    let mut row = match ledger.get(&job_id) {
        Ok(row) => row,
        Err(error) => {
            eprintln!("ledger: read refusal job={job_id}: {error}");
            return Intake::Refused {
                job_id,
                reason: reason.code().to_string(),
                receipt,
                row_durable: false,
            };
        }
    };
    if row.is_none() {
        let rejected = json!({
            "v": 1,
            "job_id": job_id,
            "rejected": reason.code(),
        });
        if let Err(error) = ledger.insert_queued(&job_id, &rejected, "", None) {
            eprintln!("ledger: insert refusal job={job_id}: {error}");
        }
        row = ledger.get(&job_id).ok().flatten();
    }
    if let Some(row) = row.as_ref() {
        if !TERMINAL.contains(&row.state.as_str()) {
            let payload = receipt.to_json();
            let options = FinishOptions {
                reason: Some(reason.code().to_string()),
                receipt: payload,
                message: receipt.message.clone(),
                ..FinishOptions::default()
            };
            if let Err(error) = ledger.finish(&job_id, "error", options) {
                eprintln!("ledger: finish refusal job={job_id}: {error}");
            }
        }
        // A dead row keeps its own receipt; a new refusal must not overwrite it.
    }
    Intake::Refused {
        job_id,
        reason: reason.code().to_string(),
        receipt,
        row_durable: row.is_some(),
    }
}

/// A redelivery: answer from the row, never from a fresh spawn.
fn replay(row: &JobRow, cfg: &Config, ledger: &Ledger) -> Intake {
    match row.state.as_str() {
        "running" => {
            let receipt = Receipt::already_running(&row.job_id, row.attempts);
            Intake::Replay {
                outbound: Outbound::from_receipt(&receipt, cfg),
            }
        }
        state if TERMINAL.contains(&state) => {
            let stored = match ledger.receipt_of(&row.job_id) {
                Ok(stored) => stored,
                Err(error) => {
                    eprintln!("ledger: receipt job={}: {error}", row.job_id);
                    None
                }
            };
            match stored {
                Some(stored) => Intake::Replay {
                    outbound: Outbound {
                        topic: result_topic(&row.job_id, cfg),
                        // Replaying the stored bytes, trimmed, keeps the duplicate
                        // identical to the original terminal receipt.
                        payload: stored.trim().to_string(),
                        retain: true,
                    },
                },
                None => Intake::Ignore,
            }
        }
        "queued" => {
            if row.attempts >= cfg.max_attempts {
                let mut receipt = Receipt::refused(&row.job_id, "attempts_exhausted", None);
                receipt.attempt = row.attempts as i32;
                let payload = receipt.to_json();
                let options = FinishOptions {
                    reason: Some("attempts_exhausted".to_string()),
                    receipt: payload,
                    message: receipt.message.clone(),
                    cost_usd: row.cost_usd,
                    tokens_in: row.tokens_in,
                    tokens_out: row.tokens_out,
                    ..FinishOptions::default()
                };
                if let Err(error) = ledger.finish(&row.job_id, "dead", options) {
                    eprintln!(
                        "ledger: finish attempts_exhausted job={}: {error}",
                        row.job_id
                    );
                }
                return Intake::Refused {
                    job_id: row.job_id.clone(),
                    reason: "attempts_exhausted".to_string(),
                    receipt,
                    row_durable: true,
                };
            }
            match job_of(row) {
                Some(document) => match serde_json::from_value::<JobDocument>(document) {
                    Ok(document) => admit(document.into_job(cfg), row, cfg, ledger),
                    Err(error) => {
                        eprintln!(
                            "ledger: job document job={} is unusable: {error}",
                            row.job_id
                        );
                        Intake::Ignore
                    }
                },
                None => Intake::Ignore,
            }
        }
        _ => Intake::Ignore,
    }
}

/// Re-admit a stored queued row on the reconcile/drain path.
///
/// This is the same decision a duplicate delivery gets: a queued row at max
/// attempts finishes `dead`, and a queued row below it is reserved and claimed
/// again. The caller publishes whatever [`Intake`] comes back.
pub fn rehydrate(row: &JobRow, cfg: &Config, ledger: &Ledger) -> Intake {
    replay(row, cfg, ledger)
}

/// The subset of the stored document needed to re-admit a queued row after a crash.
#[derive(Debug, serde::Deserialize)]
struct JobDocument {
    job_id: String,
    project: String,
    task: String,
    tools: String,
    timeout_s: u64,
    max_cost_usd: f64,
    #[serde(default)]
    task_path: String,
}

impl JobDocument {
    fn into_job(self, cfg: &Config) -> Job {
        let project_dir = crate::validate::real_path_maybe(&crate::validate::resolve_path(
            &cfg.work_root,
            &self.project,
        ));
        Job {
            job_id: self.job_id,
            project: self.project,
            project_dir,
            task: self.task,
            task_path: if self.task_path.is_empty() {
                None
            } else {
                Some(std::path::PathBuf::from(self.task_path))
            },
            tools: self.tools,
            timeout_s: self.timeout_s,
            max_cost_usd: self.max_cost_usd,
        }
    }
}

/// Reserve, claim, and hand the caller a claimed receipt (or a budget refusal).
fn admit(job: Job, row: &JobRow, cfg: &Config, ledger: &Ledger) -> Intake {
    let job_id = job.job_id.clone();
    let cap = job.max_cost_usd;
    let now = now_seconds();
    let (admitted, remaining) = match ledger.reserve(cap, cfg.daily_budget_usd, Some(now)) {
        Ok(result) => result,
        Err(error) => {
            eprintln!("ledger: reserve job={job_id}: {error}");
            return Intake::Ignore;
        }
    };
    if !admitted {
        let message = format!("cap {cap:.2} exceeds remaining {remaining:.2}");
        let mut receipt = Receipt::refused(&job_id, "budget_refused", Some(&message));
        receipt.attempt = row.attempts as i32;
        let payload = receipt.to_json();
        let options = FinishOptions {
            reason: Some("budget_refused".to_string()),
            receipt: payload,
            message,
            ..FinishOptions::default()
        };
        if let Err(error) = ledger.finish(&job_id, "error", options) {
            eprintln!("ledger: finish budget_refused job={job_id}: {error}");
        }
        return Intake::Refused {
            job_id,
            reason: "budget_refused".to_string(),
            receipt,
            row_durable: true,
        };
    }

    let lease = now + job.timeout_s as f64 + cfg.kill_margin_s + 60.0;
    let claimed = match ledger.claim(&job_id, lease, Some(now), Some((cap, day_key(now)))) {
        Ok(claimed) => claimed,
        Err(error) => {
            eprintln!("ledger: claim job={job_id}: {error}");
            let _ = ledger.release(cap, Some(now));
            return Intake::Ignore;
        }
    };
    match claimed {
        Some(claimed) => {
            let attempt = claimed.attempts.max(0) as u32;
            let receipt = Receipt::claimed_attempt(&job_id, claimed.attempts);
            Intake::Claimed {
                job,
                attempt,
                receipt,
            }
        }
        None => {
            // Lost the claim race (another writer moved the row first). Release our
            // hold and answer from whatever row is now current.
            if let Err(error) = ledger.release(cap, Some(now)) {
                eprintln!("ledger: release unclaimed job={job_id}: {error}");
            }
            match ledger.get(&job_id) {
                Ok(Some(current)) => replay(&current, cfg, ledger),
                Ok(None) => Intake::Ignore,
                Err(error) => {
                    eprintln!("ledger: read after claim race job={job_id}: {error}");
                    Intake::Ignore
                }
            }
        }
    }
}

/// The safe echo for an id that did not parse (kept for callers/tests).
pub fn echo_job_id(value: &serde_json::Value) -> String {
    safe_echo_job_id(value)
}
