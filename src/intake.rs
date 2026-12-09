//! Intake decisions, factored out of the MQTT plumbing so they are testable.
//!
//! `admit` is synchronous and has no broker or engine in it: validate, write the
//! ledger row, decide whether to spawn. The caller only publishes and runs.

use crate::config::Config;
use crate::ledger::Ledger;
use crate::receipt::{result_topic, Receipt};
use crate::validate::{validate_job, Job};

/// An MQTT publish the caller should make.
#[derive(Debug, Clone, PartialEq)]
pub struct Outbound {
    pub topic: String,
    pub payload: String,
    pub retain: bool,
}

impl Outbound {
    pub fn from_receipt(receipt: &Receipt) -> Self {
        Self {
            topic: receipt.topic(),
            payload: receipt.to_json(),
            retain: true,
        }
    }
}

/// What the caller must do with one inbound `pi/jobs` message.
#[derive(Debug)]
pub enum Action {
    /// Retained job messages are stale noise: a job must not replay forever.
    Ignore,
    /// Publish this receipt; nothing runs.
    Reply(Outbound),
    /// Publish the claimed receipt, then spawn the engine for `job`.
    Run { job: Box<Job>, claimed: Outbound },
}

/// Validate one payload and make the durable decision.
pub fn admit(raw: &[u8], retained: bool, cfg: &Config, ledger: &Ledger) -> Action {
    if retained {
        return Action::Ignore;
    }

    let job = match validate_job(raw, cfg) {
        Ok(job) => job,
        Err(refusal) => {
            let receipt = Receipt::refusal(&refusal.job_id, refusal.reason);
            if !refusal.job_id.is_empty() {
                if let Err(error) = ledger.record_refusal(
                    &refusal.job_id,
                    refusal.reason.code(),
                    &receipt.to_json(),
                ) {
                    eprintln!(
                        "ledger: record_refusal job={} reason={}: {error}",
                        refusal.job_id,
                        refusal.reason.code()
                    );
                }
            }
            return Action::Reply(Outbound::from_receipt(&receipt));
        }
    };

    let claimed = Receipt::claimed(&job.job_id);
    let claimed_json = claimed.to_json();
    match ledger.claim_if_absent(&job.job_id, &claimed_json) {
        Ok(true) => Action::Run {
            job: Box::new(job),
            claimed: Outbound::from_receipt(&claimed),
        },
        Ok(false) => replay(&job.job_id, ledger, claimed_json),
        Err(error) => Action::Reply(bridge_error(
            &job.job_id,
            format!("ledger claim failed: {error}"),
        )),
    }
}

/// A redelivery: answer from the row, never from a fresh spawn.
fn replay(job_id: &str, ledger: &Ledger, fallback: String) -> Action {
    match ledger.get(job_id) {
        Ok(Some(row)) => Action::Reply(Outbound {
            topic: result_topic(job_id),
            payload: row.receipt.unwrap_or(fallback),
            retain: true,
        }),
        Ok(None) => Action::Reply(Outbound {
            topic: result_topic(job_id),
            payload: fallback,
            retain: true,
        }),
        Err(error) => Action::Reply(bridge_error(
            job_id,
            format!("ledger read failed: {error}"),
        )),
    }
}

fn bridge_error(job_id: &str, detail: String) -> Outbound {
    let mut receipt = Receipt::terminal(job_id, "error", Some("bridge_error"), 0, 0.0);
    receipt.message = detail;
    Outbound::from_receipt(&receipt)
}
