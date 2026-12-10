//! A small MQTT v5 job-intake bridge for the pi runner.
//!
//! The daemon validates a job, records it in SQLite before acknowledging it, runs
//! the engine under a deadline and publishes a retained receipt. The budget,
//! leases, retries, reconciliation and supervision live on top of the foundation
//! modules here.

pub mod bridge;
pub mod bridge_run;
pub mod caller;
pub mod client;
pub mod config;
pub mod engine;
pub mod intake;
pub mod ledger;
pub mod logging;
pub mod mqtt;
pub mod receipt;
pub mod run;
pub mod stub;
pub mod supervisor;
pub mod validate;

/// Jobs arrive here, QoS 1, never retained.
pub const JOB_TOPIC: &str = "pi/jobs";
/// Receipts go to `pi/results/<job_id>`.
pub const RESULT_PREFIX: &str = "pi/results/";
/// ... or `pi/results/invalid` when the payload gave no usable job id.
pub const INVALID_RESULT_TOPIC: &str = "pi/results/invalid";
/// Worker liveness/status messages.
pub const HEARTBEAT_TOPIC: &str = "pi/worker/status";

/// Mirrors `MAX_TIMEOUT_S` in the TypeScript bridge.
pub const MAX_TIMEOUT_S: u64 = 1800;
/// Mirrors `MAX_ECHO_JOB_ID`.
pub const MAX_ECHO_JOB_ID: usize = validate::MAX_ECHO_JOB_ID;
