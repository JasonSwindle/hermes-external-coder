//! A small MQTT v5 job-intake bridge for the pi runner.
//!
//! The spike covers one round trip: receive a job on `pi/jobs`, validate it,
//! record it in SQLite, spawn the engine under a deadline, and publish a
//! receipt. Sweep, budget, leases and retries are deliberately absent.

pub mod bridge;
pub mod bridge_run;
pub mod caller;
pub mod config;
pub mod engine;
pub mod intake;
pub mod ledger;
pub mod receipt;
pub mod run;
pub mod validate;

/// Jobs arrive here, QoS 1, never retained.
pub const JOB_TOPIC: &str = "pi/jobs";
/// Receipts go to `pi/results/<job_id>`.
pub const RESULT_PREFIX: &str = "pi/results/";
/// ... or `pi/results/invalid` when the payload gave no usable job id.
pub const INVALID_RESULT_TOPIC: &str = "pi/results/invalid";

/// Mirrors `MAX_TIMEOUT_S` in the TypeScript bridge.
pub const MAX_TIMEOUT_S: u64 = 1800;
