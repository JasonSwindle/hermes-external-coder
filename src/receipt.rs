//! Receipts, in the shape the TypeScript `makeReceipt` produces.
//!
//! Key order is part of the contract (the bridge replays stored bytes), so the
//! struct field order is the `makeReceipt` order and `stop_reason` stays last.

use serde::Serialize;

use crate::config::Config;
use crate::validate::Reason;

/// One receipt. Field order matches `makeReceipt`, and `serde` keeps it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Receipt {
    pub v: u8,
    pub job_id: String,
    pub state: String,
    pub reason: Option<String>,
    pub exit: i32,
    pub verdict: i32,
    pub seconds: f64,
    pub turns: i32,
    pub model: String,
    pub cost_usd: f64,
    pub tokens_in: i64,
    pub tokens_out: i64,
    pub attempt: i32,
    pub out: String,
    pub message: String,
    /// Terminal receipts built by `finish_run` carry this last; absent is null.
    pub stop_reason: Option<String>,
}

impl Receipt {
    pub fn new(job_id: impl Into<String>, state: impl Into<String>) -> Self {
        Self {
            v: 1,
            job_id: job_id.into(),
            state: state.into(),
            reason: None,
            exit: 0,
            verdict: 0,
            seconds: 0.0,
            turns: 0,
            model: String::new(),
            cost_usd: 0.0,
            tokens_in: 0,
            tokens_out: 0,
            attempt: 0,
            out: String::new(),
            message: String::new(),
            stop_reason: None,
        }
    }

    /// An intake refusal: `state: "error"`, the reason, the canonical message.
    pub fn refusal(job_id: &str, reason: Reason) -> Self {
        let code = reason.code();
        let mut receipt = Self::new(job_id, "error");
        receipt.reason = Some(code.to_string());
        receipt.message = refusal_message(code).to_string();
        receipt
    }

    /// An intake refusal with an arbitrary reason string (budget, attempts).
    pub fn refused(job_id: &str, reason: &str, message: Option<&str>) -> Self {
        let mut receipt = Self::new(job_id, "error");
        receipt.reason = Some(reason.to_string());
        receipt.message = message
            .map(str::to_string)
            .unwrap_or_else(|| refusal_message(reason).to_string());
        receipt
    }

    /// The row is durable; the engine is about to start.
    pub fn claimed(job_id: &str) -> Self {
        Self::claimed_attempt(job_id, 1)
    }

    pub fn claimed_attempt(job_id: &str, attempt: i64) -> Self {
        let mut receipt = Self::new(job_id, "claimed");
        receipt.attempt = attempt as i32;
        receipt.message = "claimed".to_string();
        receipt
    }

    /// A duplicate of a running job: the same state, but a different message.
    pub fn already_running(job_id: &str, attempt: i64) -> Self {
        let mut receipt = Self::claimed_attempt(job_id, attempt);
        receipt.message = "already running".to_string();
        receipt
    }

    /// A terminal receipt: `ok` or `error` with one of the run reasons.
    pub fn terminal(
        job_id: &str,
        state: &str,
        reason: Option<&str>,
        exit: i32,
        seconds: f64,
    ) -> Self {
        let mut receipt = Self::new(job_id, state);
        receipt.reason = reason.map(str::to_string);
        receipt.exit = exit;
        receipt.attempt = 1;
        receipt.seconds = round_seconds(seconds);
        receipt.message = reason_message(reason, exit);
        receipt
    }

    /// Terminal receipt with the full run-record mapping applied.
    #[allow(clippy::too_many_arguments)]
    pub fn terminal_record(
        job_id: &str,
        state: &str,
        reason: Option<&str>,
        exit: i32,
        seconds: f64,
        verdict: i32,
        turns: i32,
        model: &str,
        cost_usd: f64,
        tokens_in: i64,
        tokens_out: i64,
        attempt: i64,
        out: &str,
        stop_reason: Option<&str>,
    ) -> Self {
        let mut receipt = Self::terminal(job_id, state, reason, exit, seconds);
        receipt.verdict = verdict;
        receipt.turns = turns;
        receipt.model = model.to_string();
        receipt.cost_usd = round_cost(cost_usd);
        receipt.tokens_in = tokens_in;
        receipt.tokens_out = tokens_out;
        receipt.attempt = attempt as i32;
        receipt.out = out.to_string();
        receipt.stop_reason = stop_reason.map(str::to_string);
        if let Some(stop_reason) = stop_reason.filter(|value| !value.is_empty()) {
            receipt.message = format!(
                "{}; stop_reason={}",
                reason_message(reason, exit),
                stop_reason
            );
        }
        receipt
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| "{}".to_string())
    }

    /// The configured result prefix plus `<job_id>`, or the configured invalid
    /// result topic when the id is empty.
    pub fn topic(&self, cfg: &Config) -> String {
        result_topic(&self.job_id, cfg)
    }
}

pub fn round_seconds(seconds: f64) -> f64 {
    (seconds * 1000.0).round() / 1000.0
}

pub fn round_cost(cost_usd: f64) -> f64 {
    (cost_usd.max(0.0) * 1e8).round() / 1e8
}

pub fn result_topic(job_id: &str, cfg: &Config) -> String {
    result_topic_for(job_id, &cfg.result_prefix, &cfg.invalid_result_topic)
}

/// Build a result topic from an already-resolved prefix and invalid topic.
pub fn result_topic_for(job_id: &str, prefix: &str, invalid_topic: &str) -> String {
    if job_id.is_empty() {
        invalid_topic.to_string()
    } else {
        format!("{prefix}{job_id}")
    }
}

/// `refusalMessage` from bridge.ts. Unknown reasons render as themselves.
pub fn refusal_message(reason: &str) -> &str {
    match reason {
        "bad_json" => "payload is not a JSON object",
        "bad_version" => "unsupported job version",
        "bad_job_id" => "job_id is not a uuid4",
        "bad_project" => "project is not a directory under the work root",
        "bad_task" => "task is empty or escapes the work root",
        "bad_timeout" => "timeout_s must be an integer in 1..1800",
        "bad_cost" => "max_cost_usd missing, non-numeric, negative, or over the job cap",
        "bad_tools" => "a requested tool is not allowed",
        "unauthorized" => "token missing or wrong",
        "budget_refused" => "daily budget cannot cover this job cap",
        "attempts_exhausted" => "job id has used all attempts",
        "timeout_killed" => "deadline passed; process group signalled",
        "cap_killed" => "cost cap reached; process group signalled",
        "pi_exit" => "pi-run returned nonzero",
        "spawn_failed" => "pi-run could not be started",
        "empty_answer" => "pi-run produced no assistant text",
        "no_changes" => "pi-run succeeded but changed nothing",
        "abandoned" => "lease expired and the run did not report",
        "bridge_error" => "the bridge failed after claiming",
        _ => reason,
    }
}

/// `reasonMessage`: success says `completed`, everything else names the reason.
pub fn reason_message(reason: Option<&str>, exit: i32) -> String {
    match reason {
        None => "completed".to_string(),
        Some(reason) => format!("{} (exit {})", refusal_message(reason), exit),
    }
}
