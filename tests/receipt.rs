//! Receipt shape, key order, reason messages and topics.

use std::path::PathBuf;

use serde_json::Value;

use pi_mqtt_bridge::config::Config;
use pi_mqtt_bridge::receipt::{
    reason_message, refusal_message, result_topic, round_cost, round_seconds, Receipt,
};
use pi_mqtt_bridge::validate::Reason;

const UUID4: &str = "3f8b6d2a-9c4e-4b1a-8f2d-1e2c3b4a5d6e";

fn as_value(receipt: &Receipt) -> Value {
    serde_json::from_str(&receipt.to_json()).expect("receipt is JSON")
}

fn assert_key_order(json: &str, keys: &[&str]) {
    let mut cursor = 0usize;
    for key in keys {
        let needle = format!("\"{key}\":");
        let offset = json[cursor..]
            .find(&needle)
            .unwrap_or_else(|| panic!("missing key {key} after byte {cursor}: {json}"));
        cursor += offset + needle.len();
    }
}

const KEYS: [&str; 16] = [
    "v",
    "job_id",
    "state",
    "reason",
    "exit",
    "verdict",
    "seconds",
    "turns",
    "model",
    "cost_usd",
    "tokens_in",
    "tokens_out",
    "attempt",
    "out",
    "message",
    "stop_reason",
];

#[test]
fn refusal_has_the_make_receipt_shape() {
    let receipt = Receipt::refusal(UUID4, Reason::BadTimeout);
    let value = as_value(&receipt);

    assert_eq!(value["v"], 1);
    assert_eq!(value["job_id"], UUID4);
    assert_eq!(value["state"], "error");
    assert_eq!(value["reason"], "bad_timeout");
    assert_eq!(value["exit"], 0);
    assert_eq!(value["verdict"], 0);
    assert_eq!(value["seconds"], 0.0);
    assert_eq!(value["turns"], 0);
    assert_eq!(value["model"], "");
    assert_eq!(value["cost_usd"], 0.0);
    assert_eq!(value["tokens_in"], 0);
    assert_eq!(value["tokens_out"], 0);
    assert_eq!(value["attempt"], 0);
    assert_eq!(value["out"], "");
    assert_eq!(value["message"], "timeout_s must be an integer in 1..1800");
    assert!(value["stop_reason"].is_null());

    let object = value.as_object().expect("object");
    assert_eq!(object.len(), KEYS.len(), "unexpected extra or missing keys");
}

#[test]
fn serialised_key_order_matches_make_receipt_with_stop_reason_last() {
    let receipt = Receipt::refusal(UUID4, Reason::BadJson);
    let json = receipt.to_json();
    assert_key_order(&json, &KEYS);
    assert!(
        json.ends_with(",\"stop_reason\":null}"),
        "stop_reason must be the last key and null: {json}"
    );
}

#[test]
fn terminal_receipt_carries_stop_reason_last_when_present() {
    let receipt = Receipt::terminal_record(
        UUID4,
        "error",
        Some("no_changes"),
        8,
        12.3456,
        2,
        7,
        "model/x",
        1.234567891,
        11,
        22,
        3,
        "logs/pi.out",
        Some("max_turns"),
    );
    let json = receipt.to_json();
    assert_key_order(&json, &KEYS);
    assert!(json.ends_with(",\"stop_reason\":\"max_turns\"}"), "{json}");
    let value = as_value(&receipt);
    assert_eq!(value["stop_reason"], "max_turns");
    assert_eq!(
        value["message"],
        "pi-run succeeded but changed nothing (exit 8); stop_reason=max_turns"
    );
    assert_eq!(value["seconds"], 12.346);
    assert_eq!(value["cost_usd"], 1.23456789);
    assert_eq!(value["attempt"], 3);
}

#[test]
fn refusal_receipt_for_bad_json_has_an_empty_job_id() {
    let cfg = Config::for_tests(PathBuf::from("/tmp/unused"));
    let receipt = Receipt::refusal("", Reason::BadJson);
    let value = as_value(&receipt);
    assert_eq!(value["job_id"], "");
    assert_eq!(receipt.topic(&cfg), "coder/results/invalid");
}

#[test]
fn success_receipt_has_a_null_reason() {
    let receipt = Receipt::terminal(UUID4, "ok", None, 0, 12.3456);
    let value = as_value(&receipt);
    assert_eq!(value["state"], "ok");
    assert!(value["reason"].is_null());
    assert_eq!(value["exit"], 0);
    assert_eq!(value["attempt"], 1);
    assert_eq!(value["message"], "completed");
    let seconds = value["seconds"].as_f64().expect("seconds is a number");
    assert!((seconds - 12.346).abs() < 1e-9, "seconds was {seconds}");
}

#[test]
fn pi_exit_receipt_names_the_reason_and_exit() {
    let receipt = Receipt::terminal(UUID4, "error", Some("pi_exit"), 3, 1.0);
    let value = as_value(&receipt);
    assert_eq!(value["state"], "error");
    assert_eq!(value["reason"], "pi_exit");
    assert_eq!(value["exit"], 3);
    assert_eq!(value["message"], "pi-run returned nonzero (exit 3)");
}

#[test]
fn timeout_receipt_uses_the_kill_exit() {
    let receipt = Receipt::terminal(UUID4, "error", Some("timeout_killed"), 137, 60.0);
    let value = as_value(&receipt);
    assert_eq!(value["reason"], "timeout_killed");
    assert_eq!(value["exit"], 137);
    assert_eq!(
        value["message"],
        "deadline passed; process group signalled (exit 137)"
    );
}

#[test]
fn claimed_receipt_is_the_first_attempt() {
    let receipt = Receipt::claimed(UUID4);
    let value = as_value(&receipt);
    assert_eq!(value["state"], "claimed");
    assert!(value["reason"].is_null());
    assert_eq!(value["attempt"], 1);
    assert_eq!(value["message"], "claimed");

    let duplicate = Receipt::already_running(UUID4, 4);
    let value = as_value(&duplicate);
    assert_eq!(value["state"], "claimed");
    assert_eq!(value["attempt"], 4);
    assert_eq!(value["message"], "already running");
}

#[test]
fn budget_and_attempt_refusals_use_the_exact_messages() {
    let budget = Receipt::refused(UUID4, "budget_refused", None);
    assert_eq!(
        as_value(&budget)["message"],
        "daily budget cannot cover this job cap"
    );
    let attempts = Receipt::refused(UUID4, "attempts_exhausted", None);
    assert_eq!(
        as_value(&attempts)["message"],
        "job id has used all attempts"
    );
}

#[test]
fn topics_follow_the_result_prefix() {
    let cfg = Config::for_tests(PathBuf::from("/tmp/unused"));
    assert_eq!(result_topic(UUID4, &cfg), format!("coder/results/{UUID4}"));
    assert_eq!(result_topic("", &cfg), "coder/results/invalid");
    assert_eq!(
        Receipt::refusal("not-a-uuid", Reason::BadJobId).topic(&cfg),
        "coder/results/not-a-uuid"
    );
}

#[test]
fn topics_use_the_configured_prefix_and_invalid_topic() {
    let mut cfg = Config::for_tests(PathBuf::from("/tmp/unused"));
    cfg.result_prefix = "probe/receipts/".to_string();
    cfg.invalid_result_topic = "probe/receipts/unusable".to_string();

    assert_eq!(result_topic(UUID4, &cfg), format!("probe/receipts/{UUID4}"));
    assert_eq!(result_topic("", &cfg), "probe/receipts/unusable");
    assert_eq!(
        Receipt::refusal("not-a-uuid", Reason::BadJobId).topic(&cfg),
        "probe/receipts/not-a-uuid"
    );
    assert_eq!(
        Receipt::refusal("", Reason::BadJson).topic(&cfg),
        "probe/receipts/unusable"
    );
}

#[test]
fn messages_match_the_typescript_table() {
    let table = [
        ("bad_json", "payload is not a JSON object"),
        ("bad_version", "unsupported job version"),
        ("bad_job_id", "job_id is not a uuid4"),
        (
            "bad_project",
            "project is not a directory under the work root",
        ),
        ("bad_task", "task is empty or escapes the work root"),
        ("bad_timeout", "timeout_s must be an integer in 1..1800"),
        (
            "bad_cost",
            "max_cost_usd missing, non-numeric, negative, or over the job cap",
        ),
        ("bad_tools", "a requested tool is not allowed"),
        ("unauthorized", "token missing or wrong"),
        ("budget_refused", "daily budget cannot cover this job cap"),
        ("attempts_exhausted", "job id has used all attempts"),
        ("timeout_killed", "deadline passed; process group signalled"),
        ("cap_killed", "cost cap reached; process group signalled"),
        ("pi_exit", "pi-run returned nonzero"),
        ("spawn_failed", "pi-run could not be started"),
        ("empty_answer", "pi-run produced no assistant text"),
        ("no_changes", "pi-run succeeded but changed nothing"),
        ("abandoned", "lease expired and the run did not report"),
        ("bridge_error", "the bridge failed after claiming"),
    ];
    for (reason, message) in table {
        assert_eq!(refusal_message(reason), message, "reason {reason}");
    }
    assert_eq!(refusal_message("something_else"), "something_else");
    assert_eq!(reason_message(None, 0), "completed");
    assert_eq!(
        reason_message(Some("pi_exit"), 2),
        "pi-run returned nonzero (exit 2)"
    );
    assert_eq!(
        reason_message(Some("abandoned"), 1),
        "lease expired and the run did not report (exit 1)"
    );
}

#[test]
fn seconds_and_cost_are_rounded_where_the_mapping_lives() {
    assert_eq!(round_seconds(1.23456), 1.235);
    assert_eq!(round_seconds(1.23444), 1.234);
    assert_eq!(round_cost(1.234567891), 1.23456789);
    assert_eq!(round_cost(-1.0), 0.0);
}
