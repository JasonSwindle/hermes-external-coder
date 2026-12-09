//! Receipt shape, reason messages and topics.

use serde_json::Value;

use pi_mqtt_bridge::receipt::{reason_message, refusal_message, result_topic, Receipt};
use pi_mqtt_bridge::validate::Reason;

const UUID4: &str = "3f8b6d2a-9c4e-4b1a-8f2d-1e2c3b4a5d6e";

fn as_value(receipt: &Receipt) -> Value {
    serde_json::from_str(&receipt.to_json()).expect("receipt is JSON")
}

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

    let object = value.as_object().expect("object");
    assert_eq!(object.len(), 15, "unexpected extra or missing keys");
}

#[test]
fn refusal_receipt_for_bad_json_has_an_empty_job_id() {
    let receipt = Receipt::refusal("", Reason::BadJson);
    let value = as_value(&receipt);
    assert_eq!(value["job_id"], "");
    assert_eq!(receipt.topic(), "pi/results/invalid");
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
}

#[test]
fn topics_follow_the_result_prefix() {
    assert_eq!(result_topic(UUID4), format!("pi/results/{}", UUID4));
    assert_eq!(result_topic(""), "pi/results/invalid");
    assert_eq!(Receipt::refusal("not-a-uuid", Reason::BadJobId).topic(), "pi/results/not-a-uuid");
}

#[test]
fn messages_match_the_typescript_table() {
    assert_eq!(refusal_message("bad_json"), "payload is not a JSON object");
    assert_eq!(refusal_message("bad_version"), "unsupported job version");
    assert_eq!(refusal_message("bad_job_id"), "job_id is not a uuid4");
    assert_eq!(
        refusal_message("bad_project"),
        "project is not a directory under the work root"
    );
    assert_eq!(refusal_message("bad_task"), "task is empty or escapes the work root");
    assert_eq!(refusal_message("bad_cost"), "max_cost_usd missing, non-numeric, negative, or over the job cap");
    assert_eq!(refusal_message("bad_tools"), "a requested tool is not allowed");
    assert_eq!(refusal_message("unauthorized"), "token missing or wrong");
    assert_eq!(refusal_message("spawn_failed"), "pi-run could not be started");
    assert_eq!(refusal_message("something_else"), "something_else");
    assert_eq!(reason_message(None, 0), "completed");
    assert_eq!(reason_message(Some("pi_exit"), 2), "pi-run returned nonzero (exit 2)");
}

#[test]
fn serialised_key_order_matches_make_receipt() {
    let receipt = Receipt::refusal(UUID4, Reason::BadJson);
    let json = receipt.to_json();
    assert!(
        json.starts_with("{\"v\":1,\"job_id\":\""),
        "unexpected key order: {json}"
    );
}
