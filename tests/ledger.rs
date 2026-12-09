//! Ledger tests: no broker, no engine, no filesystem.

use pi_mqtt_bridge::ledger::Ledger;

const UUID4: &str = "3f8b6d2a-9c4e-4b1a-8f2d-1e2c3b4a5d6e";

#[test]
fn claim_is_insert_or_ignore() {
    let ledger = Ledger::open_in_memory().unwrap();
    assert!(ledger.claim_if_absent(UUID4, "{\"state\":\"claimed\"}").unwrap());
    assert!(!ledger.claim_if_absent(UUID4, "{\"state\":\"claimed\"}").unwrap());

    let row = ledger.get(UUID4).unwrap().expect("row exists");
    assert_eq!(row.state, "running");
    assert!(row.reason.is_none());
    assert!(row.exit_code.is_none());
    assert_eq!(row.receipt.as_deref(), Some("{\"state\":\"claimed\"}"));
    assert!(row.updated_at >= row.created_at);
}

#[test]
fn finish_updates_the_claimed_row() {
    let ledger = Ledger::open_in_memory().unwrap();
    ledger.claim_if_absent(UUID4, "claimed").unwrap();
    ledger
        .finish(UUID4, "error", Some("pi_exit"), 3, "{\"state\":\"error\"}")
        .unwrap();

    let row = ledger.get(UUID4).unwrap().unwrap();
    assert_eq!(row.state, "error");
    assert_eq!(row.reason.as_deref(), Some("pi_exit"));
    assert_eq!(row.exit_code, Some(3));
    assert_eq!(row.receipt.as_deref(), Some("{\"state\":\"error\"}"));
}

#[test]
fn a_finished_row_wins_over_a_later_claim() {
    let ledger = Ledger::open_in_memory().unwrap();
    ledger.claim_if_absent(UUID4, "claimed").unwrap();
    ledger.finish(UUID4, "ok", None, 0, "terminal").unwrap();

    assert!(!ledger.claim_if_absent(UUID4, "a second claim").unwrap());
    let row = ledger.get(UUID4).unwrap().unwrap();
    assert_eq!(row.state, "ok");
    assert_eq!(row.receipt.as_deref(), Some("terminal"));
}

#[test]
fn refusal_is_recorded_without_clobbering() {
    let ledger = Ledger::open_in_memory().unwrap();
    ledger
        .record_refusal(UUID4, "bad_project", "refusal one")
        .unwrap();
    ledger
        .record_refusal(UUID4, "bad_task", "refusal two")
        .unwrap();

    let row = ledger.get(UUID4).unwrap().unwrap();
    assert_eq!(row.state, "error");
    assert_eq!(row.reason.as_deref(), Some("bad_project"));
    assert_eq!(row.exit_code, Some(0));
    assert_eq!(row.receipt.as_deref(), Some("refusal one"));
}

#[test]
fn refusal_does_not_disturb_a_finished_row() {
    let ledger = Ledger::open_in_memory().unwrap();
    ledger.claim_if_absent(UUID4, "claimed").unwrap();
    ledger.finish(UUID4, "ok", None, 0, "terminal").unwrap();

    ledger
        .record_refusal(UUID4, "bad_project", "refusal")
        .unwrap();

    let row = ledger.get(UUID4).unwrap().unwrap();
    assert_eq!(row.state, "ok");
    assert_eq!(row.receipt.as_deref(), Some("terminal"));
}

#[test]
fn finishing_an_unknown_job_is_an_error() {
    let ledger = Ledger::open_in_memory().unwrap();
    assert!(ledger
        .finish("missing", "ok", None, 0, "receipt")
        .is_err());
}

#[test]
fn unknown_job_has_no_row() {
    let ledger = Ledger::open_in_memory().unwrap();
    assert!(ledger.get("missing").unwrap().is_none());
}
