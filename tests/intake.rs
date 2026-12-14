//! Intake cases, following `spec-ts/tests/intake.test.ts` and the intake parts of
//! `security.test.ts` one by one.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

use pi_mqtt_bridge::config::Config;
use pi_mqtt_bridge::intake::{intake, Intake};
use pi_mqtt_bridge::ledger::{FinishOptions, Ledger};
use pi_mqtt_bridge::receipt::result_topic;
use pi_mqtt_bridge::validate::{canonical_uuid4, safe_echo_job_id, valid_project, Job};

const UUID4: &str = "3f8b6d2a-9c4e-4b1a-8f2d-1e2c3b4a5d6e";

struct TempRoot(PathBuf);

impl TempRoot {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "pi-intake-test-{}-{tag}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&path).expect("create temp root");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }

    fn make_dir(&self, relative: &str) -> PathBuf {
        let path = self.0.join(relative);
        std::fs::create_dir_all(&path).expect("create fixture dir");
        path
    }
}

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn setup(tag: &str) -> (TempRoot, Config, Ledger) {
    let root = TempRoot::new(tag);
    root.make_dir("proj");
    let cfg = Config::for_tests(root.path().to_path_buf());
    let ledger = Ledger::open_in_memory().expect("in-memory ledger");
    (root, cfg, ledger)
}

fn job_doc(job_id: &str, project: &str) -> Value {
    json!({
        "v": 1,
        "job_id": job_id,
        "project": project,
        "task": "do the thing",
        "tools": "read,bash",
        "timeout_s": 30,
        "max_cost_usd": 1.0,
    })
}

fn decide(cfg: &Config, ledger: &Ledger, doc: &Value) -> Intake {
    let payload = serde_json::to_vec(doc).expect("serialise job");
    intake(&payload, false, cfg, ledger)
}

fn decide_bytes(cfg: &Config, ledger: &Ledger, payload: &[u8]) -> Intake {
    intake(payload, false, cfg, ledger)
}

fn receipt_value(receipt: &pi_mqtt_bridge::receipt::Receipt) -> Value {
    serde_json::from_str(&receipt.to_json()).expect("receipt is JSON")
}

fn refused(action: &Intake) -> (&str, &str, &pi_mqtt_bridge::receipt::Receipt, bool) {
    match action {
        Intake::Refused {
            job_id,
            reason,
            receipt,
            row_durable,
        } => (job_id, reason, receipt, *row_durable),
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn expect_refused(action: &Intake, expected: &str) -> Value {
    let (_, reason, receipt, _) = refused(action);
    assert_eq!(reason, expected, "action was {action:?}");
    receipt_value(receipt)
}

fn expect_claimed(action: Intake) -> (Job, u32) {
    match action {
        Intake::Claimed { job, attempt, .. } => (job, attempt),
        other => panic!("expected a claim, got {other:?}"),
    }
}

fn replay_doc(action: &Intake) -> (String, Value) {
    match action {
        Intake::Replay { outbound } => (
            outbound.topic.clone(),
            serde_json::from_str(&outbound.payload).expect("replay is JSON"),
        ),
        other => panic!("expected a replay, got {other:?}"),
    }
}

// -- bad_json ---------------------------------------------------------------

#[test]
fn bad_json() {
    let (_root, cfg, ledger) = setup("bad-json");
    let action = decide_bytes(&cfg, &ledger, b"{not json");
    let receipt = expect_refused(&action, "bad_json");
    assert_eq!(receipt["state"], "error");
    assert_eq!(receipt["job_id"], "");
    assert_eq!(
        ledger.rows().unwrap().len(),
        0,
        "bad json must not write a row"
    );
}

#[test]
fn bad_json_array() {
    let (_root, cfg, ledger) = setup("bad-json-array");
    let action = decide_bytes(&cfg, &ledger, b"[1,2,3]");
    expect_refused(&action, "bad_json");
}

#[test]
fn bad_json_is_not_utf8() {
    let (_root, cfg, ledger) = setup("bad-json-utf8");
    let action = decide_bytes(&cfg, &ledger, &[0xff, 0xfe, 0x00]);
    expect_refused(&action, "bad_json");
}

#[test]
fn bad_json_goes_to_invalid_topic() {
    let (_root, cfg, ledger) = setup("bad-json-topic");
    let action = decide_bytes(&cfg, &ledger, b"{not json");
    let (_, _, receipt, row_durable) = refused(&action);
    assert!(!row_durable);
    assert_eq!(receipt.topic(&cfg), "coder/results/invalid");
}

// -- bad_version ------------------------------------------------------------

#[test]
fn bad_version() {
    let (_root, cfg, ledger) = setup("bad-version");
    let mut doc = job_doc(UUID4, "proj");
    doc["v"] = json!(2);
    let action = decide(&cfg, &ledger, &doc);
    let receipt = expect_refused(&action, "bad_version");
    assert_eq!(receipt["job_id"], UUID4);
    let row = ledger.get(UUID4).unwrap().expect("refusal row");
    assert_eq!(row.state, "error");
    assert_eq!(row.reason.as_deref(), Some("bad_version"));
}

#[test]
fn version_is_checked_before_job_id() {
    let (_root, cfg, ledger) = setup("version-first");
    let mut doc = job_doc("not-a-uuid", "proj");
    doc["v"] = json!(2);
    let action = decide(&cfg, &ledger, &doc);
    let receipt = expect_refused(&action, "bad_version");
    assert_eq!(receipt["job_id"], "not-a-uuid");
}

// -- bad_job_id -------------------------------------------------------------

#[test]
fn bad_job_id() {
    let (_root, cfg, ledger) = setup("bad-job-id");
    let doc = job_doc("not-a-uuid", "proj");
    let receipt = expect_refused(&decide(&cfg, &ledger, &doc), "bad_job_id");
    assert_eq!(receipt["job_id"], "not-a-uuid");
}

#[test]
fn uuid_spellings_are_canonicalised() {
    let spellings = [
        UUID4,
        "3F8B6D2A-9C4E-4B1A-8F2D-1E2C3B4A5D6E",
        "{3f8b6d2a-9c4e-4b1a-8f2d-1e2c3b4a5d6e}",
        "urn:uuid:3f8b6d2a-9c4e-4b1a-8f2d-1e2c3b4a5d6e",
        "3f8b6d2a9c4e4b1a8f2d1e2c3b4a5d6e",
    ];
    for spelling in spellings {
        let (_root, cfg, ledger) = setup("uuid-spelling");
        let doc = job_doc(spelling, "proj");
        let (job, attempt) = expect_claimed(decide(&cfg, &ledger, &doc));
        assert_eq!(job.job_id, UUID4, "spelling {spelling}");
        assert_eq!(attempt, 1);
    }
}

#[test]
fn uuid_version_must_be_four() {
    assert!(canonical_uuid4("3f8b6d2a-9c4e-5b1a-8f2d-1e2c3b4a5d6e").is_none());
    assert!(canonical_uuid4("3f8b6d2a-9c4e-4b1a-8f2d-1e2c3b4a5d6").is_none());
    assert!(canonical_uuid4("").is_none());
    assert_eq!(canonical_uuid4(UUID4).as_deref(), Some(UUID4));
}

// -- bad_project ------------------------------------------------------------

#[test]
fn bad_project_missing_dir() {
    let (_root, cfg, ledger) = setup("project-missing");
    let doc = job_doc(UUID4, "absent");
    expect_refused(&decide(&cfg, &ledger, &doc), "bad_project");
}

#[test]
fn nested_project_is_accepted() {
    let (root, cfg, ledger) = setup("project-nested");
    let nested = root.make_dir("kanban/workspaces/t_probe1");
    let doc = job_doc(UUID4, "kanban/workspaces/t_probe1");
    let (job, _) = expect_claimed(decide(&cfg, &ledger, &doc));
    assert_eq!(job.project_dir, nested.canonicalize().unwrap());
}

#[test]
fn nested_project_escape_is_refused() {
    let (_root, cfg, _ledger) = setup("project-nested-escape");
    for name in ["kanban/../..", "kanban/workspaces/../../etc", "/etc/passwd"] {
        let ledger = Ledger::open_in_memory().unwrap();
        let doc = job_doc(UUID4, name);
        expect_refused(&decide(&cfg, &ledger, &doc), "bad_project");
    }
}

#[test]
fn bad_project_traversal() {
    let (_root, cfg, ledger) = setup("project-traversal");
    let doc = job_doc(UUID4, "../proj");
    expect_refused(&decide(&cfg, &ledger, &doc), "bad_project");
}

#[test]
fn project_regex_rejects_bad_shapes() {
    assert!(valid_project("proj"));
    assert!(valid_project("kanban/workspaces/t_probe1"));
    assert!(!valid_project(""));
    assert!(!valid_project("Proj"));
    assert!(!valid_project("-proj"));
    assert!(!valid_project("a/b/c/d"));
    assert!(!valid_project("proj/"));
    assert!(!valid_project("proj//x"));
    assert!(!valid_project("../proj"));
    assert!(!valid_project("/etc/passwd"));
}

// -- bad_task ---------------------------------------------------------------

#[test]
fn bad_task_empty() {
    let (_root, cfg, ledger) = setup("task-empty");
    let mut doc = job_doc(UUID4, "proj");
    doc["task"] = json!("   ");
    expect_refused(&decide(&cfg, &ledger, &doc), "bad_task");
}

#[test]
fn bad_task_escape() {
    let (_root, cfg, ledger) = setup("task-escape");
    let mut doc = job_doc(UUID4, "proj");
    doc["task"] = json!("@../../etc/passwd");
    expect_refused(&decide(&cfg, &ledger, &doc), "bad_task");
}

#[test]
fn bad_task_empty_rel() {
    let (_root, cfg, ledger) = setup("task-empty-rel");
    let mut doc = job_doc(UUID4, "proj");
    doc["task"] = json!("@");
    expect_refused(&decide(&cfg, &ledger, &doc), "bad_task");
}

#[test]
fn task_rel_inside_project_is_accepted() {
    let (root, cfg, ledger) = setup("task-inside");
    let mut doc = job_doc(UUID4, "proj");
    doc["task"] = json!("@notes/task.md");
    let (job, _) = expect_claimed(decide(&cfg, &ledger, &doc));
    let document = job.document();
    let task_path = job.task_path.expect("task_path is set for @rel");
    assert!(task_path.starts_with(root.path().join("proj").canonicalize().unwrap()));
    assert_eq!(
        document["task_path"],
        json!(task_path.to_string_lossy().into_owned())
    );
}

// -- bad_timeout ------------------------------------------------------------

#[test]
fn bad_timeout() {
    let (_root, cfg, _ledger) = setup("timeout");
    for value in [json!(0), json!(1801), json!(1.5), json!("60")] {
        let ledger = Ledger::open_in_memory().unwrap();
        let mut doc = job_doc(UUID4, "proj");
        doc["timeout_s"] = value;
        expect_refused(&decide(&cfg, &ledger, &doc), "bad_timeout");
    }
}

#[test]
fn timeout_bounds_are_inclusive() {
    let (_root, cfg, _ledger) = setup("timeout-bounds");
    for value in [json!(1), json!(1800)] {
        let ledger = Ledger::open_in_memory().unwrap();
        let mut doc = job_doc(UUID4, "proj");
        doc["timeout_s"] = value.clone();
        let (job, _) = expect_claimed(decide(&cfg, &ledger, &doc));
        assert_eq!(job.timeout_s, value.as_u64().unwrap());
    }
}

// -- bad_cost ---------------------------------------------------------------

#[test]
fn bad_cost_missing() {
    let (_root, cfg, ledger) = setup("cost-missing");
    let mut doc = job_doc(UUID4, "proj");
    doc.as_object_mut().unwrap().remove("max_cost_usd");
    expect_refused(&decide(&cfg, &ledger, &doc), "bad_cost");
}

#[test]
fn bad_cost_negative() {
    let (_root, cfg, ledger) = setup("cost-negative");
    let mut doc = job_doc(UUID4, "proj");
    doc["max_cost_usd"] = json!(-1);
    expect_refused(&decide(&cfg, &ledger, &doc), "bad_cost");
}

#[test]
fn bad_cost_over_cap() {
    let (_root, cfg, ledger) = setup("cost-over");
    let mut doc = job_doc(UUID4, "proj");
    doc["max_cost_usd"] = json!(11.0);
    expect_refused(&decide(&cfg, &ledger, &doc), "bad_cost");
}

// -- bad_tools --------------------------------------------------------------

#[test]
fn bad_tools() {
    let (_root, cfg, ledger) = setup("tools-bad");
    let mut doc = job_doc(UUID4, "proj");
    doc["tools"] = json!("read,edit");
    expect_refused(&decide(&cfg, &ledger, &doc), "bad_tools");
}

#[test]
fn bad_tools_type() {
    let (_root, cfg, ledger) = setup("tools-type");
    let mut doc = job_doc(UUID4, "proj");
    doc["tools"] = json!(5);
    expect_refused(&decide(&cfg, &ledger, &doc), "bad_tools");
}

#[test]
fn empty_tools_default_to_the_allowlist() {
    let variants = [json!(""), json!(null), json!(" , ")];
    let mut docs = vec![job_doc(UUID4, "proj")];
    docs[0].as_object_mut().unwrap().remove("tools");
    for variant in variants {
        let mut doc = job_doc(UUID4, "proj");
        doc["tools"] = variant;
        docs.push(doc);
    }
    for doc in docs {
        let (_root, cfg, ledger) = setup("tools-default");
        let (job, _) = expect_claimed(decide(&cfg, &ledger, &doc));
        assert_eq!(job.tools, "read,bash");
    }
}

#[test]
fn explicit_tools_are_kept() {
    let (_root, cfg, ledger) = setup("tools-keep");
    let mut doc = job_doc(UUID4, "proj");
    doc["tools"] = json!(" read ");
    let (job, _) = expect_claimed(decide(&cfg, &ledger, &doc));
    assert_eq!(job.tools, "read");
}

// -- unauthorized -----------------------------------------------------------

#[test]
fn unauthorized() {
    let (_root, mut cfg, _ledger) = setup("token-wrong");
    cfg.require_token = true;
    cfg.token = "s3cret".to_string();

    let ledger = Ledger::open_in_memory().unwrap();
    let mut doc = job_doc(UUID4, "proj");
    doc["token"] = json!("wrong");
    expect_refused(&decide(&cfg, &ledger, &doc), "unauthorized");

    let ledger = Ledger::open_in_memory().unwrap();
    let doc = job_doc(UUID4, "proj");
    expect_refused(&decide(&cfg, &ledger, &doc), "unauthorized");
}

#[test]
fn authorized() {
    let (_root, mut cfg, ledger) = setup("token-right");
    cfg.require_token = true;
    cfg.token = "s3cret".to_string();
    let mut doc = job_doc(UUID4, "proj");
    doc["token"] = json!("s3cret");
    let (job, _) = expect_claimed(decide(&cfg, &ledger, &doc));
    assert_eq!(job.job_id, UUID4);
}

#[test]
fn require_token_with_an_empty_configured_token_refuses() {
    let (_root, mut cfg, ledger) = setup("token-empty");
    cfg.require_token = true;
    cfg.token = String::new();
    let mut doc = job_doc(UUID4, "proj");
    doc["token"] = json!("");
    expect_refused(&decide(&cfg, &ledger, &doc), "unauthorized");
}

// -- ordering and ledger dedupe --------------------------------------------

#[test]
fn project_is_checked_before_task() {
    let (_root, cfg, ledger) = setup("order-project-task");
    let mut doc = job_doc(UUID4, "absent");
    doc["task"] = json!("   ");
    expect_refused(&decide(&cfg, &ledger, &doc), "bad_project");
}

#[test]
fn retained_job_is_refused_not_run_and_writes_no_row() {
    let (_root, cfg, ledger) = setup("retained");
    let doc = job_doc(UUID4, "proj");
    let payload = serde_json::to_vec(&doc).unwrap();
    let action = intake(&payload, true, &cfg, &ledger);
    match action {
        Intake::Retained { job_id } => assert_eq!(job_id, UUID4),
        other => panic!("expected retained, got {other:?}"),
    }
    assert!(ledger.get(UUID4).unwrap().is_none());
    assert_eq!(ledger.rows().unwrap().len(), 0);
}

#[test]
fn redelivery_during_a_live_run_is_claimed_not_spawned() {
    let (_root, cfg, ledger) = setup("redelivery-running");
    let doc = job_doc(UUID4, "proj");

    assert!(matches!(
        decide(&cfg, &ledger, &doc),
        Intake::Claimed { .. }
    ));
    let (topic, receipt) = replay_doc(&decide(&cfg, &ledger, &doc));
    assert_eq!(topic, format!("coder/results/{UUID4}"));
    assert_eq!(receipt["state"], "claimed");
    assert_eq!(receipt["job_id"], UUID4);
    assert_eq!(receipt["attempt"], 1);
    assert_eq!(receipt["message"], "already running");

    let row = ledger.get(UUID4).unwrap().expect("row exists");
    assert_eq!(row.state, "running");
}

#[test]
fn redelivery_after_finish_replays_the_stored_bytes() {
    let (_root, cfg, ledger) = setup("redelivery-finished");
    let doc = job_doc(UUID4, "proj");
    assert!(matches!(
        decide(&cfg, &ledger, &doc),
        Intake::Claimed { .. }
    ));

    let stored = "  {\"v\":1,\"job_id\":\"3f8b6d2a-9c4e-4b1a-8f2d-1e2c3b4a5d6e\",\"state\":\"ok\",\"message\":\"completed\"}\n";
    ledger
        .finish(
            UUID4,
            "ok",
            FinishOptions {
                receipt: stored.to_string(),
                message: "completed".to_string(),
                ..FinishOptions::default()
            },
        )
        .unwrap();

    let (topic, receipt) = replay_doc(&decide(&cfg, &ledger, &doc));
    assert_eq!(topic, format!("coder/results/{UUID4}"));
    assert_eq!(receipt["state"], "ok");
    let row = ledger.get(UUID4).unwrap().unwrap();
    assert_eq!(row.receipt.as_deref(), Some(stored));
}

#[test]
fn queued_row_from_a_crash_is_claimed_and_run() {
    let (_root, cfg, ledger) = setup("queued-replay");
    let doc = job_doc(UUID4, "proj");
    ledger
        .insert_queued(UUID4, &doc, "/work/proj", None)
        .unwrap();

    let (job, attempt) = expect_claimed(decide(&cfg, &ledger, &doc));
    assert_eq!(job.job_id, UUID4);
    assert_eq!(attempt, 1);
}

#[test]
fn attempts_exhausted_marks_the_row_dead() {
    let (_root, mut cfg, ledger) = setup("attempts-exhausted");
    cfg.max_attempts = 2;
    let doc = job_doc(UUID4, "proj");
    assert!(matches!(
        decide(&cfg, &ledger, &doc),
        Intake::Claimed { .. }
    ));
    ledger.requeue(UUID4).unwrap();
    assert!(matches!(
        decide(&cfg, &ledger, &doc),
        Intake::Claimed { .. }
    ));
    ledger.requeue(UUID4).unwrap();

    let receipt = expect_refused(&decide(&cfg, &ledger, &doc), "attempts_exhausted");
    assert_eq!(receipt["attempt"], 2);
    let row = ledger.get(UUID4).unwrap().unwrap();
    assert_eq!(row.state, "dead");
    assert_eq!(row.reason.as_deref(), Some("attempts_exhausted"));
}

#[test]
fn budget_refused_writes_the_row_before_the_ack() {
    let (_root, mut cfg, ledger) = setup("budget-refused");
    cfg.daily_budget_usd = 1.0;
    // Spend today is already over the ceiling.
    ledger.settle(0.0, 5.0, None).unwrap();
    let doc = job_doc(UUID4, "proj");
    let action = decide(&cfg, &ledger, &doc);
    let (job_id, reason, receipt, row_durable) = refused(&action);
    assert_eq!(job_id, UUID4);
    assert_eq!(reason, "budget_refused");
    assert!(row_durable);
    assert_eq!(receipt_value(receipt)["state"], "error");
    assert_eq!(receipt_value(receipt)["reason"], "budget_refused");
    assert_eq!(
        receipt_value(receipt)["message"],
        "cap 1.00 exceeds remaining -4.00"
    );

    let row = ledger.get(UUID4).unwrap().unwrap();
    assert_eq!(row.state, "error");
    assert_eq!(row.reason.as_deref(), Some("budget_refused"));
    assert_eq!(
        row.message.as_deref(),
        Some("cap 1.00 exceeds remaining -4.00")
    );
}

// -- security: bounded, topic-safe rejection ids ----------------------------

#[test]
fn rejection_job_ids_are_bounded_and_topic_safe() {
    let (_root, cfg, ledger) = setup("safe-echo");
    for bad_id in ["a".repeat(4096), "a/b".to_string(), "../../x?#".to_string()] {
        let doc = job_doc(&bad_id, "proj");
        let action = decide(&cfg, &ledger, &doc);
        let (job_id, _, receipt, _) = refused(&action);
        let echoed = job_id.to_string();
        assert!(!echoed.is_empty());
        assert!(echoed.len() <= 64, "echoed length {}", echoed.len());
        assert!(
            echoed.bytes().all(|byte| byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(byte, b'.' | b'_' | b'-')),
            "unsafe echo {echoed:?}"
        );
        assert!(!echoed.contains('/'));
        assert!(!echoed.contains('+'));
        assert!(!echoed.contains('#'));
        assert_eq!(receipt.job_id, echoed);
        assert_eq!(receipt.topic(&cfg), result_topic(&echoed, &cfg));
        assert!(ledger.get(&echoed).unwrap().is_some());
    }
}

#[test]
fn safe_echo_sanitises_and_canonicalises() {
    assert_eq!(safe_echo_job_id(&json!(UUID4)), UUID4);
    assert_eq!(
        safe_echo_job_id(&json!("3F8B6D2A-9C4E-4B1A-8F2D-1E2C3B4A5D6E")),
        UUID4
    );
    assert_eq!(safe_echo_job_id(&json!("A/B+C#D")), "a_b_c_d");
    assert_eq!(safe_echo_job_id(&json!("../../x?#")), "x__");
    assert_eq!(safe_echo_job_id(&json!("___")), "");
    assert_eq!(safe_echo_job_id(&json!(42)), "");
    assert_eq!(safe_echo_job_id(&Value::Null), "");
    let long = safe_echo_job_id(&json!("a".repeat(4096)));
    assert_eq!(long.len(), 64);
}

#[test]
fn empty_or_sanitised_ids_still_route_the_refusal() {
    let (_root, cfg, ledger) = setup("safe-echo-route");
    for bad_id in [json!(42), json!("?/?#"), json!(""), json!("a/b")] {
        let mut doc = job_doc(UUID4, "proj");
        doc["job_id"] = bad_id.clone();
        doc["v"] = json!(2);
        let action = decide(&cfg, &ledger, &doc);
        let (job_id, reason, receipt, row_durable) = refused(&action);
        assert_eq!(reason, "bad_version");
        if job_id.is_empty() {
            assert!(!row_durable);
            assert_eq!(receipt.topic(&cfg), "coder/results/invalid");
        } else {
            assert!(row_durable);
            assert_eq!(receipt.topic(&cfg), result_topic(job_id, &cfg));
        }
    }
}
