//! Intake cases, following `/work/repo/tests/intake.test.ts` one by one.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

use pi_mqtt_bridge::config::Config;
use pi_mqtt_bridge::intake::{admit, Action};
use pi_mqtt_bridge::ledger::Ledger;
use pi_mqtt_bridge::validate::{canonical_uuid4, valid_project, Job};

const UUID4: &str = "3f8b6d2a-9c4e-4b1a-8f2d-1e2c3b4a5d6e";

/// A unique directory under the system temp dir; removed when the test ends.
struct TempRoot(PathBuf);

impl TempRoot {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "pi-bridge-test-{}-{tag}-{nanos}-{}",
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
        "timeout_s": 60,
        "max_cost_usd": 1.0,
        "tools": "read,bash"
    })
}

fn admit_doc(cfg: &Config, ledger: &Ledger, doc: &Value) -> Action {
    let payload = serde_json::to_vec(doc).expect("serialise job");
    admit(&payload, false, cfg, ledger)
}

fn admit_bytes(cfg: &Config, ledger: &Ledger, payload: &[u8]) -> Action {
    admit(payload, false, cfg, ledger)
}

fn reply(action: &Action) -> Option<Value> {
    match action {
        Action::Reply(outbound) => serde_json::from_str(&outbound.payload).ok(),
        _ => None,
    }
}

fn reason_code(action: &Action) -> Option<String> {
    reply(action).and_then(|value| {
        value
            .get("reason")
            .and_then(Value::as_str)
            .map(str::to_string)
    })
}

fn expect_run(action: Action) -> Job {
    match action {
        Action::Run { job, .. } => *job,
        other => panic!("expected a run, got {other:?}"),
    }
}

fn expect_reason(action: Action, expected: &str) {
    assert_eq!(
        reason_code(&action).as_deref(),
        Some(expected),
        "action was {action:?}"
    );
}

// -- bad_json ---------------------------------------------------------------

#[test]
fn bad_json() {
    let (_root, cfg, ledger) = setup("bad-json");
    let action = admit_bytes(&cfg, &ledger, b"{not json");
    expect_reason(action, "bad_json");
}

#[test]
fn bad_json_array() {
    let (_root, cfg, ledger) = setup("bad-json-array");
    let action = admit_bytes(&cfg, &ledger, b"[1,2,3]");
    expect_reason(action, "bad_json");
}

#[test]
fn bad_json_is_not_utf8() {
    let (_root, cfg, ledger) = setup("bad-json-utf8");
    let action = admit_bytes(&cfg, &ledger, &[0xff, 0xfe, 0x00]);
    expect_reason(action, "bad_json");
}

#[test]
fn bad_json_goes_to_invalid_topic() {
    let (_root, cfg, ledger) = setup("bad-json-topic");
    let action = admit_bytes(&cfg, &ledger, b"{not json");
    match action {
        Action::Reply(outbound) => {
            assert_eq!(outbound.topic, "pi/results/invalid");
            assert!(outbound.retain);
        }
        other => panic!("expected a reply, got {other:?}"),
    }
}

// -- bad_version ------------------------------------------------------------

#[test]
fn bad_version() {
    let (_root, cfg, ledger) = setup("bad-version");
    let mut doc = job_doc(UUID4, "proj");
    doc["v"] = json!(2);
    let action = admit_doc(&cfg, &ledger, &doc);
    expect_reason(action, "bad_version");
}

#[test]
fn version_is_checked_before_job_id() {
    let (_root, cfg, ledger) = setup("version-first");
    let mut doc = job_doc("not-a-uuid", "proj");
    doc["v"] = json!(2);
    let action = admit_doc(&cfg, &ledger, &doc);
    expect_reason(action, "bad_version");
}

// -- bad_job_id -------------------------------------------------------------

#[test]
fn bad_job_id() {
    let (_root, cfg, ledger) = setup("bad-job-id");
    let doc = job_doc("not-a-uuid", "proj");
    let action = admit_doc(&cfg, &ledger, &doc);
    expect_reason(action, "bad_job_id");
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
        let job = expect_run(admit_doc(&cfg, &ledger, &doc));
        assert_eq!(job.job_id, UUID4, "spelling {spelling}");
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
    let action = admit_doc(&cfg, &ledger, &doc);
    expect_reason(action, "bad_project");
}

#[test]
fn nested_project_is_accepted() {
    let (root, cfg, ledger) = setup("project-nested");
    let nested = root.make_dir("kanban/workspaces/t_probe1");
    let doc = job_doc(UUID4, "kanban/workspaces/t_probe1");
    let job = expect_run(admit_doc(&cfg, &ledger, &doc));
    assert_eq!(job.project_dir, nested.canonicalize().unwrap());
}

#[test]
fn nested_project_escape_is_refused() {
    let (_root, cfg, _ledger) = setup("project-nested-escape");
    for name in ["kanban/../..", "kanban/workspaces/../../etc", "/etc/passwd"] {
        let ledger = Ledger::open_in_memory().unwrap();
        let doc = job_doc(UUID4, name);
        let action = admit_doc(&cfg, &ledger, &doc);
        expect_reason(action, "bad_project");
    }
}

#[test]
fn bad_project_traversal() {
    let (_root, cfg, ledger) = setup("project-traversal");
    let doc = job_doc(UUID4, "../proj");
    let action = admit_doc(&cfg, &ledger, &doc);
    expect_reason(action, "bad_project");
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
    let action = admit_doc(&cfg, &ledger, &doc);
    expect_reason(action, "bad_task");
}

#[test]
fn bad_task_escape() {
    let (_root, cfg, ledger) = setup("task-escape");
    let mut doc = job_doc(UUID4, "proj");
    doc["task"] = json!("@../../etc/passwd");
    let action = admit_doc(&cfg, &ledger, &doc);
    expect_reason(action, "bad_task");
}

#[test]
fn bad_task_empty_rel() {
    let (_root, cfg, ledger) = setup("task-empty-rel");
    let mut doc = job_doc(UUID4, "proj");
    doc["task"] = json!("@");
    let action = admit_doc(&cfg, &ledger, &doc);
    expect_reason(action, "bad_task");
}

#[test]
fn task_rel_inside_project_is_accepted() {
    let (root, cfg, ledger) = setup("task-inside");
    let mut doc = job_doc(UUID4, "proj");
    doc["task"] = json!("@notes/task.md");
    let job = expect_run(admit_doc(&cfg, &ledger, &doc));
    let task_path = job.task_path.expect("task_path is set for @rel");
    assert!(task_path.starts_with(root.path().join("proj").canonicalize().unwrap()));
}

// -- bad_timeout ------------------------------------------------------------

#[test]
fn bad_timeout() {
    let (_root, cfg, _ledger) = setup("timeout");
    for value in [json!(0), json!(1801), json!(1.5), json!("60")] {
        let ledger = Ledger::open_in_memory().unwrap();
        let mut doc = job_doc(UUID4, "proj");
        doc["timeout_s"] = value;
        let action = admit_doc(&cfg, &ledger, &doc);
        expect_reason(action, "bad_timeout");
    }
}

#[test]
fn timeout_bounds_are_inclusive() {
    let (_root, cfg, _ledger) = setup("timeout-bounds");
    for value in [json!(1), json!(1800)] {
        let ledger = Ledger::open_in_memory().unwrap();
        let mut doc = job_doc(UUID4, "proj");
        doc["timeout_s"] = value.clone();
        let job = expect_run(admit_doc(&cfg, &ledger, &doc));
        assert_eq!(job.timeout_s, value.as_u64().unwrap());
    }
}

// -- bad_cost ---------------------------------------------------------------

#[test]
fn bad_cost_missing() {
    let (_root, cfg, ledger) = setup("cost-missing");
    let mut doc = job_doc(UUID4, "proj");
    doc.as_object_mut().unwrap().remove("max_cost_usd");
    let action = admit_doc(&cfg, &ledger, &doc);
    expect_reason(action, "bad_cost");
}

#[test]
fn bad_cost_negative() {
    let (_root, cfg, ledger) = setup("cost-negative");
    let mut doc = job_doc(UUID4, "proj");
    doc["max_cost_usd"] = json!(-1);
    let action = admit_doc(&cfg, &ledger, &doc);
    expect_reason(action, "bad_cost");
}

#[test]
fn bad_cost_over_cap() {
    let (_root, cfg, ledger) = setup("cost-over");
    let mut doc = job_doc(UUID4, "proj");
    doc["max_cost_usd"] = json!(11.0);
    let action = admit_doc(&cfg, &ledger, &doc);
    expect_reason(action, "bad_cost");
}

// -- bad_tools --------------------------------------------------------------

#[test]
fn bad_tools() {
    let (_root, cfg, ledger) = setup("tools-bad");
    let mut doc = job_doc(UUID4, "proj");
    doc["tools"] = json!("read,edit");
    let action = admit_doc(&cfg, &ledger, &doc);
    expect_reason(action, "bad_tools");
}

#[test]
fn bad_tools_type() {
    let (_root, cfg, ledger) = setup("tools-type");
    let mut doc = job_doc(UUID4, "proj");
    doc["tools"] = json!(5);
    let action = admit_doc(&cfg, &ledger, &doc);
    expect_reason(action, "bad_tools");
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
        let job = expect_run(admit_doc(&cfg, &ledger, &doc));
        assert_eq!(job.tools, "read,bash");
    }
}

#[test]
fn explicit_tools_are_kept() {
    let (_root, cfg, ledger) = setup("tools-keep");
    let mut doc = job_doc(UUID4, "proj");
    doc["tools"] = json!(" read ");
    let job = expect_run(admit_doc(&cfg, &ledger, &doc));
    assert_eq!(job.tools, "read");
}

// -- unauthorized -----------------------------------------------------------

#[test]
fn unauthorized() {
    let (_root, mut cfg, _ledger) = setup("token-wrong");
    cfg.bridge_token = Some("s3cret".to_string());

    let ledger = Ledger::open_in_memory().unwrap();
    let mut doc = job_doc(UUID4, "proj");
    doc["token"] = json!("wrong");
    expect_reason(admit_doc(&cfg, &ledger, &doc), "unauthorized");

    let ledger = Ledger::open_in_memory().unwrap();
    let doc = job_doc(UUID4, "proj");
    expect_reason(admit_doc(&cfg, &ledger, &doc), "unauthorized");
}

#[test]
fn authorized() {
    let (_root, mut cfg, ledger) = setup("token-right");
    cfg.bridge_token = Some("s3cret".to_string());
    let mut doc = job_doc(UUID4, "proj");
    doc["token"] = json!("s3cret");
    let job = expect_run(admit_doc(&cfg, &ledger, &doc));
    assert_eq!(job.job_id, UUID4);
}

// -- ordering and ledger dedupe --------------------------------------------

#[test]
fn project_is_checked_before_task() {
    let (_root, cfg, ledger) = setup("order-project-task");
    let mut doc = job_doc(UUID4, "absent");
    doc["task"] = json!("   ");
    let action = admit_doc(&cfg, &ledger, &doc);
    expect_reason(action, "bad_project");
}

#[test]
fn retained_job_is_ignored() {
    let (_root, cfg, ledger) = setup("retained");
    let doc = job_doc(UUID4, "proj");
    let payload = serde_json::to_vec(&doc).unwrap();
    let action = admit(&payload, true, &cfg, &ledger);
    assert!(matches!(action, Action::Ignore));
}

#[test]
fn redelivery_during_a_live_run_is_answered_from_the_row() {
    let (_root, cfg, ledger) = setup("redelivery-running");
    let doc = job_doc(UUID4, "proj");

    let first = admit_doc(&cfg, &ledger, &doc);
    assert!(matches!(first, Action::Run { .. }));

    let second = admit_doc(&cfg, &ledger, &doc);
    let replay_payload = match second {
        Action::Reply(outbound) => {
            assert_eq!(outbound.topic, format!("pi/results/{}", UUID4));
            let receipt: Value = serde_json::from_str(&outbound.payload).unwrap();
            assert_eq!(receipt["state"], "claimed");
            assert_eq!(receipt["job_id"], UUID4);
            outbound.payload
        }
        other => panic!("expected a replay, got {other:?}"),
    };

    let row = ledger.get(UUID4).unwrap().expect("row exists");
    assert_eq!(row.state, "running");
    assert_eq!(row.receipt.as_deref(), Some(replay_payload.as_str()));
}

#[test]
fn redelivery_after_finish_replays_the_terminal_receipt() {
    let (_root, cfg, ledger) = setup("redelivery-finished");
    let doc = job_doc(UUID4, "proj");
    assert!(matches!(admit_doc(&cfg, &ledger, &doc), Action::Run { .. }));

    let terminal = json!({
        "v": 1,
        "job_id": UUID4,
        "state": "ok",
        "reason": null,
        "exit": 0,
        "message": "completed"
    });
    let stored = serde_json::to_string(&terminal).unwrap();
    ledger
        .finish(UUID4, "ok", None, 0, &stored)
        .expect("finish row");

    match admit_doc(&cfg, &ledger, &doc) {
        Action::Reply(outbound) => assert_eq!(outbound.payload, stored),
        other => panic!("expected a replay, got {other:?}"),
    }
    let row = ledger.get(UUID4).unwrap().unwrap();
    assert_eq!(row.state, "ok");
    assert_eq!(row.receipt.as_deref(), Some(stored.as_str()));
}
