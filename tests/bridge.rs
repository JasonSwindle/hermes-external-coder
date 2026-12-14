#![cfg(unix)]
//! End-to-end tests for the daemon consume loop. No broker and no real engine:
//! the `StubClient` supplies inbound job-topic messages, a temporary shell stub
//! stands in for `PI_RUN`, and the ledger is an isolated in-memory database.
//!
//! Every test drives `Bridge::serve`; nothing reaches into `handle_message`
//! directly. Ordering is asserted through the ack probe and the stub's event log
//! because `Ledger::sync()` is a no-op for `:memory:`.

use std::collections::BTreeMap;
use std::fs;
use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use pi_mqtt_bridge::bridge::{Bridge, Live};
use pi_mqtt_bridge::client::{Client, Message};
use pi_mqtt_bridge::config::Config;
use pi_mqtt_bridge::ledger::{now_seconds, JobRow, Ledger};
use pi_mqtt_bridge::logging::{Level, Logger};
use pi_mqtt_bridge::stub::StubClient;
use pi_mqtt_bridge::supervisor;
use serde_json::{json, Value};

const WAIT: Duration = Duration::from_secs(10);
const DEFAULT_HEARTBEAT_TOPIC: &str = "coder/worker/status";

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
        fs::create_dir_all(&path).expect("create temp root");
        Self(path)
    }

    fn join(&self, relative: &str) -> PathBuf {
        self.0.join(relative)
    }

    fn make_dir(&self, relative: &str) -> PathBuf {
        let path = self.join(relative);
        fs::create_dir_all(&path).expect("create fixture dir");
        path
    }

    fn write(&self, relative: &str, contents: &str) -> PathBuf {
        let path = self.join(relative);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("create parent");
        }
        fs::write(&path, contents).expect("write fixture");
        path
    }

    /// Write an executable `#!/bin/sh` stub and return its path.
    fn script(&self, relative: &str, body: &str) -> PathBuf {
        let path = self.write(relative, &format!("#!/bin/sh\n{body}\n"));
        let mut permissions = fs::metadata(&path).expect("stat script").permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&path, permissions).expect("chmod script");
        path
    }
}

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn config(root: &TempRoot, pi_run: &Path) -> Config {
    config_with(root, pi_run, &[])
}

fn config_with(root: &TempRoot, pi_run: &Path, overrides: &[(&str, &str)]) -> Config {
    let mut env = BTreeMap::new();
    env.insert("MQTT_HOST".to_string(), "127.0.0.1".to_string());
    env.insert("MQTT_PORT".to_string(), "1883".to_string());
    env.insert(
        "PI_RUN".to_string(),
        pi_run.to_string_lossy().into_owned(),
    );
    env.insert(
        "WORK_ROOT".to_string(),
        root.join("work").to_string_lossy().into_owned(),
    );
    env.insert(
        "STATE_DIR".to_string(),
        root.join("state").to_string_lossy().into_owned(),
    );
    env.insert("ALLOWED_TOOLS".to_string(), "read,bash".to_string());
    env.insert("DAILY_BUDGET_USD".to_string(), "20".to_string());
    for (name, value) in overrides {
        env.insert((*name).to_string(), (*value).to_string());
    }
    Config::from_lookup(None, None, |name| env.get(name).cloned()).expect("test config")
}

/// Canonical UUIDv4-shaped identifier without pulling in the `uuid` crate's
/// disabled `v4` feature: the version and variant nibbles are fixed while an
/// atomic counter keeps every value unique within the test process.
fn unique_job_id() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "00000000-0000-4000-8000-{:012x}",
        NEXT.fetch_add(1, Ordering::SeqCst)
    )
}

fn job_payload(job_id: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "v": 1,
        "job_id": job_id,
        "project": "proj",
        "task": "do it",
        "timeout_s": 30,
        "max_cost_usd": 0.1,
        "tools": "read",
    }))
    .expect("serialise job")
}

fn bridge(cfg: Config, ledger: Arc<Mutex<Ledger>>, stub: &StubClient) -> Arc<Bridge> {
    let client: Arc<dyn Client> = Arc::new(stub.clone());
    Arc::new(Bridge::new(Arc::new(cfg), ledger, client))
}

fn serve(bridge: &Arc<Bridge>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(bridge.clone().serve(Duration::from_millis(20)))
}

fn with_ledger<T>(ledger: &Mutex<Ledger>, inspect: impl FnOnce(&Ledger) -> T) -> T {
    let guard = ledger
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    inspect(&guard)
}

async fn wait_for(mut condition: impl FnMut() -> bool, what: &str) {
    let deadline = Instant::now() + WAIT;
    while !condition() {
        if Instant::now() >= deadline {
            panic!("timed out waiting for {what}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn publishes(stub: &StubClient) -> Vec<Value> {
    stub.events()
        .into_iter()
        .filter(|event| event["kind"] == "publish")
        .collect()
}

fn publish_payload(event: &Value) -> Value {
    let text = event["payload"].as_str().expect("publish payload is text");
    serde_json::from_str(text).expect("publish payload is JSON")
}

fn payload_state(event: &Value) -> Option<String> {
    publish_payload(event)
        .get("state")
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn spawns(path: &Path) -> usize {
    fs::read_to_string(path)
        .map(|text| text.lines().filter(|line| !line.trim().is_empty()).count())
        .unwrap_or(0)
}

// 1
#[tokio::test]
async fn ack_waits_for_the_durable_row() {
    let root = TempRoot::new("ack-row");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let cfg = config(&root, &pi_run);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let job_id = unique_job_id();
    let stub = StubClient::from_job(job_payload(&job_id));

    let captured: Arc<Mutex<Option<JobRow>>> = Arc::new(Mutex::new(None));
    {
        let ledger = Arc::clone(&ledger);
        let captured = Arc::clone(&captured);
        let job_id = job_id.clone();
        stub.set_on_ack(move |_message| {
            let row = with_ledger(&ledger, |ledger| {
                ledger.get(&job_id).expect("read row at ack time")
            });
            *captured.lock().expect("capture lock") = Some(row.expect("row exists at ack time"));
        });
    }

    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);
    assert!(stub.wait_terminal_for(WAIT).await, "terminal receipt");
    server.abort();

    let row = captured
        .lock()
        .expect("capture lock")
        .clone()
        .expect("captured row");
    assert_eq!(row.state, "running", "row is claimed before the ack");

    let events = stub.events();
    let first_ack = events
        .iter()
        .position(|event| event["kind"] == "ack")
        .expect("an ack event");
    let first_publish = events
        .iter()
        .position(|event| event["kind"] == "publish")
        .expect("a publish event");
    assert!(
        first_ack < first_publish,
        "first ack ({first_ack}) must precede first publish ({first_publish}): {events:?}"
    );
}

// 2
#[tokio::test]
async fn rejection_writes_its_row_before_ack_and_never_executes() {
    let root = TempRoot::new("refusal-row");
    root.make_dir("work/proj");
    root.make_dir("state");
    let sentinel = root.join("sentinel");
    let pi_run = root.script(
        "pi-run.sh",
        &format!("touch {}\nexit 0", sentinel.display()),
    );
    let cfg = config(&root, &pi_run);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let job_id = unique_job_id();
    let payload = serde_json::to_vec(&json!({
        "v": 1,
        "job_id": job_id.clone(),
        "project": "proj",
        "task": "do it",
        "timeout_s": 0,
        "max_cost_usd": 0.1,
        "tools": "read",
    }))
    .expect("serialise job");
    let stub = StubClient::from_job(payload);

    let captured: Arc<Mutex<Option<JobRow>>> = Arc::new(Mutex::new(None));
    {
        let ledger = Arc::clone(&ledger);
        let captured = Arc::clone(&captured);
        let job_id = job_id.clone();
        stub.set_on_ack(move |_message| {
            let row = with_ledger(&ledger, |ledger| {
                ledger.get(&job_id).expect("read refusal row at ack time")
            });
            *captured.lock().expect("capture lock") = Some(row.expect("refusal row at ack time"));
        });
    }

    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);
    assert!(stub.wait_terminal_for(WAIT).await, "error receipt");
    server.abort();

    let row = captured
        .lock()
        .expect("capture lock")
        .clone()
        .expect("captured row");
    assert_eq!(row.state, "error");
    assert_eq!(row.reason.as_deref(), Some("bad_timeout"));

    assert_eq!(stub.publish_count(), 1, "one refusal publish");
    let events = publishes(&stub);
    assert_eq!(events.len(), 1);
    let result_topic = format!("coder/results/{job_id}");
    assert_eq!(events[0]["topic"].as_str(), Some(result_topic.as_str()));
    assert_eq!(events[0]["retain"].as_bool(), Some(true));
    let receipt = publish_payload(&events[0]);
    assert_eq!(receipt["state"], "error");
    assert_eq!(receipt["reason"], "bad_timeout");
    assert!(!sentinel.exists(), "pi-run must never be spawned for a refusal");
}

// 3
#[tokio::test]
async fn retained_job_is_acked_and_never_published_or_run() {
    let root = TempRoot::new("retained");
    root.make_dir("work/proj");
    root.make_dir("state");
    let sentinel = root.join("sentinel");
    let pi_run = root.script(
        "pi-run.sh",
        &format!("touch {}\nexit 0", sentinel.display()),
    );
    let cfg = config(&root, &pi_run);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let job_id = unique_job_id();
    let stub = StubClient::deliver_retained(job_payload(&job_id));

    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);
    wait_for(|| stub.ack_count() == 1, "the retained message ack").await;
    // Give any (wrong) publish or spawn a chance to show up.
    tokio::time::sleep(Duration::from_millis(100)).await;
    server.abort();

    assert_eq!(stub.ack_count(), 1, "retained messages are still acked");
    assert_eq!(stub.publish_count(), 0, "retained jobs are never answered");
    assert!(
        with_ledger(&ledger, |ledger| ledger.get(&job_id).expect("read row")).is_none(),
        "retained jobs must not write a row"
    );
    assert!(!sentinel.exists(), "retained jobs must not run");
}

// 4
#[tokio::test]
async fn duplicate_while_running_is_answered_from_the_row() {
    let root = TempRoot::new("duplicate-running");
    root.make_dir("work/proj");
    root.make_dir("state");
    let spawn_count = root.join("spawns");
    let pi_run = root.script(
        "pi-run.sh",
        &format!("printf 'spawn\\n' >> {}\nsleep 0.5\nexit 0", spawn_count.display()),
    );
    let cfg = config(&root, &pi_run);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let job_id = unique_job_id();
    let payload = job_payload(&job_id);
    let stub = StubClient::from_job(payload.clone());
    stub.push_message(payload);

    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);
    assert!(stub.wait_terminal_for(WAIT).await, "terminal receipt");
    server.abort();

    let events = publishes(&stub);
    let claimed = events
        .iter()
        .filter(|event| payload_state(event).as_deref() == Some("claimed"))
        .count();
    let terminal_ok = events
        .iter()
        .filter(|event| payload_state(event).as_deref() == Some("ok"))
        .count();
    assert_eq!(claimed, 2, "both copies get a claimed receipt: {events:?}");
    assert_eq!(terminal_ok, 1, "exactly one terminal ok: {events:?}");
    assert_eq!(spawns(&spawn_count), 1, "the duplicate must not spawn again");

    let row = with_ledger(&ledger, |ledger| ledger.get(&job_id).expect("read row"))
        .expect("terminal row");
    assert_eq!(row.state, "ok");
    assert_eq!(row.attempts, 1, "one claim, one attempt");
}

// 5
#[tokio::test]
async fn duplicate_after_completion_replays_stored_receipt() {
    let root = TempRoot::new("duplicate-done");
    root.make_dir("work/proj");
    root.make_dir("state");
    let spawn_count = root.join("spawns");
    let pi_run = root.script(
        "pi-run.sh",
        &format!("printf 'spawn\\n' >> {}\nexit 0", spawn_count.display()),
    );
    let cfg = config(&root, &pi_run);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let job_id = unique_job_id();
    let payload = job_payload(&job_id);
    let stub = StubClient::from_job(payload.clone());

    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);
    assert!(stub.wait_terminal_for(WAIT).await, "terminal receipt");
    let terminal_count = stub.publish_count();
    let stored = with_ledger(&ledger, |ledger| {
        ledger.get(&job_id).expect("read row")
    })
    .expect("terminal row")
    .receipt
    .expect("stored terminal receipt");

    stub.push_message(payload);
    wait_for(
        || stub.publish_count() > terminal_count,
        "the redelivered job to be replayed",
    )
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    server.abort();

    let events = publishes(&stub);
    let last = events.last().expect("at least one publish");
    assert_eq!(
        last["payload"].as_str(),
        Some(stored.as_str()),
        "the replay is the stored terminal receipt byte-for-byte"
    );
    assert_eq!(spawns(&spawn_count), 1, "the engine must not run twice");
}

// 6
#[tokio::test]
async fn receipt_is_retained_on_the_result_topic() {
    let root = TempRoot::new("receipt-topic");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let cfg = config(&root, &pi_run);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let job_id = unique_job_id();
    let stub = StubClient::from_job(job_payload(&job_id));

    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);
    assert!(stub.wait_terminal_for(WAIT).await, "terminal receipt");
    server.abort();

    let events = publishes(&stub);
    assert!(!events.is_empty(), "at least the claimed and terminal receipts");
    let result_topic = format!("coder/results/{job_id}");
    for event in &events {
        assert_eq!(event["kind"], "publish");
        assert_eq!(event["topic"], result_topic.as_str());
        assert_eq!(
            event["retain"].as_bool(),
            Some(true),
            "every receipt is retained: {event}"
        );
    }

    let terminal = events
        .iter()
        .map(publish_payload)
        .find(|receipt| receipt["state"] == "ok")
        .expect("terminal ok receipt");
    assert_eq!(terminal["v"].as_u64(), Some(1));
    assert_eq!(terminal["job_id"], job_id.as_str());
    assert_eq!(terminal["state"], "ok");
    assert!(terminal.get("reason").is_some(), "reason key is present");
    assert_eq!(terminal["exit"].as_i64(), Some(0));
    assert_eq!(terminal["attempt"].as_i64(), Some(1));
}

// 7
#[tokio::test]
async fn first_message_claims_then_finishes_ok() {
    let root = TempRoot::new("first-ok");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let cfg = config(&root, &pi_run);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let job_id = unique_job_id();
    let stub = StubClient::from_job(job_payload(&job_id));

    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);
    assert!(stub.wait_terminal_for(WAIT).await, "terminal receipt");
    server.abort();

    let events = publishes(&stub);
    let claimed = events
        .iter()
        .filter(|event| payload_state(event).as_deref() == Some("claimed"))
        .count();
    let terminal_ok = events
        .iter()
        .filter(|event| payload_state(event).as_deref() == Some("ok"))
        .count();
    assert_eq!(claimed, 1, "exactly one claimed publish: {events:?}");
    assert_eq!(terminal_ok, 1, "exactly one terminal ok: {events:?}");
}

// 8
#[tokio::test]
async fn serve_starts_the_consumer_before_any_publish() {
    let root = TempRoot::new("consumer-first");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let cfg = config(&root, &pi_run);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let job_id = unique_job_id();
    let stub = StubClient::from_job(job_payload(&job_id));

    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);
    assert!(stub.wait_terminal_for(WAIT).await, "terminal receipt");
    server.abort();

    // The stub refuses every publish until `next_message` has been entered, so a
    // pump that parks before polling would fail to record the claimed receipt and
    // could never reach the terminal one.
    assert!(
        stub.publish_count() >= 2,
        "consumer started before publishing: {} publishes",
        stub.publish_count()
    );
    let events = publishes(&stub);
    assert!(
        events
            .iter()
            .any(|event| payload_state(event).as_deref() == Some("ok")),
        "the job still reaches terminal ok: {events:?}"
    );
}

// 9
#[tokio::test]
async fn bridge_binary_stub_smoke_ends_with_one_terminal_receipt() {
    let root = TempRoot::new("binary-smoke");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let job_id = unique_job_id();
    let payload = job_payload(&job_id);
    let job_path = root.write(
        "job.json",
        std::str::from_utf8(&payload).expect("job payload is UTF-8"),
    );
    let events_path = root.join("events.jsonl");

    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_external-coder"))
        .arg("bridge")
        .env("BRIDGE_CLIENT", "stub")
        .env("BRIDGE_STUB_JOB", &job_path)
        .env("BRIDGE_STUB_EVENTS", &events_path)
        .env("MQTT_HOST", "127.0.0.1")
        .env("MQTT_PORT", "1883")
        .env("WORK_ROOT", root.join("work"))
        .env("STATE_DIR", root.join("state"))
        .env("PI_RUN", &pi_run)
        .env("ALLOWED_TOOLS", "read,bash")
        .env_remove("TOPIC_NS")
        .env_remove("JOB_TOPIC")
        .env_remove("RESULT_PREFIX")
        .env_remove("INVALID_RESULT_TOPIC")
        .env_remove("HEARTBEAT_TOPIC")
        .env_remove("LOG_LEVEL")
        .env_remove("LOG_FORMAT")
        .env_remove("SWEEP")
        .env_remove("REQUIRE_TOKEN")
        .env_remove("TOKEN")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn external-coder bridge");

    let status = match tokio::time::timeout(Duration::from_secs(20), child.wait()).await {
        Ok(result) => result.expect("wait for the bridge binary"),
        Err(_) => {
            let _ = child.kill().await;
            panic!("bridge smoke run did not finish within 20s");
        }
    };
    assert!(status.success(), "bridge exited with {status}");

    let text = fs::read_to_string(&events_path).expect("events file");
    let events: Vec<Value> = text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("event is JSON"))
        .collect();

    let result_topic = format!("coder/results/{job_id}");
    let terminal: Vec<&Value> = events
        .iter()
        .filter(|event| {
            event["kind"] == "publish"
                && event["topic"] == result_topic.as_str()
                && publish_payload(event)["state"] == "ok"
        })
        .collect();
    assert_eq!(
        terminal.len(),
        1,
        "exactly one terminal ok publish for {result_topic}: {events:?}"
    );
    let terminal_index = events
        .iter()
        .position(|event| {
            event["kind"] == "publish"
                && event["topic"] == result_topic.as_str()
                && publish_payload(event)["state"] == "ok"
        })
        .expect("terminal publish index");
    assert!(
        events[..terminal_index]
            .iter()
            .any(|event| event["kind"] == "ack"),
        "an ack must precede the terminal publish: {events:?}"
    );
}

#[tokio::test]
async fn claimed_and_receipt_go_through_the_logger() {
    let root = TempRoot::new("json-actions");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let job_id = unique_job_id();
    let payload = job_payload(&job_id);
    let job_path = root.write(
        "job.json",
        std::str::from_utf8(&payload).expect("job payload is UTF-8"),
    );
    let events_path = root.join("events.jsonl");
    let stdout_path = root.join("stdout.log");
    let stderr_path = root.join("stderr.log");
    let stdout = fs::File::create(&stdout_path).expect("stdout log");
    let stderr = fs::File::create(&stderr_path).expect("stderr log");

    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_external-coder"))
        .arg("bridge")
        .arg("--log-format")
        .arg("json")
        .env("BRIDGE_CLIENT", "stub")
        .env("BRIDGE_STUB_JOB", &job_path)
        .env("BRIDGE_STUB_EVENTS", &events_path)
        .env("MQTT_HOST", "127.0.0.1")
        .env("MQTT_PORT", "1883")
        .env("WORK_ROOT", root.join("work"))
        .env("STATE_DIR", root.join("state"))
        .env("PI_RUN", &pi_run)
        .env("ALLOWED_TOOLS", "read,bash")
        .env_remove("TOPIC_NS")
        .env_remove("JOB_TOPIC")
        .env_remove("RESULT_PREFIX")
        .env_remove("INVALID_RESULT_TOPIC")
        .env_remove("HEARTBEAT_TOPIC")
        .env_remove("LOG_LEVEL")
        .env_remove("LOG_FORMAT")
        .env_remove("SWEEP")
        .env_remove("REQUIRE_TOKEN")
        .env_remove("TOKEN")
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .kill_on_drop(true)
        .spawn()
        .expect("spawn external-coder bridge");

    let status = match tokio::time::timeout(Duration::from_secs(20), child.wait()).await {
        Ok(result) => result.expect("wait for the bridge binary"),
        Err(_) => {
            let _ = child.kill().await;
            panic!("json logging run did not finish within 20s");
        }
    };
    assert!(status.success(), "bridge exited with {status}");

    let json_lines = |path: &Path| -> Vec<Value> {
        fs::read_to_string(path)
            .expect("read log")
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                let value: Value = serde_json::from_str(line)
                    .unwrap_or_else(|error| panic!("plain log line {line:?}: {error}"));
                assert!(value.is_object(), "log line is not an object: {line}");
                value
            })
            .collect()
    };

    // Both streams are container log output, so every line must be one object.
    let stdout_lines = json_lines(&stdout_path);
    let _stderr_lines = json_lines(&stderr_path);

    let claimed = stdout_lines
        .iter()
        .find(|line| line["event"] == "claimed")
        .expect("a claimed action line");
    assert_eq!(claimed["job"], job_id);
    assert_eq!(claimed["attempt"], 1);

    let receipt = stdout_lines
        .iter()
        .find(|line| line["event"] == "receipt:ok")
        .expect("a receipt action line");
    assert_eq!(receipt["job"], job_id);
    assert!(receipt["reason"].is_null(), "reason is null: {receipt}");

    // The job outcomes themselves are unchanged by routing through the logger.
    let text = fs::read_to_string(&events_path).expect("events file");
    let events: Vec<Value> = text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("event is JSON"))
        .collect();
    let result_topic = format!("coder/results/{job_id}");
    assert!(
        events.iter().any(|event| {
            event["kind"] == "publish"
                && event["topic"] == result_topic.as_str()
                && publish_payload(event)["state"] == "ok"
        }),
        "the stub still publishes terminal ok: {events:?}"
    );
}

// ---------------------------------------------------------------------------
// Supervision, leases, budget and signals
// ---------------------------------------------------------------------------

fn job_payload_with(job_id: &str, task: &str, timeout_s: u64, max_cost_usd: f64) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "v": 1,
        "job_id": job_id,
        "project": "proj",
        "task": task,
        "timeout_s": timeout_s,
        "max_cost_usd": max_cost_usd,
        "tools": "read",
    }))
    .expect("serialise job")
}

fn job_document(job_id: &str, task: &str, timeout_s: u64, max_cost_usd: f64) -> Value {
    json!({
        "v": 1,
        "job_id": job_id,
        "project": "proj",
        "task": task,
        "tools": "read",
        "timeout_s": timeout_s,
        "max_cost_usd": max_cost_usd,
        "task_path": "",
    })
}

/// Insert a queued row and claim it repeatedly until it is running with `attempts`.
fn seed_running(ledger: &Ledger, job: &Value, workdir: &str, now: f64, attempts: i64) {
    let job_id = job["job_id"].as_str().expect("job id");
    ledger
        .insert_queued(job_id, job, workdir, Some(now - 200.0))
        .expect("insert queued");
    for index in 0..attempts.max(1) {
        if index > 0 {
            ledger.requeue(job_id).expect("requeue seed row");
        }
        let _ = ledger
            .claim(job_id, now - 1.0, Some(now), None)
            .expect("claim seed row");
    }
}

fn row_receipt(row: &JobRow) -> Value {
    let text = row.receipt.as_deref().expect("row has a receipt");
    serde_json::from_str(text).expect("receipt is JSON")
}

fn termination_kinds(bridge: &Bridge) -> Vec<String> {
    bridge
        .terminations
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .iter()
        .map(|termination| termination.kind.clone())
        .collect()
}

fn heartbeat_publishes(stub: &StubClient) -> Vec<Value> {
    stub.events()
        .into_iter()
        .filter(|event| {
            event["kind"] == "publish"
                && event["topic"].as_str() == Some(DEFAULT_HEARTBEAT_TOPIC)
        })
        .collect()
}

// Bullet 2: `sweep` refuses a pid-1 root unless this process is the container init.
#[tokio::test]
async fn sweep_refuses_a_pid1_root_unless_this_is_pid1() {
    let root = TempRoot::new("sweep-pid1");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let cfg = config(&root, &pi_run);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let stub = StubClient::from_job(job_payload(&unique_job_id()));
    let bridge = bridge(cfg, ledger, &stub);

    if std::process::id() != 1 {
        let victims = bridge.sweep(1);
        assert!(victims.is_empty(), "a pid-1 root must be refused: {victims:?}");
        assert!(
            supervisor::pid_alive(std::process::id() as i32),
            "the refused walk must not kill this process"
        );
    }
}

// Bullet 2: an orphan under the root is SIGKILLed.
#[tokio::test]
async fn sweep_reaps_a_live_descendant() {
    let root = TempRoot::new("sweep-reap");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let cfg = config(&root, &pi_run);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let stub = StubClient::from_job(job_payload(&unique_job_id()));
    let bridge = bridge(cfg, ledger, &stub);

    let mut child = std::process::Command::new("sleep")
        .arg("60")
        .process_group(0)
        .spawn()
        .expect("spawn orphan");
    let orphan = child.id() as i32;
    bridge.set_sweep_filter(move |pid| pid == orphan);
    let victims = bridge.sweep(std::process::id() as i32);
    assert!(
        victims.contains(&orphan),
        "the orphan must be a victim: {victims:?}"
    );
    wait_for(|| !supervisor::pid_alive(orphan), "the orphan to die").await;
    let _ = child.wait();
    let _ = child.kill();
}

// Bullet 2: a worker in its own session is shielded by its live wrapper.
#[tokio::test]
async fn sweep_spares_a_live_jobs_own_session_worker() {
    let root = TempRoot::new("sweep-session");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pidfile = root.join("worker.pid");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let cfg = config(&root, &pi_run);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let stub = StubClient::from_job(job_payload(&unique_job_id()));
    let bridge = bridge(cfg, ledger, &stub);

    let mut wrapper = std::process::Command::new("sh")
        .arg("-c")
        .arg(format!(
            "setsid sleep 60 & echo $! > {}; wait",
            pidfile.display()
        ))
        .process_group(0)
        .spawn()
        .expect("spawn own-session wrapper");
    let wrapper_pid = wrapper.id() as i32;
    wait_for(
        || {
            fs::read_to_string(&pidfile)
                .map(|text| !text.trim().is_empty())
                .unwrap_or(false)
        },
        "the own-session worker pid",
    )
    .await;
    let worker: i32 = fs::read_to_string(&pidfile)
        .expect("worker pid file")
        .trim()
        .parse()
        .expect("worker pid");
    wait_for(
        || supervisor::pgid_of(worker) != supervisor::pgid_of(wrapper_pid),
        "the worker to enter its own session",
    )
    .await;
    assert_ne!(
        supervisor::pgid_of(worker),
        supervisor::pgid_of(wrapper_pid),
        "the fixture must put the worker in a group the wrapper does not name"
    );

    bridge.live.lock().unwrap().insert(
        "live-job".to_string(),
        Live {
            pid: wrapper_pid,
            pgid: supervisor::pgid_of(wrapper_pid),
            start_time: supervisor::process_start_time(wrapper_pid),
        },
    );
    bridge.set_sweep_filter(move |pid| pid == worker);
    let victims = bridge.sweep(std::process::id() as i32);
    assert!(
        victims.is_empty(),
        "the sweep killed a live job's own-session worker: {victims:?}"
    );
    assert!(supervisor::pid_alive(worker), "the worker must survive");

    supervisor::signal_group(supervisor::pgid_of(worker), libc::SIGKILL);
    supervisor::signal_pid(wrapper_pid, libc::SIGKILL);
    let _ = wrapper.wait();
    let _ = wrapper.kill();
}

// Bullet 2: the stale-lock sweep uses age against the job's own limit.
#[tokio::test]
async fn stale_lock_is_swept_and_fresh_is_kept() {
    let root = TempRoot::new("stale-lock");
    let project = root.make_dir("work/proj");
    let lock = project.join(".pi-run.lock");
    fs::create_dir(&lock).expect("create lock");
    let old = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs() as i64
        - 5000;
    let status = std::process::Command::new("touch")
        .arg("-d")
        .arg(format!("@{old}"))
        .arg(&lock)
        .status()
        .expect("touch lock");
    assert!(status.success());

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64();
    supervisor::sweep_stale_lock(&project, 900, 900.0, now);
    assert!(!lock.exists(), "an abandoned lock must be removed");

    fs::create_dir(&lock).expect("create fresh lock");
    supervisor::sweep_stale_lock(&project, 900, 900.0, now);
    assert!(lock.exists(), "a fresh lock must be left alone");
}

// Bullet 3: a deadline signals the group and records the victims.
#[tokio::test]
async fn timeout_kill_signals_the_group_and_records_victims() {
    let root = TempRoot::new("timeout-kill");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script(
        "pi-run.sh",
        r#"
mkdir -p logs
trap 'printf "{\"exit\":143,\"cost\":0,\"usage\":{\"input\":1,\"output\":2}}\n" > "logs/pi-t-$$.run.json"; exit 143' TERM
printf '{"cost":0,"usage":{"input":1,"output":2}}\n' > "logs/pi-t-$$.status.json"
sleep 60 &
echo $! > logs/child.pid
( sleep 60 & echo $! > logs/orphan.pid )
wait
exit 0
"#,
    );
    let cfg = config_with(&root, &pi_run, &[("KILL_MARGIN_S", "0.2")]);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let job_id = unique_job_id();
    let stub = StubClient::from_job(job_payload_with(&job_id, "do it", 1, 0.1));
    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);

    let logs = root.join("work/proj/logs");
    wait_for(
        || {
            fs::read_to_string(logs.join("child.pid"))
                .map(|text| !text.trim().is_empty())
                .unwrap_or(false)
        },
        "the timeout stub to write its status and child pid",
    )
    .await;
    let engine = bridge.live_pid(&job_id).expect("registered engine pid");
    let group = supervisor::pgid_of(engine);
    assert!(supervisor::group_alive(group), "the engine group is live");
    let grandchild: i32 = fs::read_to_string(logs.join("child.pid"))
        .expect("child pid file")
        .trim()
        .parse()
        .expect("grandchild pid");

    assert!(stub.wait_terminal_for(WAIT).await, "terminal receipt");
    let row = with_ledger(&ledger, |ledger| ledger.get(&job_id).expect("read row"))
        .expect("terminal row");
    let receipt = row_receipt(&row);
    assert_eq!(receipt["state"], "error");
    assert_eq!(receipt["reason"], "timeout_killed");
    assert!(
        termination_kinds(&bridge).iter().any(|kind| kind.as_str() == "timeout_killed"),
        "the termination must be recorded"
    );
    let recorded_victims: Vec<i32> = bridge
        .terminations
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .iter()
        .flat_map(|termination| termination.victims.clone())
        .collect();
    assert!(
        recorded_victims.contains(&grandchild),
        "the grandchild must be recorded as a victim: {recorded_victims:?}"
    );
    let orphan: i32 = fs::read_to_string(logs.join("orphan.pid"))
        .expect("orphan pid file")
        .trim()
        .parse()
        .expect("orphan pid");
    assert!(
        !recorded_victims.contains(&orphan),
        "the reparented orphan must not be collected as a descendant: {recorded_victims:?}"
    );
    wait_for(|| !supervisor::group_alive(group), "the engine group to die").await;
    wait_for(|| !supervisor::pid_alive(orphan), "the orphan to die").await;
    wait_for(
        || !supervisor::pid_alive(grandchild),
        "the grandchild to die",
    )
    .await;
    server.abort();
}

// Bullet 3: a wrapper that ignores TERM still hits the deadline, not a hang.
#[tokio::test]
async fn never_settling_stub_hits_deadline_not_a_hang() {
    let root = TempRoot::new("never");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script(
        "pi-run.sh",
        "trap '' TERM\nwhile true; do sleep 1; done",
    );
    let cfg = config_with(&root, &pi_run, &[("KILL_MARGIN_S", "0.2")]);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let job_id = unique_job_id();
    let stub = StubClient::from_job(job_payload_with(&job_id, "do it", 1, 0.1));
    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);
    let started = Instant::now();

    assert!(stub.wait_terminal_for(WAIT).await, "terminal receipt");
    let elapsed = started.elapsed().as_secs_f64();
    assert!(elapsed < 5.0, "the deadline wedged for {elapsed:.2}s");
    let row = with_ledger(&ledger, |ledger| ledger.get(&job_id).expect("read row"))
        .expect("terminal row");
    assert_eq!(row_receipt(&row)["reason"], "timeout_killed");
    server.abort();
}

// Bullet 3: the cap kill books the run record's real cost, not the reservation.
#[tokio::test]
async fn cap_kill_books_the_real_cost() {
    let root = TempRoot::new("cap-kill");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script(
        "pi-run.sh",
        r#"
mkdir -p logs
trap 'printf "{\"exit\":143,\"cost\":1.7,\"usage\":{\"input\":10,\"output\":5}}\n" > "logs/pi-c-$$.run.json"; exit 143' TERM
printf '{"cost":1.5,"usage":{"input":10,"output":5}}\n' > "logs/pi-c-$$.status.json"
sleep 60 &
wait
"#,
    );
    let cfg = config_with(&root, &pi_run, &[("KILL_MARGIN_S", "0.2")]);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let job_id = unique_job_id();
    let stub = StubClient::from_job(job_payload_with(&job_id, "do it", 30, 1.0));
    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);

    assert!(stub.wait_terminal_for(WAIT).await, "terminal receipt");
    let row = with_ledger(&ledger, |ledger| ledger.get(&job_id).expect("read row"))
        .expect("terminal row");
    let receipt = row_receipt(&row);
    assert_eq!(receipt["state"], "error");
    assert_eq!(receipt["reason"], "cap_killed");
    let receipt_cost = receipt["cost_usd"].as_f64().expect("receipt cost");
    assert!((receipt_cost - 1.7).abs() < 1e-9);
    let spend = with_ledger(&ledger, |ledger| {
        ledger.spend_today(None).expect("spend")
    });
    assert!((spend.spent_usd - 1.7).abs() < 1e-9, "{spend:?}");
    assert_eq!(spend.reserved_usd, 0.0);
    assert!(termination_kinds(&bridge).iter().any(|kind| kind.as_str() == "cap_killed"));
    server.abort();
}

// Bullet 5: a file-less exit is terminal on the process exit and releases the hold.
#[tokio::test]
async fn missing_run_record_releases_the_budget_hold() {
    let root = TempRoot::new("missing-record");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 4");
    let cfg = config_with(&root, &pi_run, &[("KILL_MARGIN_S", "0.05")]);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let job_id = unique_job_id();
    let stub = StubClient::from_job(job_payload_with(&job_id, "do it", 3, 5.0));
    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);
    let started = Instant::now();

    assert!(stub.wait_terminal_for(WAIT).await, "terminal receipt");
    let elapsed = started.elapsed().as_secs_f64();
    assert!(elapsed < 1.5, "the file-less exit wedged for {elapsed:.2}s");

    let row = with_ledger(&ledger, |ledger| ledger.get(&job_id).expect("read row"))
        .expect("terminal row");
    let receipt = row_receipt(&row);
    assert_eq!(receipt["state"], "error");
    assert_eq!(receipt["reason"], "pi_exit");
    assert_eq!(receipt["exit"].as_i64(), Some(4));
    assert!(row.finished_at.is_some());
    let spend = with_ledger(&ledger, |ledger| {
        ledger.spend_today(None).expect("spend")
    });
    assert_eq!(spend.reserved_usd, 0.0);
    assert_eq!(spend.spent_usd, 0.0);
    server.abort();
}

// Bullet 5: real cost from the first job refuses the second.
#[tokio::test]
async fn daily_budget_refuses_a_second_job() {
    let root = TempRoot::new("budget-second");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script(
        "pi-run.sh",
        r#"
mkdir -p logs
printf '{"cost":0.8,"usage":{"input":3,"output":4}}\n' > "logs/pi-b-$$.status.json"
printf '{"exit":0,"cost":0.8,"usage":{"input":3,"output":4},"seconds":0.01}\n' > "logs/pi-b-$$.run.json"
exit 0
"#,
    );
    let cfg = config_with(&root, &pi_run, &[("DAILY_BUDGET_USD", "1")]);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let first = unique_job_id();
    let second = unique_job_id();
    let stub = StubClient::from_job(job_payload_with(&first, "do it", 30, 1.0));
    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);

    assert!(stub.wait_terminal_for(WAIT).await, "first terminal receipt");
    stub.push_message(job_payload_with(&second, "do it", 30, 1.0));
    wait_for(
        || {
            with_ledger(&ledger, |ledger| {
                ledger
                    .get(&second)
                    .expect("read second row")
                    .map(|row| row.state == "error")
                    .unwrap_or(false)
            })
        },
        "the second job to be refused",
    )
    .await;

    let row = with_ledger(&ledger, |ledger| ledger.get(&second).expect("read second row"))
        .expect("second row");
    assert_eq!(row.reason.as_deref(), Some("budget_refused"));
    assert_eq!(row_receipt(&row)["reason"], "budget_refused");
    assert_eq!(bridge.spawn_count(), 1);
    let spend = with_ledger(&ledger, |ledger| {
        ledger.spend_today(None).expect("spend")
    });
    assert!((spend.spent_usd - 0.8).abs() < 1e-9, "{spend:?}");
    assert_eq!(spend.reserved_usd, 0.0);
    server.abort();
}

// Bullet 5: a concurrent job reserves against the one already running.
#[tokio::test]
async fn two_concurrent_jobs_reserve_against_each_other() {
    let root = TempRoot::new("budget-concurrent");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "sleep 0.5\nexit 0");
    let cfg = config_with(&root, &pi_run, &[("DAILY_BUDGET_USD", "1")]);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let first = unique_job_id();
    let second = unique_job_id();
    let stub = StubClient::from_job(job_payload_with(&first, "do it", 30, 0.75));
    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);

    wait_for(|| bridge.live_pid(&first).is_some(), "the first job to run").await;
    stub.push_message(job_payload_with(&second, "do it", 30, 0.75));
    wait_for(
        || {
            with_ledger(&ledger, |ledger| {
                ledger
                    .get(&second)
                    .expect("read second row")
                    .map(|row| row.state == "error")
                    .unwrap_or(false)
            })
        },
        "the second job to be refused",
    )
    .await;

    let row = with_ledger(&ledger, |ledger| ledger.get(&second).expect("read second row"))
        .expect("second row");
    let receipt = row_receipt(&row);
    assert_eq!(receipt["reason"], "budget_refused");
    assert!(
        receipt["message"].as_str().unwrap_or("").contains("0.25"),
        "the refusal names the remaining budget: {receipt}"
    );
    assert_eq!(bridge.spawn_count(), 1);
    wait_for(
        || {
            with_ledger(&ledger, |ledger| {
                ledger
                    .get(&first)
                    .expect("read first row")
                    .map(|row| row.state == "ok")
                    .unwrap_or(false)
            })
        },
        "the first job to finish ok",
    )
    .await;
    server.abort();
}

// Bullet 4: an expired lease requeues and the retry runs.
#[tokio::test]
async fn lease_expiry_requeues_then_runs() {
    let root = TempRoot::new("lease-requeue");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let cfg = config(&root, &pi_run);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let stub = StubClient::deliver_retained(job_payload(&unique_job_id()));
    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);

    let job_id = unique_job_id();
    let job = job_document(&job_id, "do it", 30, 0.1);
    let workdir = root.join("work/proj").to_string_lossy().into_owned();
    with_ledger(&ledger, |ledger| {
        seed_running(ledger, &job, &workdir, now_seconds(), 1)
    });

    let changed = bridge.reconcile_once().await;
    assert!(changed.contains(&job_id), "the expired row changed: {changed:?}");
    let row = with_ledger(&ledger, |ledger| ledger.get(&job_id).expect("read row"))
        .expect("row");
    assert_eq!(row.state, "queued");

    bridge.drain_queued().await;
    assert!(stub.wait_terminal_for(WAIT).await, "retry terminal receipt");
    let row = with_ledger(&ledger, |ledger| ledger.get(&job_id).expect("read row"))
        .expect("row");
    assert_eq!(row.state, "ok");
    assert_eq!(row.attempts, 2, "the retry claim increments attempts");
    assert_eq!(bridge.spawn_count(), 1);
    server.abort();
}

// Bullet 4: an expired lease at max attempts goes dead and releases the hold.
#[tokio::test]
async fn lease_expiry_at_max_attempts_is_dead() {
    let root = TempRoot::new("lease-dead");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let cfg = config_with(&root, &pi_run, &[("MAX_ATTEMPTS", "3")]);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let stub = StubClient::deliver_retained(job_payload(&unique_job_id()));
    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);

    let job_id = unique_job_id();
    let job = job_document(&job_id, "do it", 30, 0.1);
    let workdir = root.join("work/proj").to_string_lossy().into_owned();
    with_ledger(&ledger, |ledger| {
        seed_running(ledger, &job, &workdir, now_seconds(), 3)
    });

    bridge.reconcile_once().await;
    let row = with_ledger(&ledger, |ledger| ledger.get(&job_id).expect("read row"))
        .expect("row");
    assert_eq!(row.state, "dead");
    assert_eq!(row.reason.as_deref(), Some("abandoned"));
    let receipt = row_receipt(&row);
    assert_eq!(receipt["state"], "error");
    assert_eq!(receipt["reason"], "abandoned");
    assert_eq!(bridge.spawn_count(), 0);
    let spend = with_ledger(&ledger, |ledger| {
        ledger.spend_today(None).expect("spend")
    });
    assert_eq!(spend.reserved_usd, 0.0, "the dead branch released its hold");
    server.abort();
}

// Bullet 4: a live engine keeps its lease even after the lease timestamp passes.
#[tokio::test]
async fn a_running_row_with_a_live_engine_keeps_its_lease() {
    let root = TempRoot::new("lease-live");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let cfg = config(&root, &pi_run);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let stub = StubClient::deliver_retained(job_payload(&unique_job_id()));
    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);

    let now = now_seconds();
    let workdir = root.join("work/proj").to_string_lossy().into_owned();
    let live_id = unique_job_id();
    let live = job_document(&live_id, "do it", 30, 1.0);
    let stale_id = unique_job_id();
    let stale = job_document(&stale_id, "do it", 30, 1.0);
    let process = std::process::id() as i32;
    with_ledger(&ledger, |ledger| {
        seed_running(ledger, &live, &workdir, now, 1);
        ledger
            .set_process(
                &live_id,
                i64::from(process),
                supervisor::process_start_time(process),
                Some(i64::from(supervisor::pgid_of(process))),
            )
            .expect("record engine identity");
        seed_running(ledger, &stale, &workdir, now, 1);
        ledger.set_pid(&stale_id, 4_000_001).expect("record stale pid");
    });

    let changed = bridge.reconcile_once().await;
    assert!(!changed.contains(&live_id), "the live row must not change");
    assert!(changed.contains(&stale_id), "the stale row must change");
    assert_eq!(
        with_ledger(&ledger, |ledger| ledger.get(&live_id).expect("read live"))
            .expect("live row")
            .state,
        "running"
    );
    assert_eq!(
        with_ledger(&ledger, |ledger| ledger.get(&stale_id).expect("read stale"))
            .expect("stale row")
            .state,
        "queued"
    );
}

// Bullet 4: a reused pid is not proof of ownership; the real engine is kept.
#[tokio::test]
async fn an_expired_row_held_by_a_foreign_pid_is_requeued() {
    let root = TempRoot::new("lease-foreign");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let cfg = config(&root, &pi_run);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let stub = StubClient::deliver_retained(job_payload(&unique_job_id()));
    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);

    let mut engine_child = std::process::Command::new("sleep")
        .arg("60")
        .process_group(0)
        .spawn()
        .expect("spawn engine");
    let engine_pid = engine_child.id() as i32;
    let now = now_seconds();
    let workdir = root.join("work/proj").to_string_lossy().into_owned();

    let foreign_id = unique_job_id();
    let foreign = job_document(&foreign_id, "do it", 30, 1.0);
    let engine_id = unique_job_id();
    let engine = job_document(&engine_id, "do it", 30, 1.0);
    with_ledger(&ledger, |ledger| {
        seed_running(ledger, &foreign, &workdir, now, 1);
        ledger
            .set_pid(&foreign_id, i64::from(std::process::id() as i32))
            .expect("record foreign pid");
        seed_running(ledger, &engine, &workdir, now, 1);
        ledger
            .set_process(
                &engine_id,
                i64::from(engine_pid),
                supervisor::process_start_time(engine_pid),
                Some(i64::from(supervisor::pgid_of(engine_pid))),
            )
            .expect("record engine identity");
    });

    let changed = bridge.reconcile_once().await;
    assert!(changed.contains(&foreign_id), "the foreign pid must not hold its row");
    assert!(!changed.contains(&engine_id), "the real engine keeps its lease");
    assert_eq!(
        with_ledger(&ledger, |ledger| ledger.get(&foreign_id).expect("read foreign"))
            .expect("foreign row")
            .state,
        "queued"
    );
    assert_eq!(
        with_ledger(&ledger, |ledger| ledger.get(&engine_id).expect("read engine"))
            .expect("engine row")
            .state,
        "running"
    );

    let attempts_before = with_ledger(&ledger, |ledger| {
        ledger.get(&foreign_id).expect("read foreign").expect("row").attempts
    });
    bridge.drain_queued().await;
    wait_for(
        || {
            with_ledger(&ledger, |ledger| {
                ledger
                    .get(&foreign_id)
                    .expect("read foreign")
                    .map(|row| row.state == "ok")
                    .unwrap_or(false)
            })
        },
        "the requeued foreign row to finish",
    )
    .await;
    let row = with_ledger(&ledger, |ledger| ledger.get(&foreign_id).expect("read foreign"))
        .expect("row");
    assert_eq!(row.attempts, attempts_before + 1);
    assert_eq!(
        with_ledger(&ledger, |ledger| ledger.get(&engine_id).expect("read engine"))
            .expect("engine row")
            .state,
        "running"
    );

    supervisor::signal_group(supervisor::pgid_of(engine_pid), libc::SIGKILL);
    let _ = engine_child.wait();
    let _ = engine_child.kill();
    server.abort();
}

// Bullet 5: a crash leaves no ownerless hold and releases the stale row's hold.
#[tokio::test]
async fn crash_recovery_rebuilds_reserved_from_live_running_rows_only() {
    let root = TempRoot::new("crash-budget");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let cfg = config(&root, &pi_run);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let stub = StubClient::deliver_retained(job_payload(&unique_job_id()));
    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);

    let now = now_seconds();
    let workdir = root.join("work/proj").to_string_lossy().into_owned();
    let process = std::process::id() as i32;
    let live_id = unique_job_id();
    let live = job_document(&live_id, "do it", 30, 1.5);
    let stale_id = unique_job_id();
    let stale = job_document(&stale_id, "do it", 30, 2.0);

    with_ledger(&ledger, |ledger| {
        // A crash between reserve and claim left this ownerless hold behind.
        ledger.reserve(3.0, 20.0, Some(now)).expect("ownerless hold");
        seed_running(ledger, &live, &workdir, now, 1);
        ledger
            .set_process(
                &live_id,
                i64::from(process),
                supervisor::process_start_time(process),
                Some(i64::from(supervisor::pgid_of(process))),
            )
            .expect("record live engine");
        seed_running(ledger, &stale, &workdir, now, 1);
        ledger.set_pid(&stale_id, 4_000_001).expect("record stale pid");
    });

    bridge.reconcile_once().await;
    let spend = with_ledger(&ledger, |ledger| {
        ledger.spend_today(None).expect("spend")
    });
    assert!(
        (spend.reserved_usd - 1.5).abs() < 1e-9,
        "reserved must be the live running hold only: {spend:?}"
    );
    assert_eq!(
        with_ledger(&ledger, |ledger| ledger.get(&stale_id).expect("read stale"))
            .expect("stale row")
            .state,
        "queued"
    );
    assert_eq!(
        with_ledger(&ledger, |ledger| ledger.get(&live_id).expect("read live"))
            .expect("live row")
            .state,
        "running"
    );
}

// Bullet 1: a sibling's sweep must not kill a wrapper registered at its fork.
#[tokio::test]
async fn spawn_registration_at_fork_survives_a_sibling_sweep() {
    let root = TempRoot::new("spawn-register");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script(
        "pi-run.sh",
        r#"
mkdir -p logs
TASK=$(cat "$3")
case "$TASK" in
  *slow*)
    printf '{"cost":0}\n' > "logs/pi-s-$$.status.json"
    sleep 2
    printf '{"exit":0,"cost":0}\n' > "logs/pi-s-$$.run.json"
    exit 0
    ;;
  *fast*)
    sleep 0.1
    exit 9
    ;;
esac
exit 0
"#,
    );
    let cfg = config_with(&root, &pi_run, &[("KILL_MARGIN_S", "0.2")]);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let slow_id = unique_job_id();
    let fast_id = unique_job_id();
    let stub = StubClient::from_job(job_payload_with(&slow_id, "slow work", 5, 0.1));
    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let script = pi_run.to_string_lossy().into_owned();
    bridge.set_sweep_root(std::process::id() as i32);
    bridge.set_sweep_filter(move |pid| supervisor::cmdline(pid).contains(&script));
    bridge.set_spawn_park("slow", Duration::from_millis(700));
    let server = serve(&bridge);

    let logs = root.join("work/proj/logs");
    wait_for(
        || {
            fs::read_dir(&logs)
                .map(|it| {
                    it.flatten()
                        .any(|e| e.file_name().to_string_lossy().ends_with(".status.json"))
                })
                .unwrap_or(false)
        },
        "the slow wrapper to write its status",
    )
    .await;
    // Diagnostic only: the trigger above is behavioural, not a registry check.
    let _ = bridge.live_pid(&slow_id);
    stub.push_message(job_payload_with(&fast_id, "fast work", 5, 0.1));

    wait_for(
        || {
            with_ledger(&ledger, |ledger| {
                let slow = ledger.get(&slow_id).expect("read slow").map(|row| row.state);
                let fast = ledger.get(&fast_id).expect("read fast").map(|row| row.state);
                slow.as_deref() == Some("ok") && fast.as_deref() == Some("error")
            })
        },
        "both jobs to finish",
    )
    .await;

    let slow = with_ledger(&ledger, |ledger| ledger.get(&slow_id).expect("read slow"))
        .expect("slow row");
    let slow_receipt = row_receipt(&slow);
    assert_eq!(slow_receipt["state"], "ok", "{slow_receipt}");
    assert_eq!(slow_receipt["reason"], Value::Null);
    assert_eq!(
        slow_receipt["exit"].as_i64(),
        Some(0),
        "the slow job keeps its own exit"
    );
    let fast = with_ledger(&ledger, |ledger| ledger.get(&fast_id).expect("read fast"))
        .expect("fast row");
    let fast_receipt = row_receipt(&fast);
    assert_eq!(fast_receipt["reason"], "pi_exit");
    assert_eq!(fast_receipt["exit"].as_i64(), Some(9));
    server.abort();
}

// The engine gets only PATH/HOME from the bridge's ambient environment plus the
// operator's explicit additions: broker credentials and the job token stay here.
#[tokio::test]
async fn engine_does_not_inherit_the_bridge_environment() {
    let root = TempRoot::new("engine-env");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("engine.sh", "env > engine-env.txt");
    let cfg = config(&root, &pi_run);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let job_id = unique_job_id();
    let stub = StubClient::from_job(job_payload(&job_id));

    let password = "engine-env-mqtt-password-sentinel";
    let probe = "engine-env-leak-probe-sentinel";
    // Unique names: no other test reads or writes either variable.
    std::env::set_var("MQTT_PASSWORD", password);
    std::env::set_var("PI_LEAK_PROBE", probe);

    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);
    let terminal = stub.wait_terminal_for(WAIT).await;
    server.abort();
    std::env::remove_var("MQTT_PASSWORD");
    std::env::remove_var("PI_LEAK_PROBE");

    assert!(terminal, "terminal receipt");
    let engine_env = fs::read_to_string(root.join("work/proj/engine-env.txt"))
        .expect("the engine writes its environment");
    assert!(
        !engine_env
            .lines()
            .any(|line| line.starts_with("MQTT_PASSWORD=")),
        "the bridge's broker password reached the engine: {engine_env}"
    );
    assert!(
        !engine_env.contains(probe),
        "an unrelated bridge variable reached the engine: {engine_env}"
    );
    assert!(
        engine_env.lines().any(|line| line.starts_with("PATH=")),
        "PATH must be present: {engine_env}"
    );
    assert!(
        engine_env.lines().any(|line| line.starts_with("HOME=")),
        "HOME must be present: {engine_env}"
    );
    assert!(
        engine_env.lines().any(|line| line == "PI_TIMEOUT=0"),
        "the bridge owns the deadline: {engine_env}"
    );
    assert!(
        engine_env.lines().any(|line| line == "PI_TOOLS=read"),
        "the job's tools must reach the engine: {engine_env}"
    );
}

// Bullet 2: the finishing job only sweeps when `cfg.sweep` is on.
#[tokio::test]
async fn sweep_runs_only_when_configured() {
    let root = TempRoot::new("sweep-gate");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");

    let mut orphan = std::process::Command::new("sleep")
        .arg("60")
        .process_group(0)
        .spawn()
        .expect("spawn orphan");
    let orphan_pid = orphan.id() as i32;
    let target = orphan_pid;

    let no_sweep = config_with(&root, &pi_run, &[("SWEEP", "0")]);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let job_id = unique_job_id();
    let stub = StubClient::from_job(job_payload(&job_id));
    let unswept = bridge(no_sweep, Arc::clone(&ledger), &stub);
    unswept.set_sweep_root(std::process::id() as i32);
    unswept.set_sweep_filter(move |pid| pid == target);
    let server = serve(&unswept);
    assert!(stub.wait_terminal_for(WAIT).await, "job terminal receipt");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        supervisor::pid_alive(orphan_pid),
        "SWEEP=0 must not reap the orphan"
    );
    server.abort();

    let with_sweep = config_with(&root, &pi_run, &[("SWEEP", "1")]);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let job_id = unique_job_id();
    let stub = StubClient::from_job(job_payload(&job_id));
    let swept = bridge(with_sweep, Arc::clone(&ledger), &stub);
    swept.set_sweep_root(std::process::id() as i32);
    swept.set_sweep_filter(move |pid| pid == orphan_pid);
    let server = serve(&swept);
    assert!(stub.wait_terminal_for(WAIT).await, "job terminal receipt");
    wait_for(
        || !supervisor::pid_alive(orphan_pid),
        "the enabled sweep to reap the orphan",
    )
    .await;
    server.abort();
    let _ = orphan.wait();
    let _ = orphan.kill();
}

// Bullet 6: SIGTERM stops the live group, flushes the ledger and clears heartbeat.
#[tokio::test]
async fn sigterm_kills_the_live_group_syncs_the_ledger_and_clears_the_heartbeat() {
    let root = TempRoot::new("sigterm");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script(
        "pi-run.sh",
        r#"
mkdir -p logs
trap 'printf "{\"exit\":143,\"cost\":0}\n" > "logs/pi-sig-$$.run.json"; exit 143' TERM
printf '{"cost":0}\n' > "logs/pi-sig-$$.status.json"
while true; do sleep 1; done
"#,
    );
    let cfg = config_with(&root, &pi_run, &[("KILL_MARGIN_S", "0.5")]);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let job_id = unique_job_id();
    let stub = StubClient::from_job(job_payload_with(&job_id, "do it", 60, 0.1));
    let bridge = bridge(cfg, Arc::clone(&ledger), &stub);
    let server = serve(&bridge);

    let logs = root.join("work/proj/logs");
    wait_for(
        || {
            fs::read_dir(&logs)
                .map(|entries| {
                    entries.flatten().any(|entry| {
                        entry.file_name().to_string_lossy().ends_with(".status.json")
                    })
                })
                .unwrap_or(false)
        },
        "the wrapper to install its handler",
    )
    .await;
    let engine = bridge.live_pid(&job_id).expect("registered engine pid");
    let group = supervisor::pgid_of(engine);
    assert!(supervisor::group_alive(group));

    bridge.heartbeat_once().await;
    let busy = heartbeat_publishes(&stub)
        .pop()
        .expect("a heartbeat publish");
    let busy_payload = publish_payload(&busy);
    assert_eq!(busy_payload["state"], "busy");
    assert_eq!(busy_payload["job_id"], job_id.as_str());
    assert_eq!(busy["retain"].as_bool(), Some(true));

    let sync_before = bridge.sync_count();
    let _handlers = bridge.clone().install_signal_handlers(false);
    bridge.shutdown(libc::SIGTERM, false).await;

    wait_for(
        || !supervisor::group_alive(group),
        "the live group to be killed",
    )
    .await;
    assert!(!supervisor::pid_alive(engine), "the engine pid is gone");
    assert!(
        bridge.sync_count() > sync_before,
        "shutdown must flush the ledger"
    );
    let cleared = heartbeat_publishes(&stub)
        .pop()
        .expect("a heartbeat clear publish");
    assert_eq!(cleared["payload"].as_str(), Some(""));
    assert_eq!(cleared["retain"].as_bool(), Some(true));
    server.abort();
}



// ---------------------------------------------------------------------------
// Logging
// ---------------------------------------------------------------------------

fn is_local_ts(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 24 {
        return false;
    }
    let digits = |range: std::ops::Range<usize>| {
        bytes[range].iter().all(|byte| byte.is_ascii_digit())
    };
    bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[10] == b'T'
        && bytes[13] == b':'
        && bytes[16] == b':'
        && matches!(bytes[19], b'+' | b'-')
        && digits(0..4)
        && digits(5..7)
        && digits(8..10)
        && digits(11..13)
        && digits(14..16)
        && digits(17..19)
        && digits(20..24)
}

#[test]
fn json_log_line_is_one_valid_object() {
    let logger = Logger::new("INFO", "json").expect("json logger");
    let line = logger.render(Level::Info, "claimed", Some("job-1"), &[("attempt", json!(2))]);
    let value: Value = serde_json::from_str(&line).expect("one JSON object");
    assert!(value.is_object(), "not an object: {line}");
    assert_eq!(value["level"], "info");
    assert_eq!(value["event"], "claimed");
    assert_eq!(value["job"], "job-1");
    assert_eq!(value["attempt"], 2);
    let ts = value["ts"].as_str().expect("ts is a string");
    assert!(is_local_ts(ts), "ts is not a local timestamp: {ts}");

    let line = logger.render(Level::Info, "start", None, &[]);
    let value: Value = serde_json::from_str(&line).expect("one JSON object");
    assert!(value["job"].is_null(), "a missing job is null: {line}");
}

#[test]
fn access_log_prefixes_only_warnings() {
    let logger = Logger::new("DEBUG", "access").expect("access logger");
    let info = logger.render(Level::Info, "claimed", None, &[]);
    assert_eq!(info, "claimed job=-");
    assert!(!info.starts_with("WARNING "));
    let warning = logger.render(Level::Warning, "claimed", None, &[]);
    assert!(warning.starts_with("WARNING "), "{warning}");
    assert!(warning.contains("job=-"), "{warning}");
    let with_job = logger.render(Level::Info, "claimed", Some("job-1"), &[("attempt", json!(1))]);
    assert_eq!(with_job, "claimed job=job-1 attempt=1");
}

#[test]
fn logger_level_filters_info() {
    let info = Logger::new("INFO", "access").expect("info logger");
    assert!(info.enabled(Level::Info));
    assert!(!info.enabled(Level::Debug));
    assert!(info.enabled(Level::Error));

    let debug = Logger::new("DEBUG", "access").expect("debug logger");
    assert!(debug.enabled(Level::Debug));
    assert!(debug.enabled(Level::Info));

    let error = Logger::new("TRACE", "access").expect_err("unknown level");
    assert!(
        error.contains("DEBUG, INFO, WARNING, ERROR, CRITICAL"),
        "{error}"
    );
}

#[test]
fn heartbeat_debug_action_names_state_job_and_pid() {
    let debug = Logger::new("DEBUG", "access").expect("debug logger");
    let busy = debug.render(
        Level::Debug,
        "heartbeat",
        Some("job-1"),
        &[("state", json!("busy")), ("pid", json!(42))],
    );
    assert_eq!(busy, "heartbeat job=job-1 state=busy pid=42");

    let idle = debug.render(
        Level::Debug,
        "heartbeat",
        None,
        &[("state", json!("idle")), ("pid", json!(42))],
    );
    assert_eq!(idle, "heartbeat job=- state=idle pid=42");

    let info = Logger::new("INFO", "access").expect("info logger");
    assert!(
        !info.enabled(Level::Debug),
        "LOG_LEVEL=INFO must stay silent"
    );
}

// ---------------------------------------------------------------------------
// Heartbeat, incumbent detection and topic filtering
// ---------------------------------------------------------------------------

#[tokio::test]
async fn heartbeat_publishes_retained_idle_then_busy_with_the_job_id() {
    let root = TempRoot::new("heartbeat-idle-busy");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let cfg = config(&root, &pi_run);
    let heartbeat_topic = cfg.heartbeat_topic.clone();
    assert_eq!(heartbeat_topic, DEFAULT_HEARTBEAT_TOPIC);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let stub = StubClient::empty();
    let bridge = bridge(cfg, ledger, &stub);

    // Enable the stub's publish guard.
    let _ = stub.next_message(0).await;
    bridge.heartbeat_once().await;
    let idle = heartbeat_publishes(&stub).pop().expect("an idle heartbeat");
    let idle_payload = publish_payload(&idle);
    assert_eq!(idle_payload["state"], "idle");
    assert!(idle_payload["job_id"].is_null());
    assert_eq!(idle["retain"].as_bool(), Some(true));
    assert_eq!(idle["topic"].as_str(), Some(heartbeat_topic.as_str()));

    let job_id = unique_job_id();
    bridge.live.lock().expect("live lock").insert(
        job_id.clone(),
        Live {
            pid: 0,
            pgid: 0,
            start_time: None,
        },
    );
    bridge.heartbeat_once().await;
    let busy = heartbeat_publishes(&stub).pop().expect("a busy heartbeat");
    let busy_payload = publish_payload(&busy);
    assert_eq!(busy_payload["state"], "busy");
    assert_eq!(busy_payload["job_id"], job_id.as_str());
    assert_eq!(busy["retain"].as_bool(), Some(true));
}

#[tokio::test]
async fn check_incumbent_accepts_a_fresh_retained_heartbeat() {
    let root = TempRoot::new("incumbent-fresh");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let cfg = config(&root, &pi_run);
    let heartbeat_topic = cfg.heartbeat_topic.clone();
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let stub = StubClient::empty();
    let bridge = bridge(cfg, ledger, &stub);

    stub.push_message_on(
        heartbeat_topic,
        json!({"ts": now_seconds(), "state": "idle"}).to_string(),
        true,
    );
    assert!(bridge.check_incumbent(1000).await.expect("probe succeeds"));
    assert_eq!(stub.ack_count(), 1, "the heartbeat must be acked");
    assert!(
        stub.events()
            .iter()
            .any(|event| event["kind"] == "subscribe"),
        "the check subscribes before reading"
    );
}

#[tokio::test]
async fn check_incumbent_rejects_a_stale_or_non_retained_heartbeat() {
    let root = TempRoot::new("incumbent-stale");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let cfg = config(&root, &pi_run);
    let heartbeat_topic = cfg.heartbeat_topic.clone();
    let stale = now_seconds() - cfg.heartbeat_stale_s - 1.0;
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));

    let stub = StubClient::empty();
    let stale_bridge = bridge(cfg.clone(), Arc::clone(&ledger), &stub);
    stub.push_message_on(
        heartbeat_topic.clone(),
        json!({"ts": stale}).to_string(),
        true,
    );
    assert!(
        !stale_bridge
            .check_incumbent(1000)
            .await
            .expect("probe succeeds"),
        "a stale heartbeat is not an incumbent"
    );
    assert_eq!(stub.ack_count(), 1);

    let stub = StubClient::empty();
    let not_retained = bridge(cfg.clone(), Arc::clone(&ledger), &stub);
    stub.push_message_on(
        heartbeat_topic.clone(),
        json!({"ts": now_seconds()}).to_string(),
        false,
    );
    assert!(
        !not_retained
            .check_incumbent(1000)
            .await
            .expect("probe succeeds"),
        "a non-retained heartbeat is not an incumbent"
    );

    let stub = StubClient::empty();
    let other_topic = bridge(cfg, ledger, &stub);
    stub.push_message_on(
        "probe/other/worker/status",
        json!({"ts": now_seconds()}).to_string(),
        true,
    );
    assert!(
        !other_topic
            .check_incumbent(1000)
            .await
            .expect("probe succeeds"),
        "a heartbeat on another topic is not an incumbent"
    );
}

struct SubscribeFailingClient {
    inner: StubClient,
}

impl Client for SubscribeFailingClient {
    fn publish(
        &self,
        topic: String,
        payload: Vec<u8>,
        qos: u8,
        retain: bool,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
        self.inner.publish(topic, payload, qos, retain)
    }

    fn subscribe(
        &self,
        _topic: String,
        _qos: u8,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
        Box::pin(async { Err::<(), String>("broker unavailable".to_string()) })
    }

    fn next_message(
        &self,
        timeout_ms: u64,
    ) -> Pin<Box<dyn Future<Output = Option<Message>> + Send + '_>> {
        self.inner.next_message(timeout_ms)
    }

    fn ack(&self, message: &Message) {
        self.inner.ack(message);
    }

    fn close(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        self.inner.close()
    }
}

#[tokio::test]
async fn check_incumbent_fails_closed_on_timeout_and_subscribe_error() {
    let root = TempRoot::new("incumbent-errors");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let cfg = config(&root, &pi_run);
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));

    let stub = StubClient::empty();
    let timeout_bridge = bridge(cfg.clone(), Arc::clone(&ledger), &stub);
    let error = timeout_bridge
        .check_incumbent(10)
        .await
        .expect_err("a probe timeout must fail closed");
    assert!(error.contains("timed out"), "unexpected error: {error}");

    let client: Arc<dyn Client> = Arc::new(SubscribeFailingClient {
        inner: StubClient::empty(),
    });
    let failing_bridge = Arc::new(Bridge::new(Arc::new(cfg), ledger, client));
    let error = failing_bridge
        .check_incumbent(10)
        .await
        .expect_err("a subscribe error must fail closed");
    assert!(error.contains("subscribe"), "unexpected error: {error}");
}

#[tokio::test]
async fn serve_acks_and_ignores_a_heartbeat_message() {
    let root = TempRoot::new("serve-heartbeat");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let cfg = config(&root, &pi_run);
    let heartbeat_topic = cfg.heartbeat_topic.clone();
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let stub = StubClient::empty();
    let bridge = bridge(cfg, ledger, &stub);
    stub.push_message_on(
        heartbeat_topic,
        json!({"ts": now_seconds(), "state": "idle"}).to_string(),
        true,
    );

    let server = serve(&bridge);
    wait_for(|| stub.ack_count() == 1, "the heartbeat to be acked").await;
    server.abort();

    assert!(
        !publishes(&stub).iter().any(|event| {
            event["topic"].as_str() == Some("coder/results/invalid")
        }),
        "a heartbeat must never become a bad_json refusal: {:?}",
        stub.events()
    );
    assert_eq!(stub.ack_count(), 1);
}

#[tokio::test]
async fn shutdown_clears_the_configured_heartbeat_topic() {
    let root = TempRoot::new("shutdown-topic");
    root.make_dir("work/proj");
    root.make_dir("state");
    let pi_run = root.script("pi-run.sh", "exit 0");
    let mut cfg = config(&root, &pi_run);
    cfg.heartbeat_topic = "probe/canary/worker/status".to_string();
    let ledger = Arc::new(Mutex::new(Ledger::open_in_memory().expect("ledger")));
    let stub = StubClient::empty();
    let bridge = bridge(cfg, ledger, &stub);
    let _ = stub.next_message(0).await;

    bridge.shutdown(libc::SIGTERM, false).await;
    let cleared = publishes(&stub)
        .into_iter()
        .filter(|event| event["topic"].as_str() == Some("probe/canary/worker/status"))
        .last()
        .expect("a heartbeat clear publish");
    assert_eq!(cleared["payload"].as_str(), Some(""));
    assert_eq!(cleared["retain"].as_bool(), Some(true));
}
