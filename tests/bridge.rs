#![cfg(unix)]
//! End-to-end tests for the daemon consume loop. No broker and no real engine:
//! the `StubClient` supplies inbound `pi/jobs` messages, a temporary shell stub
//! stands in for `PI_RUN`, and the ledger is an isolated in-memory database.
//!
//! Every test drives `Bridge::serve`; nothing reaches into `handle_message`
//! directly. Ordering is asserted through the ack probe and the stub's event log
//! because `Ledger::sync()` is a no-op for `:memory:`.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use pi_mqtt_bridge::bridge::Bridge;
use pi_mqtt_bridge::client::Client;
use pi_mqtt_bridge::config::Config;
use pi_mqtt_bridge::ledger::{JobRow, Ledger};
use pi_mqtt_bridge::stub::StubClient;
use serde_json::{json, Value};

const WAIT: Duration = Duration::from_secs(10);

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
    let result_topic = format!("pi/results/{job_id}");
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
    let result_topic = format!("pi/results/{job_id}");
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

    let result_topic = format!("pi/results/{job_id}");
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
