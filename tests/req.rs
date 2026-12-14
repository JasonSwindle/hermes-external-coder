//! Acceptance tests for the `req` client. The fake transport is a tiny broker:
//! a publish only reaches a subscriber that subscribed first, and the log is
//! the observable proof of ordering.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

use pi_mqtt_bridge::caller::{
    build_job, job_bytes, normalise_numbers, request, run_call, CallerArgs, Io, Message,
    RequestOptions, Transport, TransportError,
};
use pi_mqtt_bridge::config::Config;
use pi_mqtt_bridge::validate::{canonical_uuid4, validate_job, Reason};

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
            "pi-caller-test-{}-{tag}-{nanos}-{}",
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

    fn write(&self, relative: &str, contents: &str) -> PathBuf {
        let path = self.0.join(relative);
        std::fs::write(&path, contents).expect("write fixture");
        path
    }
}

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn job_doc(job_id: &str) -> Value {
    json!({
        "v": 1,
        "job_id": job_id,
        "project": "proj",
        "task": "do the thing",
        "timeout_s": 1,
        "max_cost_usd": 1,
        "tools": "read,bash"
    })
}

fn receipt(job_id: &str, state: &str) -> Value {
    json!({
        "v": 1,
        "job_id": job_id,
        "state": state,
        "reason": if state == "ok" { Value::Null } else { Value::String("pi_exit".into()) },
        "exit": if state == "ok" { 0 } else { 1 },
        "verdict": 0,
        "seconds": 1.0,
        "turns": 2,
        "model": "test",
        "cost_usd": 0.25,
        "tokens_in": 10,
        "tokens_out": 20,
        "attempt": 1,
        "out": "",
        "message": if state == "ok" { "completed" } else { "pi-run returned nonzero (exit 1)" }
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum LogEntry {
    Subscribe {
        topic: String,
    },
    Publish {
        topic: String,
        payload: Vec<u8>,
        retain: bool,
    },
    Delivered {
        topic: String,
        state: String,
    },
}

#[derive(Default)]
struct BrokerState {
    log: Vec<LogEntry>,
    subscriptions: HashSet<String>,
    incoming: VecDeque<Message>,
    job_publishes: u32,
    /// (job publish number, receipt state) to enqueue after that publish.
    scheduled: Vec<(u32, String)>,
    fail_subscribe: Option<String>,
    fail_publish: Option<String>,
}

#[derive(Clone, Default)]
struct FakeBroker {
    state: Arc<Mutex<BrokerState>>,
}

impl FakeBroker {
    fn schedule(&self, publish_number: u32, state: &str) {
        self.state
            .lock()
            .unwrap()
            .scheduled
            .push((publish_number, state.to_string()));
    }

    fn fail_subscribe(&self, message: &str) {
        self.state.lock().unwrap().fail_subscribe = Some(message.to_string());
    }

    fn fail_publish(&self, message: &str) {
        self.state.lock().unwrap().fail_publish = Some(message.to_string());
    }

    fn log(&self) -> Vec<LogEntry> {
        self.state.lock().unwrap().log.clone()
    }

    fn job_publishes(&self) -> Vec<(Vec<u8>, bool)> {
        self.state
            .lock()
            .unwrap()
            .log
            .iter()
            .filter_map(|entry| match entry {
                LogEntry::Publish {
                    topic,
                    payload,
                    retain,
                } if topic == "coder/jobs" => Some((payload.clone(), *retain)),
                _ => None,
            })
            .collect()
    }

    fn job_publish_count(&self) -> usize {
        self.job_publishes().len()
    }
}

impl Transport for FakeBroker {
    async fn subscribe(&mut self, topic: &str) -> Result<(), TransportError> {
        let mut state = self.state.lock().unwrap();
        if let Some(message) = state.fail_subscribe.clone() {
            return Err(TransportError(message));
        }
        state.subscriptions.insert(topic.to_string());
        state.log.push(LogEntry::Subscribe {
            topic: topic.to_string(),
        });
        Ok(())
    }

    async fn publish(
        &mut self,
        topic: &str,
        payload: Vec<u8>,
        retain: bool,
    ) -> Result<(), TransportError> {
        let mut state = self.state.lock().unwrap();
        if let Some(message) = state.fail_publish.clone() {
            return Err(TransportError(message));
        }
        state.log.push(LogEntry::Publish {
            topic: topic.to_string(),
            payload: payload.clone(),
            retain,
        });

        if topic != "coder/jobs" {
            return Ok(());
        }

        state.job_publishes += 1;
        let count = state.job_publishes;
        let states: Vec<String> = state
            .scheduled
            .iter()
            .filter(|(at, _)| *at == count)
            .map(|(_, receipt_state)| receipt_state.clone())
            .collect();
        if states.is_empty() {
            return Ok(());
        }

        let job_id = serde_json::from_slice::<Value>(&payload)
            .ok()
            .and_then(|value| {
                value
                    .get("job_id")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .unwrap_or_default();
        // The bridge canonicalises the id, so a job file with an upper-case or
        // braced uuid meets the receipt on the lower-case topic.
        let canonical = canonical_uuid4(&job_id).unwrap_or_else(|| job_id.clone());
        let result_topic = format!("coder/results/{}", canonical);
        // A receipt can only reach us if the subscription was registered first.
        if !state.subscriptions.contains(&result_topic) {
            return Ok(());
        }
        for receipt_state in states {
            let body = serde_json::to_vec(&receipt(&canonical, &receipt_state)).unwrap();
            state
                .incoming
                .push_back(Message::new(result_topic.clone(), body));
        }
        Ok(())
    }

    async fn next_message(&mut self, wait: Duration) -> Result<Option<Message>, TransportError> {
        {
            let mut state = self.state.lock().unwrap();
            if let Some(message) = state.incoming.pop_front() {
                let receipt_state = serde_json::from_slice::<Value>(&message.payload)
                    .ok()
                    .and_then(|value| {
                        value
                            .get("state")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    })
                    .unwrap_or_default();
                state.log.push(LogEntry::Delivered {
                    topic: message.topic.clone(),
                    state: receipt_state,
                });
                return Ok(Some(message));
            }
        }
        tokio::time::sleep(wait).await;
        Ok(None)
    }

    fn ack(&mut self, _message: Message) {}

    async fn close(&mut self) {}
}

fn options(out: &mut Vec<u8>, timeout_s: f64, period: Duration) -> RequestOptions<'_, Vec<u8>> {
    RequestOptions {
        timeout_s: Some(timeout_s),
        grace_s: Some(0.0),
        quiet_claimed: false,
        republish_period: period,
        out,
    }
}

async fn run_direct(
    broker: &mut FakeBroker,
    job: &Value,
    timeout_s: f64,
    period: Duration,
) -> (i32, String) {
    let mut out = Vec::new();
    let code = request(broker, job, UUID4, options(&mut out, timeout_s, period))
        .await
        .expect("request transport");
    (code, String::from_utf8(out).expect("utf8 output"))
}

async fn run_high(args: CallerArgs, cfg: Config, broker: FakeBroker) -> (i32, String, String) {
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut io = Io {
        out: &mut out,
        err: &mut err,
    };
    let code = run_call(
        args,
        cfg,
        |_cfg| {
            let broker = broker.clone();
            async move { Ok::<_, TransportError>(broker) }
        },
        &mut io,
    )
    .await;
    (
        code,
        String::from_utf8(out).expect("utf8 stdout"),
        String::from_utf8(err).expect("utf8 stderr"),
    )
}

fn job_file(root: &TempRoot, value: &Value) -> CallerArgs {
    let path = root.write(
        "job.json",
        &serde_json::to_string(value).expect("serialise job file"),
    );
    CallerArgs {
        job_file: Some(path.to_string_lossy().into_owned()),
        ..CallerArgs::default()
    }
}

fn pretty_line(value: &Value) -> String {
    format!(
        "{}\n",
        serde_json::to_string_pretty(&normalise_numbers(value))
            .expect("serialise expected receipt")
    )
}

fn env_map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect()
}

fn client_config(pairs: &[(&str, &str)]) -> Config {
    let values = env_map(pairs);
    Config::from_client_lookup(None, None, |name| values.get(name).cloned())
        .expect("client config")
}

// -- job construction -------------------------------------------------------

#[test]
fn build_job_matches_the_typescript_bytes() {
    let base = json!({ "job_id": UUID4 });
    let args = CallerArgs {
        project: Some("proj".to_string()),
        task: Some("do the thing".to_string()),
        ..CallerArgs::default()
    };
    let job = build_job(&args, base);
    let bytes = job_bytes(&job);
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        format!(
            "{{\"job_id\":\"{}\",\"max_cost_usd\":3,\"project\":\"proj\",\"task\":\"do the thing\",\"timeout_s\":900,\"tools\":\"read,bash\",\"v\":1}}",
            UUID4
        )
    );
}

#[test]
fn build_job_keeps_extra_job_file_keys_and_flag_overrides() {
    let base = json!({
        "job_id": UUID4,
        "v": 1,
        "project": "old",
        "task": "old task",
        "max_cost_usd": 1.0,
        "extra": {"b": 2.0, "a": [1.0, true]}
    });
    let args = CallerArgs {
        project: Some("proj".to_string()),
        task: Some("@notes/task.md".to_string()),
        timeout: Some(30),
        max_cost: Some(2.5),
        token: Some("s3cret".to_string()),
        ..CallerArgs::default()
    };
    let job = build_job(&args, base);
    let text = String::from_utf8(job_bytes(&job)).unwrap();
    assert!(text.contains("\"extra\":{\"a\":[1,true],\"b\":2}"));
    assert!(text.contains("\"project\":\"proj\""));
    assert!(text.contains("\"task\":\"@notes/task.md\""));
    assert!(text.contains("\"timeout_s\":30"));
    assert!(text.contains("\"max_cost_usd\":2.5"));
    assert!(text.contains("\"token\":\"s3cret\""));
}

#[tokio::test]
async fn the_client_subscribes_on_the_canonical_job_id() {
    let root = TempRoot::new("canonical-id");
    root.make_dir("proj");
    let cfg = Config::for_tests(root.path().to_path_buf());
    let broker = FakeBroker::default();
    broker.schedule(1, "ok");
    let mut doc = job_doc(UUID4);
    doc["job_id"] = json!(UUID4.to_ascii_uppercase());
    let args = job_file(&root, &doc);

    let (code, _stdout, stderr) = run_high(args, cfg, broker.clone()).await;
    assert_eq!(code, 0, "stderr: {stderr}");
    assert!(
        broker.log().iter().any(|entry| matches!(
            entry,
            LogEntry::Subscribe { topic } if topic == &format!("coder/results/{}", UUID4)
        )),
        "subscribe used a non-canonical topic: {:?}",
        broker.log()
    );
}

// -- terminal receipts: exit 0 and 1, pretty sorted output ------------------

#[tokio::test]
async fn exit_zero_prints_the_pretty_sorted_receipt() {
    let root = TempRoot::new("exit-zero");
    root.make_dir("proj");
    let cfg = Config::for_tests(root.path().to_path_buf());
    let broker = FakeBroker::default();
    broker.schedule(1, "ok");
    let args = job_file(&root, &job_doc(UUID4));

    let (code, stdout, stderr) = run_high(args, cfg, broker).await;
    assert_eq!(code, 0, "stderr: {stderr}");
    assert_eq!(stdout, pretty_line(&receipt(UUID4, "ok")));
    assert!(stderr.is_empty(), "unexpected stderr: {stderr}");
}

#[tokio::test]
async fn exit_one_for_an_error_receipt() {
    let root = TempRoot::new("exit-one");
    root.make_dir("proj");
    let cfg = Config::for_tests(root.path().to_path_buf());
    let broker = FakeBroker::default();
    broker.schedule(1, "error");
    let args = job_file(&root, &job_doc(UUID4));

    let (code, stdout, stderr) = run_high(args, cfg, broker).await;
    assert_eq!(code, 1, "stderr: {stderr}");
    assert_eq!(stdout, pretty_line(&receipt(UUID4, "error")));
}

// -- no receipt: exit 3 -----------------------------------------------------

#[tokio::test]
async fn no_terminal_receipt_is_exit_three_and_names_the_job() {
    let job = job_doc(UUID4);
    let mut broker = FakeBroker::default();
    let (code, stdout) = run_direct(&mut broker, &job, 0.03, Duration::from_millis(10)).await;

    assert_eq!(code, 3);
    assert_eq!(stdout, format!("no receipt {}\n", UUID4));
}

// -- refusals and transport failures: exit 4 --------------------------------

#[tokio::test]
async fn a_validation_refusal_publishes_nothing_and_exits_four() {
    let root = TempRoot::new("bad-project");
    let cfg = Config::for_tests(root.path().to_path_buf());
    let broker = FakeBroker::default();
    let called = Arc::new(AtomicBool::new(false));

    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut io = Io {
        out: &mut out,
        err: &mut err,
    };
    let connector_flag = Arc::clone(&called);
    let connector_broker = broker.clone();
    let code = run_call(
        CallerArgs {
            project: Some("absent".to_string()),
            task: Some("do the thing".to_string()),
            ..CallerArgs::default()
        },
        cfg,
        move |_cfg| {
            connector_flag.store(true, Ordering::SeqCst);
            let broker = connector_broker.clone();
            async move { Ok::<_, TransportError>(broker) }
        },
        &mut io,
    )
    .await;

    assert_eq!(code, 4);
    assert!(
        !called.load(Ordering::SeqCst),
        "connected before validating"
    );
    assert_eq!(String::from_utf8(err).unwrap(), "mqtt-req: bad_project\n");
    assert!(String::from_utf8(out).unwrap().is_empty());
    assert!(broker.log().is_empty(), "refusal must publish nothing");
}

#[tokio::test]
async fn a_connect_failure_is_exit_four() {
    let root = TempRoot::new("connect-failure");
    root.make_dir("proj");
    let cfg = Config::for_tests(root.path().to_path_buf());
    let args = job_file(&root, &job_doc(UUID4));

    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut io = Io {
        out: &mut out,
        err: &mut err,
    };
    let code = run_call(
        args,
        cfg,
        |_cfg| async move { Err::<FakeBroker, _>(TransportError("boom".to_string())) },
        &mut io,
    )
    .await;

    assert_eq!(code, 4);
    assert_eq!(
        String::from_utf8(err).unwrap(),
        "mqtt-req: cannot connect: boom\n"
    );
    assert!(String::from_utf8(out).unwrap().is_empty());
}

#[tokio::test]
async fn a_refused_publish_is_exit_four() {
    let root = TempRoot::new("publish-failure");
    root.make_dir("proj");
    let cfg = Config::for_tests(root.path().to_path_buf());
    let broker = FakeBroker::default();
    broker.fail_publish("not authorized");
    let args = job_file(&root, &job_doc(UUID4));

    let (code, stdout, stderr) = run_high(args, cfg, broker.clone()).await;
    assert_eq!(code, 4);
    assert_eq!(stderr, "mqtt-req: not authorized\n");
    assert!(stdout.is_empty());
    let log = broker.log();
    assert_eq!(
        log.first(),
        Some(&LogEntry::Subscribe {
            topic: format!("coder/results/{}", UUID4),
        }),
        "observed log was {log:?}"
    );
    assert!(broker.job_publishes().is_empty());
}

#[tokio::test]
async fn a_subscribe_failure_is_exit_four_and_publishes_nothing() {
    let root = TempRoot::new("subscribe-failure");
    root.make_dir("proj");
    let cfg = Config::for_tests(root.path().to_path_buf());
    let broker = FakeBroker::default();
    broker.fail_subscribe("broker refused");
    let args = job_file(&root, &job_doc(UUID4));

    let (code, stdout, stderr) = run_high(args, cfg, broker.clone()).await;
    assert_eq!(code, 4);
    assert_eq!(stderr, "mqtt-req: broker refused\n");
    assert!(stdout.is_empty());
    assert_eq!(broker.job_publish_count(), 0);
}

// -- ordering: subscribe first, then publish --------------------------------

#[tokio::test]
async fn a_receipt_that_arrives_on_publish_is_not_missed() {
    let job = job_doc(UUID4);
    let mut broker = FakeBroker::default();
    // The fake broker answers the very first job publish, so only a completed
    // SUBACK before that publish can make the receipt visible.
    broker.schedule(1, "ok");

    let (code, _stdout) = run_direct(&mut broker, &job, 0.2, Duration::from_millis(50)).await;
    assert_eq!(code, 0);

    let log = broker.log();
    assert_eq!(
        &log[..2],
        &[
            LogEntry::Subscribe {
                topic: format!("coder/results/{}", UUID4)
            },
            LogEntry::Publish {
                topic: "coder/jobs".to_string(),
                payload: job_bytes(&job),
                retain: false,
            },
        ],
        "observed log was {log:?}"
    );
}

// -- republish cap ----------------------------------------------------------

#[tokio::test]
async fn republishes_are_capped_at_six_after_the_initial_publish() {
    let job = job_doc(UUID4);
    let mut broker = FakeBroker::default();
    let (code, _stdout) = run_direct(&mut broker, &job, 0.2, Duration::from_millis(10)).await;

    assert_eq!(code, 3);
    let publishes = broker.job_publishes();
    assert_eq!(
        publishes.len(),
        7,
        "one initial publish plus six republishes"
    );
    assert!(
        publishes
            .iter()
            .all(|(payload, retain)| { payload == &job_bytes(&job) && !retain }),
        "every republish must carry the same non-retained bytes"
    );
    assert_ne!(publishes.len(), 8, "there must be no eighth publish");
}

// -- retained clear ---------------------------------------------------------

#[tokio::test]
async fn the_terminal_receipt_is_cleared_retained_with_an_empty_payload() {
    let job = job_doc(UUID4);
    let mut broker = FakeBroker::default();
    broker.schedule(1, "ok");
    let (code, _stdout) = run_direct(&mut broker, &job, 0.2, Duration::from_millis(50)).await;
    assert_eq!(code, 0);

    let log = broker.log();
    let terminal_at = log
        .iter()
        .position(|entry| {
            matches!(
                entry,
                LogEntry::Delivered { state, .. } if state == "ok"
            )
        })
        .expect("terminal receipt observed");
    let clear_at = log.len() - 1;
    assert_eq!(
        log[clear_at],
        LogEntry::Publish {
            topic: format!("coder/results/{}", UUID4),
            payload: Vec::new(),
            retain: true,
        }
    );
    assert!(
        clear_at > terminal_at,
        "clear must follow the terminal receipt: {log:?}"
    );
}

// -- claimed stops republishing --------------------------------------------

#[tokio::test]
async fn a_claimed_receipt_stops_republishing() {
    let job = job_doc(UUID4);
    let mut broker = FakeBroker::default();
    // Initial publish is #1; the first republish is #2 and is followed by claim.
    broker.schedule(2, "claimed");

    let (code, stdout) = run_direct(&mut broker, &job, 0.08, Duration::from_millis(10)).await;
    assert_eq!(code, 3, "no terminal receipt before the deadline");
    assert!(stdout.contains(&format!("\"job_id\":\"{}\"", UUID4)));
    assert!(stdout.contains("\"state\":\"claimed\""));
    assert_eq!(broker.job_publish_count(), 2, "claim must stop republishes");

    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(
        broker.job_publish_count(),
        2,
        "publish count grew after the claim"
    );
}

// -- client mode: the caller is not the server -------------------------------

#[tokio::test]
async fn client_mode_publishes_without_the_project_on_the_caller_filesystem() {
    let root = TempRoot::new("client-absent-project");
    // WORK_ROOT is deliberately unset. The default work root is the bridge's,
    // not the caller's, and the project does not exist on this filesystem.
    let cfg = client_config(&[("MQTT_HOST", "broker"), ("MQTT_PORT", "1883")]);
    assert!(cfg.client_mode);
    assert_eq!(cfg.work_root, PathBuf::from("/opt/data/work"));

    let broker = FakeBroker::default();
    broker.schedule(1, "ok");
    let args = job_file(&root, &job_doc(UUID4));

    let (code, _stdout, stderr) = run_high(args, cfg, broker.clone()).await;
    assert_eq!(code, 0, "stderr: {stderr}");
    assert!(stderr.is_empty(), "unexpected stderr: {stderr}");
    assert_eq!(broker.job_publish_count(), 1, "the job must be published");
}

#[tokio::test]
async fn client_mode_still_refuses_a_lexical_project_escape() {
    let root = TempRoot::new("client-project-escape");
    let mut cfg = Config::for_tests(root.path().to_path_buf());
    cfg.client_mode = true;
    let broker = FakeBroker::default();
    let mut doc = job_doc(UUID4);
    doc["project"] = json!("../escape");

    let (code, stdout, stderr) = run_high(job_file(&root, &doc), cfg, broker.clone()).await;
    assert_eq!(code, 4);
    assert_eq!(stderr, "mqtt-req: bad_project\n");
    assert!(stdout.is_empty());
    assert!(broker.log().is_empty(), "refusal must publish nothing");
}

#[tokio::test]
async fn client_mode_forwards_tools_when_allowed_tools_is_unset() {
    let cfg = client_config(&[("MQTT_HOST", "broker"), ("MQTT_PORT", "1883")]);
    assert!(cfg.allowed_tools.is_empty(), "unset is the client sentinel");
    let broker = FakeBroker::default();
    broker.schedule(1, "ok");
    let args = CallerArgs {
        project: Some("proj".to_string()),
        task: Some("do the thing".to_string()),
        tools: Some("read,bash,edit,write".to_string()),
        ..CallerArgs::default()
    };

    let (code, _stdout, stderr) = run_high(args, cfg, broker.clone()).await;
    assert_eq!(code, 0, "stderr: {stderr}");
    let published = broker.job_publishes();
    assert_eq!(published.len(), 1);
    let job: Value = serde_json::from_slice(&published[0].0).expect("job JSON");
    assert_eq!(job["tools"], "read,bash,edit,write");
}

#[tokio::test]
async fn client_mode_enforces_an_explicit_allowed_tools_list() {
    let cfg = client_config(&[
        ("MQTT_HOST", "broker"),
        ("MQTT_PORT", "1883"),
        ("ALLOWED_TOOLS", "read,bash"),
    ]);
    let broker = FakeBroker::default();
    let args = CallerArgs {
        project: Some("proj".to_string()),
        task: Some("do the thing".to_string()),
        tools: Some("edit".to_string()),
        ..CallerArgs::default()
    };

    let (code, stdout, stderr) = run_high(args, cfg, broker.clone()).await;
    assert_eq!(code, 4);
    assert_eq!(stderr, "mqtt-req: bad_tools\n");
    assert!(stdout.is_empty());
    assert!(broker.log().is_empty(), "refusal must publish nothing");
}

#[test]
fn client_env_file_supplies_legacy_broker_names_and_environment_wins() {
    let root = TempRoot::new("client-env-file");
    let env_file = root.write(
        ".env",
        concat!(
            "# the deployed box keeps these here\n",
            "MQTT_HERMES_URL=\"tcp://mqtt.intra.swindle.casa:1883\"\n",
            "MQTT_HERMES_USER='operator'\n",
            "MQTT_HERMES_PASSWORD=s3cret\n",
        ),
    );

    let empty: BTreeMap<String, String> = BTreeMap::new();
    let cfg = Config::from_client_lookup_with_env_file(
        None,
        None,
        |name| empty.get(name).cloned(),
        &env_file,
    )
    .expect("env-file config");
    assert!(cfg.client_mode);
    assert_eq!(cfg.mqtt_host, "mqtt.intra.swindle.casa");
    assert_eq!(cfg.mqtt_port, 1883);
    assert_eq!(cfg.mqtt_username.as_deref(), Some("operator"));
    assert_eq!(cfg.mqtt_password.as_deref(), Some("s3cret"));

    let overrides = env_map(&[
        ("MQTT_HOST", "other.broker"),
        ("MQTT_PORT", "1999"),
        ("MQTT_USERNAME", "other-user"),
        ("MQTT_PASSWORD", "other-pass"),
    ]);
    let cfg = Config::from_client_lookup_with_env_file(
        None,
        None,
        |name| overrides.get(name).cloned(),
        &env_file,
    )
    .expect("overridden config");
    assert_eq!(cfg.mqtt_host, "other.broker");
    assert_eq!(cfg.mqtt_port, 1999);
    assert_eq!(cfg.mqtt_username.as_deref(), Some("other-user"));
    assert_eq!(cfg.mqtt_password.as_deref(), Some("other-pass"));
}

#[test]
fn bridge_validation_still_requires_the_project_directory() {
    let root = TempRoot::new("bridge-absent-project");
    let cfg = Config::for_tests(root.path().to_path_buf());
    assert!(!cfg.client_mode);

    let refusal = validate_job(&job_bytes(&job_doc(UUID4)), &cfg)
        .expect_err("a non-existent project is still a bad_project on the bridge");
    assert_eq!(refusal.reason, Reason::BadProject);
}

// -- argv[0] dispatch and usage before configuration ------------------------

#[cfg(unix)]
fn mqtt_req_symlink(root: &TempRoot) -> PathBuf {
    let link = root.path().join("mqtt-req");
    std::os::unix::fs::symlink(env!("CARGO_BIN_EXE_external-coder"), &link)
        .expect("create mqtt-req symlink");
    link
}

#[cfg(unix)]
#[test]
fn a_symlink_named_mqtt_req_runs_the_client_without_bridge_env() {
    let root = TempRoot::new("argv0");
    let link = mqtt_req_symlink(&root);

    let output = Command::new(&link)
        .arg("--help")
        .env_clear()
        .output()
        .expect("run mqtt-req");

    assert_eq!(output.status.code(), Some(0));
    let stdout = String::from_utf8(output.stdout).expect("utf8 stdout");
    assert!(
        stdout.contains("usage: mqtt-req"),
        "client usage was not printed: {stdout}"
    );
    let stderr = String::from_utf8(output.stderr).expect("utf8 stderr");
    assert!(
        !stderr.contains("MQTT_HOST is required"),
        "bridge body ran instead of the client: {stderr}"
    );
}

#[cfg(unix)]
#[test]
fn a_bare_mqtt_req_symlink_prints_client_usage() {
    let root = TempRoot::new("argv0-bare");
    let link = mqtt_req_symlink(&root);

    let output = Command::new(&link)
        .env_clear()
        .output()
        .expect("run bare mqtt-req");

    assert_eq!(output.status.code(), Some(0));
    let stdout = String::from_utf8(output.stdout).expect("utf8 stdout");
    assert!(
        stdout.contains("usage: mqtt-req"),
        "client usage was not printed: {stdout}"
    );
    let stderr = String::from_utf8(output.stderr).expect("utf8 stderr");
    assert!(
        !stderr.contains("MQTT_HOST is required"),
        "bridge config ran instead of the client usage: {stderr}"
    );
}

#[test]
fn bare_external_coder_prints_dispatch_usage_without_config() {
    let output = Command::new(env!("CARGO_BIN_EXE_external-coder"))
        .env_clear()
        .output()
        .expect("run bare external-coder");

    assert_eq!(output.status.code(), Some(0));
    let stdout = String::from_utf8(output.stdout).expect("utf8 stdout");
    assert!(
        stdout.contains("usage: external-coder {bridge,req,run,status,parse}"),
        "dispatch usage was not printed: {stdout}"
    );
    assert!(output.stderr.is_empty());
}

#[test]
fn external_coder_help_prints_dispatch_usage_without_config() {
    for flag in ["--help", "-h"] {
        let output = Command::new(env!("CARGO_BIN_EXE_external-coder"))
            .arg(flag)
            .env_clear()
            .output()
            .expect("run external-coder help");

        assert_eq!(output.status.code(), Some(0), "flag: {flag}");
        let stdout = String::from_utf8(output.stdout).expect("utf8 stdout");
        assert!(
            stdout.contains("usage: external-coder {bridge,req,run,status,parse}"),
            "dispatch usage was not printed for {flag}: {stdout}"
        );
        assert!(output.stderr.is_empty(), "flag: {flag}");
    }
}

#[test]
fn req_subcommand_help_and_bare_invocation_print_client_usage() {
    for args in [&[][..], &["--help"][..]] {
        let output = Command::new(env!("CARGO_BIN_EXE_external-coder"))
            .arg("req")
            .args(args)
            .env_clear()
            .output()
            .expect("run external-coder req");

        assert_eq!(output.status.code(), Some(0), "args: {args:?}");
        let stdout = String::from_utf8(output.stdout).expect("utf8 stdout");
        assert!(
            stdout.contains("usage: mqtt-req"),
            "client usage was not printed: {stdout}"
        );
        assert!(output.stderr.is_empty(), "args: {args:?}");
    }
}

#[test]
fn bridge_help_prints_usage_without_config() {
    let output = Command::new(env!("CARGO_BIN_EXE_external-coder"))
        .args(["bridge", "--help"])
        .env_clear()
        .output()
        .expect("run external-coder bridge help");

    assert_eq!(output.status.code(), Some(0));
    let stdout = String::from_utf8(output.stdout).expect("utf8 stdout");
    assert!(stdout.contains("usage: external-coder bridge"), "{stdout}");
    assert!(output.stderr.is_empty());
}

#[test]
fn missing_bridge_config_names_the_variable_and_mode() {
    let output = Command::new(env!("CARGO_BIN_EXE_external-coder"))
        .arg("bridge")
        .env_clear()
        .output()
        .expect("run external-coder bridge");

    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8(output.stderr).expect("utf8 stderr");
    assert!(stderr.contains("MQTT_HOST"), "{stderr}");
    assert!(stderr.contains("bridge"), "{stderr}");
}

#[test]
fn missing_req_config_names_the_variable_and_mode() {
    let output = Command::new(env!("CARGO_BIN_EXE_external-coder"))
        .args(["req", "--project", "proj", "--task", "task"])
        .env_clear()
        // Keep the box's broker file out of the test: an unreadable env file
        // must leave MQTT_HOST unset rather than connecting to a live broker.
        .env(
            "EXTERNAL_CODER_ENV_FILE",
            "/nonexistent/external-coder-test.env",
        )
        .output()
        .expect("run external-coder req");

    assert_eq!(output.status.code(), Some(4));
    let stderr = String::from_utf8(output.stderr).expect("utf8 stderr");
    assert!(stderr.contains("MQTT_HOST"), "{stderr}");
    assert!(stderr.contains("req"), "{stderr}");
}

#[test]
fn an_unknown_subcommand_on_external_coder_is_exit_two() {
    let output = Command::new(env!("CARGO_BIN_EXE_external-coder"))
        .arg("bogus")
        .output()
        .expect("run external-coder");
    assert_eq!(output.status.code(), Some(2));
    assert!(!output.stderr.is_empty());
}

#[test]
fn run_without_arguments_is_a_usage_error() {
    let output = Command::new(env!("CARGO_BIN_EXE_external-coder"))
        .arg("run")
        .output()
        .expect("run external-coder run");
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        String::from_utf8(output.stderr).unwrap(),
        "external-coder: usage: external-coder run <project-dir> <task-file|-> [--dry-run]\n"
    );
}
