//! The `mqtt-req` client: build a job, subscribe, publish, wait for a receipt.
//!
//! The transport is a trait so the request loop can be driven by an in-memory
//! broker in tests. The real implementation wraps rumqttc v5 and waits for the
//! SUBACK before returning from `subscribe`, which is what makes
//! subscribe-before-publish meaningful.

use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::io::{self, Write};
use std::time::Duration;

use rumqttc::v5::mqttbytes::v5::{Publish, SubscribeReasonCode};
use rumqttc::v5::mqttbytes::QoS;
use rumqttc::v5::{AsyncClient, Event, EventLoop, Incoming, MqttOptions};
use serde_json::{Map, Number, Value};
use tokio::time::Instant;
use uuid::Uuid;

use crate::config::{Config, Topics};
use crate::receipt::result_topic_for;
use crate::validate::{validate_job, Job};

/// The reference's default grace after the job timeout.
pub const DEFAULT_GRACE_S: f64 = 60.0;
/// One initial publish plus this many republishes.
pub const MAX_REPUBLISHES: u32 = 6;
/// Production republish cadence.
pub const REPUBLISH_PERIOD: Duration = Duration::from_secs(10);

// -- transport --------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransportError(pub String);

impl fmt::Display for TransportError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for TransportError {}

impl From<rumqttc::v5::ClientError> for TransportError {
    fn from(error: rumqttc::v5::ClientError) -> Self {
        Self(error.to_string())
    }
}

impl From<rumqttc::v5::ConnectionError> for TransportError {
    fn from(error: rumqttc::v5::ConnectionError) -> Self {
        Self(error.to_string())
    }
}

/// One inbound PUBLISH. `new` is for the test broker; the real transport keeps
/// the packet so `ack` can send the PUBACK with the matching packet id.
#[derive(Clone, Debug)]
pub struct Message {
    pub topic: String,
    pub payload: Vec<u8>,
    pub retain: bool,
    packet: Option<Publish>,
}

impl Message {
    pub fn new(topic: impl Into<String>, payload: impl Into<Vec<u8>>) -> Self {
        Self {
            topic: topic.into(),
            payload: payload.into(),
            retain: false,
            packet: None,
        }
    }

    fn from_publish(publish: Publish) -> Self {
        Self {
            topic: String::from_utf8_lossy(&publish.topic).into_owned(),
            payload: publish.payload.to_vec(),
            retain: publish.retain,
            packet: Some(publish),
        }
    }
}

#[allow(async_fn_in_trait)]
pub trait Transport {
    async fn subscribe(&mut self, topic: &str) -> Result<(), TransportError>;
    async fn publish(
        &mut self,
        topic: &str,
        payload: Vec<u8>,
        retain: bool,
    ) -> Result<(), TransportError>;
    /// `None` on timeout, as the reference's `nextMessage`.
    async fn next_message(&mut self, wait: Duration) -> Result<Option<Message>, TransportError>;
    fn ack(&mut self, message: Message);
    async fn close(&mut self);
}

/// rumqttc v5 transport. Inbound publishes wait for our `ack` because the
/// client is configured for manual acknowledgements.
pub struct MqttTransport {
    client: AsyncClient,
    eventloop: EventLoop,
    pending: VecDeque<Message>,
}

impl MqttTransport {
    pub async fn connect(cfg: &Config) -> Result<Self, TransportError> {
        let client_id = caller_client_id(
            cfg.job_topic.split('/').next().unwrap_or("req"),
            std::process::id(),
            crate::mqtt::random_nonce(),
        );
        let mut options = MqttOptions::new(client_id, cfg.mqtt_host.clone(), cfg.mqtt_port);
        options.set_keep_alive(Duration::from_secs(30));
        options.set_clean_start(true);
        options.set_manual_acks(true);
        // Unset, rumqttc sizes `outgoing_pub` at u16::MAX slots (14,336 kB).
        options.set_outgoing_inflight_upper_limit(64);
        options.set_session_expiry_interval(Some(0));
        if let Some(username) = &cfg.mqtt_username {
            options.set_credentials(
                username.clone(),
                cfg.mqtt_password.clone().unwrap_or_default(),
            );
        }

        let (client, eventloop) = AsyncClient::new(options, 64);
        let mut transport = Self {
            client,
            eventloop,
            pending: VecDeque::new(),
        };

        // A connect failure must surface here, before the caller constructs a
        // subscription, so it can be reported as `cannot connect`.
        loop {
            match transport.eventloop.poll().await? {
                Event::Incoming(Incoming::ConnAck(_)) => return Ok(transport),
                Event::Incoming(Incoming::Publish(publish)) => {
                    transport.pending.push_back(Message::from_publish(publish));
                }
                _ => {}
            }
        }
    }
}

/// The `mqtt-req` caller's MQTT client id.
///
/// The old bare `mqtt-req-{pid}` collided between containers that all run as
/// PID 1. Scope it by topic namespace and add a random suffix, using the same
/// sanitization rules as the bridge's id.
pub fn caller_client_id(namespace: &str, pid: u32, nonce: u32) -> String {
    let sanitized = crate::mqtt::sanitize_client_namespace(namespace);
    format!("ec-req-{sanitized}-{pid}-{nonce:08x}")
}

impl Transport for MqttTransport {
    async fn subscribe(&mut self, topic: &str) -> Result<(), TransportError> {
        self.client
            .subscribe(topic, QoS::AtLeastOnce)
            .await
            .map_err(|error| TransportError(error.to_string()))?;

        // Poll until the broker acknowledges the subscription. Returning after
        // merely enqueuing the SUBSCRIBE would let a fast receipt be missed.
        loop {
            match self.eventloop.poll().await? {
                Event::Incoming(Incoming::SubAck(ack)) => {
                    if ack
                        .return_codes
                        .iter()
                        .any(|code| !matches!(code, SubscribeReasonCode::Success(_)))
                    {
                        return Err(TransportError(format!("subscribe {} was refused", topic)));
                    }
                    return Ok(());
                }
                Event::Incoming(Incoming::Publish(publish)) => {
                    self.pending.push_back(Message::from_publish(publish));
                }
                _ => {}
            }
        }
    }

    async fn publish(
        &mut self,
        topic: &str,
        payload: Vec<u8>,
        retain: bool,
    ) -> Result<(), TransportError> {
        self.client
            .publish(topic, QoS::AtLeastOnce, retain, payload)
            .await
            .map_err(|error| TransportError(error.to_string()))?;

        // Drain the event loop until the QoS 1 PUBACK, buffering any receipt
        // that arrives first. This also guarantees the retained clear is
        // actually on the wire before `request` returns.
        loop {
            match self.eventloop.poll().await? {
                Event::Incoming(Incoming::PubAck(_)) => return Ok(()),
                Event::Incoming(Incoming::Publish(publish)) => {
                    self.pending.push_back(Message::from_publish(publish));
                }
                _ => {}
            }
        }
    }

    async fn next_message(&mut self, wait: Duration) -> Result<Option<Message>, TransportError> {
        if let Some(message) = self.pending.pop_front() {
            return Ok(Some(message));
        }

        let deadline = Instant::now() + wait;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(None);
            }
            match tokio::time::timeout(remaining, self.eventloop.poll()).await {
                Err(_) => return Ok(None),
                Ok(Err(error)) => return Err(error.into()),
                Ok(Ok(Event::Incoming(Incoming::Publish(publish)))) => {
                    return Ok(Some(Message::from_publish(publish)));
                }
                Ok(Ok(_)) => {}
            }
        }
    }

    fn ack(&mut self, message: Message) {
        if let Some(publish) = &message.packet {
            // `try_ack` only enqueues; the next poll (or close) flushes it.
            let _ = self.client.try_ack(publish);
        }
    }

    async fn close(&mut self) {
        let _ = self.client.disconnect().await;
        let _ = tokio::time::timeout(Duration::from_millis(100), self.eventloop.poll()).await;
    }
}

// -- argv and job construction ---------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct CallerArgs {
    pub job_file: Option<String>,
    pub project: Option<String>,
    pub task: Option<String>,
    pub tools: Option<String>,
    pub timeout: Option<i64>,
    pub max_cost: Option<f64>,
    pub token: Option<String>,
    pub quiet_claimed: bool,
    pub host: Option<String>,
    pub port: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageError(pub String);

impl fmt::Display for UsageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for UsageError {}

pub fn usage() -> String {
    let topics = Topics::from_env().unwrap_or_default();
    usage_for(&topics)
}

/// As [`usage`], with already-resolved topics so help does not need a broker.
pub fn usage_for(topics: &Topics) -> String {
    format!(
        concat!(
            "usage: mqtt-req [-h] [--project PROJECT] [--task TASK] [--tools TOOLS]\n",
            "                 [--timeout TIMEOUT] [--max-cost MAX_COST] [--job-file JOB]\n",
            "                 [--token TOKEN] [--quiet-claimed] [--host HOST] [--port PORT]\n",
            "                 [JOB.json]\n",
            "\n",
            "Submit a job to {} and wait for its receipt on {}<job_id>.\n",
            "Topics: job={}; result={}<job_id>; invalid={}; heartbeat={}"
        ),
        topics.job_topic,
        topics.result_prefix,
        topics.job_topic,
        topics.result_prefix,
        topics.invalid_result_topic,
        topics.heartbeat_topic
    )
}

fn int_value(raw: &str, name: &str) -> Result<i64, UsageError> {
    let digits = raw
        .strip_prefix('+')
        .or_else(|| raw.strip_prefix('-'))
        .unwrap_or(raw);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(UsageError(format!(
            "argument --{}: invalid int value: '{}'",
            name, raw
        )));
    }
    raw.parse::<i64>()
        .map_err(|_| UsageError(format!("argument --{}: invalid int value: '{}'", name, raw)))
}

fn float_value(raw: &str, name: &str) -> Result<f64, UsageError> {
    let parsed = raw.trim().parse::<f64>().ok();
    match parsed {
        Some(value) if raw.trim() != "" && value.is_finite() => Ok(value),
        _ => Err(UsageError(format!(
            "argument --{}: invalid float value: '{}'",
            name, raw
        ))),
    }
}

/// Parse the caller's subset of argparse, preserving its messages and `--opt=value`.
pub fn parse_args(argv: &[String]) -> Result<(CallerArgs, bool), UsageError> {
    let mut args = CallerArgs::default();
    let mut positionals: Vec<String> = Vec::new();
    let mut help = false;
    let mut index = 0;

    while index < argv.len() {
        let argument = &argv[index];
        if argument == "--" {
            positionals.extend(argv[index + 1..].iter().cloned());
            break;
        }
        if argument == "-h" || argument == "--help" {
            help = true;
            index += 1;
            continue;
        }
        if !argument.starts_with('-') || argument == "-" {
            positionals.push(argument.clone());
            index += 1;
            continue;
        }

        let body = argument
            .strip_prefix("--")
            .or_else(|| argument.strip_prefix('-'))
            .unwrap_or(argument);
        let (name, inline) = match body.split_once('=') {
            Some((name, value)) => (name, Some(value.to_string())),
            None => (body, None),
        };

        let takes_value = !matches!(name, "quiet-claimed" | "help");
        if !matches!(
            name,
            "project"
                | "task"
                | "tools"
                | "timeout"
                | "max-cost"
                | "job-file"
                | "token"
                | "quiet-claimed"
                | "host"
                | "port"
                | "help"
        ) {
            return Err(UsageError(format!("unrecognized arguments: {}", argument)));
        }
        if !takes_value {
            if let Some(value) = inline {
                return Err(UsageError(format!(
                    "argument --{}: ignored explicit argument '{}'",
                    name, value
                )));
            }
        }

        let take_raw = |index: &mut usize| -> Result<String, UsageError> {
            if let Some(value) = inline.clone() {
                return Ok(value);
            }
            if *index + 1 >= argv.len() {
                return Err(UsageError(format!(
                    "argument --{}: expected one argument",
                    name
                )));
            }
            *index += 1;
            Ok(argv[*index].clone())
        };

        match name {
            "project" => args.project = Some(take_raw(&mut index)?),
            "task" => args.task = Some(take_raw(&mut index)?),
            "tools" => args.tools = Some(take_raw(&mut index)?),
            "timeout" => {
                let raw = take_raw(&mut index)?;
                args.timeout = Some(int_value(&raw, name)?);
            }
            "max-cost" => {
                let raw = take_raw(&mut index)?;
                args.max_cost = Some(float_value(&raw, name)?);
            }
            "job-file" => args.job_file = Some(take_raw(&mut index)?),
            "token" => args.token = Some(take_raw(&mut index)?),
            "host" => args.host = Some(take_raw(&mut index)?),
            "port" => {
                let raw = take_raw(&mut index)?;
                args.port = Some(int_value(&raw, name)?);
            }
            "quiet-claimed" => args.quiet_claimed = true,
            "help" => help = true,
            _ => unreachable!(),
        }
        index += 1;
    }

    if !positionals.is_empty() {
        // A bare positional is the job file, exactly as in the reference.
        args.job_file = Some(positionals[0].clone());
    }
    if positionals.len() > 1 {
        return Err(UsageError(format!(
            "unrecognized arguments: {}",
            positionals[1..].join(" ")
        )));
    }

    Ok((args, help))
}

/// Rebuild a JSON number the way `JSON.stringify(JSON.parse(...))` would.
fn normalise_number(number: &Number) -> Value {
    if let Some(value) = number.as_f64() {
        // Only the exactly-representable safe-integer range; beyond it a float
        // is what JavaScript prints too.
        const SAFE: f64 = 9_007_199_254_740_992.0;
        if value.is_finite() && value.fract() == 0.0 && (-SAFE..=SAFE).contains(&value) {
            return Value::Number(Number::from(value as i64));
        }
    }
    Value::Number(number.clone())
}

/// Sort objects (serde_json's default map) and turn integral floats into ints.
pub fn normalise_numbers(value: &Value) -> Value {
    match value {
        Value::Array(items) => Value::Array(items.iter().map(normalise_numbers).collect()),
        Value::Object(object) => {
            let mut out = Map::new();
            for (key, item) in object {
                out.insert(key.clone(), normalise_numbers(item));
            }
            Value::Object(out)
        }
        Value::Number(number) => normalise_number(number),
        other => other.clone(),
    }
}

/// A v4 UUID. `uuid`'s v4 feature would add a second `getrandom` generation to
/// the lockfile, so read the kernel's random bytes and set the version/variant
/// bits here instead.
pub(crate) fn uuid4() -> String {
    let mut bytes = [0u8; 16];
    let random = std::fs::File::open("/dev/urandom")
        .and_then(|mut file| {
            use std::io::Read;
            file.read_exact(&mut bytes)
        })
        .is_ok();
    if !random {
        // Only reachable on a system without /dev/urandom. A time/pid mix keeps
        // the format and version valid rather than panicking during a submit.
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let mut state = nanos as u64 ^ (std::process::id() as u64).rotate_left(32);
        for chunk in bytes.chunks_mut(8) {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let word = state.to_le_bytes();
            chunk.copy_from_slice(&word[..chunk.len()]);
        }
    }
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes).to_string()
}

/// Port of `build_job`: base first, flag overrides, then defaults.
pub fn build_job(args: &CallerArgs, base: Value) -> Value {
    let mut job = match base {
        Value::Object(object) => object,
        _ => Map::new(),
    };

    if let Some(project) = &args.project {
        job.insert("project".to_string(), Value::String(project.clone()));
    }
    if let Some(task) = &args.task {
        job.insert("task".to_string(), Value::String(task.clone()));
    }
    if let Some(tools) = &args.tools {
        job.insert("tools".to_string(), Value::String(tools.clone()));
    }
    if let Some(timeout) = args.timeout {
        job.insert("timeout_s".to_string(), Value::from(timeout));
    }
    if let Some(max_cost) = args.max_cost {
        job.insert(
            "max_cost_usd".to_string(),
            Value::Number(Number::from_f64(max_cost).unwrap_or_else(|| Number::from(0))),
        );
    }
    if let Some(token) = &args.token {
        job.insert("token".to_string(), Value::String(token.clone()));
    }

    if !job.contains_key("v") {
        job.insert("v".to_string(), Value::from(1));
    }
    if !job.contains_key("job_id") {
        job.insert("job_id".to_string(), Value::String(uuid4()));
    }
    if !job.contains_key("tools") {
        job.insert("tools".to_string(), Value::String("read,bash".to_string()));
    }
    if !job.contains_key("timeout_s") {
        job.insert("timeout_s".to_string(), Value::from(900));
    }
    if !job.contains_key("max_cost_usd") {
        job.insert("max_cost_usd".to_string(), Value::from(3.0));
    }

    normalise_numbers(&Value::Object(job))
}

/// Compact sorted JSON bytes, with JavaScript-style integral numbers.
pub fn job_bytes(job: &Value) -> Vec<u8> {
    serde_json::to_vec(&normalise_numbers(job)).unwrap_or_else(|_| b"{}".to_vec())
}

// -- request loop -----------------------------------------------------------

pub struct RequestOptions<'a, W: Write + ?Sized = dyn Write> {
    pub timeout_s: Option<f64>,
    pub grace_s: Option<f64>,
    pub quiet_claimed: bool,
    pub republish_period: Duration,
    pub out: &'a mut W,
}

pub fn grace_seconds() -> f64 {
    let raw = match std::env::var("PI_RUNNER_CALLER_GRACE_S") {
        Ok(value) => value,
        Err(_) => return DEFAULT_GRACE_S,
    };
    raw.parse::<f64>()
        .ok()
        .filter(|value| value.is_finite())
        .unwrap_or(DEFAULT_GRACE_S)
}

fn truthy(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => false,
        Some(Value::Bool(value)) => *value,
        Some(Value::Number(number)) => number.as_f64().map(|n| n != 0.0).unwrap_or(false),
        Some(Value::String(value)) => !value.is_empty(),
        Some(Value::Array(items)) => !items.is_empty(),
        Some(Value::Object(object)) => !object.is_empty(),
    }
}

fn pretty(value: &Value) -> String {
    serde_json::to_string_pretty(&normalise_numbers(value)).unwrap_or_else(|_| "{}".to_string())
}

fn compact(value: &Value) -> String {
    serde_json::to_string(&normalise_numbers(value)).unwrap_or_else(|_| "{}".to_string())
}

/// Submit, wait, clear and print. `Err` is a transport failure (exit 4).
pub async fn request<T: Transport, W: Write + ?Sized>(
    transport: &mut T,
    job: &Value,
    job_id: &str,
    options: RequestOptions<'_, W>,
) -> Result<i32, TransportError> {
    let topics = Topics::default();
    request_with_topics(transport, job, job_id, &topics, options).await
}

/// As [`request`], using the topics resolved into the client configuration.
pub async fn request_on<T: Transport, W: Write + ?Sized>(
    transport: &mut T,
    job: &Value,
    job_id: &str,
    cfg: &Config,
    options: RequestOptions<'_, W>,
) -> Result<i32, TransportError> {
    let topics = Topics {
        job_topic: cfg.job_topic.clone(),
        result_prefix: cfg.result_prefix.clone(),
        invalid_result_topic: cfg.invalid_result_topic.clone(),
        heartbeat_topic: cfg.heartbeat_topic.clone(),
    };
    request_with_topics(transport, job, job_id, &topics, options).await
}

async fn request_with_topics<T: Transport, W: Write + ?Sized>(
    transport: &mut T,
    job: &Value,
    job_id: &str,
    topics: &Topics,
    options: RequestOptions<'_, W>,
) -> Result<i32, TransportError> {
    let RequestOptions {
        timeout_s,
        grace_s,
        quiet_claimed,
        republish_period,
        out,
    } = options;

    let topic = result_topic_for(
        job_id,
        &topics.result_prefix,
        &topics.invalid_result_topic,
    );
    let job_topic = topics.job_topic.as_str();
    let body = job_bytes(job);
    let limit = timeout_s.unwrap_or_else(|| {
        job.get("timeout_s")
            .and_then(Value::as_f64)
            .unwrap_or(900.0)
    });
    let grace = grace_s.unwrap_or_else(grace_seconds);
    let total = (limit + grace).max(0.0);

    transport.subscribe(&topic).await?;
    transport.publish(job_topic, body.clone(), false).await?;

    let deadline = Instant::now() + Duration::from_secs_f64(total);
    let mut last_republish = Instant::now();
    let mut republishes = 0u32;
    let mut claimed = false;

    loop {
        let now = Instant::now();
        if now >= deadline {
            break;
        }

        if !claimed && republishes < MAX_REPUBLISHES {
            let next = last_republish + republish_period;
            if now >= next {
                republishes += 1;
                last_republish = Instant::now();
                if let Err(error) = transport.publish(job_topic, body.clone(), false).await {
                    // A failed republish is logged and not fatal: the deadline
                    // remains the authority.
                    eprintln!("mqtt-req: republish: {error}");
                }
                continue;
            }
        }

        let until_deadline = deadline.saturating_duration_since(now);
        let wait = if !claimed && republishes < MAX_REPUBLISHES {
            let next = last_republish + republish_period;
            if next < deadline {
                next.saturating_duration_since(now)
            } else {
                until_deadline
            }
        } else {
            until_deadline
        };
        // A zero wait would spin; one millisecond cannot hide the deadline for
        // the production cadence.
        let wait = if wait.is_zero() {
            Duration::from_millis(1)
        } else {
            wait
        };

        let message = match transport.next_message(wait).await? {
            Some(message) => message,
            None => continue,
        };

        if message.topic != topic {
            transport.ack(message);
            continue;
        }
        let receipt: Value = match serde_json::from_slice(&message.payload) {
            Ok(Value::Object(object)) => Value::Object(object),
            _ => {
                transport.ack(message);
                continue;
            }
        };
        let state = receipt
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();

        if state == "claimed" {
            claimed = true;
            if !quiet_claimed {
                let _ = writeln!(out, "{}", compact(&receipt));
            }
            transport.ack(message);
            continue;
        }

        if state == "ok" || state == "error" {
            // Clear before printing, so a slow reader cannot leave the next
            // caller with this receipt.
            transport.publish(&topic, Vec::new(), true).await?;
            let _ = writeln!(out, "{}", pretty(&receipt));
            transport.ack(message);
            return Ok(if state == "ok" { 0 } else { 1 });
        }

        // Malformed or unknown states are ignored; the deadline is the authority.
        transport.ack(message);
    }

    let _ = writeln!(out, "no receipt {}", job_id);
    Ok(3)
}

// -- high-level caller ------------------------------------------------------

pub struct Io<'a> {
    pub out: &'a mut dyn Write,
    pub err: &'a mut dyn Write,
}

fn read_job_file(path: &str, err: &mut dyn Write) -> Result<Value, i32> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) => {
            let _ = writeln!(err, "mqtt-req: cannot read {}: {}", path, error);
            return Err(2);
        }
    };
    match serde_json::from_slice::<Value>(&bytes) {
        Ok(Value::Object(object)) => Ok(Value::Object(object)),
        Ok(_) => {
            let _ = writeln!(err, "mqtt-req: {} is not a JSON object", path);
            Err(2)
        }
        Err(error) => {
            let _ = writeln!(err, "mqtt-req: cannot read {}: {}", path, error);
            Err(2)
        }
    }
}

/// Run one caller invocation with an injected connector. Returns the exit code.
pub async fn run_call<T, F, Fut>(
    args: CallerArgs,
    cfg: Config,
    connector: F,
    io: &mut Io<'_>,
) -> i32
where
    T: Transport,
    F: FnOnce(&Config) -> Fut,
    Fut: Future<Output = Result<T, TransportError>>,
{
    let base = match args.job_file.as_deref() {
        Some(path) => match read_job_file(path, io.err) {
            Ok(base) => base,
            Err(code) => return code,
        },
        None => {
            if args.project.is_none() || args.task.is_none() {
                let _ = writeln!(
                    io.err,
                    "mqtt-req: give a job file or both --project and --task"
                );
                return 2;
            }
            Value::Object(Map::new())
        }
    };

    let job = build_job(&args, base);
    if !truthy(job.get("project")) || !truthy(job.get("task")) {
        let _ = writeln!(io.err, "mqtt-req: project and task are required");
        return 2;
    }

    let body = job_bytes(&job);
    let validated: Job = match validate_job(&body, &cfg) {
        Ok(job) => job,
        Err(refusal) => {
            let _ = writeln!(io.err, "mqtt-req: {}", refusal.reason.code());
            return 4;
        }
    };

    let mut transport = match connector(&cfg).await {
        Ok(transport) => transport,
        Err(error) => {
            let _ = writeln!(io.err, "mqtt-req: cannot connect: {}", error);
            return 4;
        }
    };

    let result = request_on(
        &mut transport,
        &job,
        &validated.job_id,
        &cfg,
        RequestOptions {
            timeout_s: Some(validated.timeout_s as f64),
            grace_s: None,
            quiet_claimed: args.quiet_claimed,
            republish_period: REPUBLISH_PERIOD,
            out: &mut *io.out,
        },
    )
    .await;
    transport.close().await;

    match result {
        Ok(code) => code,
        Err(error) => {
            let _ = writeln!(io.err, "mqtt-req: {}", error);
            4
        }
    }
}

/// Build the validation config from the environment and the broker flags.
pub async fn async_main(args: CallerArgs) -> i32 {
    let mut stdout = io::stdout();
    let mut stderr = io::stderr();
    let mut io = Io {
        out: &mut stdout,
        err: &mut stderr,
    };

    // Usage errors come before broker configuration, as in the reference.
    if args.job_file.is_none() && (args.project.is_none() || args.task.is_none()) {
        let _ = writeln!(
            io.err,
            "mqtt-req: give a job file or both --project and --task"
        );
        return 2;
    }

    let port = match args.port {
        None => None,
        Some(value) => match u16::try_from(value) {
            Ok(port) if port > 0 => Some(port),
            _ => {
                let _ = writeln!(
                    io.err,
                    "mqtt-req: cannot connect: port {} is not a valid port",
                    value
                );
                return 4;
            }
        },
    };

    let mut cfg = match Config::from_client_env_with(args.host.clone(), port) {
        Ok(cfg) => cfg,
        Err(error) => {
            let _ = writeln!(io.err, "mqtt-req: req: {}", error);
            return 4;
        }
    };
    // Every `caller::main` invocation is the client; the bridge never comes
    // through here.
    cfg.client_mode = true;

    run_call(
        args,
        cfg,
        |cfg| {
            let cfg = cfg.clone();
            async move { MqttTransport::connect(&cfg).await }
        },
        &mut io,
    )
    .await
}

/// Parse argv, handle help/usage, then run. Returns the process exit code.
pub async fn main(argv: &[String]) -> i32 {
    if argv.is_empty() {
        println!("{}", usage());
        return 0;
    }

    let (args, help) = match parse_args(argv) {
        Ok(parsed) => parsed,
        Err(error) => {
            eprintln!("{}\n{}", usage(), error);
            return 2;
        }
    };
    if help {
        println!("{}", usage());
        return 0;
    }
    async_main(args).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn caller_client_id_is_namespace_scoped_and_sanitized() {
        let coder = caller_client_id("coder", 1, 0xdead_beef);
        let dsh = caller_client_id("dsh", 1, 0xdead_beef);
        assert_eq!(coder, "ec-req-coder-1-deadbeef");
        assert_eq!(dsh, "ec-req-dsh-1-deadbeef");
        assert_ne!(coder, dsh, "same pid in two namespaces must not collide");
        assert_ne!(
            caller_client_id("dsh", 1, 1),
            caller_client_id("dsh", 1, 2)
        );

        let long = "a".repeat(90);
        for namespace in ["dsh strange/#+ns", "", "/leading", long.as_str()] {
            let id = caller_client_id(namespace, 1, 3);
            assert!(
                id.chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'),
                "invalid character in {id}"
            );
            assert!(id.len() <= 64, "client id too long: {id}");
            assert!(id.starts_with("ec-req-"), "{id}");
        }
        assert_eq!(caller_client_id("", 1, 0), "ec-req-ns-1-00000000");
    }
}
