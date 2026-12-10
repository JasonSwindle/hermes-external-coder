//! A deterministic in-process [`Client`] for tests and the operator smoke run.
//!
//! Selected with `BRIDGE_CLIENT=stub`. It delivers the job payload read from
//! `BRIDGE_STUB_JOB` (and any messages queued with [`StubClient::push_message`]),
//! and records every subscribe/publish/ack as JSON events, both in memory and,
//! when `BRIDGE_STUB_EVENTS` is set, appended to that file.

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::future::Future;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::Notify;

use crate::client::{AckHandle, Client, Message};
use crate::config::Topics;

type AckProbe = Arc<dyn Fn(&Message) + Send + Sync>;

#[derive(Clone)]
struct PendingMessage {
    topic: Option<String>,
    payload: Vec<u8>,
    retained: bool,
}

struct StubState {
    messages: Mutex<VecDeque<PendingMessage>>,
    pump_entered: AtomicBool,
    events: Mutex<Vec<Value>>,
    events_path: Option<PathBuf>,
    events_file: Mutex<Option<BufWriter<File>>>,
    done: Notify,
    done_flag: AtomicBool,
    publish_count: AtomicUsize,
    ack_count: AtomicUsize,
    on_ack: Mutex<Option<AckProbe>>,
}

#[derive(Clone)]
pub struct StubClient {
    state: Arc<StubState>,
}

impl Default for StubClient {
    fn default() -> Self {
        Self::new(Vec::<u8>::new(), None)
    }
}

impl StubClient {
    /// Build a stub that delivers `job` once. Events are kept in memory and, when
    /// `events_path` is supplied, written to that file as JSON lines.
    pub fn new(job: impl Into<Vec<u8>>, events_path: Option<PathBuf>) -> Self {
        Self::build(job, events_path, false)
    }

    fn build(job: impl Into<Vec<u8>>, events_path: Option<PathBuf>, retained: bool) -> Self {
        let events_file = events_path.as_deref().and_then(open_events);
        let mut messages = VecDeque::new();
        messages.push_back(PendingMessage {
            topic: None,
            payload: job.into(),
            retained,
        });
        Self {
            state: Arc::new(StubState {
                messages: Mutex::new(messages),
                pump_entered: AtomicBool::new(false),
                events: Mutex::new(Vec::new()),
                events_path,
                events_file: Mutex::new(events_file),
                done: Notify::new(),
                done_flag: AtomicBool::new(false),
                publish_count: AtomicUsize::new(0),
                ack_count: AtomicUsize::new(0),
                on_ack: Mutex::new(None),
            }),
        }
    }

    /// A stub with nothing queued, for tests that only exercise heartbeats or
    /// incumbent detection. Publish still needs a `next_message` call first.
    pub fn empty() -> Self {
        let stub = Self::new(Vec::<u8>::new(), None);
        if let Ok(mut messages) = stub.state.messages.lock() {
            messages.clear();
        }
        stub
    }

    pub fn from_job(job: impl Into<Vec<u8>>) -> Self {
        Self::new(job, None)
    }

    pub fn with_events(job: impl Into<Vec<u8>>, events_path: impl Into<PathBuf>) -> Self {
        Self::new(job, Some(events_path.into()))
    }

    /// A stub that delivers `job` once as a retained job-topic message.
    pub fn deliver_retained(job: impl Into<Vec<u8>>) -> Self {
        Self::build(job, None, true)
    }

    /// Queue another inbound job, delivered after the messages already waiting.
    pub fn push_message(&self, job: impl Into<Vec<u8>>) {
        self.push_pending(None, job.into(), false);
    }

    /// Queue another inbound job as a retained message.
    pub fn push_retained(&self, job: impl Into<Vec<u8>>) {
        self.push_pending(None, job.into(), true);
    }

    /// Queue a message on an arbitrary topic, e.g. a retained heartbeat.
    pub fn push_message_on(
        &self,
        topic: impl Into<String>,
        payload: impl Into<Vec<u8>>,
        retained: bool,
    ) {
        self.push_pending(Some(topic.into()), payload.into(), retained);
    }

    fn push_pending(&self, topic: Option<String>, payload: Vec<u8>, retained: bool) {
        if let Ok(mut messages) = self.state.messages.lock() {
            messages.push_back(PendingMessage {
                topic,
                payload,
                retained,
            });
        }
    }

    /// `Some` exactly when `BRIDGE_CLIENT=stub`.
    pub fn from_env() -> Option<Arc<StubClient>> {
        if std::env::var("BRIDGE_CLIENT").ok().as_deref() != Some("stub") {
            return None;
        }
        let job = match std::env::var("BRIDGE_STUB_JOB") {
            Ok(path) => match std::fs::read(&path) {
                Ok(payload) => payload,
                Err(error) => {
                    eprintln!("stub: read BRIDGE_STUB_JOB={path}: {error}");
                    Vec::new()
                }
            },
            Err(_) => Vec::new(),
        };
        let events_path = std::env::var("BRIDGE_STUB_EVENTS").ok().map(PathBuf::from);
        Some(Arc::new(Self::new(job, events_path)))
    }

    pub fn events_path(&self) -> Option<&Path> {
        self.state.events_path.as_deref()
    }

    pub fn events(&self) -> Vec<Value> {
        self.state
            .events
            .lock()
            .map(|events| events.clone())
            .unwrap_or_default()
    }

    pub fn publish_count(&self) -> usize {
        self.state.publish_count.load(Ordering::SeqCst)
    }

    pub fn ack_count(&self) -> usize {
        self.state.ack_count.load(Ordering::SeqCst)
    }

    pub fn is_done(&self) -> bool {
        self.state.done_flag.load(Ordering::SeqCst)
    }

    /// Install a probe that runs at acknowledgement time, before the event is
    /// recorded. Tests use it to observe the ledger row the ack was waiting for.
    pub fn set_on_ack<F>(&self, hook: F)
    where
        F: Fn(&Message) + Send + Sync + 'static,
    {
        if let Ok(mut slot) = self.state.on_ack.lock() {
            *slot = Some(Arc::new(hook));
        }
    }

    pub fn on_ack<F>(&self, hook: F)
    where
        F: Fn(&Message) + Send + Sync + 'static,
    {
        self.set_on_ack(hook);
    }

    /// Kept for the parked-pump regression test. The stub always refuses to
    /// publish before the first `next_message`, so this is a no-op marker.
    pub fn require_next_message_before_publish(&self) {}

    /// Wait until a terminal receipt (`ok`/`error`) has been published.
    pub async fn wait_terminal(&self) {
        loop {
            if self.state.done_flag.load(Ordering::SeqCst) {
                return;
            }
            self.state.done.notified().await;
        }
    }

    /// Bounded form, handy when a failed run must not hang the caller.
    pub async fn wait_terminal_for(&self, timeout: Duration) -> bool {
        tokio::time::timeout(timeout, self.wait_terminal())
            .await
            .is_ok()
    }
}

/// Module-level spelling of [`StubClient::from_env`] for callers that do not
/// name the type first (`bridge_run`).
pub fn from_env() -> Option<Arc<StubClient>> {
    StubClient::from_env()
}

fn open_events(path: &Path) -> Option<BufWriter<File>> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            let _ = std::fs::create_dir_all(parent);
        }
    }
    match OpenOptions::new().create(true).truncate(true).write(true).open(path) {
        Ok(file) => Some(BufWriter::new(file)),
        Err(error) => {
            eprintln!("stub: open BRIDGE_STUB_EVENTS={}: {error}", path.display());
            None
        }
    }
}

impl StubState {
    fn record_event(&self, event: Value) {
        if let Ok(mut events) = self.events.lock() {
            events.push(event.clone());
        }
        if let Ok(mut file) = self.events_file.lock() {
            if let Some(writer) = file.as_mut() {
                let _ = writeln!(writer, "{event}");
                let _ = writer.flush();
            }
        }
    }

    fn record_ack(&self) {
        self.ack_count.fetch_add(1, Ordering::SeqCst);
        self.record_event(json!({"kind": "ack"}));
    }

    fn mark_done(&self) {
        self.done_flag.store(true, Ordering::SeqCst);
        // `notify_waiters` wakes anyone already parked; `notify_one` leaves a
        // permit for a waiter that has not registered yet.
        self.done.notify_waiters();
        self.done.notify_one();
    }
}

impl Client for StubClient {
    fn publish(
        &self,
        topic: String,
        payload: Vec<u8>,
        _qos: u8,
        retain: bool,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
        Box::pin(async move {
            if !self.state.pump_entered.load(Ordering::SeqCst) {
                return Err("publish before consumer started".to_string());
            }

            self.state.publish_count.fetch_add(1, Ordering::SeqCst);
            let payload_text = String::from_utf8_lossy(&payload).into_owned();
            self.state.record_event(json!({
                "kind": "publish",
                "topic": topic,
                "payload": payload_text.clone(),
                "retain": retain,
            }));

            if let Ok(value) = serde_json::from_str::<Value>(&payload_text) {
                if matches!(
                    value.get("state").and_then(Value::as_str),
                    Some("ok" | "error")
                ) {
                    self.state.mark_done();
                }
            }
            Ok(())
        })
    }

    fn subscribe(
        &self,
        topic: String,
        qos: u8,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
        Box::pin(async move {
            self.state.record_event(json!({
                "kind": "subscribe",
                "topic": topic,
                "qos": qos,
            }));
            Ok(())
        })
    }

    fn next_message(
        &self,
        timeout_ms: u64,
    ) -> Pin<Box<dyn Future<Output = Option<Message>> + Send + '_>> {
        Box::pin(async move {
            self.state.pump_entered.store(true, Ordering::SeqCst);
            let pending = self
                .state
                .messages
                .lock()
                .ok()
                .and_then(|mut messages| messages.pop_front());
            if let Some(pending) = pending {
                let state = Arc::clone(&self.state);
                let ack: AckHandle = Arc::new(move || state.record_ack());
                let topic = pending.topic.unwrap_or_else(|| {
                    Topics::from_env()
                        .unwrap_or_default()
                        .job_topic
                });
                return Some(Message::new(topic, pending.payload, pending.retained).with_ack(ack));
            }
            if timeout_ms > 0 {
                tokio::time::sleep(Duration::from_millis(timeout_ms)).await;
            }
            None
        })
    }

    fn ack(&self, message: &Message) {
        let hook = self
            .state
            .on_ack
            .lock()
            .ok()
            .and_then(|slot| slot.as_ref().cloned());
        if let Some(hook) = hook {
            hook(message);
        }
        match &message.ack {
            Some(handle) => handle(),
            None => self.state.record_ack(),
        }
    }

    fn close(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {})
    }
}
