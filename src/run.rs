//! The `run` engine driver: a Rust port of `vendor/pi_run.py` (pi-run v5).
//!
//! `external-coder run <project> <task-file|-> [--dry-run]` spawns the `pi` CLI
//! with the same argv, environment, files, event fold and exit codes as the
//! Python wrapper. The bridge owns the wall clock and passes `PI_TIMEOUT=0`.
//!
//! Delta: `refresh_trace_dashboard` is deliberately not ported. The reference
//! runs `$HOME/.pi/.../trace_to_html.py` through `sys.executable`; doing that
//! here would reintroduce the Python dependency this card removes. The operator
//! decides whether to port the renderer separately. Nothing else is dropped.
//!
//! Signals: SIGINT/SIGTERM only store the signal number in an atomic; the read
//! loop notices it, kills pi's process group and descendant snapshot, lets the
//! reader finish the record, and returns. The lock guard removes
//! `.pi-run.lock` in `Drop`. SIGKILL cannot be caught, so a SIGKILLed wrapper
//! leaves the lock behind, exactly as the reference does.

use std::collections::{HashMap, HashSet};
use std::ffi::{CStr, CString, OsStr, OsString};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::io::AsRawFd;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Component, Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::de::{MapAccess, Visitor};
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Number, Value};

use crate::harness::{self, StdinMode, StreamKind};

// ---------------------------------------------------------------------------
// Contract constants (mirroring the v4/v5 defaults)

const DEFAULT_PI_BIN: &str = "/opt/data/.tools/pi/node_modules/.bin/pi";
const DEFAULT_MODEL: &str = "opencode-go/deepseek-v4.1-flash";
const DEFAULT_DSH_MODEL: &str = "deepseek-flash";
const DEFAULT_HERMES_ENV: &str = "/opt/data/.env";
const DEFAULT_KEY_REF: &str = "op://Agents - Juno/v2z3yo2otvbl5czlipubxplsqm/credential";
const DEFAULT_TIMEOUT: &str = "3600";

const USAGE_KEYS: [&str; 6] = [
    "input",
    "output",
    "cacheRead",
    "cacheWrite",
    "reasoning",
    "totalTokens",
];
const EDIT_TOOLS: [&str; 2] = ["edit", "write"];
const STATUS_TEXT_CHARS: usize = 200;
const DELTA_COALESCE_S: f64 = 0.2;
const HEARTBEAT_S: f64 = 0.5;

const POSIX_SPACE: [char; 6] = [' ', '\t', '\n', '\u{0b}', '\u{0c}', '\r'];
const SAFE_PUNCT: [char; 11] = ['=', '@', '%', '+', ':', '/', '-', '.', '~', '#', '_'];

const GIT_STATUS_EXCLUDES: [&str; 5] = [
    ":(exclude).pi-run.lock",
    ":(exclude).pi-run.lock/**",
    ":(exclude)logs/pi-*",
    ":(exclude).pi-lens-probe-home",
    ":(exclude).pi-lens-probe-home/**",
];

// ---------------------------------------------------------------------------
// Errors and small helpers

struct Die {
    code: i32,
    message: String,
}

impl Die {
    fn new(code: i32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

type RunResult<T> = std::result::Result<T, Die>;

fn now_epoch() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs_f64())
        .unwrap_or(0.0)
}

fn iso(epoch: f64) -> String {
    match utc_tm(epoch) {
        Some(tm) => format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
            tm.tm_year + 1900,
            tm.tm_mon + 1,
            tm.tm_mday,
            tm.tm_hour,
            tm.tm_min,
            tm.tm_sec
        ),
        None => String::new(),
    }
}

fn utc_tm(epoch: f64) -> Option<libc::tm> {
    if !epoch.is_finite() || epoch < i64::MIN as f64 || epoch > i64::MAX as f64 {
        return None;
    }
    let seconds = epoch as i64;
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    let result = unsafe { libc::gmtime_r(&seconds, &mut tm) };
    if result.is_null() {
        None
    } else {
        Some(tm)
    }
}

fn stamp(epoch: f64) -> String {
    let tm = match utc_tm(epoch) {
        Some(tm) => tm,
        None => return format!("19700101-000000-{}", std::process::id()),
    };
    format!(
        "{:04}{:02}{:02}-{:02}{:02}{:02}-{}",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec,
        std::process::id()
    )
}

fn round_digits(value: f64, digits: usize) -> f64 {
    if !value.is_finite() {
        return value;
    }
    format!("{:.*}", digits, value)
        .parse::<f64>()
        .unwrap_or(value)
}

fn last_chars(text: &str, limit: usize) -> String {
    let count = text.chars().count();
    if count <= limit {
        return text.to_string();
    }
    text.chars().skip(count - limit).collect()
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

fn numeric(value: &Value) -> Option<f64> {
    match value {
        Value::Number(number) => number.as_f64(),
        // Python's bool is an int, so the reference's isinstance() check accepts it.
        Value::Bool(value) => Some(if *value { 1.0 } else { 0.0 }),
        _ => None,
    }
}

fn strip_trailing_newlines(text: &str) -> &str {
    text.trim_end_matches('\n')
}

fn is_py_space_byte(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

fn trim_ascii(bytes: &[u8]) -> &[u8] {
    let mut start = 0;
    let mut end = bytes.len();
    while start < end && is_py_space_byte(bytes[start]) {
        start += 1;
    }
    while end > start && is_py_space_byte(bytes[end - 1]) {
        end -= 1;
    }
    &bytes[start..end]
}

fn write_stdout(text: &str) -> RunResult<()> {
    let mut stdout = io::stdout().lock();
    stdout
        .write_all(text.as_bytes())
        .and_then(|_| stdout.flush())
        .map_err(|error| Die::new(6, error.to_string()))
}

fn diag_note(path: &Path, text: &str) {
    if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = file.write_all(text.as_bytes());
    }
}

fn prog_name() -> String {
    std::env::args_os()
        .next()
        .and_then(|path| Path::new(&path).file_name().map(|name| name.to_owned()))
        .map(|name| name.to_string_lossy().into_owned())
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| "pi-run".to_string())
}

fn finish(result: RunResult<i32>) -> i32 {
    let prog = prog_name();
    match result {
        Ok(code) => code,
        Err(error) => {
            let _ = io::stdout().flush();
            eprintln!("{}: {}", prog, error.message);
            error.code
        }
    }
}

fn absolute_path(path: &str) -> PathBuf {
    let path = Path::new(path);
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("/"))
            .join(path)
    };
    let mut out = PathBuf::new();
    for component in joined.components() {
        match component {
            Component::Prefix(prefix) => out.push(prefix.as_os_str()),
            Component::RootDir => out.push("/"),
            Component::CurDir => {}
            Component::ParentDir => {
                if out.file_name().is_some() {
                    out.pop();
                } else if !out.is_absolute() {
                    out.push("..");
                }
            }
            Component::Normal(part) => out.push(part),
        }
    }
    out
}

fn is_executable(path: &Path) -> bool {
    let bytes = path.as_os_str().as_bytes();
    let Ok(c_path) = CString::new(bytes) else {
        return false;
    };
    unsafe { libc::access(c_path.as_ptr(), libc::X_OK) == 0 }
}

fn python_os_error(error: &io::Error, path: &Path) -> String {
    match error.raw_os_error() {
        Some(code) => {
            let message = unsafe {
                let pointer = libc::strerror(code);
                if pointer.is_null() {
                    error.to_string()
                } else {
                    CStr::from_ptr(pointer).to_string_lossy().into_owned()
                }
            };
            format!("[Errno {code}] {message}: '{}'", path.display())
        }
        None => error.to_string(),
    }
}

fn env_nonempty(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() => Some(value),
        _ => None,
    }
}

fn env_default(name: &str, default: &str) -> String {
    env_nonempty(name).unwrap_or_else(|| default.to_string())
}

fn parse_timeout(text: &str) -> Option<i64> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut chars = trimmed.chars();
    let first = chars.next()?;
    let (negative, first_digit) = match first {
        '+' => (false, None),
        '-' => (true, None),
        digit if digit.is_ascii_digit() => (false, Some(digit)),
        _ => return None,
    };
    let mut digits = String::new();
    if let Some(digit) = first_digit {
        digits.push(digit);
    }
    let mut last_underscore = false;
    for character in chars {
        if character.is_ascii_digit() {
            digits.push(character);
            last_underscore = false;
        } else if character == '_' {
            if digits.is_empty() || last_underscore {
                return None;
            }
            last_underscore = true;
        } else {
            return None;
        }
    }
    if digits.is_empty() || last_underscore {
        return None;
    }
    let value = digits.parse::<i64>().ok()?;
    Some(if negative { -value } else { value })
}

// ---------------------------------------------------------------------------
// Event state machine

fn reason_kind(value: &Value) -> Option<String> {
    match value {
        Value::Object(object) => object
            .get("kind")
            .and_then(Value::as_str)
            .filter(|kind| !kind.is_empty())
            .map(str::to_string),
        Value::String(kind) if !kind.is_empty() => Some(kind.clone()),
        _ => None,
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[allow(non_snake_case)]
struct Usage {
    input: Number,
    output: Number,
    cacheRead: Number,
    cacheWrite: Number,
    reasoning: Number,
    totalTokens: Number,
}

impl Usage {
    fn zero() -> Self {
        Self {
            input: Number::from(0),
            output: Number::from(0),
            cacheRead: Number::from(0),
            cacheWrite: Number::from(0),
            reasoning: Number::from(0),
            totalTokens: Number::from(0),
        }
    }

    fn add(&mut self, key: &str, value: &Value) {
        let slot = match key {
            "input" => &mut self.input,
            "output" => &mut self.output,
            "cacheRead" => &mut self.cacheRead,
            "cacheWrite" => &mut self.cacheWrite,
            "reasoning" => &mut self.reasoning,
            "totalTokens" => &mut self.totalTokens,
            _ => return,
        };
        if let Some(right) = number_for_sum(value) {
            let merged = sum_numbers(&*slot, &right);
            *slot = merged;
        }
    }
}

/// One-row list-price table for the model dsh runs by default.
///
/// Source: https://api-docs.deepseek.com/quick_start/pricing, read 2026-12-14.
/// USD per 1M tokens at the published peak rates for `deepseek-flash`:
/// cache-hit input $0.006, cache-miss input $0.30, output $1.20. Off-peak is
/// half those rates; pricing at peak keeps `MAX_JOB_COST_USD` and
/// `DAILY_BUDGET_USD` conservative. DeepSeek publishes no separate cache-write
/// rate, so `cacheWrite` tokens are billed at the cache-miss input rate.
struct ModelRate {
    model: &'static str,
    cache_hit_usd_per_mtok: f64,
    cache_miss_usd_per_mtok: f64,
    output_usd_per_mtok: f64,
}

const DSH_RATES: [ModelRate; 1] = [ModelRate {
    model: "deepseek-flash",
    cache_hit_usd_per_mtok: 0.006,
    cache_miss_usd_per_mtok: 0.30,
    output_usd_per_mtok: 1.20,
}];

fn rate_for_model(model: &str) -> Option<&'static ModelRate> {
    let base = model.rsplit('/').next().unwrap_or(model);
    DSH_RATES.iter().find(|rate| rate.model == base)
}

/// USD cost of one dsh run from the accumulated `step_end` usage.
fn dsh_cost_usd(model: &str, usage: &Usage) -> f64 {
    let Some(rate) = rate_for_model(model) else {
        return 0.0;
    };
    let tokens = |value: &Number| value.as_f64().unwrap_or(0.0).max(0.0);
    let hit = tokens(&usage.cacheRead);
    let miss = tokens(&usage.input) + tokens(&usage.cacheWrite);
    let output = tokens(&usage.output);
    (hit * rate.cache_hit_usd_per_mtok
        + miss * rate.cache_miss_usd_per_mtok
        + output * rate.output_usd_per_mtok)
        / 1_000_000.0
}

fn number_for_sum(value: &Value) -> Option<Number> {
    match value {
        Value::Number(number) => Some(number.clone()),
        Value::Bool(value) => Some(Number::from(if *value { 1_i64 } else { 0_i64 })),
        _ => None,
    }
}

fn sum_numbers(left: &Number, right: &Number) -> Number {
    if let (Some(left), Some(right)) = (left.as_i64(), right.as_i64()) {
        if let Some(sum) = left.checked_add(right) {
            return Number::from(sum);
        }
    }
    if let (Some(left), Some(right)) = (left.as_u64(), right.as_u64()) {
        if let Some(sum) = left.checked_add(right) {
            return Number::from(sum);
        }
    }
    let left = left.as_f64().unwrap_or(0.0);
    let right = right.as_f64().unwrap_or(0.0);
    Number::from_f64(left + right).unwrap_or_else(|| Number::from(0_i64))
}

#[derive(Clone, Default)]
struct Tools(Vec<(String, u64)>);

impl Tools {
    fn increment(&mut self, name: &str) {
        if let Some((_, count)) = self.0.iter_mut().find(|(key, _)| key == name) {
            *count += 1;
        } else {
            self.0.push((name.to_string(), 1));
        }
    }
}

impl Serialize for Tools {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (name, count) in &self.0 {
            map.serialize_entry(name, count)?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for Tools {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ToolsVisitor;

        impl<'de> Visitor<'de> for ToolsVisitor {
            type Value = Tools;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a map from tool name to count")
            }

            fn visit_map<M>(self, mut access: M) -> std::result::Result<Tools, M::Error>
            where
                M: MapAccess<'de>,
            {
                let mut entries = Vec::new();
                while let Some((name, count)) = access.next_entry::<String, u64>()? {
                    entries.push((name, count));
                }
                Ok(Tools(entries))
            }
        }

        deserializer.deserialize_map(ToolsVisitor)
    }
}

struct State {
    session_id: String,
    tools: Tools,
    edited: Vec<String>,
    usage: Usage,
    cost: f64,
    turns: u64,
    last_text: Option<String>,
    stream_text: String,
    model: String,
    provider: String,
    aborted: bool,
    stop_reason: Option<String>,
    last_tool: Option<String>,
    last_tool_ok: Option<bool>,
    final_seen: bool,
    final_kind: Option<String>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            session_id: String::new(),
            tools: Tools::default(),
            edited: Vec::new(),
            usage: Usage::zero(),
            cost: 0.0,
            turns: 0,
            last_text: None,
            stream_text: String::new(),
            model: String::new(),
            provider: String::new(),
            aborted: false,
            stop_reason: None,
            last_tool: None,
            last_tool_ok: None,
            final_seen: false,
            final_kind: None,
        }
    }
}

impl State {
    fn new() -> Self {
        Self::default()
    }

    /// Return true when the event was a delta-only update (safe to coalesce).
    fn ingest(&mut self, event: &Value) -> bool {
        let kind = event.get("type").and_then(Value::as_str).unwrap_or("");
        match kind {
            "session" => {
                if let Some(id) = event.get("id") {
                    if truthy(Some(id)) {
                        if let Some(id) = id.as_str() {
                            self.session_id = id.to_string();
                        }
                    }
                }
            }
            "tool_execution_start" => {
                let name = event
                    .get("toolName")
                    .filter(|value| truthy(Some(*value)))
                    .and_then(Value::as_str)
                    .unwrap_or("?")
                    .to_string();
                self.tools.increment(&name);
                self.last_tool = Some(name.clone());
                self.last_tool_ok = None;
                let args = event.get("args").unwrap_or(&Value::Null);
                if EDIT_TOOLS.contains(&name.as_str()) && args.is_object() {
                    let path = args
                        .get("path")
                        .filter(|value| truthy(Some(*value)))
                        .or_else(|| args.get("file_path").filter(|value| truthy(Some(*value))));
                    if let Some(Value::String(path)) = path {
                        if !path.is_empty() && !self.edited.contains(path) {
                            self.edited.push(path.clone());
                        }
                    }
                }
            }
            "tool_execution_end" => {
                if let Some(name) = event.get("toolName") {
                    if truthy(Some(name)) {
                        if let Some(name) = name.as_str() {
                            self.last_tool = Some(name.to_string());
                        }
                    }
                }
                self.last_tool_ok = Some(!truthy(event.get("isError")));
            }
            "message_update" => {
                let empty = Value::Object(Default::default());
                let sub = event.get("assistantMessageEvent").unwrap_or(&empty);
                let sub_type = sub.get("type").and_then(Value::as_str).unwrap_or("");
                match sub_type {
                    "text_start" => self.stream_text.clear(),
                    "text_delta" => {
                        if let Some(delta) = sub.get("delta").and_then(Value::as_str) {
                            self.stream_text.push_str(delta);
                        }
                    }
                    "text_end" => {
                        if let Some(content) = sub.get("content").and_then(Value::as_str) {
                            self.stream_text = content.to_string();
                        }
                    }
                    _ => {}
                }
                return true;
            }
            "turn_end" => {
                let empty = Value::Object(Default::default());
                let message = event.get("message").unwrap_or(&empty);
                if truthy(message.get("usage")) {
                    self.turns += 1;
                    if let Some(Value::Object(usage)) = message.get("usage") {
                        for key in USAGE_KEYS {
                            if let Some(value) = usage.get(key) {
                                self.usage.add(key, value);
                            }
                        }
                        if let Some(cost) = usage.get("cost") {
                            match cost {
                                Value::Object(cost) => {
                                    let total =
                                        cost.get("total").or_else(|| cost.get("totalFromProvider"));
                                    if let Some(total) = total {
                                        if let Some(total) = numeric(total) {
                                            self.cost += total;
                                        }
                                    }
                                }
                                other => {
                                    if let Some(cost) = numeric(other) {
                                        self.cost += cost;
                                    }
                                }
                            }
                        }
                    }
                }
                if let Some(model) = message.get("model") {
                    if truthy(Some(model)) {
                        if let Some(model) = model.as_str() {
                            self.model = model.to_string();
                            self.provider = message
                                .get("provider")
                                .filter(|value| truthy(Some(*value)))
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                        }
                    }
                }
                self.stop_from(message);
                self.stream_text.clear();
            }
            "message_end" => {
                let empty = Value::Object(Default::default());
                let message = event.get("message").unwrap_or(&empty);
                if message.get("role").and_then(Value::as_str) == Some("assistant") {
                    let mut parts = Vec::new();
                    if let Some(Value::Array(content)) = message.get("content") {
                        for part in content {
                            if let Some(part) = part.as_object() {
                                if part.get("type").and_then(Value::as_str) == Some("text") {
                                    if let Some(text) = part.get("text").and_then(Value::as_str) {
                                        if !text.is_empty() {
                                            parts.push(text);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    let text = parts.join("\n");
                    if !text.is_empty() {
                        self.last_text = Some(text.clone());
                        self.stream_text = text;
                    }
                    self.stop_from(message);
                }
            }
            "agent_settled" => {
                self.aborted = truthy(event.get("aborted"));
            }
            _ => {}
        }
        false
    }

    fn ingest_for(&mut self, stream: StreamKind, event: &Value) -> bool {
        match stream {
            StreamKind::PiJsonl => self.ingest(event),
            StreamKind::DshNdjson => {
                self.ingest_dsh(event);
                false
            }
            StreamKind::Raw => false,
        }
    }

    /// Fold one `dsh --json` event into the same state the pi path records.
    fn ingest_dsh(&mut self, event: &Value) {
        let kind = event.get("type").and_then(Value::as_str).unwrap_or("");
        match kind {
            "session" => {
                if let Some(id) = event.get("sessionId").and_then(Value::as_str) {
                    if !id.is_empty() {
                        self.session_id = id.to_string();
                    }
                }
            }
            "status" => {
                let phase = event.get("phase").and_then(Value::as_str).unwrap_or("");
                match phase {
                    "turn_start" => {
                        self.stop_reason = None;
                        self.aborted = false;
                    }
                    "turn_end" => {
                        self.turns += 1;
                        if let Some(reason) = event.get("reason") {
                            if let Some(kind) = reason_kind(reason) {
                                self.stop_reason = Some(kind);
                            }
                        }
                    }
                    "step_end" => {
                        if let Some(Value::Object(usage)) = event.get("usage") {
                            for (source, target) in [
                                ("inputTokens", "input"),
                                ("outputTokens", "output"),
                                ("cacheReadTokens", "cacheRead"),
                                ("cacheWriteTokens", "cacheWrite"),
                                ("reasoningTokens", "reasoning"),
                                ("totalTokens", "totalTokens"),
                            ] {
                                if let Some(value) = usage.get(source) {
                                    self.usage.add(target, value);
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
            "text" => {
                if let Some(text) = event.get("text").and_then(Value::as_str) {
                    if !text.is_empty() {
                        self.last_text = Some(text.to_string());
                        self.stream_text = text.to_string();
                    }
                }
            }
            "thinking" => {}
            "tool_call" => {
                let name = event
                    .get("tool")
                    .filter(|value| truthy(Some(*value)))
                    .and_then(Value::as_str)
                    .unwrap_or("?")
                    .to_string();
                self.tools.increment(&name);
                self.last_tool = Some(name.clone());
                self.last_tool_ok = None;
                let input = event.get("input").unwrap_or(&Value::Null);
                if EDIT_TOOLS.contains(&name.as_str()) && input.is_object() {
                    let path = input
                        .get("path")
                        .filter(|value| truthy(Some(*value)))
                        .or_else(|| {
                            input
                                .get("file_path")
                                .filter(|value| truthy(Some(*value)))
                        });
                    if let Some(Value::String(path)) = path {
                        if !path.is_empty() && !self.edited.contains(path) {
                            self.edited.push(path.clone());
                        }
                    }
                }
            }
            "tool_result" => {
                if let Some(name) = event
                    .get("tool")
                    .filter(|value| truthy(Some(*value)))
                    .and_then(Value::as_str)
                {
                    self.last_tool = Some(name.to_string());
                }
                let ok = match event.get("status").and_then(Value::as_str) {
                    Some(status) => status != "error" && status != "failed",
                    None => !truthy(event.get("error")),
                };
                self.last_tool_ok = Some(ok);
            }
            "final" => {
                if let Some(id) = event.get("sessionId").and_then(Value::as_str) {
                    if !id.is_empty() {
                        self.session_id = id.to_string();
                    }
                }
                self.final_seen = true;
                let kind = event.get("reason").and_then(reason_kind);
                self.final_kind = kind.clone();
                self.aborted = kind.as_deref() == Some("aborted");
                self.stop_reason = kind;
                let text = event
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                self.last_text = Some(text.to_string());
                self.stream_text = text.to_string();
            }
            _ => {}
        }
    }

    fn stop_from(&mut self, message: &Value) {
        if let Some(reason) = message.get("stopReason").and_then(Value::as_str) {
            if !reason.is_empty() && reason != "pending" {
                self.stop_reason = Some(reason.to_string());
            }
        }
    }

    fn model_name(&self, fallback: &str) -> String {
        if !self.model.is_empty() {
            if !self.provider.is_empty() {
                format!("{}/{}", self.provider, self.model)
            } else {
                self.model.clone()
            }
        } else {
            fallback.to_string()
        }
    }
}

fn verdict(state: &State) -> i32 {
    if state.aborted
        || matches!(
            state.stop_reason.as_deref(),
            Some("error") | Some("aborted")
        )
    {
        return 9;
    }
    if state.stop_reason.as_deref() == Some("length") {
        return 10;
    }
    0
}

fn dsh_verdict(state: &State) -> i32 {
    if state.aborted || state.final_kind.as_deref() == Some("aborted") {
        return 9;
    }
    if state.final_seen && state.final_kind.as_deref() == Some("completed") {
        return 0;
    }
    6
}

fn verdict_for(stream: StreamKind, state: &State) -> i32 {
    match stream {
        StreamKind::PiJsonl => verdict(state),
        StreamKind::DshNdjson => dsh_verdict(state),
        StreamKind::Raw => 0,
    }
}

fn fold_stream_data(state: &mut State, stream: StreamKind, data: &[u8]) {
    if stream == StreamKind::Raw {
        return;
    }
    for raw in data.split(|byte| *byte == b'\n') {
        let raw = trim_ascii(raw);
        if raw.is_empty() {
            continue;
        }
        let event: Value = match serde_json::from_slice(raw) {
            Ok(event) => event,
            Err(_) => continue,
        };
        if event.is_object() {
            state.ingest_for(stream, &event);
        }
    }
}

fn read_stream_for(path: &Path, stream: StreamKind) -> State {
    let mut state = State::new();
    let data = match fs::read(path) {
        Ok(data) => data,
        Err(_) => return state,
    };
    if stream == StreamKind::Raw {
        state.last_text = Some(String::from_utf8_lossy(&data).into_owned());
        state.stop_reason = Some("completed".to_string());
        return state;
    }
    fold_stream_data(&mut state, stream, &data);
    state
}

fn detect_stream_harness(data: &[u8]) -> StreamKind {
    for raw in data.split(|byte| *byte == b'\n') {
        let raw = trim_ascii(raw);
        if raw.is_empty() {
            continue;
        }
        let Ok(event) = serde_json::from_slice::<Value>(raw) else {
            continue;
        };
        let kind = event.get("type").and_then(Value::as_str).unwrap_or("");
        match kind {
            "final" | "text" | "thinking" | "tool_call" | "tool_result" => {
                return StreamKind::DshNdjson;
            }
            "status" if event.get("phase").is_some() => return StreamKind::DshNdjson,
            "session" if event.get("sessionId").is_some() => return StreamKind::DshNdjson,
            "session" | "message_update" | "message_end" | "turn_end"
            | "tool_execution_start" | "tool_execution_end" | "agent_settled" => {
                return StreamKind::PiJsonl;
            }
            _ => {}
        }
    }
    StreamKind::PiJsonl
}

// ---------------------------------------------------------------------------
// Output documents

#[derive(Clone, Serialize, Deserialize)]
struct StatusDoc {
    phase: String,
    model: String,
    session_id: String,
    session_mode: String,
    started: String,
    updated: String,
    elapsed_s: f64,
    turns: u64,
    tools: Tools,
    last_tool: Option<String>,
    last_tool_ok: Option<bool>,
    usage: Usage,
    last_text: String,
    aborted: bool,
    stop_reason: Option<String>,
    exit: Option<i32>,
}

#[derive(Serialize)]
struct MinimalStatus {
    phase: String,
    exit: i32,
    updated: String,
}

#[allow(clippy::too_many_arguments)]
fn status_doc(
    state: &State,
    phase: &str,
    exit_code: Option<i32>,
    started: &str,
    session_mode: &str,
    model_fallback: &str,
    start_epoch: f64,
    now: f64,
) -> StatusDoc {
    let text = if !state.stream_text.is_empty() {
        state.stream_text.as_str()
    } else {
        state.last_text.as_deref().unwrap_or("")
    };
    StatusDoc {
        phase: phase.to_string(),
        model: state.model_name(model_fallback),
        session_id: state.session_id.clone(),
        session_mode: session_mode.to_string(),
        started: started.to_string(),
        updated: iso(now),
        elapsed_s: round_digits((now - start_epoch).max(0.0), 1),
        turns: state.turns,
        tools: state.tools.clone(),
        last_tool: state.last_tool.clone(),
        last_tool_ok: state.last_tool_ok,
        usage: state.usage.clone(),
        last_text: last_chars(text, STATUS_TEXT_CHARS),
        aborted: state.aborted,
        stop_reason: state.stop_reason.clone(),
        exit: exit_code,
    }
}

fn write_json_atomic<T: Serialize>(path: &Path, doc: &T) -> io::Result<()> {
    let directory = path.parent().unwrap_or_else(|| Path::new("."));
    let mut name: OsString = path
        .file_name()
        .unwrap_or_else(|| OsStr::new("status"))
        .to_os_string();
    name.push(format!(".tmp.{}", std::process::id()));
    let temporary = directory.join(name);

    let mut file = File::create(&temporary)?;
    serde_json::to_writer(&mut file, doc).map_err(io::Error::other)?;
    file.write_all(b"\n")?;
    file.flush()?;
    file.sync_all()?;
    drop(file);
    fs::rename(&temporary, path)
}

fn read_json_file(path: &Path) -> Option<Value> {
    let data = fs::read(path).ok()?;
    let doc: Value = serde_json::from_slice(&data).ok()?;
    if doc.is_object() {
        Some(doc)
    } else {
        None
    }
}

fn read_status_doc(path: &Path) -> Option<StatusDoc> {
    let data = fs::read(path).ok()?;
    serde_json::from_slice(&data).ok()
}

fn summary_line(
    state: &State,
    text_chars: usize,
    changed: Option<usize>,
    evidence: Option<&str>,
    mode: Option<&str>,
    vcs: Option<&str>,
) -> String {
    let mut parts = vec![format!(
        "session_id={}",
        if state.session_id.is_empty() {
            "-"
        } else {
            &state.session_id
        }
    )];
    if let Some(mode) = mode {
        parts.push(format!("mode={mode}"));
    }
    parts.push(format!("turns={}", state.turns));
    parts.push(format!("text_chars={text_chars}"));
    let tools = state
        .tools
        .0
        .iter()
        .map(|(name, count)| format!("{name}:{count}"))
        .collect::<Vec<_>>()
        .join(",");
    parts.push(format!(
        "tools={}",
        if tools.is_empty() { "-" } else { &tools }
    ));
    parts.push(format!("edited={}", state.edited.len()));
    if let Some(changed) = changed {
        parts.push(format!("changed={changed}"));
    }
    if let Some(evidence) = evidence {
        parts.push(format!("evidence={evidence}"));
    }
    if let Some(vcs) = vcs {
        parts.push(format!("vcs={vcs}"));
    }
    parts.push(format!(
        "aborted={}",
        if state.aborted { "true" } else { "false" }
    ));
    parts.push(format!(
        "stop_reason={}",
        state.stop_reason.as_deref().unwrap_or("-")
    ));
    parts.join(" ")
}

fn shell_quote(word: &str) -> String {
    if word.is_empty() {
        return "''".to_string();
    }
    if word
        .chars()
        .any(|character| (character as u32) < 32 || character as u32 == 127)
    {
        let mut escaped = String::new();
        for character in word.chars() {
            match character {
                '\\' => escaped.push_str("\\\\"),
                '\'' => escaped.push_str("\\'"),
                '\n' => escaped.push_str("\\n"),
                '\t' => escaped.push_str("\\t"),
                '\r' => escaped.push_str("\\r"),
                other if (other as u32) >= 32 && other as u32 != 127 => escaped.push(other),
                other => escaped.push_str(&format!("\\x{:02x}", other as u32)),
            }
        }
        return format!("$'{escaped}'");
    }
    if word.chars().all(|character| {
        character.is_alphanumeric() || safe_punct(character) || (character as u32) >= 0x80
    }) {
        return word.to_string();
    }
    let mut quoted = String::new();
    for character in word.chars() {
        if character.is_alphanumeric() || safe_punct(character) || (character as u32) >= 0x80 {
            quoted.push(character);
        } else {
            quoted.push('\\');
            quoted.push(character);
        }
    }
    quoted
}

fn safe_punct(character: char) -> bool {
    SAFE_PUNCT.contains(&character)
}

// ---------------------------------------------------------------------------
// The live reader: pi's stdout -> jsonl (append, flush) + status.json (atomic)

struct StreamReader {
    state: State,
    stream: StreamKind,
    status: PathBuf,
    model: String,
    session_mode: String,
    started: String,
    start_epoch: f64,
    last_write: f64,
    buf: Vec<u8>,
    out: File,
}

impl StreamReader {
    fn new(
        jsonl: PathBuf,
        status: PathBuf,
        model: String,
        session_mode: String,
        started: String,
        start_epoch: f64,
        stream: StreamKind,
    ) -> io::Result<Self> {
        let out = OpenOptions::new().create(true).append(true).open(&jsonl)?;
        Ok(Self {
            state: State::new(),
            stream,
            status,
            model,
            session_mode,
            started,
            start_epoch,
            last_write: 0.0,
            buf: Vec::new(),
            out,
        })
    }

    fn write_status(&mut self, phase: &str, exit_code: Option<i32>) -> io::Result<()> {
        let now = now_epoch();
        let doc = status_doc(
            &self.state,
            phase,
            exit_code,
            &self.started,
            &self.session_mode,
            &self.model,
            self.start_epoch,
            now,
        );
        write_json_atomic(&self.status, &doc)?;
        self.last_write = now;
        Ok(())
    }

    fn start(&mut self) -> io::Result<()> {
        self.write_status("running", None)
    }

    fn handle(&mut self, raw: &[u8]) -> io::Result<bool> {
        if self.stream == StreamKind::Raw {
            self.out.write_all(raw)?;
            self.out.write_all(b"\n")?;
            self.out.flush()?;
            return Ok(false);
        }
        let mut end = raw.len();
        while end > 0 && raw[end - 1] == b'\r' {
            end -= 1;
        }
        let raw = &raw[..end];
        if trim_ascii(raw).is_empty() {
            return Ok(false);
        }
        self.out.write_all(raw)?;
        self.out.write_all(b"\n")?;
        self.out.flush()?;
        let event: Value = match serde_json::from_slice(raw) {
            Ok(event) => event,
            Err(_) => return Ok(false),
        };
        if event.is_object() {
            Ok(self.state.ingest_for(self.stream, &event))
        } else {
            Ok(false)
        }
    }

    fn feed(&mut self, chunk: &[u8]) -> io::Result<()> {
        self.buf.extend_from_slice(chunk);
        loop {
            let Some(position) = self.buf.iter().position(|byte| *byte == b'\n') else {
                break;
            };
            let line: Vec<u8> = self.buf.drain(..=position).collect();
            let delta_only = self.handle(&line[..line.len() - 1])?;
            let now = now_epoch();
            if !delta_only || now - self.last_write >= DELTA_COALESCE_S {
                self.write_status("running", None)?;
            }
        }
        Ok(())
    }

    fn heartbeat(&mut self) -> io::Result<()> {
        if now_epoch() - self.last_write >= HEARTBEAT_S {
            self.write_status("running", None)?;
        }
        Ok(())
    }

    fn finish(&mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            // The stream ended mid-line: keep the bytes (the parsers skip them) and stop.
            self.out.write_all(&self.buf)?;
            self.out.flush()?;
            self.buf.clear();
        }
        self.out.flush()?;
        self.write_status("done", None)
    }
}

// ---------------------------------------------------------------------------
// Process tree

fn stat_fields(pid: libc::pid_t) -> Option<Vec<String>> {
    let data = fs::read(format!("/proc/{pid}/stat")).ok()?;
    let rparen = data.iter().rposition(|byte| *byte == b')')?;
    if rparen + 2 > data.len() {
        return None;
    }
    let tail = String::from_utf8_lossy(&data[rparen + 2..]);
    Some(tail.split_whitespace().map(str::to_string).collect())
}

fn alive(pid: libc::pid_t) -> bool {
    if pid <= 0 {
        return false;
    }
    match stat_fields(pid) {
        Some(fields) => fields
            .first()
            .map(|state| !state.starts_with('Z'))
            .unwrap_or(false),
        None => false,
    }
}

fn descendants(root: libc::pid_t) -> Vec<libc::pid_t> {
    let mut children: HashMap<libc::pid_t, Vec<libc::pid_t>> = HashMap::new();
    if let Ok(entries) = fs::read_dir("/proc") {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if !name.chars().all(|character| character.is_ascii_digit()) {
                continue;
            }
            let Ok(pid) = name.parse::<libc::pid_t>() else {
                continue;
            };
            let Some(fields) = stat_fields(pid) else {
                continue;
            };
            if fields.len() < 2 {
                continue;
            }
            let Ok(ppid) = fields[1].parse::<libc::pid_t>() else {
                continue;
            };
            children.entry(ppid).or_default().push(pid);
        }
    }

    let mut seen = HashSet::new();
    let mut found = Vec::new();
    let mut frontier = vec![root];
    while !frontier.is_empty() {
        let mut next = Vec::new();
        for parent in frontier {
            if let Some(kids) = children.get(&parent) {
                for kid in kids {
                    if *kid == root || !seen.insert(*kid) {
                        continue;
                    }
                    found.push(*kid);
                    next.push(*kid);
                }
            }
        }
        frontier = next;
    }
    found
}

fn kill_tree(signal: libc::c_int, pgid: libc::pid_t, victims: &[libc::pid_t]) {
    if pgid == 0 {
        return;
    }
    unsafe {
        libc::killpg(pgid, signal);
    }
    for victim in victims {
        unsafe {
            libc::kill(*victim, signal);
        }
    }
}

fn wait_status(proc: &mut Child) -> i32 {
    match proc.wait() {
        Ok(status) => {
            if let Some(code) = status.code() {
                code
            } else if let Some(signal) = status.signal() {
                128 + signal
            } else {
                -1
            }
        }
        Err(_) => -1,
    }
}

static CAUGHT: AtomicI32 = AtomicI32::new(0);

extern "C" fn signal_handler(signal: libc::c_int) {
    CAUGHT.store(signal, Ordering::SeqCst);
}

struct Signals {
    previous: Vec<(libc::c_int, libc::sighandler_t)>,
}

impl Signals {
    fn install() -> Self {
        CAUGHT.store(0, Ordering::SeqCst);
        let mut signals = Self {
            previous: Vec::new(),
        };
        for signal in [libc::SIGINT, libc::SIGTERM] {
            let previous = unsafe { libc::signal(signal, signal_handler as usize) };
            if previous != libc::SIG_ERR {
                signals.previous.push((signal, previous));
            }
        }
        signals
    }
}

impl Drop for Signals {
    fn drop(&mut self) {
        for (signal, previous) in &self.previous {
            unsafe {
                libc::signal(*signal, *previous);
            }
        }
    }
}

enum PollResult {
    Ready,
    Timeout,
    Interrupted,
    Error,
}

fn poll_readable(fd: libc::c_int, timeout_ms: libc::c_int) -> PollResult {
    let mut pollfd = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    let result = unsafe { libc::poll(&mut pollfd, 1, timeout_ms) };
    if result == 0 {
        return PollResult::Timeout;
    }
    if result > 0 {
        return PollResult::Ready;
    }
    let error = io::Error::last_os_error();
    if error.kind() == io::ErrorKind::Interrupted {
        PollResult::Interrupted
    } else {
        PollResult::Error
    }
}

fn read_fd(fd: libc::c_int) -> io::Result<Vec<u8>> {
    let mut buffer = [0_u8; 65_536];
    let result = unsafe { libc::read(fd, buffer.as_mut_ptr() as *mut libc::c_void, buffer.len()) };
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    let count = result as usize;
    Ok(buffer[..count].to_vec())
}

fn drain(
    reader: &mut StreamReader,
    fd: libc::c_int,
    reader_rc: &mut String,
    diag: &Path,
    prog: &str,
) {
    let end = now_epoch() + 2.0;
    while now_epoch() < end {
        match poll_readable(fd, 50) {
            PollResult::Ready => match read_fd(fd) {
                Ok(chunk) if !chunk.is_empty() => {
                    if reader_rc.is_empty() || reader_rc == "0" {
                        if let Err(error) = reader.feed(&chunk) {
                            *reader_rc = "1".to_string();
                            diag_note(diag, &format!("{prog}: reader write failed: {error}\n"));
                        }
                    }
                }
                Ok(_) => return,
                Err(_) => return,
            },
            PollResult::Interrupted | PollResult::Timeout => continue,
            PollResult::Error => return,
        }
    }
}

// ---------------------------------------------------------------------------
// git: work-tree probe, excluded status, NUL-separated path parsing

fn is_git_work_tree(project: &Path) -> bool {
    let output = Command::new("git")
        .arg("-C")
        .arg(project)
        .args(["rev-parse", "--is-inside-work-tree"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output();
    let Ok(output) = output else {
        return false;
    };
    if !output.status.success() {
        return false;
    }
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .any(|line| line == "true")
}

fn git_status_args() -> Vec<&'static str> {
    let mut args = vec!["status", "--porcelain", "-z", "--", "."];
    args.extend(GIT_STATUS_EXCLUDES);
    args
}

fn parse_git_status_bytes(data: &[u8]) -> Vec<String> {
    let tokens: Vec<&[u8]> = data
        .split(|byte| *byte == 0)
        .filter(|token| !token.is_empty())
        .collect();
    let mut changed = Vec::new();
    let mut index = 0;
    while index < tokens.len() {
        let entry = String::from_utf8_lossy(tokens[index]).into_owned();
        index += 1;
        let xy: String = entry.chars().take(2).collect();
        let path: String = entry.chars().skip(3).collect();
        changed.push(path);
        if matches!(xy.chars().next(), Some('R') | Some('C')) && index < tokens.len() {
            // -z emits the original path as its own field; the new path is the change.
            index += 1;
        }
    }
    changed
}

fn measure_changes(project: &Path, diag: &Path, prog: &str) -> (Vec<String>, bool) {
    let output = Command::new("git")
        .args(git_status_args())
        .current_dir(project)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output();
    match output {
        Err(_) => {
            diag_note(
                diag,
                &format!(
                    "{prog}: git status failed in {}; changed_paths unmeasurable\n",
                    project.display()
                ),
            );
            (Vec::new(), false)
        }
        Ok(output) => {
            if !output.stderr.is_empty() {
                diag_note(diag, &String::from_utf8_lossy(&output.stderr));
            }
            if !output.status.success() {
                diag_note(
                    diag,
                    &format!(
                        "{prog}: git status failed in {}; changed_paths unmeasurable\n",
                        project.display()
                    ),
                );
                return (Vec::new(), false);
            }
            (parse_git_status_bytes(&output.stdout), true)
        }
    }
}

// ---------------------------------------------------------------------------
// Status and parse subcommands

fn value_display(value: &Value) -> String {
    match value {
        Value::Null => "None".to_string(),
        Value::Bool(value) => {
            if *value {
                "True".to_string()
            } else {
                "False".to_string()
            }
        }
        Value::String(value) => value.clone(),
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                value.to_string()
            } else if let Some(value) = number.as_u64() {
                value.to_string()
            } else if let Some(value) = number.as_f64() {
                if value.is_finite() && value.fract() == 0.0 {
                    format!("{value:.1}")
                } else {
                    format!("{value}")
                }
            } else {
                number.to_string()
            }
        }
        other => other.to_string(),
    }
}

fn show(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => "-".to_string(),
        Some(Value::String(value)) if value.is_empty() => "-".to_string(),
        Some(value) => value_display(value),
    }
}

fn cmd_status(project: &str) -> i32 {
    let logs = Path::new(project).join("logs");
    let mut candidates: Vec<(SystemTime, PathBuf)> = Vec::new();
    if let Ok(entries) = fs::read_dir(&logs) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if !name.ends_with(".status.json") {
                continue;
            }
            let path = logs.join(entry.file_name());
            if let Ok(metadata) = fs::metadata(&path) {
                if let Ok(modified) = metadata.modified() {
                    candidates.push((modified, path));
                }
            }
        }
    }
    if candidates.is_empty() {
        eprintln!("no .status.json in {}", logs.display());
        return 2;
    }
    candidates.sort();
    let path = candidates
        .last()
        .map(|(_, path)| path.clone())
        .unwrap_or_default();
    let Some(doc) = read_json_file(&path) else {
        eprintln!("unreadable status file: {}", path.display());
        return 2;
    };

    let usage = doc.get("usage").filter(|value| truthy(Some(*value)));
    let tools = doc.get("tools").filter(|value| truthy(Some(*value)));
    let mut session = show(doc.get("session_mode"));
    if truthy(doc.get("session_id")) {
        session = format!("{} ({})", session, show(doc.get("session_id")));
    }
    let tool_state = match doc.get("last_tool_ok") {
        None | Some(Value::Null) => "-".to_string(),
        Some(value) => {
            if truthy(Some(value)) {
                "ok".to_string()
            } else {
                "failed".to_string()
            }
        }
    };
    let last_text = doc
        .get("last_text")
        .filter(|value| truthy(Some(*value)))
        .and_then(Value::as_str)
        .unwrap_or("")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");

    let mut tools_entries: Vec<(&String, &Value)> = match tools {
        Some(Value::Object(object)) => object.iter().collect(),
        _ => Vec::new(),
    };
    tools_entries.sort_by(|left, right| left.0.cmp(right.0));
    let tools_text = if tools_entries.is_empty() {
        "-".to_string()
    } else {
        tools_entries
            .iter()
            .map(|(name, count)| format!("{name}:{}", value_display(count)))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let usage_object = match usage {
        Some(Value::Object(object)) => Some(object),
        _ => None,
    };
    let token = |key: &str| {
        usage_object
            .and_then(|object| object.get(key))
            .map(value_display)
            .unwrap_or_else(|| "0".to_string())
    };

    println!("phase: {}", show(doc.get("phase")));
    println!("model: {}", show(doc.get("model")));
    println!("session: {session}");
    println!(
        "started: {}  updated: {}",
        show(doc.get("started")),
        show(doc.get("updated"))
    );
    println!(
        "elapsed: {}s  turns: {}",
        show(doc.get("elapsed_s")),
        show(doc.get("turns"))
    );
    println!("tools: {tools_text}");
    println!("last tool: {} ({})", show(doc.get("last_tool")), tool_state);
    println!(
        "tokens: in={} out={} cacheRead={} total={}",
        token("input"),
        token("output"),
        token("cacheRead"),
        token("totalTokens")
    );
    println!(
        "last text: {}",
        if last_text.is_empty() {
            "-"
        } else {
            &last_text
        }
    );
    println!(
        "aborted: {}  stop_reason: {}  exit: {}",
        if truthy(doc.get("aborted")) {
            "true"
        } else {
            "false"
        },
        show(doc.get("stop_reason")),
        show(doc.get("exit"))
    );
    println!("file: {}", path.display());
    0
}

fn cmd_parse(path: &str) -> i32 {
    let path_buf = Path::new(path);
    if !path_buf.is_file() {
        eprintln!("no such event stream: {path}");
        return 2;
    }
    let data = fs::read(path_buf).unwrap_or_default();
    let harness = detect_stream_harness(&data);
    let mut state = State::new();
    fold_stream_data(&mut state, harness, &data);
    let text = state.last_text.as_deref().unwrap_or("");
    let code = verdict_for(harness, &state);
    let line = summary_line(&state, text.chars().count(), None, None, None, None);
    if write_stdout(&format!("{line}\nwould exit {code}\n")).is_err() {
        return 6;
    }
    code
}

pub fn status_main(argv: &[String]) -> i32 {
    let result = if argv.is_empty() {
        Err(Die::new(
            2,
            format!("usage: {} status <project-dir>", prog_name()),
        ))
    } else {
        Ok(cmd_status(&argv[0]))
    };
    finish(result)
}

pub fn parse_main(argv: &[String]) -> i32 {
    let result = if argv.is_empty() {
        Err(Die::new(
            2,
            format!("usage: {} parse <jsonl-file>", prog_name()),
        ))
    } else {
        Ok(cmd_parse(&argv[0]))
    };
    finish(result)
}

// ---------------------------------------------------------------------------
// Run record and gate chain

#[derive(Serialize)]
struct RunRecord {
    model: String,
    cwd: String,
    vcs: String,
    session_id: String,
    session_mode: String,
    started: String,
    ended: String,
    seconds: f64,
    exit: i32,
    turns: u64,
    aborted: bool,
    stop_reason: Option<String>,
    verdict: i32,
    tools: Tools,
    edited_paths: Vec<String>,
    usage: Usage,
    cost: f64,
    changed_paths: Vec<String>,
    change_evidence: String,
}

fn write_run_record(path: &Path, record: &RunRecord) -> io::Result<()> {
    let mut file = File::create(path)?;
    serde_json::to_writer_pretty(&mut file, record).map_err(io::Error::other)?;
    file.write_all(b"\n")?;
    file.flush()
}

fn write_out(path: &Path, text: &str) -> io::Result<()> {
    let mut file = File::create(path)?;
    if !text.is_empty() {
        file.write_all(text.as_bytes())?;
        if !text.ends_with('\n') {
            file.write_all(b"\n")?;
        }
    }
    file.flush()
}

fn finalise(statusfile: &Path, exit_code: i32, tools: Option<&Tools>) -> bool {
    let now = iso(now_epoch());
    if let Some(mut doc) = read_status_doc(statusfile) {
        if let Some(tools) = tools {
            doc.tools = tools.clone();
        }
        doc.phase = if exit_code == 0 {
            "done".to_string()
        } else {
            "failed".to_string()
        };
        doc.exit = Some(exit_code);
        doc.updated = now;
        write_json_atomic(statusfile, &doc).is_ok()
    } else {
        let doc = MinimalStatus {
            phase: if exit_code == 0 {
                "done".to_string()
            } else {
                "failed".to_string()
            },
            exit: exit_code,
            updated: now,
        };
        write_json_atomic(statusfile, &doc).is_ok()
    }
}

#[allow(clippy::too_many_arguments)]
fn gate_chain(
    status: i32,
    verdict_code: i32,
    was_aborted: bool,
    stop_reason: &str,
    engine_name: &str,
    reader_rc: &str,
    text_chars: usize,
    changed_count: usize,
    require_edits: bool,
    git_ok: bool,
    timeout_text: &str,
    project: &Path,
    out: &Path,
    jsonl: &Path,
    diag: &Path,
) -> (i32, String) {
    if status == 124 {
        return (
            5,
            format!("timed out after {timeout_text}s; see {}", diag.display()),
        );
    }
    if verdict_code == 9 {
        if was_aborted {
            return (
                9,
                format!(
                    "the run settled aborted=true (stopReason {stop_reason}); an aborted answer is \
                     not a finished one — partial text in {}",
                    out.display()
                ),
            );
        }
        return (
            9,
            format!(
                "the last assistant response stopped with stopReason {stop_reason}; a failed \
                 answer is not a finished one — partial text in {}",
                out.display()
            ),
        );
    }
    if verdict_code == 10 {
        return (
            10,
            format!(
                "the answer was truncated (stopReason length), so the text in {} is partial \
                 rather than finished",
                out.display()
            ),
        );
    }
    if status != 0 {
        return (
            6,
            format!("{engine_name} exited {status}; see {}", diag.display()),
        );
    }
    if verdict_code == 6 {
        return (
            6,
            format!(
                "{engine_name} did not finish with a completed final event (reason {stop_reason}); \
                 see {}",
                diag.display()
            ),
        );
    }
    if !reader_rc.is_empty() && reader_rc != "0" {
        return (
            6,
            format!(
                "the event reader exited {reader_rc}, so {} is incomplete; see {}",
                jsonl.display(),
                diag.display()
            ),
        );
    }
    if text_chars == 0 {
        return (
            7,
            format!(
                "{engine_name} exited 0 with no assistant text; see {}",
                jsonl.display()
            ),
        );
    }
    if require_edits && changed_count == 0 {
        if !git_ok {
            return (
                6,
                format!(
                    "git status failed in {} after the run, so changed_paths is unmeasurable; \
                     see {}",
                    project.display(),
                    diag.display()
                ),
            );
        }
        return (
            8,
            format!(
                "PI_REQUIRE_EDITS=1 but git status shows no changes in {}",
                project.display()
            ),
        );
    }
    (0, String::new())
}

// ---------------------------------------------------------------------------
// The run

struct RunConfig {
    project: PathBuf,
    prog: String,
    pi_bin: PathBuf,
    pi_args: Vec<String>,
    stream: StreamKind,
    stdin: StdinMode,
    module_name: String,
    task: String,
    model: String,
    session_mode: String,
    requested_session: String,
    timeout_text: String,
    require_edits: bool,
    vcs: String,
    stamp: String,
    jsonl: PathBuf,
    statusfile: PathBuf,
    out: PathBuf,
    diag: PathBuf,
    runjson: PathBuf,
    deepseek_key: Option<String>,
    op_token: Option<String>,
}

struct LockGuard {
    path: PathBuf,
    armed: bool,
}

impl Drop for LockGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_dir(&self.path);
        }
    }
}

fn read_op_token(hermes_env: &str) -> String {
    let prefix = b"OP_SERVICE_ACCOUNT_TOKEN=";
    let Ok(data) = fs::read(hermes_env) else {
        return String::new();
    };
    for line in data.split(|byte| *byte == b'\n') {
        if let Some(rest) = line.strip_prefix(prefix.as_slice()) {
            return String::from_utf8_lossy(rest)
                .trim_end_matches('\n')
                .to_string();
        }
    }
    String::new()
}

fn read_task(task_src: &str) -> RunResult<Vec<u8>> {
    if task_src == "-" {
        let mut raw = Vec::new();
        let mut stdin = io::stdin().lock();
        stdin
            .read_to_end(&mut raw)
            .map_err(|_| Die::new(2, format!("no such task file: {task_src}")))?;
        return Ok(raw);
    }
    if !Path::new(task_src).is_file() {
        return Err(Die::new(2, format!("no such task file: {task_src}")));
    }
    fs::read(task_src).map_err(|_| Die::new(2, format!("no such task file: {task_src}")))
}

fn run_locked(cfg: &RunConfig) -> RunResult<i32> {
    let timeout_int = parse_timeout(&cfg.timeout_text).filter(|seconds| *seconds > 0);
    let started_iso = iso(now_epoch());
    let start_epoch = now_epoch();

    let tools_diag = env_nonempty("PI_TOOLS").unwrap_or_else(|| "<pi default>".to_string());
    let header = format!(
        "{} {} model={} cwd={} session={}{} tools={} timeout={}s\n",
        cfg.prog,
        cfg.stamp,
        cfg.model,
        cfg.project.display(),
        cfg.session_mode,
        if cfg.requested_session.is_empty() {
            String::new()
        } else {
            format!(" ({})", cfg.requested_session)
        },
        tools_diag,
        cfg.timeout_text
    );
    let _ = fs::write(&cfg.diag, header);

    let mut reader = StreamReader::new(
        cfg.jsonl.clone(),
        cfg.statusfile.clone(),
        cfg.model.clone(),
        cfg.session_mode.clone(),
        started_iso,
        start_epoch,
        cfg.stream,
    )
    .map_err(|error| {
        diag_error(
            &cfg.diag,
            &cfg.prog,
            format!("could not open {}: {error}", cfg.jsonl.display()),
        )
    })?;

    let mut reader_rc = String::new();
    let mut timed_out = false;
    let mut pgid: libc::pid_t = 0;
    let signals = Signals::install();

    let stderr_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&cfg.diag)
        .map_err(|error| {
            diag_error(
                &cfg.diag,
                &cfg.prog,
                format!("could not open {}: {error}", cfg.diag.display()),
            )
        })?;

    let task_stdin = cfg.stdin == StdinMode::Task;
    let mut command = Command::new(&cfg.pi_bin);
    command
        .args(&cfg.pi_args)
        .stdin(if task_stdin {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::from(stderr_file))
        .current_dir(&cfg.project);
    if let Some(key) = &cfg.deepseek_key {
        command.env("DEEPSEEK_API_KEY", key);
    }
    if let Some(token) = &cfg.op_token {
        command.env("OP_SERVICE_ACCOUNT_TOKEN", token);
    }
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let status = match command.spawn() {
        Err(error) => {
            diag_note(
                &cfg.diag,
                &format!(
                    "{}: could not start {}: {}\n",
                    cfg.prog,
                    cfg.pi_bin.display(),
                    python_os_error(&error, &cfg.pi_bin)
                ),
            );
            if reader.start().is_err() {
                reader_rc = "1".to_string();
            }
            127
        }
        Ok(mut spawned) => {
            if task_stdin {
                if let Some(mut stdin) = spawned.stdin.take() {
                    if let Err(error) = stdin.write_all(cfg.task.as_bytes()) {
                        diag_note(
                            &cfg.diag,
                            &format!("{}: could not write task to stdin: {}\n", cfg.prog, error),
                        );
                    }
                }
            }
            let pid = spawned.id() as libc::pid_t;
            // pre_exec() ran setsid(), so the child is the leader of its new group.
            // getpgid() here could race the child's setsid(); pid is the group once
            // spawn succeeds, and using it can never signal the wrapper's own group.
            pgid = unsafe { libc::getpgid(pid) };
            if pgid != pid {
                pgid = pid;
            }
            let stdout = spawned.stdout.take();
            let fd = stdout
                .as_ref()
                .map(|stdout| stdout.as_raw_fd())
                .unwrap_or(-1);

            if reader.start().is_err() {
                reader_rc = "1".to_string();
            }

            let deadline = timeout_int.map(|seconds| start_epoch + seconds as f64);
            let mut interrupted = 0;
            loop {
                let caught = CAUGHT.load(Ordering::SeqCst);
                if caught != 0 {
                    interrupted = caught;
                    break;
                }
                if let Some(deadline) = deadline {
                    if now_epoch() >= deadline {
                        timed_out = true;
                        break;
                    }
                }
                match poll_readable(fd, 200) {
                    PollResult::Ready => match read_fd(fd) {
                        Ok(chunk) if !chunk.is_empty() => {
                            if let Err(error) = reader.feed(&chunk) {
                                reader_rc = "1".to_string();
                                diag_note(
                                    &cfg.diag,
                                    &format!("{}: reader write failed: {}\n", cfg.prog, error),
                                );
                                drain(&mut reader, fd, &mut reader_rc, &cfg.diag, &cfg.prog);
                            }
                        }
                        Ok(_) => break,
                        Err(error) => {
                            if error.kind() == io::ErrorKind::Interrupted {
                                continue;
                            }
                            break;
                        }
                    },
                    PollResult::Timeout => {
                        if let Ok(Some(_)) = spawned.try_wait() {
                            drain(&mut reader, fd, &mut reader_rc, &cfg.diag, &cfg.prog);
                            break;
                        }
                        if let Err(error) = reader.heartbeat() {
                            reader_rc = "1".to_string();
                            diag_note(
                                &cfg.diag,
                                &format!("{}: reader status write failed: {}\n", cfg.prog, error),
                            );
                        }
                    }
                    PollResult::Interrupted => continue,
                    PollResult::Error => break,
                }
            }

            if interrupted != 0 || timed_out {
                let victims = descendants(pgid);
                if timed_out {
                    diag_note(
                        &cfg.diag,
                        &format!(
                            "{}: timeout after {}s, killing process group {} and {} descendant(s)\n",
                            cfg.prog,
                            cfg.timeout_text,
                            pgid,
                            victims.len()
                        ),
                    );
                } else {
                    diag_note(
                        &cfg.diag,
                        &format!(
                            "{}: signal {}, killing process group {} and {} descendant(s)\n",
                            cfg.prog,
                            interrupted,
                            pgid,
                            victims.len()
                        ),
                    );
                }
                kill_tree(libc::SIGTERM, pgid, &victims);
                let grace_end = now_epoch() + 5.0;
                while now_epoch() < grace_end {
                    let mut busy = match spawned.try_wait() {
                        Ok(Some(_)) => false,
                        _ => alive(pid),
                    };
                    if !busy {
                        busy = victims.iter().any(|victim| alive(*victim));
                    }
                    if !busy {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
                kill_tree(libc::SIGKILL, pgid, &victims);
                drain(&mut reader, fd, &mut reader_rc, &cfg.diag, &cfg.prog);
            }

            let exit_status = if timed_out {
                124
            } else {
                wait_status(&mut spawned)
            };
            pgid = 0;
            exit_status
        }
    };

    if let Err(error) = reader.finish() {
        reader_rc = "1".to_string();
        diag_note(
            &cfg.diag,
            &format!(
                "{}: reader could not finalise {}: {}\n",
                cfg.prog,
                cfg.statusfile.display(),
                error
            ),
        );
    }

    if pgid != 0 {
        let leftovers = descendants(pgid);
        kill_tree(libc::SIGTERM, pgid, &leftovers);
        std::thread::sleep(Duration::from_millis(200));
        kill_tree(libc::SIGKILL, pgid, &leftovers);
    }
    drop(signals);

    let end_epoch = now_epoch();
    let (changed, git_ok) = measure_changes(&cfg.project, &cfg.diag, &cfg.prog);
    let state = read_stream_for(&cfg.jsonl, cfg.stream);
    let text = state.last_text.clone().unwrap_or_default();
    let verdict_code = verdict_for(cfg.stream, &state);
    let seconds = round_digits(end_epoch - start_epoch, 3);
    let model_name = state.model_name(&cfg.model);
    let cost = match cfg.stream {
        StreamKind::DshNdjson => dsh_cost_usd(&model_name, &state.usage),
        StreamKind::PiJsonl | StreamKind::Raw => state.cost,
    };
    let evidence = if !changed.is_empty() {
        "git"
    } else if !state.edited.is_empty() {
        "tool-edits"
    } else {
        "none"
    };
    let record = RunRecord {
        model: model_name,
        cwd: cfg.project.display().to_string(),
        vcs: cfg.vcs.clone(),
        session_id: state.session_id.clone(),
        session_mode: cfg.session_mode.clone(),
        started: iso(start_epoch),
        ended: iso(end_epoch),
        seconds,
        exit: status,
        turns: state.turns,
        aborted: state.aborted,
        stop_reason: state.stop_reason.clone(),
        verdict: verdict_code,
        tools: state.tools.clone(),
        edited_paths: state.edited.clone(),
        usage: state.usage.clone(),
        cost: round_digits(cost, 8),
        changed_paths: changed.clone(),
        change_evidence: evidence.to_string(),
    };

    let build = (|| -> io::Result<()> {
        write_out(&cfg.out, &text)?;
        write_run_record(&cfg.runjson, &record)?;
        if let Some(mut doc) = read_status_doc(&cfg.statusfile) {
            doc.model = state.model_name(&cfg.model);
            doc.session_id = state.session_id.clone();
            doc.turns = state.turns;
            doc.tools = state.tools.clone();
            doc.last_tool = state.last_tool.clone();
            doc.last_tool_ok = state.last_tool_ok;
            doc.usage = state.usage.clone();
            doc.last_text = last_chars(&text, STATUS_TEXT_CHARS);
            doc.aborted = state.aborted;
            doc.stop_reason = state.stop_reason.clone();
            doc.updated = iso(now_epoch());
            doc.elapsed_s = seconds;
            write_json_atomic(&cfg.statusfile, &doc)?;
        }
        Ok(())
    })();

    if let Err(error) = build {
        finalise(&cfg.statusfile, 6, Some(&state.tools));
        diag_note(
            &cfg.diag,
            &format!("{}: could not build run record: {}\n", cfg.prog, error),
        );
        return Err(Die::new(
            6,
            format!("could not build run record; see {}", cfg.diag.display()),
        ));
    }

    let summary = summary_line(
        &state,
        text.chars().count(),
        Some(changed.len()),
        Some(evidence),
        Some(&cfg.session_mode),
        Some(&cfg.vcs),
    );
    let block = format!(
        "{summary}\nexit={status}\nstatus={}\nout={}\ndiag={}\njsonl={}\nrun={}\n",
        cfg.statusfile.display(),
        cfg.out.display(),
        cfg.diag.display(),
        cfg.jsonl.display(),
        cfg.runjson.display()
    );
    write_stdout(&block)?;

    let text_chars = text.as_bytes().len();
    let (final_code, message) = gate_chain(
        status,
        verdict_code,
        state.aborted,
        state.stop_reason.as_deref().unwrap_or("-"),
        &cfg.module_name,
        &reader_rc,
        text_chars,
        changed.len(),
        cfg.require_edits,
        git_ok,
        &cfg.timeout_text,
        &cfg.project,
        &cfg.out,
        &cfg.jsonl,
        &cfg.diag,
    );

    if !finalise(&cfg.statusfile, final_code, Some(&state.tools)) {
        diag_note(
            &cfg.diag,
            &format!(
                "{}: could not finalise {}\n",
                cfg.prog,
                cfg.statusfile.display()
            ),
        );
    }

    if final_code != 0 {
        return Err(Die::new(final_code, message));
    }

    write_stdout(&format!("changed={}\n", changed.len()))?;
    Ok(0)
}

fn diag_error(path: &Path, prog: &str, message: String) -> Die {
    diag_note(path, &format!("{prog}: {message}\n"));
    Die::new(6, message)
}

fn cmd_run(project: &str, task_src: &str, dry: bool, prog: &str) -> RunResult<i32> {
    if !Path::new(project).is_dir() {
        return Err(Die::new(2, format!("no such project dir: {project}")));
    }
    let project = absolute_path(project);
    let selected = std::env::var("HARNESS")
        .map(|value| value.trim().to_string())
        .unwrap_or_default();
    let builtin_pi = selected.is_empty() || selected.eq_ignore_ascii_case("pi");
    let manifest: Option<harness::Manifest> = if builtin_pi {
        None
    } else {
        let outcome = harness::load_env();
        if !outcome.errors.is_empty() {
            return Err(Die::new(2, outcome.errors.join("\n")));
        }
        let found = outcome
            .manifests
            .iter()
            .find(|manifest| manifest.name == selected)
            .cloned();
        match found {
            Some(manifest) => Some(manifest),
            None => {
                let names = harness::harness_names(&outcome);
                let discovered = if names.is_empty() {
                    "(none)".to_string()
                } else {
                    names.join(", ")
                };
                return Err(Die::new(
                    3,
                    format!(
                        "unknown harness module \"{selected}\"; discovered modules: {discovered}"
                    ),
                ));
            }
        }
    };
    let stream = manifest
        .as_ref()
        .map(|manifest| manifest.stream)
        .unwrap_or(StreamKind::PiJsonl);
    let stdin = manifest
        .as_ref()
        .map(|manifest| manifest.stdin)
        .unwrap_or(StdinMode::None);
    let module_name = manifest
        .as_ref()
        .map(|manifest| manifest.name.clone())
        .unwrap_or_else(|| "pi".to_string());
    let pi_bin = match &manifest {
        Some(manifest) => PathBuf::from(manifest.command.as_str()),
        None => {
            let pi_bin = PathBuf::from(env_default("PI_BIN", DEFAULT_PI_BIN));
            if !is_executable(&pi_bin) {
                return Err(Die::new(
                    2,
                    format!("pi not executable at {}", pi_bin.display()),
                ));
            }
            pi_bin
        }
    };

    let placeholder_model = env_default("PI_MODEL", DEFAULT_MODEL);
    let model = if stream == StreamKind::DshNdjson {
        env_default("PI_MODEL", DEFAULT_DSH_MODEL)
    } else {
        placeholder_model.clone()
    };
    let hermes_env = env_default("HERMES_ENV", DEFAULT_HERMES_ENV);
    let key_ref = env_default("PI_KEY_OP_REF", DEFAULT_KEY_REF);
    let timeout_text = env_default("PI_TIMEOUT", DEFAULT_TIMEOUT);
    let tools_env = std::env::var("PI_TOOLS").unwrap_or_default();
    let require_edits = std::env::var("PI_REQUIRE_EDITS")
        .map(|value| value == "1")
        .unwrap_or(false);

    let raw = read_task(task_src)?;
    let task = strip_trailing_newlines(&String::from_utf8_lossy(&raw)).to_string();
    if task
        .chars()
        .all(|character| POSIX_SPACE.contains(&character))
    {
        return Err(Die::new(2, "empty task"));
    }

    // Session continuity: every run gets a session id so the trace extension can capture it.
    let mut session_mode = env_default("PI_SESSION_MODE", "persist");
    let mut requested_session = String::new();
    if session_mode == "resume" {
        requested_session = env_nonempty("PI_SESSION_ID").unwrap_or_default();
        if requested_session.is_empty() {
            return Err(Die::new(2, "PI_SESSION_MODE=resume needs PI_SESSION_ID"));
        }
    } else if session_mode == "persist" {
        requested_session = crate::caller::uuid4();
    } else if session_mode == "ephemeral" || session_mode.is_empty() {
        session_mode = "ephemeral".to_string();
    } else {
        return Err(Die::new(
            2,
            format!("PI_SESSION_MODE must be resume, persist, or ephemeral (got: {session_mode})"),
        ));
    }

    let vcs = if is_git_work_tree(&project) {
        "git"
    } else {
        "none"
    };
    if require_edits && vcs != "git" {
        return Err(Die::new(
            2,
            format!(
                "PI_REQUIRE_EDITS=1 requires a git work tree, and {} is not one (git rev-parse \
                 --is-inside-work-tree did not report true); unset PI_REQUIRE_EDITS to run here",
                project.display()
            ),
        ));
    }

    let stamp = stamp(now_epoch());
    let logdir = project.join("logs");
    let jsonl = logdir.join(format!("pi-{stamp}.jsonl"));
    let statusfile = logdir.join(format!("pi-{stamp}.status.json"));
    let out = logdir.join(format!("pi-{stamp}.out"));
    let diag = logdir.join(format!("pi-{stamp}.diag"));
    let runjson = logdir.join(format!("pi-{stamp}.run.json"));

    let pi_args = if let Some(manifest) = &manifest {
        let preset = env_nonempty("DSH_PERMISSION_MODE")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "workspace-write".to_string());
        harness::resolve_argv(
            manifest,
            &task,
            &project,
            &placeholder_model,
            &preset,
            &tools_env,
        )
        .map_err(|message| Die::new(2, message))?
    } else {
        let mut args = vec![
            "-p".to_string(),
            task.clone(),
            "--mode".to_string(),
            "json".to_string(),
            "--model".to_string(),
            model.clone(),
        ];
        if !tools_env.is_empty() {
            args.push("--tools".to_string());
            args.push(tools_env.clone());
        }
        if session_mode == "resume" || session_mode == "persist" {
            args.push("--session-id".to_string());
            args.push(requested_session.clone());
        } else {
            args.push("--no-session".to_string());
        }
        args
    };

    if dry {
        let mut command_line = String::new();
        for argument in std::iter::once(pi_bin.display().to_string()).chain(pi_args.iter().cloned())
        {
            command_line.push(' ');
            command_line.push_str(&shell_quote(&argument));
        }
        let output = format!(
            "dry-run: nothing written\nmodel={}\ncwd={}\nsession={}{}\ntools={}\nvcs={}\n\
             logdir={}\npi-jsonl={}\npi-status={}\npi-out={}\npi-diag={}\nrun-record={}\n\
             cmd:{}\n--- task ({} chars) ---\n{}\n",
            model,
            project.display(),
            session_mode,
            if requested_session.is_empty() {
                String::new()
            } else {
                format!(" ({requested_session})")
            },
            if tools_env.is_empty() {
                "<pi default>"
            } else {
                &tools_env
            },
            vcs,
            logdir.display(),
            jsonl.display(),
            statusfile.display(),
            out.display(),
            diag.display(),
            runjson.display(),
            command_line,
            task.chars().count(),
            task
        );
        write_stdout(&output)?;
        return Ok(0);
    }

    if let Err(error) = fs::create_dir_all(&logdir) {
        return Err(Die::new(
            6,
            format!(
                "could not create {}: {}",
                logdir.display(),
                python_os_error(&error, &logdir)
            ),
        ));
    }

    // Only a DeepSeek-routed model needs the 1Password key. The OpenCode route
    // authenticates through pi's own store, so the default model never touches it.
    // The dsh engine instead requires its credential directly from the environment.
    let mut deepseek_key = None;
    let mut op_token = None;
    if stream == StreamKind::DshNdjson {
        if env_nonempty("DEEPSEEK_API_KEY").is_none() {
            return Err(Die::new(
                3,
                format!("HARNESS={module_name} requires DEEPSEEK_API_KEY in the environment"),
            ));
        }
    } else if stream == StreamKind::PiJsonl
        && model.split('/').next().unwrap_or("") == "deepseek"
        && env_nonempty("DEEPSEEK_API_KEY").is_none()
    {
        let mut token = env_nonempty("OP_SERVICE_ACCOUNT_TOKEN");
        if token.is_none() {
            let from_file = read_op_token(&hermes_env);
            if !from_file.is_empty() {
                token = Some(from_file);
            }
        }
        let Some(token) = token else {
            return Err(Die::new(
                3,
                format!("no 1Password service account token in {hermes_env}"),
            ));
        };
        let mut op_command = Command::new("op");
        op_command.arg("read").arg(&key_ref);
        op_command.env("OP_SERVICE_ACCOUNT_TOKEN", &token);
        op_command.stdout(Stdio::piped()).stderr(Stdio::null());
        let output = op_command.output();
        let output = match output {
            Ok(output) if output.status.success() => output,
            _ => {
                return Err(Die::new(3, format!("op read failed for {key_ref}")));
            }
        };
        let key = String::from_utf8_lossy(&output.stdout)
            .trim_end_matches('\n')
            .to_string();
        if key.is_empty() {
            return Err(Die::new(3, "1Password returned an empty key"));
        }
        deepseek_key = Some(key);
        op_token = Some(token);
    }

    // mkdir is the lock: atomic, and it fails for anyone who is not the first.
    let lock_path = project.join(".pi-run.lock");
    if fs::create_dir(&lock_path).is_err() {
        return Err(Die::new(
            4,
            format!(
                "another run holds {} (rmdir it if stale)",
                lock_path.display()
            ),
        ));
    }
    let _lock = LockGuard {
        path: lock_path,
        armed: true,
    };

    let cfg = RunConfig {
        project,
        prog: prog.to_string(),
        pi_bin,
        pi_args,
        stream,
        stdin,
        module_name,
        task,
        model,
        session_mode,
        requested_session,
        timeout_text,
        require_edits,
        vcs: vcs.to_string(),
        stamp,
        jsonl,
        statusfile,
        out,
        diag,
        runjson,
        deepseek_key,
        op_token,
    };
    run_locked(&cfg)
}

fn dispatch_run(argv: &[String], prog: &str) -> RunResult<i32> {
    let usage = format!("usage: {prog} run <project-dir> <task-file|-> [--dry-run]");
    if argv.len() < 2 {
        return Err(Die::new(2, usage));
    }
    let project = &argv[0];
    let task_src = &argv[1];
    // bash read only $3 and ignored anything after it; preserved as-is.
    let dry = argv
        .get(2)
        .map(|value| value == "--dry-run")
        .unwrap_or(false);
    cmd_run(project, task_src, dry, prog)
}

/// Entry point for `external-coder run ...`. Async only because `main` is.
pub async fn main(argv: &[String]) -> i32 {
    let prog = prog_name();
    finish(dispatch_run(argv, &prog))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fold(events: &[Value]) -> State {
        let mut state = State::new();
        for event in events {
            state.ingest_for(StreamKind::DshNdjson, event);
        }
        state
    }

    #[test]
    fn dsh_event_fold_accumulates_usage_tools_and_final_text() {
        let state = fold(&[
            json!({"type": "session", "sessionId": "sess-dsh", "cwd": "/work/proj"}),
            json!({"type": "status", "phase": "turn_start", "turn": 1}),
            json!({"type": "status", "phase": "step_start", "turn": 1, "step": 1}),
            json!({"type": "thinking", "text": "thinking"}),
            json!({"type": "text", "text": "working"}),
            json!({"type": "tool_call", "tool": "bash", "callId": "c1",
                   "input": {"command": "ls"}}),
            json!({"type": "tool_result", "tool": "bash", "callId": "c1",
                   "status": "completed"}),
            json!({"type": "status", "phase": "step_end", "turn": 1, "step": 1,
                   "usage": {"inputTokens": 10, "outputTokens": 5,
                             "cacheReadTokens": 3, "cacheWriteTokens": 2,
                             "totalTokens": 20}}),
            json!({"type": "tool_call", "tool": "edit", "callId": "c2",
                   "input": {"path": "src/a.rs"}}),
            json!({"type": "tool_result", "tool": "edit", "callId": "c2",
                   "status": "error"}),
            json!({"type": "status", "phase": "step_end", "turn": 1, "step": 2,
                   "usage": {"inputTokens": 4, "outputTokens": 1,
                             "cacheReadTokens": 6, "cacheWriteTokens": 0,
                             "totalTokens": 11}}),
            json!({"type": "status", "phase": "turn_end", "turn": 1,
                   "reason": {"kind": "completed"}}),
            json!({"type": "final", "sessionId": "sess-dsh",
                   "reason": {"kind": "completed"}, "text": "done"}),
        ]);

        assert_eq!(state.session_id, "sess-dsh");
        assert_eq!(state.turns, 1);
        assert_eq!(
            state.tools.0,
            vec![("bash".to_string(), 1u64), ("edit".to_string(), 1u64)]
        );
        assert_eq!(state.edited, vec!["src/a.rs".to_string()]);
        assert_eq!(state.last_tool.as_deref(), Some("edit"));
        assert_eq!(state.last_tool_ok, Some(false));
        assert_eq!(state.usage.input.as_i64(), Some(14));
        assert_eq!(state.usage.output.as_i64(), Some(6));
        assert_eq!(state.usage.cacheRead.as_i64(), Some(9));
        assert_eq!(state.usage.cacheWrite.as_i64(), Some(2));
        assert_eq!(state.usage.totalTokens.as_i64(), Some(31));
        assert_eq!(state.usage.reasoning.as_i64(), Some(0));
        assert_eq!(state.last_text.as_deref(), Some("done"));
        assert_eq!(state.stop_reason.as_deref(), Some("completed"));
        assert!(state.final_seen);
        assert_eq!(state.final_kind.as_deref(), Some("completed"));
        assert!(!state.aborted);
        assert_eq!(verdict_for(StreamKind::DshNdjson, &state), 0);
    }

    #[test]
    fn dsh_final_text_replaces_streamed_text_even_when_empty() {
        let state = fold(&[
            json!({"type": "text", "text": "partial"}),
            json!({"type": "final", "sessionId": "s", "reason": {"kind": "completed"},
                   "text": ""}),
        ]);
        assert_eq!(state.last_text.as_deref(), Some(""));
        assert_eq!(state.stream_text, "");
        assert_eq!(dsh_verdict(&state), 0);
        let (code, _) = gate_chain(
            0,
            dsh_verdict(&state),
            state.aborted,
            state.stop_reason.as_deref().unwrap_or("-"),
            "dsh",
            "",
            0,
            0,
            false,
            true,
            "0",
            Path::new("."),
            Path::new("out"),
            Path::new("jsonl"),
            Path::new("diag"),
        );
        assert_eq!(code, 7);
    }

    #[test]
    fn dsh_verdict_requires_a_completed_final_event() {
        let missing = fold(&[
            json!({"type": "session", "sessionId": "s"}),
            json!({"type": "status", "phase": "turn_end", "turn": 1,
                   "reason": {"kind": "completed"}}),
        ]);
        assert_eq!(dsh_verdict(&missing), 6);

        let null_reason = fold(&[json!({
            "type": "final", "sessionId": "s", "reason": null, "text": "answer"
        })]);
        assert_eq!(dsh_verdict(&null_reason), 6);

        let error = fold(&[json!({
            "type": "final", "sessionId": "s",
            "reason": {"kind": "error"}, "text": "answer"
        })]);
        assert_eq!(dsh_verdict(&error), 6);
        assert_eq!(error.stop_reason.as_deref(), Some("error"));
    }

    #[test]
    fn dsh_aborted_final_is_verdict_nine() {
        let state = fold(&[
            json!({"type": "session", "sessionId": "s"}),
            json!({"type": "final", "sessionId": "s",
                   "reason": {"kind": "aborted"}, "text": "partial"}),
        ]);
        assert!(state.aborted);
        assert_eq!(state.stop_reason.as_deref(), Some("aborted"));
        assert_eq!(dsh_verdict(&state), 9);
        let (code, _) = gate_chain(
            1,
            dsh_verdict(&state),
            state.aborted,
            state.stop_reason.as_deref().unwrap_or("-"),
            "dsh",
            "",
            7,
            0,
            false,
            true,
            "0",
            Path::new("."),
            Path::new("out"),
            Path::new("jsonl"),
            Path::new("diag"),
        );
        assert_eq!(code, 9);
    }

    #[test]
    fn pi_verdict_is_unchanged() {
        let state = State::new();
        assert_eq!(verdict_for(StreamKind::PiJsonl, &state), 0);
        let mut aborted = State::new();
        aborted.aborted = true;
        assert_eq!(verdict_for(StreamKind::PiJsonl, &aborted), 9);
    }

    #[test]
    fn dsh_cost_matches_the_deepseek_flash_rate_table() {
        let mut usage = Usage::zero();
        usage.input = Number::from(1_000_000_i64);
        usage.cacheRead = Number::from(1_000_000_i64);
        usage.output = Number::from(1_000_000_i64);
        let cost = dsh_cost_usd("deepseek-flash", &usage);
        assert!((cost - 1.506).abs() < 1e-12, "cost {cost}");

        let mut probe = Usage::zero();
        probe.input = Number::from(6130_i64);
        probe.output = Number::from(22_i64);
        probe.totalTokens = Number::from(6152_i64);
        let probe_cost = round_digits(dsh_cost_usd("deepseek-flash", &probe), 8);
        assert!((probe_cost - 0.0018654).abs() < 1e-12, "cost {probe_cost}");

        // Provider-qualified labels still resolve to the one row.
        assert!((dsh_cost_usd("deepseek-direct/deepseek-flash", &probe) - probe_cost).abs() < 1e-12);
        assert_eq!(dsh_cost_usd("unknown-model", &usage), 0.0);
    }

    #[test]
    fn fold_recorded_ready_probe_stream_reads_ready_and_usage() {
        // /opt/data/cache/scratch/dsh-probe/out.jsonl, copied into tests/fixtures.
        let data = include_bytes!("../tests/fixtures/dsh-probe-ready.jsonl");
        let harness = detect_stream_harness(data);
        assert!(harness == StreamKind::DshNdjson);
        let mut state = State::new();
        fold_stream_data(&mut state, harness, data);
        assert_eq!(state.last_text.as_deref(), Some("READY"));
        assert_eq!(state.final_kind.as_deref(), Some("completed"));
        assert_eq!(verdict_for(harness, &state), 0);
        assert_eq!(state.usage.input.as_i64(), Some(6130));
        assert_eq!(state.usage.output.as_i64(), Some(22));
        assert_eq!(state.usage.totalTokens.as_i64(), Some(6152));
    }

    #[test]
    fn fold_recorded_card1_run_stream_reports_final_text_and_usage() {
        // /opt/data/cache/scratch/dsh-card1-out.jsonl is the card-1 authoring run.
        let data = include_bytes!("../tests/fixtures/dsh-card1-out.jsonl");
        let harness = detect_stream_harness(data);
        assert!(harness == StreamKind::DshNdjson);
        let mut state = State::new();
        fold_stream_data(&mut state, harness, data);
        let text = state.last_text.as_deref().unwrap_or("");
        assert!(
            text.starts_with("Implemented the `HARNESS=dsh`"),
            "unexpected final text: {}",
            last_chars(text, 80)
        );
        assert_eq!(state.final_kind.as_deref(), Some("completed"));
        assert_eq!(verdict_for(harness, &state), 0);
        assert_eq!(state.turns, 1);
        assert!(state.usage.input.as_i64().unwrap_or(0) > 0);
        assert!(state.usage.output.as_i64().unwrap_or(0) > 0);
        assert!(state.usage.cacheRead.as_i64().unwrap_or(0) > 0);
        assert!(state.usage.totalTokens.as_i64().unwrap_or(0) > 0);
    }
}
