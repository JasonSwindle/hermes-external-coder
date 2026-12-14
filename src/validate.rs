//! Port of the TypeScript `validateJob` (bridge.ts) plus the topic-safe job id echo.
//!
//! The reason codes and their order are the contract, so the checks below are in the
//! same order as the original and the first failure wins.

use std::path::{Component, Path, PathBuf};

use serde_json::{json, Value};

use crate::config::Config;
use crate::MAX_TIMEOUT_S;

/// The maximum length of an echoed job id, in bytes.
pub const MAX_ECHO_JOB_ID: usize = 64;

/// The intake reason codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    BadJson,
    BadVersion,
    BadJobId,
    BadProject,
    BadTask,
    BadTimeout,
    BadCost,
    BadTools,
    Unauthorized,
}

impl Reason {
    pub fn code(self) -> &'static str {
        match self {
            Self::BadJson => "bad_json",
            Self::BadVersion => "bad_version",
            Self::BadJobId => "bad_job_id",
            Self::BadProject => "bad_project",
            Self::BadTask => "bad_task",
            Self::BadTimeout => "bad_timeout",
            Self::BadCost => "bad_cost",
            Self::BadTools => "bad_tools",
            Self::Unauthorized => "unauthorized",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        match code {
            "bad_json" => Some(Self::BadJson),
            "bad_version" => Some(Self::BadVersion),
            "bad_job_id" => Some(Self::BadJobId),
            "bad_project" => Some(Self::BadProject),
            "bad_task" => Some(Self::BadTask),
            "bad_timeout" => Some(Self::BadTimeout),
            "bad_cost" => Some(Self::BadCost),
            "bad_tools" => Some(Self::BadTools),
            "unauthorized" => Some(Self::Unauthorized),
            _ => None,
        }
    }
}

/// A refused job, with the bounded id echo the caller supplied (empty when unusable).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub job_id: String,
    pub reason: Reason,
}

impl Refusal {
    fn new(job_id: &str, reason: Reason) -> Self {
        Self {
            job_id: job_id.to_string(),
            reason,
        }
    }
}

/// A job that passed every intake check.
#[derive(Debug, Clone, PartialEq)]
pub struct Job {
    pub job_id: String,
    pub project: String,
    /// Canonical path of the project under the work root.
    pub project_dir: PathBuf,
    pub task: String,
    /// Set only for an `@rel` task: the resolved path inside the project.
    pub task_path: Option<PathBuf>,
    pub tools: String,
    pub timeout_s: u64,
    pub max_cost_usd: f64,
}

impl Job {
    /// The job document stored in the ledger's `message` while queued/running.
    ///
    /// Keys are exactly `v, job_id, project, task, tools, timeout_s,
    /// max_cost_usd, task_path`; `task_path` is the empty string when the task is
    /// inline, matching the TypeScript document.
    pub fn document(&self) -> Value {
        json!({
            "v": 1,
            "job_id": self.job_id,
            "project": self.project,
            "task": self.task,
            "tools": self.tools,
            "timeout_s": self.timeout_s,
            // JSON.stringify writes an integral double without a trailing `.0`;
            // preserving that keeps the stored document byte-compatible.
            "max_cost_usd": number_value(self.max_cost_usd),
            "task_path": self
                .task_path
                .as_ref()
                .map(|path| path.to_string_lossy().into_owned())
                .unwrap_or_default(),
        })
    }
}

fn number_value(value: f64) -> Value {
    if value.is_finite()
        && value.fract() == 0.0
        && value >= i64::MIN as f64
        && value <= i64::MAX as f64
    {
        Value::from(value as i64)
    } else {
        Value::from(value)
    }
}

/// Validate one MQTT payload. `Err` carries the first failed reason.
pub fn validate_job(raw: &[u8], cfg: &Config) -> Result<Job, Refusal> {
    let text = match std::str::from_utf8(raw) {
        Ok(text) => text,
        Err(_) => return refuse("", Reason::BadJson),
    };
    let value: Value = match serde_json::from_str(text) {
        Ok(value) => value,
        Err(_) => return refuse("", Reason::BadJson),
    };
    let doc = match value {
        Value::Object(doc) => doc,
        _ => return refuse("", Reason::BadJson),
    };

    // Echo before the version check, exactly as the TypeScript does: a v2 document
    // is not asked for a uuid, but its (bounded) id still routes the refusal.
    let mut job_id = safe_echo_job_id(doc.get("job_id").unwrap_or(&Value::Null));

    let version_ok = matches!(
        doc.get("v"),
        Some(Value::Number(number)) if number.as_f64() == Some(1.0)
    );
    if !version_ok {
        return refuse(&job_id, Reason::BadVersion);
    }

    let canonical_id = match canonical_uuid4(&job_id) {
        Some(id) => id,
        None => return refuse(&job_id, Reason::BadJobId),
    };
    job_id = canonical_id.clone();

    let project = match doc.get("project").and_then(Value::as_str) {
        Some(project) if valid_project(project) => project,
        _ => return refuse(&job_id, Reason::BadProject),
    };
    // A client (`mqtt-req`) only needs the lexical rules: the project lives on
    // the bridge's filesystem, not the caller's, so existence and containment
    // are server-side facts decided when the bridge intakes the job.
    let project_dir = if cfg.client_mode {
        resolve_path(&cfg.work_root, project)
    } else {
        let project_dir = real_path_maybe(&resolve_path(&cfg.work_root, project));
        if !project_dir.is_dir() || !is_inside(&cfg.work_root, &project_dir) {
            return refuse(&job_id, Reason::BadProject);
        }
        project_dir
    };

    let task = match doc.get("task").and_then(Value::as_str) {
        Some(task) if !task.trim().is_empty() => task,
        _ => return refuse(&job_id, Reason::BadTask),
    };
    let mut task_path = None;
    if let Some(relative) = task.strip_prefix('@') {
        if relative.trim().is_empty() {
            return refuse(&job_id, Reason::BadTask);
        }
        // An @path is relative to the project, not the work root: the task file
        // lives with the code it describes. The client cannot resolve it against
        // the bridge's filesystem, so it forwards the relative spelling after a
        // lexical escape check; the bridge resolves it on intake.
        if cfg.client_mode {
            if !lexically_relative(relative) {
                return refuse(&job_id, Reason::BadTask);
            }
        } else {
            let resolved = real_path_maybe(&resolve_path(&project_dir, relative));
            if !is_inside(&project_dir, &resolved) {
                return refuse(&job_id, Reason::BadTask);
            }
            task_path = Some(resolved);
        }
    }

    let timeout_s = match number_field(&doc, "timeout_s") {
        Some(value) if is_integer(value) && (1.0..=MAX_TIMEOUT_S as f64).contains(&value) => {
            value as u64
        }
        _ => return refuse(&job_id, Reason::BadTimeout),
    };

    let max_cost_usd = match number_field(&doc, "max_cost_usd") {
        Some(value) if value.is_finite() && value >= 0.0 && value <= cfg.max_job_cost_usd => value,
        _ => return refuse(&job_id, Reason::BadCost),
    };

    let tools_raw = match doc.get("tools") {
        None | Some(Value::Null) => "",
        Some(Value::String(text)) => text.as_str(),
        _ => return refuse(&job_id, Reason::BadTools),
    };
    let tools: Vec<&str> = tools_raw
        .split(',')
        .map(str::trim)
        .filter(|tool| !tool.is_empty())
        .collect();
    // In client mode an empty allowlist means ALLOWED_TOOLS was unset: the
    // bridge applies its own allowlist on intake, so any non-empty list is
    // forwarded. An explicitly configured list is still enforced here.
    let enforce_tools = !cfg.client_mode || !cfg.allowed_tools.is_empty();
    if enforce_tools
        && tools
            .iter()
            .any(|tool| !cfg.allowed_tools.iter().any(|allowed| allowed == tool))
    {
        return refuse(&job_id, Reason::BadTools);
    }
    let tools_joined = if tools.is_empty() {
        cfg.allowed_tools.join(",")
    } else {
        tools.join(",")
    };

    if cfg.require_token {
        let supplied = doc.get("token").and_then(Value::as_str);
        // An empty configured token would make empty == empty pass, which is the
        // opposite of what REQUIRE_TOKEN asked for. Refuse instead of failing open.
        if cfg.token.is_empty()
            || supplied.is_none()
            || !safe_equal(supplied.unwrap_or_default(), &cfg.token)
        {
            return refuse(&job_id, Reason::Unauthorized);
        }
    }

    Ok(Job {
        job_id: canonical_id,
        project: project.to_string(),
        project_dir,
        task: task.to_string(),
        task_path,
        tools: tools_joined,
        timeout_s,
        max_cost_usd,
    })
}

fn refuse(job_id: &str, reason: Reason) -> Result<Job, Refusal> {
    Err(Refusal::new(job_id, reason))
}

/// The bounded job id echoed into a refusal topic and row.
///
/// A valid uuid4 is canonicalised. Anything else is trimmed, lowercased, has every
/// byte outside `[a-z0-9._-]` replaced with `_`, loses leading bytes outside
/// `[a-z0-9]`, and is capped at 64 bytes. Non-strings become the empty id.
pub fn safe_echo_job_id(value: &Value) -> String {
    if let Some(canonical) = canonical_uuid4_value(value) {
        return canonical;
    }
    let Value::String(text) = value else {
        return String::new();
    };
    let lowered = text.trim().to_ascii_lowercase();
    let mut bytes = lowered
        .bytes()
        .map(|byte| {
            if byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(byte, b'.' | b'_' | b'-')
            {
                byte
            } else {
                b'_'
            }
        })
        .collect::<Vec<_>>();
    let first = bytes
        .iter()
        .position(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        .unwrap_or(bytes.len());
    bytes.drain(..first);
    bytes.truncate(MAX_ECHO_JOB_ID);
    String::from_utf8(bytes).unwrap_or_default()
}

/// The safe echo of the `job_id` member of a raw payload.
pub fn echo_job_id_from_payload(raw: &[u8]) -> String {
    let text = match std::str::from_utf8(raw) {
        Ok(text) => text,
        Err(_) => return String::new(),
    };
    let value: Value = match serde_json::from_str(text) {
        Ok(value) => value,
        Err(_) => return String::new(),
    };
    match value {
        Value::Object(doc) => safe_echo_job_id(doc.get("job_id").unwrap_or(&Value::Null)),
        _ => String::new(),
    }
}

fn canonical_uuid4_value(value: &Value) -> Option<String> {
    value.as_str().and_then(canonical_uuid4)
}

/// Constant-time comparison for the job token: length, then an XOR fold of every
/// byte, so a wrong token cannot be found one prefix byte at a time.
pub fn safe_equal(left: &str, right: &str) -> bool {
    let left = left.as_bytes();
    let right = right.as_bytes();
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (a, b) in left.iter().zip(right.iter()) {
        difference |= a ^ b;
    }
    difference == 0
}

fn number_field(doc: &serde_json::Map<String, Value>, key: &str) -> Option<f64> {
    match doc.get(key) {
        Some(Value::Number(number)) => number.as_f64(),
        _ => None,
    }
}

/// `Number.isInteger` for a JSON number: finite and exactly integral.
fn is_integer(value: f64) -> bool {
    value.is_finite() && value.trunc() == value
}

/// The single job `canonicalUuid4` does: parse and return lowercase hyphenated form.
///
/// The TypeScript version trims, strips a `urn:uuid:` prefix (case-insensitive),
/// strips braces, removes hyphens and lowercases before checking the version
/// nibble. `uuid` does the parsing and formatting; the normalisation stays here so
/// the accepted spellings stay identical to the original.
pub fn canonical_uuid4(value: &str) -> Option<String> {
    let mut text = value.trim();
    if let Some(prefix) = text.get(..9) {
        if prefix.eq_ignore_ascii_case("urn:uuid:") {
            text = &text[9..];
        }
    }
    if text.starts_with('{') && text.ends_with('}') && text.len() >= 2 {
        text = &text[1..text.len() - 1];
    }
    let compact: String = text
        .chars()
        .filter(|character| *character != '-')
        .collect::<String>()
        .to_ascii_lowercase();
    let parsed = uuid::Uuid::parse_str(&compact).ok()?;
    if parsed.get_version_num() != 4 {
        return None;
    }
    Some(parsed.to_string())
}

/// `PROJECT_RE` from bridge.ts, without pulling in the regex crate.
pub fn valid_project(project: &str) -> bool {
    let mut segments = 0;
    for segment in project.split('/') {
        segments += 1;
        if segments > 3 {
            return false;
        }
        let bytes = segment.as_bytes();
        if bytes.is_empty() || bytes.len() > 64 {
            return false;
        }
        let first = bytes[0];
        if !first.is_ascii_lowercase() && !first.is_ascii_digit() {
            return false;
        }
        let rest_ok = bytes[1..].iter().copied().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
        });
        if !rest_ok {
            return false;
        }
    }
    segments >= 1
}

/// A caller-side `@relative` task: relative and free of `..` components.
fn lexically_relative(relative: &str) -> bool {
    let path = Path::new(relative);
    !path.is_absolute()
        && !path
            .components()
            .any(|component| matches!(component, Component::ParentDir))
}

/// `path.resolve(base, child)` for the paths the bridge handles.
pub fn resolve_path(base: &Path, child: &str) -> PathBuf {
    let child = Path::new(child);
    if child.is_absolute() {
        child.to_path_buf()
    } else {
        base.join(child)
    }
}

/// `realpathMaybe` from bridge.ts: resolve what exists, walk up otherwise.
pub fn real_path_maybe(path: &Path) -> PathBuf {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    };
    real_path_absolute(&absolute)
}

fn real_path_absolute(path: &Path) -> PathBuf {
    if let Ok(canonical) = std::fs::canonicalize(path) {
        return canonical;
    }
    match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) if parent != path && !parent.as_os_str().is_empty() => {
            real_path_absolute(parent).join(name)
        }
        _ => path.to_path_buf(),
    }
}

/// Component-wise containment, with both sides resolved through symlinks.
pub fn is_inside(root: &Path, candidate: &Path) -> bool {
    let root = real_path_maybe(root);
    let candidate = real_path_maybe(candidate);
    candidate == root || candidate.starts_with(root.as_path())
}
