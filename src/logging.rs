//! The container's two log styles.
//!
//! `access` is the human line the deployed bridge prints: a bare `<event>
//! job=<id>` plus ` key=value` fields, with `WARNING`/`ERROR` prefixed. `json`
//! is one object per line at every level, so a collector can read the action
//! stream without a parser for the human format.

use serde_json::{json, Map, Value};

/// Severity, ordered so `enabled` is a simple comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Debug,
    Info,
    Warning,
    Error,
    Critical,
}

impl Level {
    fn name(self) -> &'static str {
        match self {
            Level::Debug => "DEBUG",
            Level::Info => "INFO",
            Level::Warning => "WARNING",
            Level::Error => "ERROR",
            Level::Critical => "CRITICAL",
        }
    }

    fn lower(self) -> &'static str {
        match self {
            Level::Debug => "debug",
            Level::Info => "info",
            Level::Warning => "warning",
            Level::Error => "error",
            Level::Critical => "critical",
        }
    }

    fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "DEBUG" => Some(Level::Debug),
            "INFO" => Some(Level::Info),
            "WARNING" => Some(Level::Warning),
            "ERROR" => Some(Level::Error),
            "CRITICAL" => Some(Level::Critical),
            _ => None,
        }
    }
}

/// The line shape written to the container's log stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Access,
    Json,
}

impl Format {
    fn name(self) -> &'static str {
        match self {
            Format::Access => "access",
            Format::Json => "json",
        }
    }
}

/// A level and a format. Cheap to copy into a [`crate::bridge::Bridge`].
#[derive(Debug, Clone)]
pub struct Logger {
    level: Level,
    format: Format,
}

impl Logger {
    /// `level`/`format` empty means read `LOG_LEVEL` / `LOG_FORMAT`, else INFO /
    /// access. An unknown value is an error naming the accepted spellings.
    pub fn new(level: &str, format: &str) -> Result<Logger, String> {
        let level = if level.trim().is_empty() {
            match std::env::var("LOG_LEVEL") {
                Ok(raw) if !raw.trim().is_empty() => parse_level(&raw)?,
                _ => Level::Info,
            }
        } else {
            parse_level(level)?
        };
        let format = if format.trim().is_empty() {
            match std::env::var("LOG_FORMAT") {
                Ok(raw) if !raw.trim().is_empty() => parse_format(&raw)?,
                _ => Format::Access,
            }
        } else {
            parse_format(format)?
        };
        Ok(Logger { level, format })
    }

    pub fn level_name(&self) -> &'static str {
        self.level.name()
    }

    pub fn format_name(&self) -> &'static str {
        self.format.name()
    }

    pub fn enabled(&self, level: Level) -> bool {
        level >= self.level
    }

    /// A structured action line (all levels allowed; actions are informative).
    pub fn action(
        &self,
        level: Level,
        event: &str,
        job: Option<&str>,
        fields: &[(&str, Value)],
    ) {
        if !self.enabled(level) {
            return;
        }
        println!("{}", self.render(level, event, job, fields));
    }

    pub fn info_action(&self, event: &str, job: Option<&str>, fields: &[(&str, Value)]) {
        self.action(Level::Info, event, job, fields);
    }

    pub fn warning(&self, message: &str) {
        self.message(Level::Warning, message);
    }

    pub fn error(&self, message: &str) {
        self.message(Level::Error, message);
    }

    /// The text of one action line, without writing it. Tests assert on this.
    pub fn render(
        &self,
        level: Level,
        event: &str,
        job: Option<&str>,
        fields: &[(&str, Value)],
    ) -> String {
        match self.format {
            Format::Access => {
                let mut line = String::new();
                if level >= Level::Warning {
                    line.push_str(level.name());
                    line.push(' ');
                }
                line.push_str(event);
                line.push_str(" job=");
                line.push_str(job.unwrap_or("-"));
                for (key, value) in fields {
                    line.push(' ');
                    line.push_str(key);
                    line.push('=');
                    line.push_str(&format_value(value));
                }
                line
            }
            Format::Json => {
                let mut object = Map::new();
                object.insert("level".to_string(), json!(level.lower()));
                object.insert("ts".to_string(), json!(local_ts()));
                object.insert("event".to_string(), json!(event));
                object.insert(
                    "job".to_string(),
                    match job {
                        Some(job) => json!(job),
                        None => Value::Null,
                    },
                );
                for (key, value) in fields {
                    object.insert((*key).to_string(), value.clone());
                }
                render_object(&object)
            }
        }
    }

    fn message(&self, level: Level, message: &str) {
        if !self.enabled(level) {
            return;
        }
        match self.format {
            Format::Access => {
                let mut line = String::new();
                if level >= Level::Warning {
                    line.push_str(level.name());
                    line.push(' ');
                }
                line.push_str(message);
                eprintln!("{line}");
            }
            Format::Json => {
                let mut object = Map::new();
                object.insert("level".to_string(), json!(level.lower()));
                object.insert("ts".to_string(), json!(local_ts()));
                object.insert("message".to_string(), json!(message));
                eprintln!("{}", render_object(&object));
            }
        }
    }
}

fn parse_level(raw: &str) -> Result<Level, String> {
    Level::parse(raw).ok_or_else(|| {
        format!(
            "LOG_LEVEL={} must be one of DEBUG, INFO, WARNING, ERROR, CRITICAL",
            raw.trim()
        )
    })
}

fn parse_format(raw: &str) -> Result<Format, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "access" => Ok(Format::Access),
        "json" => Ok(Format::Json),
        _ => Err("LOG_FORMAT must be 'access' or 'json'".to_string()),
    }
}

fn render_object(object: &Map<String, Value>) -> String {
    serde_json::to_string(&Value::Object(object.clone())).unwrap_or_else(|_| "{}".to_string())
}

/// Render a field the way the Python bridge's line formatter does.
fn format_value(value: &Value) -> String {
    match value {
        Value::Null => "None".to_string(),
        Value::Bool(true) => "True".to_string(),
        Value::Bool(false) => "False".to_string(),
        Value::String(text) => text.clone(),
        Value::Number(number) => number.to_string(),
        other => other.to_string(),
    }
}

/// `"2026-12-10T02:11:32+0000"` — local time with a numeric offset.
pub fn local_ts() -> String {
    let mut buffer = [0u8; 64];
    // SAFETY: `time`, `localtime_r` and `strftime` only touch the pointers given
    // to them; `tm` is zeroed, `buffer` is a valid writable array, and the format
    // is a NUL-terminated literal.
    unsafe {
        let now: libc::time_t = libc::time(std::ptr::null_mut());
        let mut tm: libc::tm = std::mem::zeroed();
        if libc::localtime_r(&now, &mut tm).is_null() {
            return "1970-01-01T00:00:00+0000".to_string();
        }
        let length = libc::strftime(
            buffer.as_mut_ptr().cast::<libc::c_char>(),
            buffer.len(),
            c"%Y-%m-%dT%H:%M:%S%z".as_ptr(),
            &tm,
        );
        if length == 0 {
            return "1970-01-01T00:00:00+0000".to_string();
        }
        String::from_utf8_lossy(&buffer[..length]).into_owned()
    }
}
