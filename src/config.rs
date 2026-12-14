//! Environment-driven configuration, logging knobs and the `bridge` argv parser.
//!
//! The environment names and their validation shape are the TypeScript ones: the
//! bare name wins over the `PI_RUNNER_` spelling, a non-finite number falls back to
//! the default instead of being rounded away, and a typo that would fail open stops
//! the process at startup.

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};

/// The default state directory shared with the TypeScript implementation.
pub const DEFAULT_STATE_DIR: &str = "/opt/data/state/pi-runner";

/// The default MQTT topic namespace. Every topic derives from this unless the
/// operator overrides it directly.
pub const DEFAULT_TOPIC_NS: &str = "coder";

/// Where the client looks for broker credentials when the process environment
/// does not name a host.
pub const DEFAULT_ENV_FILE: &str = "/opt/data/.env";

/// A configuration problem that should stop the process with a readable line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError(pub String);

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

/// The four MQTT names used by the bridge and the caller.
///
/// `TOPIC_NS` supplies all four defaults; each per-topic override wins over its
/// namespace-derived value. The namespace is deliberately engine-neutral so a
/// wire deployment does not have to migrate when the engine changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Topics {
    pub job_topic: String,
    pub result_prefix: String,
    pub invalid_result_topic: String,
    pub heartbeat_topic: String,
}

impl Default for Topics {
    fn default() -> Self {
        Self::from_namespace(DEFAULT_TOPIC_NS)
    }
}

impl Topics {
    /// Derive the four names from one namespace.
    pub fn from_namespace(namespace: &str) -> Self {
        Self {
            job_topic: format!("{namespace}/jobs"),
            result_prefix: format!("{namespace}/results/"),
            invalid_result_topic: format!("{namespace}/results/invalid"),
            heartbeat_topic: format!("{namespace}/worker/status"),
        }
    }

    /// Resolve topics from the process environment without requiring broker
    /// configuration, so help can print them before a host is known.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(&|name| std::env::var(name).ok())
    }

    /// Resolve topics from a caller-provided environment lookup.
    pub fn from_lookup<F>(lookup: &F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let env = |name: &str| env_from(lookup, name);
        // An explicitly empty namespace is an error, not a request for the
        // default; only an absent namespace gets the default.
        let namespace = lookup("TOPIC_NS")
            .or_else(|| lookup("PI_RUNNER_TOPIC_NS"))
            .unwrap_or_else(|| DEFAULT_TOPIC_NS.to_string());
        validate_topic_namespace(&namespace)?;
        let defaults = Self::from_namespace(&namespace);
        Ok(Self {
            job_topic: env("JOB_TOPIC").unwrap_or(defaults.job_topic),
            result_prefix: env("RESULT_PREFIX").unwrap_or(defaults.result_prefix),
            invalid_result_topic: env("INVALID_RESULT_TOPIC")
                .unwrap_or(defaults.invalid_result_topic),
            heartbeat_topic: env("HEARTBEAT_TOPIC").unwrap_or(defaults.heartbeat_topic),
        })
    }
}

/// Refuse a namespace that cannot be used as one MQTT topic level.
pub fn validate_topic_namespace(namespace: &str) -> Result<(), ConfigError> {
    if namespace.trim().is_empty() {
        return Err(ConfigError("TOPIC_NS must not be empty or whitespace".into()));
    }
    if namespace.contains('/') || namespace.contains('+') || namespace.contains('#') {
        return Err(ConfigError(format!(
            "TOPIC_NS={namespace} must not contain '/', '+' or '#'"
        )));
    }
    Ok(())
}

/// Everything the bridge needs to know before it touches the broker.
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    // Broker settings used by the client (`req`) and the bridge connector.
    pub mqtt_host: String,
    pub mqtt_port: u16,
    pub mqtt_username: Option<String>,
    pub mqtt_password: Option<String>,

    /// True for the `req` / `mqtt-req` client. Client mode skips the checks that
    /// only the bridge's own filesystem can answer, and enables the env-file
    /// broker fallback. The bridge never sets it.
    pub client_mode: bool,

    // The TypeScript `Config` knob set.
    pub work_root: PathBuf,
    pub state_dir: PathBuf,
    pub allowed_tools: Vec<String>,
    pub max_job_cost_usd: f64,
    pub daily_budget_usd: f64,
    pub max_attempts: i64,
    pub require_token: bool,
    pub token: String,
    pub poll_s: f64,
    pub kill_margin_s: f64,
    pub reconcile_s: f64,
    pub heartbeat_s: f64,
    pub heartbeat_stale_s: f64,
    pub stale_lock_s: f64,
    pub pi_run: String,
    pub pi_bin: String,
    pub pi_model: String,
    /// Selected harness module name from `HARNESS` (trimmed/lowercased; unset or
    /// empty selects the built-in `pi` module).
    pub harness: String,
    /// Permission preset supplied to harness modules via `{perms}`.
    pub dsh_permission_mode: String,
    /// DeepSeek Harness credential, forwarded to the run subcommand.
    pub deepseek_api_key: String,
    pub env_extra: BTreeMap<String, String>,
    pub sweep: bool,

    /// Where jobs arrive (env `JOB_TOPIC`, default `{TOPIC_NS}/jobs`).
    pub job_topic: String,
    /// Receipt topics start here (env `RESULT_PREFIX`, default
    /// `{TOPIC_NS}/results/`).
    pub result_prefix: String,
    /// Receipts without a usable job id go here (env `INVALID_RESULT_TOPIC`,
    /// default `{TOPIC_NS}/results/invalid`).
    pub invalid_result_topic: String,
    /// Where heartbeats go (env `HEARTBEAT_TOPIC`, default
    /// `{TOPIC_NS}/worker/status`).
    pub heartbeat_topic: String,
}

impl Config {
    /// Read the environment, failing loudly on a typo rather than filling a default.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_env_with(None, None)
    }

    /// As [`Config::from_env`], with the broker host/port optionally supplied by flags.
    ///
    /// An explicit flag wins over the environment; with neither, the same required
    /// errors as the bridge apply.
    pub fn from_env_with(
        host_override: Option<String>,
        port_override: Option<u16>,
    ) -> Result<Self, ConfigError> {
        Self::from_lookup(host_override, port_override, |name| {
            std::env::var(name).ok()
        })
    }

    /// Read the environment for a client invocation.
    ///
    /// When no host is named in the process environment, `/opt/data/.env` (or
    /// the file named by `EXTERNAL_CODER_ENV_FILE`) supplies the broker. The
    /// process environment always wins over the file.
    pub fn from_client_env_with(
        host_override: Option<String>,
        port_override: Option<u16>,
    ) -> Result<Self, ConfigError> {
        Self::from_client_lookup(host_override, port_override, |name| {
            std::env::var(name).ok()
        })
    }

    /// As [`Config::from_client_env_with`], with a caller-provided environment.
    pub fn from_client_lookup<F>(
        host_override: Option<String>,
        port_override: Option<u16>,
        lookup: F,
    ) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let env_file = lookup("EXTERNAL_CODER_ENV_FILE")
            .filter(|path| !path.trim().is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(DEFAULT_ENV_FILE));
        Self::from_client_lookup_with_env_file(host_override, port_override, lookup, &env_file)
    }

    /// The client config with an explicit env-file path. Missing or unreadable
    /// files are not errors; only a still-unknown broker host is.
    pub fn from_client_lookup_with_env_file<F>(
        host_override: Option<String>,
        port_override: Option<u16>,
        lookup: F,
        env_file: &Path,
    ) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let host_present = lookup("MQTT_HOST")
            .filter(|value| !value.is_empty())
            .is_some()
            || lookup("PI_RUNNER_MQTT_HOST")
                .filter(|value| !value.is_empty())
                .is_some();
        let file_values = if host_present {
            BTreeMap::new()
        } else {
            read_env_file(env_file)
        };
        let merged = move |name: &str| {
            lookup(name)
                .filter(|value| !value.is_empty())
                .or_else(|| {
                    lookup(&format!("PI_RUNNER_{name}")).filter(|value| !value.is_empty())
                })
                .or_else(|| file_values.get(name).cloned())
        };
        Self::from_lookup_mode(host_override, port_override, merged, true)
    }

    /// Build a config from a caller-provided environment lookup.
    ///
    /// This exists so tests do not have to mutate process-global state; production
    /// always goes through [`Config::from_env_with`].
    pub fn from_lookup<F>(
        host_override: Option<String>,
        port_override: Option<u16>,
        lookup: F,
    ) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        Self::from_lookup_mode(host_override, port_override, lookup, false)
    }

    fn from_lookup_mode<F>(
        host_override: Option<String>,
        port_override: Option<u16>,
        lookup: F,
        client_mode: bool,
    ) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let env = |name: &str| env_from(&lookup, name);

        let mqtt_host = host_override
            .filter(|host| !host.trim().is_empty())
            .or_else(|| env("MQTT_HOST").filter(|host| !host.trim().is_empty()))
            .ok_or_else(|| ConfigError("MQTT_HOST is required (broker host)".into()))?;

        let mqtt_port = match port_override {
            Some(port) => {
                if port == 0 {
                    return Err(ConfigError("MQTT_PORT=0 is not a valid port".into()));
                }
                port
            }
            None => {
                let port_raw = env("MQTT_PORT")
                    .filter(|port| !port.trim().is_empty())
                    .ok_or_else(|| ConfigError("MQTT_PORT is required (broker port)".into()))?;
                let port: u16 = port_raw.trim().parse().map_err(|_| {
                    ConfigError(format!("MQTT_PORT={port_raw} is not a valid port"))
                })?;
                if port == 0 {
                    return Err(ConfigError("MQTT_PORT=0 is not a valid port".into()));
                }
                port
            }
        };

        let allowed_tools = match env("ALLOWED_TOOLS") {
            // In client mode an absent allowlist means "the bridge decides":
            // the empty vector is the sentinel validate_job uses to skip
            // enforcement. The bridge keeps its historical default.
            None if client_mode => Vec::new(),
            None => vec!["read".to_string(), "bash".to_string()],
            Some(raw) => {
                let tools = raw
                    .split(',')
                    .map(str::trim)
                    .filter(|tool| !tool.is_empty())
                    .map(str::to_string)
                    .collect::<Vec<_>>();
                if tools.is_empty() {
                    vec!["read".to_string(), "bash".to_string()]
                } else {
                    tools
                }
            }
        };

        let pi_run = env("PI_RUN").unwrap_or_else(default_pi_run);
        let topics = Topics::from_lookup(&lookup)?;

        let cfg = Self {
            mqtt_host,
            mqtt_port,
            mqtt_username: env("MQTT_USERNAME"),
            mqtt_password: env("MQTT_PASSWORD"),
            client_mode,
            work_root: PathBuf::from(
                env("WORK_ROOT").unwrap_or_else(|| "/opt/data/work".to_string()),
            ),
            state_dir: PathBuf::from(
                env("STATE_DIR").unwrap_or_else(|| DEFAULT_STATE_DIR.to_string()),
            ),
            allowed_tools,
            max_job_cost_usd: env_float(&env, "MAX_JOB_COST_USD", 10.0),
            daily_budget_usd: env_float(&env, "DAILY_BUDGET_USD", 20.0),
            max_attempts: env_int(&env, "MAX_ATTEMPTS", 3),
            require_token: env_flag(&env, "REQUIRE_TOKEN", false),
            token: env("TOKEN").unwrap_or_default(),
            poll_s: env_float(&env, "POLL_INTERVAL_S", 2.0),
            kill_margin_s: env_float(&env, "KILL_MARGIN_S", 30.0),
            reconcile_s: env_float(&env, "RECONCILE_INTERVAL_S", 30.0),
            heartbeat_s: env_float(&env, "HEARTBEAT_INTERVAL_S", 15.0),
            heartbeat_stale_s: env_float(&env, "HEARTBEAT_STALE_S", 45.0),
            stale_lock_s: env_float(&env, "STALE_LOCK_S", 900.0),
            pi_run,
            pi_bin: env("PI_BIN").unwrap_or_default(),
            pi_model: env("PI_MODEL").unwrap_or_default(),
            harness: env("HARNESS")
                .map(|value| value.trim().to_ascii_lowercase())
                .filter(|value| !value.is_empty())
                .unwrap_or_else(|| "pi".to_string()),
            dsh_permission_mode: env("DSH_PERMISSION_MODE")
                .filter(|value| !value.trim().is_empty())
                .unwrap_or_else(|| "workspace-write".to_string()),
            deepseek_api_key: env("DEEPSEEK_API_KEY").unwrap_or_default(),
            env_extra: BTreeMap::new(),
            sweep: env_flag(&env, "SWEEP", true),
            job_topic: topics.job_topic,
            result_prefix: topics.result_prefix,
            invalid_result_topic: topics.invalid_result_topic,
            heartbeat_topic: topics.heartbeat_topic,
        };
        validate_config(&cfg)?;
        Ok(cfg)
    }

    /// A deterministic config for unit and integration tests.
    pub fn for_tests(work_root: PathBuf) -> Self {
        let topics = Topics::default();
        Self {
            mqtt_host: "localhost".to_string(),
            mqtt_port: 1883,
            mqtt_username: None,
            mqtt_password: None,
            client_mode: false,
            state_dir: work_root.join(".state"),
            work_root,
            allowed_tools: vec!["read".to_string(), "bash".to_string()],
            max_job_cost_usd: 10.0,
            daily_budget_usd: 20.0,
            max_attempts: 3,
            require_token: false,
            token: String::new(),
            poll_s: 2.0,
            kill_margin_s: 30.0,
            reconcile_s: 30.0,
            heartbeat_s: 15.0,
            heartbeat_stale_s: 45.0,
            stale_lock_s: 900.0,
            pi_run: "/bin/false".to_string(),
            pi_bin: String::new(),
            pi_model: String::new(),
            harness: "pi".to_string(),
            dsh_permission_mode: "workspace-write".to_string(),
            deepseek_api_key: String::new(),
            env_extra: BTreeMap::new(),
            sweep: true,
            job_topic: topics.job_topic,
            result_prefix: topics.result_prefix,
            invalid_result_topic: topics.invalid_result_topic,
            heartbeat_topic: topics.heartbeat_topic,
        }
    }
}

/// Reject a configuration that would fail open.
///
/// `REQUIRE_TOKEN=1` with no `TOKEN` would compare the caller's empty token to the
/// configured empty one and accept it, which is the opposite of what the operator
/// asked for.
pub fn validate_config(cfg: &Config) -> Result<(), ConfigError> {
    if cfg.require_token && cfg.token.is_empty() {
        return Err(ConfigError(
            "REQUIRE_TOKEN is set but TOKEN is empty; refusing to start".to_string(),
        ));
    }
    Ok(())
}

fn default_pi_run() -> String {
    // The daemon spawns its own `run` subcommand, not the Python wrapper.
    std::env::current_exe()
        .map(|path| path.to_string_lossy().into_owned())
        .unwrap_or_else(|_| "pi-run".to_string())
}

/// Read the simple `KEY=VALUE` subset of an env file used by the deployed box.
///
/// Blank lines and `#` comments are skipped, surrounding single or double quotes
/// are removed, and there is no `export` handling or interpolation. A missing or
/// unparsable file yields an empty map; the caller decides what a missing value
/// means.
pub fn read_env_file(path: &Path) -> BTreeMap<String, String> {
    let mut raw = BTreeMap::new();
    let Ok(text) = std::fs::read_to_string(path) else {
        return BTreeMap::new();
    };
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        if key.is_empty() {
            continue;
        }
        raw.insert(key.to_string(), strip_quotes(value.trim()).to_string());
    }
    canonical_env(&raw)
}

fn strip_quotes(value: &str) -> &str {
    if value.len() >= 2 {
        let bytes = value.as_bytes();
        let first = bytes[0];
        let last = bytes[value.len() - 1];
        if (first == b'"' && last == b'"') || (first == b'\'' && last == b'\'') {
            return &value[1..value.len() - 1];
        }
    }
    value
}

/// Map the legacy `MQTT_HERMES_*` spellings onto the canonical names. Canonical
/// keys already in the file win over the legacy spelling.
fn canonical_env(raw: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for name in [
        "MQTT_HOST",
        "MQTT_PORT",
        "MQTT_USERNAME",
        "MQTT_PASSWORD",
    ] {
        if let Some(value) = raw.get(name).filter(|value| !value.is_empty()) {
            out.insert(name.to_string(), (*value).clone());
        }
    }
    if let Some(url) = raw.get("MQTT_HERMES_URL") {
        if let Some((host, port)) = parse_broker_url(url) {
            out.entry("MQTT_HOST".to_string()).or_insert(host);
            out.entry("MQTT_PORT".to_string()).or_insert(port.to_string());
        }
    }
    if let Some(user) = raw.get("MQTT_HERMES_USER").filter(|value| !value.is_empty()) {
        out.entry("MQTT_USERNAME".to_string())
            .or_insert_with(|| (*user).clone());
    }
    if let Some(password) = raw
        .get("MQTT_HERMES_PASSWORD")
        .filter(|value| !value.is_empty())
    {
        out.entry("MQTT_PASSWORD".to_string())
            .or_insert_with(|| (*password).clone());
    }
    out
}

fn parse_broker_url(raw: &str) -> Option<(String, u16)> {
    let rest = raw.trim().strip_prefix("tcp://")?;
    let (host, port) = rest.rsplit_once(':')?;
    let host = host.trim();
    if host.is_empty() {
        return None;
    }
    let port = port.split('/').next()?.trim().parse::<u16>().ok()?;
    if port == 0 {
        return None;
    }
    Some((host.to_string(), port))
}

/// Honour the bare name from the contract, then the prefixed spelling.
fn env_from<F>(lookup: &F, name: &str) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    lookup(name)
        .filter(|value| !value.is_empty())
        .or_else(|| lookup(&format!("PI_RUNNER_{name}")).filter(|value| !value.is_empty()))
}

fn parse_number(raw: &str) -> Option<f64> {
    // Match the useful part of ECMAScript `Number`: blank is zero, ordinary decimal
    // spelling is accepted, everything else falls back.
    let text = raw.trim();
    if text.is_empty() {
        return Some(0.0);
    }
    text.parse::<f64>().ok()
}

fn env_float<F>(env: &F, name: &str, fallback: f64) -> f64
where
    F: Fn(&str) -> Option<String>,
{
    match env(name) {
        None => fallback,
        Some(raw) => parse_number(&raw)
            .filter(|value| value.is_finite())
            .unwrap_or(fallback),
    }
}

fn env_int<F>(env: &F, name: &str, fallback: i64) -> i64
where
    F: Fn(&str) -> Option<String>,
{
    match env(name) {
        None => fallback,
        Some(raw) => match parse_number(&raw) {
            Some(value) if value.is_finite() && value.fract() == 0.0 => value as i64,
            _ => fallback,
        },
    }
}

fn env_flag<F>(env: &F, name: &str, fallback: bool) -> bool
where
    F: Fn(&str) -> Option<String>,
{
    match env(name) {
        None => fallback,
        Some(raw) => matches!(
            raw.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        ),
    }
}

// ---------------------------------------------------------------------------
// `external-coder bridge` argv
// ---------------------------------------------------------------------------

/// A usage error. The caller prints the usage block and exits 2.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageError(pub String);

impl fmt::Display for UsageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for UsageError {}

/// The parsed `bridge` options, before they are applied to a [`Config`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BridgeArgs {
    pub force: bool,
    pub work_root: Option<String>,
    pub state_dir: Option<String>,
    pub host: Option<String>,
    pub port: Option<i64>,
    pub no_sweep: bool,
    pub log_level: Option<String>,
    pub log_format: Option<String>,
}

impl BridgeArgs {
    /// Apply the flags that override environment configuration. Host and port are
    /// passed separately to the broker connector rather than stored here.
    pub fn apply(&self, cfg: &mut Config) {
        if let Some(work_root) = &self.work_root {
            cfg.work_root = PathBuf::from(work_root);
        }
        if let Some(state_dir) = &self.state_dir {
            cfg.state_dir = PathBuf::from(state_dir);
        }
        if self.no_sweep {
            cfg.sweep = false;
        }
    }
}

/// The result of parsing the `bridge` command line.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParsedBridge {
    pub args: BridgeArgs,
    pub positionals: Vec<String>,
    pub help: bool,
}

/// `usage()` from bridge.ts, including the leading command spelling.
///
/// The topic lines are resolved from the environment without requiring broker
/// configuration, so `bridge --help` works on a machine with no credentials.
pub fn bridge_usage() -> String {
    let topics = Topics::from_env().unwrap_or_default();
    bridge_usage_for(&topics)
}

/// As [`bridge_usage`], with already-resolved topics (used by deterministic
/// tests and by callers that have already parsed the environment).
pub fn bridge_usage_for(topics: &Topics) -> String {
    format!(
        concat!(
            "usage: bridge.ts [-h] [--force] [--work-root WORK_ROOT] [--state-dir STATE_DIR]\n",
            "                 [--host HOST] [--port PORT] [--no-sweep] [--log-level LOG_LEVEL]\n",
            "                 [--log-format LOG_FORMAT]\n",
            "\n",
            "Subscribe to {}, run the engine, publish receipts.\n",
            "Topics: job={}; result={}<job_id>; invalid={}; heartbeat={}"
        ),
        topics.job_topic,
        topics.job_topic,
        topics.result_prefix,
        topics.invalid_result_topic,
        topics.heartbeat_topic
    )
}

fn valid_int(raw: &str) -> bool {
    let digits = raw
        .strip_prefix('+')
        .or_else(|| raw.strip_prefix('-'))
        .unwrap_or(raw);
    !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
}

/// Parse the `bridge` subset of argparse: `--opt value`, `--opt=value`, `-h/--help`,
/// `--` and positionals. Anything else is a usage error with the TS wording.
pub fn parse_bridge_argv(argv: &[String]) -> Result<ParsedBridge, UsageError> {
    let mut parsed = ParsedBridge::default();
    let mut index = 0usize;
    while index < argv.len() {
        let arg = &argv[index];
        if arg == "--" {
            parsed.positionals.extend(argv[index + 1..].iter().cloned());
            break;
        }
        if arg == "-h" || arg == "--help" {
            parsed.help = true;
            index += 1;
            continue;
        }
        if !arg.starts_with('-') || arg == "-" {
            parsed.positionals.push(arg.clone());
            index += 1;
            continue;
        }

        let (name_part, inline) = match arg.split_once('=') {
            Some((name, value)) => (name, Some(value.to_string())),
            None => (arg.as_str(), None),
        };
        let name = if let Some(rest) = name_part.strip_prefix("--") {
            rest
        } else if let Some(rest) = name_part.strip_prefix('-') {
            rest
        } else {
            name_part
        };
        match name {
            "force" => {
                if let Some(value) = inline {
                    return Err(UsageError(format!(
                        "argument --{name}: ignored explicit argument '{value}'"
                    )));
                }
                parsed.args.force = true;
            }
            "no-sweep" => {
                if let Some(value) = inline {
                    return Err(UsageError(format!(
                        "argument --{name}: ignored explicit argument '{value}'"
                    )));
                }
                parsed.args.no_sweep = true;
            }
            "work-root" | "state-dir" | "host" | "port" | "log-level" | "log-format" => {
                let raw = match inline {
                    Some(value) => value,
                    None => {
                        index += 1;
                        if index >= argv.len() {
                            return Err(UsageError(format!(
                                "argument --{name}: expected one argument"
                            )));
                        }
                        argv[index].clone()
                    }
                };
                match name {
                    "work-root" => parsed.args.work_root = Some(raw),
                    "state-dir" => parsed.args.state_dir = Some(raw),
                    "host" => parsed.args.host = Some(raw),
                    "port" => {
                        if !valid_int(&raw) {
                            return Err(UsageError(format!(
                                "argument --{name}: invalid int value: '{raw}'"
                            )));
                        }
                        let value = raw.parse::<i64>().map_err(|_| {
                            UsageError(format!("argument --{name}: invalid int value: '{raw}'"))
                        })?;
                        // argparse accepts the integer; the bridge's port is 1..=65535.
                        if !(1..=65535).contains(&value) {
                            return Err(UsageError(format!(
                                "argument --{name}: invalid int value: '{raw}'"
                            )));
                        }
                        parsed.args.port = Some(value);
                    }
                    "log-level" => parsed.args.log_level = Some(raw),
                    "log-format" => parsed.args.log_format = Some(raw),
                    _ => {}
                }
            }
            _ => return Err(UsageError(format!("unrecognized arguments: {arg}"))),
        }
        index += 1;
    }
    Ok(parsed)
}
