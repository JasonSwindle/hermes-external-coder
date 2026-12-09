//! Environment-driven configuration, validated once at startup.

use std::fmt;
use std::path::PathBuf;

/// A configuration problem that should stop the process with a readable line.
#[derive(Debug)]
pub struct ConfigError(pub String);

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

/// Everything the bridge needs to know before it touches the broker.
#[derive(Debug, Clone)]
pub struct Config {
    pub mqtt_host: String,
    pub mqtt_port: u16,
    pub mqtt_username: Option<String>,
    pub mqtt_password: Option<String>,
    pub pi_run: String,
    pub pi_bin: Option<String>,
    pub pi_model: Option<String>,
    pub work_root: PathBuf,
    pub bridge_token: Option<String>,
    pub max_job_cost_usd: f64,
    pub state_dir: PathBuf,
    pub allowed_tools: Vec<String>,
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
        let mqtt_host = host_override
            .filter(|host| !host.trim().is_empty())
            .or_else(|| env_nonempty("MQTT_HOST"))
            .ok_or_else(|| ConfigError("MQTT_HOST is required (broker host)".into()))?;

        let mqtt_port = match port_override {
            Some(port) => {
                if port == 0 {
                    return Err(ConfigError("MQTT_PORT=0 is not a valid port".into()));
                }
                port
            }
            None => {
                let port_raw = env_nonempty("MQTT_PORT")
                    .ok_or_else(|| ConfigError("MQTT_PORT is required (broker port)".into()))?;
                let port: u16 = port_raw.parse().map_err(|_| {
                    ConfigError(format!("MQTT_PORT={port_raw} is not a valid port"))
                })?;
                if port == 0 {
                    return Err(ConfigError("MQTT_PORT=0 is not a valid port".into()));
                }
                port
            }
        };

        let work_root_raw =
            env_nonempty("WORK_ROOT").unwrap_or_else(|| "/work".to_string());
        let work_root = std::fs::canonicalize(work_root_raw.as_str()).map_err(|error| {
            ConfigError(format!("WORK_ROOT={work_root_raw} is not usable: {error}"))
        })?;
        if !work_root.is_dir() {
            return Err(ConfigError(format!(
                "WORK_ROOT={work_root_raw} is not a directory"
            )));
        }

        let max_job_cost_usd = match env_nonempty("MAX_JOB_COST_USD") {
            None => 10.0,
            Some(raw) => {
                let value: f64 = raw.parse().map_err(|_| {
                    ConfigError(format!("MAX_JOB_COST_USD={raw} is not a number"))
                })?;
                if !value.is_finite() || value < 0.0 {
                    return Err(ConfigError(format!(
                        "MAX_JOB_COST_USD={raw} must be a finite number >= 0"
                    )));
                }
                value
            }
        };

        let state_dir = PathBuf::from(
            env_nonempty("STATE_DIR").unwrap_or_else(|| "/opt/data/state/pi-runner".into()),
        );

        let allowed_tools = env_nonempty("ALLOWED_TOOLS")
            .map(|raw| split_tools(&raw))
            .filter(|tools| !tools.is_empty())
            .unwrap_or_else(|| vec!["read".to_string(), "bash".to_string()]);

        Ok(Self {
            mqtt_host,
            mqtt_port,
            mqtt_username: env_nonempty("MQTT_USERNAME"),
            mqtt_password: env_nonempty("MQTT_PASSWORD"),
            pi_run: env_nonempty("PI_RUN")
                .unwrap_or_else(|| "/opt/pi-runner/pi_run.py".to_string()),
            pi_bin: env_nonempty("PI_BIN"),
            pi_model: env_nonempty("PI_MODEL"),
            work_root,
            bridge_token: env_nonempty("BRIDGE_TOKEN"),
            max_job_cost_usd,
            state_dir,
            allowed_tools,
        })
    }

    /// A deterministic config for unit and integration tests.
    pub fn for_tests(work_root: PathBuf) -> Self {
        Self {
            mqtt_host: "localhost".to_string(),
            mqtt_port: 1883,
            mqtt_username: None,
            mqtt_password: None,
            pi_run: "/bin/false".to_string(),
            pi_bin: None,
            pi_model: None,
            state_dir: work_root.join(".state"),
            work_root,
            bridge_token: None,
            max_job_cost_usd: 10.0,
            allowed_tools: vec!["read".to_string(), "bash".to_string()],
        }
    }
}

fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn split_tools(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|tool| !tool.is_empty())
        .map(str::to_string)
        .collect()
}
