//! Configuration defaults, environment spelling and the `bridge` argv parser.

use std::collections::BTreeMap;
use std::path::PathBuf;

use pi_mqtt_bridge::config::{
    bridge_usage, bridge_usage_for, parse_bridge_argv, validate_config,
    validate_topic_namespace, Config, ConfigError, Topics, DEFAULT_STATE_DIR,
};

fn vars(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect()
}

fn config_from(pairs: &[(&str, &str)]) -> Result<Config, ConfigError> {
    let values = vars(pairs);
    Config::from_lookup(None, None, |name| values.get(name).cloned())
}

fn required_broker() -> [(&'static str, &'static str); 2] {
    [("MQTT_HOST", "broker"), ("MQTT_PORT", "1883")]
}

fn argv(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| value.to_string()).collect()
}

#[test]
fn defaults_match_the_typescript_knobs() {
    let mut pairs = required_broker().to_vec();
    pairs.push(("PI_RUN", "/tmp/pi-run"));
    let cfg = config_from(&pairs).expect("defaults");
    assert_eq!(cfg.work_root, PathBuf::from("/opt/data/work"));
    assert_eq!(cfg.state_dir, PathBuf::from(DEFAULT_STATE_DIR));
    assert_eq!(cfg.allowed_tools, vec!["read", "bash"]);
    assert_eq!(cfg.max_job_cost_usd, 10.0);
    assert_eq!(cfg.daily_budget_usd, 20.0);
    assert_eq!(cfg.max_attempts, 3);
    assert!(!cfg.require_token);
    assert_eq!(cfg.token, "");
    assert_eq!(cfg.poll_s, 2.0);
    assert_eq!(cfg.kill_margin_s, 30.0);
    assert_eq!(cfg.reconcile_s, 30.0);
    assert_eq!(cfg.heartbeat_s, 15.0);
    assert_eq!(cfg.heartbeat_stale_s, 45.0);
    assert_eq!(cfg.stale_lock_s, 900.0);
    assert_eq!(cfg.pi_run, "/tmp/pi-run");
    assert_eq!(cfg.pi_bin, "");
    assert_eq!(cfg.pi_model, "");
    assert!(cfg.env_extra.is_empty());
    assert!(cfg.sweep);
}

#[test]
fn pi_run_defaults_to_the_current_executable() {
    let cfg = config_from(&required_broker()).expect("defaults");
    let current = std::env::current_exe().expect("current exe");
    assert_eq!(cfg.pi_run, current.to_string_lossy());
    assert!(!cfg.pi_run.ends_with("pi_run.py"));
}

#[test]
fn prefixed_environment_names_are_the_fallback() {
    let cfg = config_from(&[
        ("MQTT_HOST", "broker"),
        ("MQTT_PORT", "1883"),
        ("PI_RUNNER_WORK_ROOT", "/prefixed/work"),
        ("PI_RUNNER_STATE_DIR", "/prefixed/state"),
        ("PI_RUNNER_ALLOWED_TOOLS", "read, bash ,"),
        ("PI_RUNNER_MAX_JOB_COST_USD", "3.5"),
        ("PI_RUNNER_DAILY_BUDGET_USD", "4.5"),
        ("PI_RUNNER_MAX_ATTEMPTS", "7"),
        ("PI_RUNNER_REQUIRE_TOKEN", "yes"),
        ("PI_RUNNER_TOKEN", "secret"),
        ("PI_RUNNER_POLL_INTERVAL_S", "0.25"),
        ("PI_RUNNER_KILL_MARGIN_S", "0.5"),
        ("PI_RUNNER_RECONCILE_INTERVAL_S", "0.75"),
        ("PI_RUNNER_HEARTBEAT_INTERVAL_S", "1.5"),
        ("PI_RUNNER_HEARTBEAT_STALE_S", "2.5"),
        ("PI_RUNNER_STALE_LOCK_S", "3.5"),
        ("PI_RUNNER_PI_RUN", "/prefixed/pi-run"),
        ("PI_RUNNER_PI_BIN", "/prefixed/pi"),
        ("PI_RUNNER_PI_MODEL", "prefixed/model"),
        ("PI_RUNNER_SWEEP", "no"),
    ])
    .expect("prefixed config");
    assert_eq!(cfg.work_root, PathBuf::from("/prefixed/work"));
    assert_eq!(cfg.state_dir, PathBuf::from("/prefixed/state"));
    assert_eq!(cfg.allowed_tools, vec!["read", "bash"]);
    assert_eq!(cfg.max_job_cost_usd, 3.5);
    assert_eq!(cfg.daily_budget_usd, 4.5);
    assert_eq!(cfg.max_attempts, 7);
    assert!(cfg.require_token);
    assert_eq!(cfg.token, "secret");
    assert_eq!(cfg.poll_s, 0.25);
    assert_eq!(cfg.kill_margin_s, 0.5);
    assert_eq!(cfg.reconcile_s, 0.75);
    assert_eq!(cfg.heartbeat_s, 1.5);
    assert_eq!(cfg.heartbeat_stale_s, 2.5);
    assert_eq!(cfg.stale_lock_s, 3.5);
    assert_eq!(cfg.pi_run, "/prefixed/pi-run");
    assert_eq!(cfg.pi_bin, "/prefixed/pi");
    assert_eq!(cfg.pi_model, "prefixed/model");
    assert!(!cfg.sweep);
}

#[test]
fn the_bare_name_wins_over_the_prefixed_one() {
    let cfg = config_from(&[
        ("MQTT_HOST", "broker"),
        ("MQTT_PORT", "1883"),
        ("WORK_ROOT", "/bare/work"),
        ("PI_RUNNER_WORK_ROOT", "/prefixed/work"),
        ("STATE_DIR", "/bare/state"),
        ("PI_RUNNER_STATE_DIR", "/prefixed/state"),
        ("MAX_ATTEMPTS", "2"),
        ("PI_RUNNER_MAX_ATTEMPTS", "9"),
        ("SWEEP", "1"),
        ("PI_RUNNER_SWEEP", "0"),
    ])
    .expect("bare config");
    assert_eq!(cfg.work_root, PathBuf::from("/bare/work"));
    assert_eq!(cfg.state_dir, PathBuf::from("/bare/state"));
    assert_eq!(cfg.max_attempts, 2);
    assert!(cfg.sweep);
}

#[test]
fn invalid_numbers_fall_back_to_defaults() {
    let cfg = config_from(&[
        ("MQTT_HOST", "broker"),
        ("MQTT_PORT", "1883"),
        ("MAX_JOB_COST_USD", "not-a-number"),
        ("POLL_INTERVAL_S", "Infinity"),
        ("MAX_ATTEMPTS", "2.5"),
        ("HEARTBEAT_INTERVAL_S", ""),
    ])
    .expect("fallback config");
    assert_eq!(cfg.max_job_cost_usd, 10.0);
    assert_eq!(cfg.poll_s, 2.0);
    assert_eq!(cfg.max_attempts, 3);
    assert_eq!(cfg.heartbeat_s, 15.0);
}

#[test]
fn require_token_with_empty_token_refuses_to_start() {
    let error = config_from(&[
        ("MQTT_HOST", "broker"),
        ("MQTT_PORT", "1883"),
        ("REQUIRE_TOKEN", "1"),
        ("TOKEN", ""),
    ])
    .expect_err("must refuse");
    assert!(error.0.contains("TOKEN"));
    assert!(error.0.contains("refusing to start"));

    let mut cfg = Config::for_tests(PathBuf::from("/tmp/work"));
    cfg.require_token = true;
    cfg.token = String::new();
    assert!(validate_config(&cfg).is_err());
    cfg.token = "x".to_string();
    assert!(validate_config(&cfg).is_ok());
}

#[test]
fn parses_flags_values_equals_and_positionals() {
    let parsed = parse_bridge_argv(&argv(&[
        "--force",
        "--work-root=/work",
        "--state-dir",
        "/state",
        "--host",
        "broker",
        "--port=1884",
        "--no-sweep",
        "--log-level",
        "DEBUG",
        "--log-format=json",
        "one",
        "two",
    ]))
    .expect("parse");
    assert!(parsed.args.force);
    assert_eq!(parsed.args.work_root.as_deref(), Some("/work"));
    assert_eq!(parsed.args.state_dir.as_deref(), Some("/state"));
    assert_eq!(parsed.args.host.as_deref(), Some("broker"));
    assert_eq!(parsed.args.port, Some(1884));
    assert!(parsed.args.no_sweep);
    assert_eq!(parsed.args.log_level.as_deref(), Some("DEBUG"));
    assert_eq!(parsed.args.log_format.as_deref(), Some("json"));
    assert_eq!(parsed.positionals, vec!["one", "two"]);
    assert!(!parsed.help);
}

#[test]
fn the_double_dash_terminates_option_parsing() {
    let parsed =
        parse_bridge_argv(&argv(&["--force", "--", "--not-an-option", "x"])).expect("parse");
    assert!(parsed.args.force);
    assert_eq!(parsed.positionals, vec!["--not-an-option", "x"]);
}

#[test]
fn help_is_reported_before_positionals() {
    for option in ["-h", "--help"] {
        let parsed = parse_bridge_argv(&argv(&[option, "junk"])).expect("parse");
        assert!(parsed.help);
        assert_eq!(parsed.positionals, vec!["junk"]);
    }
}

#[test]
fn usage_errors_keep_the_typescript_wording() {
    let error = parse_bridge_argv(&argv(&["--unknown"])).unwrap_err();
    assert_eq!(error.0, "unrecognized arguments: --unknown");

    let error = parse_bridge_argv(&argv(&["--work-root"])).unwrap_err();
    assert_eq!(error.0, "argument --work-root: expected one argument");

    let error = parse_bridge_argv(&argv(&["--port", "nope"])).unwrap_err();
    assert_eq!(error.0, "argument --port: invalid int value: 'nope'");

    let error = parse_bridge_argv(&argv(&["--force=yes"])).unwrap_err();
    assert_eq!(error.0, "argument --force: ignored explicit argument 'yes'");
}

#[test]
fn bridge_flags_override_the_environment_config() {
    let mut cfg = config_from(&[
        ("MQTT_HOST", "broker"),
        ("MQTT_PORT", "1883"),
        ("WORK_ROOT", "/env/work"),
        ("STATE_DIR", "/env/state"),
        ("SWEEP", "1"),
    ])
    .expect("env config");
    let parsed = parse_bridge_argv(&argv(&[
        "--work-root",
        "/flag/work",
        "--state-dir=/flag/state",
        "--no-sweep",
    ]))
    .expect("parse");
    parsed.args.apply(&mut cfg);
    assert_eq!(cfg.work_root, PathBuf::from("/flag/work"));
    assert_eq!(cfg.state_dir, PathBuf::from("/flag/state"));
    assert!(!cfg.sweep);
    assert_eq!(parsed.args.host, None);
}

#[test]
fn bridge_usage_contains_every_option() {
    let usage = bridge_usage();
    for option in [
        "--force",
        "--work-root",
        "--state-dir",
        "--host",
        "--port",
        "--no-sweep",
        "--log-level",
        "--log-format",
    ] {
        assert!(usage.contains(option), "usage lacks {option}");
    }
}

#[test]
fn bridge_argv_apply_sets_the_work_root_and_state_dir() {
    let parsed = parse_bridge_argv(&argv(&["--work-root", "/w", "--state-dir", "/s"]))
        .expect("parse");
    let mut cfg = Config::for_tests(PathBuf::from("/tmp/base"));
    parsed.args.apply(&mut cfg);
    assert_eq!(cfg.work_root, PathBuf::from("/w"));
    assert_eq!(cfg.state_dir, PathBuf::from("/s"));
}

#[test]
fn bridge_argv_rejects_an_unknown_flag() {
    let error = parse_bridge_argv(&argv(&["--nope"])).expect_err("unknown flag");
    assert_eq!(error.0, "unrecognized arguments: --nope");
}

#[test]
fn bridge_usage_names_every_flag() {
    let usage = bridge_usage();
    for flag in [
        "--force",
        "--work-root",
        "--state-dir",
        "--host",
        "--port",
        "--no-sweep",
        "--log-level",
        "--log-format",
    ] {
        assert!(usage.contains(flag), "usage lacks {flag}");
    }
}

#[test]
fn topic_defaults_derive_from_the_namespace() {
    let cfg = config_from(&required_broker()).expect("defaults");
    assert_eq!(cfg.job_topic, "coder/jobs");
    assert_eq!(cfg.result_prefix, "coder/results/");
    assert_eq!(cfg.invalid_result_topic, "coder/results/invalid");
    assert_eq!(cfg.heartbeat_topic, "coder/worker/status");

    let topics = Topics::default();
    assert_eq!(topics.job_topic, "coder/jobs");
    assert_eq!(topics.result_prefix, "coder/results/");
    assert_eq!(topics.invalid_result_topic, "coder/results/invalid");
    assert_eq!(topics.heartbeat_topic, "coder/worker/status");
}

#[test]
fn topic_namespace_moves_all_four_topics() {
    let mut pairs = required_broker().to_vec();
    pairs.push(("TOPIC_NS", "probe"));
    let cfg = config_from(&pairs).expect("probe namespace");
    assert_eq!(cfg.job_topic, "probe/jobs");
    assert_eq!(cfg.result_prefix, "probe/results/");
    assert_eq!(cfg.invalid_result_topic, "probe/results/invalid");
    assert_eq!(cfg.heartbeat_topic, "probe/worker/status");
}

#[test]
fn each_topic_override_beats_the_namespace() {
    let mut pairs = required_broker().to_vec();
    pairs.extend([
        ("TOPIC_NS", "probe"),
        ("JOB_TOPIC", "custom/arrivals"),
        ("RESULT_PREFIX", "custom/receipts/"),
        ("INVALID_RESULT_TOPIC", "custom/receipts/bad"),
        ("HEARTBEAT_TOPIC", "custom/liveness"),
    ]);
    let cfg = config_from(&pairs).expect("topic overrides");
    assert_eq!(cfg.job_topic, "custom/arrivals");
    assert_eq!(cfg.result_prefix, "custom/receipts/");
    assert_eq!(cfg.invalid_result_topic, "custom/receipts/bad");
    assert_eq!(cfg.heartbeat_topic, "custom/liveness");
}

#[test]
fn prefixed_topic_names_are_read_too() {
    let cfg = config_from(&[
        ("MQTT_HOST", "broker"),
        ("MQTT_PORT", "1883"),
        ("PI_RUNNER_TOPIC_NS", "probe"),
        ("PI_RUNNER_JOB_TOPIC", "custom/arrivals"),
        ("PI_RUNNER_RESULT_PREFIX", "custom/receipts/"),
        ("PI_RUNNER_INVALID_RESULT_TOPIC", "custom/receipts/bad"),
        ("PI_RUNNER_HEARTBEAT_TOPIC", "custom/liveness"),
    ])
    .expect("prefixed topics");
    assert_eq!(cfg.job_topic, "custom/arrivals");
    assert_eq!(cfg.result_prefix, "custom/receipts/");
    assert_eq!(cfg.invalid_result_topic, "custom/receipts/bad");
    assert_eq!(cfg.heartbeat_topic, "custom/liveness");
}

#[test]
fn empty_topic_overrides_are_ignored() {
    let cfg = config_from(&[
        ("MQTT_HOST", "broker"),
        ("MQTT_PORT", "1883"),
        ("TOPIC_NS", "probe"),
        ("JOB_TOPIC", ""),
        ("RESULT_PREFIX", ""),
        ("INVALID_RESULT_TOPIC", ""),
        ("HEARTBEAT_TOPIC", ""),
    ])
    .expect("empty overrides fall back to the namespace");
    assert_eq!(cfg.job_topic, "probe/jobs");
    assert_eq!(cfg.result_prefix, "probe/results/");
    assert_eq!(cfg.invalid_result_topic, "probe/results/invalid");
    assert_eq!(cfg.heartbeat_topic, "probe/worker/status");
}

#[test]
fn invalid_topic_namespace_is_refused() {
    for namespace in ["", "   ", "probe/jobs", "probe+jobs", "probe#jobs"] {
        let error = config_from(&[
            ("MQTT_HOST", "broker"),
            ("MQTT_PORT", "1883"),
            ("TOPIC_NS", namespace),
        ])
        .expect_err("namespace must be refused");
        assert!(
            error.0.contains("TOPIC_NS"),
            "error must name TOPIC_NS: {error:?}"
        );
    }
    assert!(validate_topic_namespace("probe").is_ok());
}

#[test]
fn help_shows_the_derived_topics_and_no_engine_prefix() {
    let topics = Topics::from_namespace("probe");
    let usage = bridge_usage_for(&topics);
    for topic in [
        "probe/jobs",
        "probe/results/",
        "probe/results/invalid",
        "probe/worker/status",
    ] {
        assert!(usage.contains(topic), "bridge usage lacks {topic}: {usage}");
    }
    assert!(!usage.contains("pi/"), "bridge usage kept an engine prefix: {usage}");
    assert!(!usage.contains("pi-run"), "bridge usage kept engine wording: {usage}");
}

#[test]
fn help_works_without_broker_configuration_and_uses_topic_overrides() {
    for subcommand in ["bridge", "req"] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_external-coder"))
            .args([subcommand, "--help"])
            .env_clear()
            .env("TOPIC_NS", "probe")
            .env("JOB_TOPIC", "custom/arrivals")
            .env("RESULT_PREFIX", "custom/receipts/")
            .env("INVALID_RESULT_TOPIC", "custom/receipts/bad")
            .env("HEARTBEAT_TOPIC", "custom/liveness")
            .output()
            .expect("run help");
        assert_eq!(output.status.code(), Some(0), "subcommand {subcommand}");
        let stdout = String::from_utf8(output.stdout).expect("utf8 stdout");
        assert!(stdout.contains("custom/arrivals"), "{subcommand}: {stdout}");
        assert!(stdout.contains("custom/receipts/"), "{subcommand}: {stdout}");
        assert!(stdout.contains("custom/receipts/bad"), "{subcommand}: {stdout}");
        assert!(stdout.contains("custom/liveness"), "{subcommand}: {stdout}");
        assert!(!stdout.contains("pi/"), "{subcommand}: {stdout}");
        let stderr = String::from_utf8(output.stderr).expect("utf8 stderr");
        assert!(
            !stderr.contains("MQTT_HOST is required"),
            "{subcommand} help required broker config: {stderr}"
        );
    }
}
