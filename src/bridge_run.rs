//! The long-running MQTT v5 bridge entry point.
//!
//! The service order mirrors `bridge.run()` in the TypeScript bridge: parse the
//! argv, read the environment, reconcile a previous life's leases, refuse to
//! fight a fresh heartbeat, subscribe, then publish the first heartbeat and
//! serve. The real client pumps its event loop in its own task, so this module
//! only has to build the options, subscribe, and hand the client to [`Bridge`].

use std::io::Read;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rumqttc::v5::MqttOptions;
use serde_json::json;

use crate::bridge::Bridge;
use crate::client::Client;
use crate::config::{self, Config};
use crate::ledger::Ledger;
use crate::logging::Logger;
use crate::{mqtt, stub};

/// Run `external-coder bridge` with everything after the subcommand. Returns the
/// process exit code: 0 clean shutdown, 1 config/connect error, 2 usage, 3 a
/// fresh heartbeat holds the topic.
pub async fn run(argv: &[String]) -> i32 {
    let parsed = match config::parse_bridge_argv(argv) {
        Ok(parsed) => parsed,
        Err(error) => {
            eprintln!("{}", config::bridge_usage());
            eprintln!("external-coder bridge: {error}");
            return 2;
        }
    };
    if parsed.help {
        // Keep the subcommand spelling the deployed help contract prints, then
        // the argparse-shaped usage the TypeScript bridge uses.
        println!("usage: external-coder bridge");
        println!("{}", config::bridge_usage());
        return 0;
    }
    if !parsed.positionals.is_empty() {
        eprintln!("{}", config::bridge_usage());
        eprintln!(
            "external-coder bridge: unrecognized arguments: {}",
            parsed.positionals.join(" ")
        );
        return 2;
    }
    let args = parsed.args;

    let port = match args.port {
        None => None,
        Some(value) => match u16::try_from(value) {
            Ok(port) if port > 0 => Some(port),
            _ => {
                eprintln!("{}", config::bridge_usage());
                eprintln!(
                    "external-coder bridge: argument --port: invalid int value: '{value}'"
                );
                return 2;
            }
        },
    };

    let mut cfg = match Config::from_env_with(args.host.clone(), port) {
        Ok(cfg) => cfg,
        Err(error) => {
            eprintln!("external-coder bridge: {error}");
            return 1;
        }
    };
    args.apply(&mut cfg);

    let logger = match Logger::new(
        args.log_level.as_deref().unwrap_or(""),
        args.log_format.as_deref().unwrap_or(""),
    ) {
        Ok(logger) => logger,
        Err(error) => {
            eprintln!("{error}");
            return 1;
        }
    };

    if let Err(error) = std::fs::create_dir_all(&cfg.state_dir) {
        eprintln!(
            "external-coder bridge: {}: {error}",
            cfg.state_dir.display()
        );
        return 1;
    }
    let ledger = match Ledger::open(&cfg.state_dir.join("ledger.db")) {
        Ok(ledger) => Arc::new(Mutex::new(ledger)),
        Err(error) => {
            eprintln!("external-coder bridge: {error}");
            return 1;
        }
    };

    if let Some(stub) = stub::from_env() {
        return run_stub(cfg, ledger, logger, stub).await;
    }

    let client_id = bridge_client_id(
        cfg.job_topic.split('/').next().unwrap_or("bridge"),
        std::process::id(),
        random_nonce(),
    );
    let mut options = MqttOptions::new(client_id, cfg.mqtt_host.clone(), cfg.mqtt_port);
    options.set_keep_alive(Duration::from_secs(30));
    options.set_clean_start(true);
    options.set_manual_acks(true);
    // Unset, rumqttc sizes `outgoing_pub` at u16::MAX slots: 65,536 x 224 B of
    // `Option<Publish>` = 14,336 kB resident before a single message arrives.
    // The client's request channel is already 64, so this matches it.
    options.set_outgoing_inflight_upper_limit(64);
    options.set_session_expiry_interval(Some(0));
    if let Some(username) = &cfg.mqtt_username {
        options.set_credentials(
            username.clone(),
            cfg.mqtt_password.clone().unwrap_or_default(),
        );
    }

    let job_topic = cfg.job_topic.clone();
    let endpoint = format!("{}:{}", cfg.mqtt_host, cfg.mqtt_port);
    let (client, connected) = mqtt::connect(options, job_topic, endpoint.clone());
    let ready = tokio::time::timeout(Duration::from_secs(10), async {
        connected
            .await
            .unwrap_or_else(|_| Err("connect task ended before reporting".to_string()))
    })
    .await;
    match ready {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            logger.error(&format!("connect to {endpoint} failed: {error}"));
            return 1;
        }
        Err(_) => {
            logger.error(&format!("connect to {endpoint} timed out after 10s"));
            return 1;
        }
    }
    let client: Arc<dyn Client> = client;

    let mut bridge = Bridge::new(Arc::new(cfg), ledger, client);
    bridge.log = logger;
    let bridge = Arc::new(bridge);

    // Repair reservations a previous life left behind before taking work.
    bridge.reconcile_once().await;

    // The incumbent check must happen before the job subscription. Waiting for
    // the old heartbeat to age out is the graceful takeover; `--force` starts
    // over it and leaves the old worker to notice its own staleness.
    let started = Instant::now();
    let mut incumbent = bridge.check_incumbent(1000).await;
    if incumbent {
        if args.force {
            bridge
                .log
                .warning("starting over a fresh heartbeat (--force)");
        } else {
            let budget = bridge.cfg.heartbeat_stale_s.max(0.0) + 10.0;
            let deadline = started + Duration::from_secs_f64(budget.min(86_400.0));
            while incumbent && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_secs(2)).await;
                incumbent = bridge.check_incumbent(1000).await;
            }
            if incumbent {
                bridge.log.info_action("refused:heartbeat", None, &[]);
                return 3;
            }
            bridge
                .log
                .warning("incumbent heartbeat went stale; taking over");
        }
    }

    // The signal handlers own a shutdown even before the first job arrives.
    let _signals = bridge.clone().install_signal_handlers(true);
    if let Err(error) = bridge
        .client
        .subscribe(bridge.cfg.job_topic.clone(), 1)
        .await
    {
        eprintln!("external-coder bridge: {error}");
        return 1;
    }
    bridge.heartbeat_once().await;
    bridge.drain_queued().await;
    let _loops = bridge.clone().spawn_background();
    log_start(&bridge);
    bridge.clone().serve(Duration::from_secs(1)).await;
    // The signal handler owns the exit code; if the loop stopped for another
    // reason this still flushes the ledger and clears the retained heartbeat.
    bridge.shutdown(libc::SIGTERM, false).await;
    0
}

/// The bridge's MQTT client id.
///
/// Format history:
/// - old: `pi-bridge-{pid}`. Both lane containers run as PID 1 on the same
///   broker, so adding a second bridge evicted the first (and back again).
/// - new: `ec-bridge-{namespace}-{pid}-{8-hex random}`, with the namespace
///   sanitized to `[A-Za-z0-9_-]` and capped at 24 characters.
pub fn bridge_client_id(namespace: &str, pid: u32, nonce: u32) -> String {
    let mut sanitized: String = namespace
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '_' || character == '-' {
                character
            } else {
                '-'
            }
        })
        .take(24)
        .collect();
    if sanitized.is_empty() {
        sanitized.push_str("ns");
    }
    format!("ec-bridge-{sanitized}-{pid}-{nonce:08x}")
}

fn random_nonce() -> u32 {
    let mut bytes = [0_u8; 4];
    if let Ok(mut file) = std::fs::File::open("/dev/urandom") {
        if file.read_exact(&mut bytes).is_ok() {
            return u32::from_le_bytes(bytes);
        }
    }
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0);
    (nanos as u32) ^ ((nanos >> 32) as u32) ^ std::process::id()
}

/// The deterministic in-process path used by tests and the smoke run.
async fn run_stub(
    cfg: Config,
    ledger: Arc<Mutex<Ledger>>,
    logger: Logger,
    stub: Arc<stub::StubClient>,
) -> i32 {
    let client: Arc<dyn Client> = stub.clone();
    let mut bridge = Bridge::new(Arc::new(cfg), ledger, client);
    bridge.log = logger;
    let bridge = Arc::new(bridge);

    bridge.reconcile_once().await;
    // No incumbent check here: the stub has no broker and its first message is
    // the job itself.
    let _signals = bridge.clone().install_signal_handlers(true);
    if let Err(error) = bridge
        .client
        .subscribe(bridge.cfg.job_topic.clone(), 1)
        .await
    {
        eprintln!("external-coder bridge: {error}");
        return 1;
    }
    bridge.heartbeat_once().await;
    bridge.drain_queued().await;
    let loops = bridge.clone().spawn_background();
    log_start(&bridge);

    tokio::select! {
        _ = bridge.clone().serve(Duration::from_millis(50)) => {}
        _ = stub.wait_terminal() => {}
    }
    bridge.stop();
    bridge.shutdown(libc::SIGTERM, false).await;
    for handle in loops {
        handle.abort();
    }
    0
}

fn log_start(bridge: &Bridge) {
    let cfg = bridge.cfg.as_ref();
    bridge.log.info_action(
        "start",
        None,
        &[
            ("job_topic", json!(cfg.job_topic)),
            ("heartbeat_topic", json!(cfg.heartbeat_topic)),
            ("work_root", json!(cfg.work_root.to_string_lossy())),
            ("state_dir", json!(cfg.state_dir.to_string_lossy())),
            (
                "log",
                json!(format!(
                    "{}/{}",
                    bridge.log.level_name(),
                    bridge.log.format_name()
                )),
            ),
        ],
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_id_is_namespace_scoped_and_sanitized() {
        let coder = bridge_client_id("coder", 1, 0xdead_beef);
        let dsh = bridge_client_id("dsh", 1, 0xdead_beef);
        assert_eq!(coder, "ec-bridge-coder-1-deadbeef");
        assert_eq!(dsh, "ec-bridge-dsh-1-deadbeef");
        assert_ne!(coder, dsh);
        assert_ne!(
            bridge_client_id("dsh", 1, 1),
            bridge_client_id("dsh", 2, 1)
        );
        assert_ne!(
            bridge_client_id("dsh", 1, 1),
            bridge_client_id("dsh", 1, 2)
        );

        let long = "a".repeat(90);
        for namespace in ["dsh strange/#+ns", "", "/leading", long.as_str()] {
            let id = bridge_client_id(namespace, 42, 3);
            assert!(
                id.chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'),
                "invalid character in {id}"
            );
            assert!(id.len() <= 64, "client id too long: {id}");
            assert!(id.starts_with("ec-bridge-"), "{id}");
        }
        assert_eq!(bridge_client_id("", 1, 0), "ec-bridge-ns-1-00000000");
    }
}
