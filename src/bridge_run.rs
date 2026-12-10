//! The long-running MQTT v5 bridge entry point, moved out of `main.rs`.
//!
//! The real client pumps its event loop in its own task, so this module only has
//! to build the options, subscribe, and hand the client to the [`Bridge`].

use std::sync::{Arc, Mutex};
use std::time::Duration;

use rumqttc::v5::mqttbytes::v5::ConnectProperties;
use rumqttc::v5::MqttOptions;

use crate::bridge::Bridge;
use crate::client::Client;
use crate::config::{Config, ConfigError};
use crate::ledger::Ledger;
use crate::JOB_TOPIC;
use crate::{mqtt, stub};

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = Config::from_env().map_err(|error| ConfigError(format!("bridge: {error}")))?;
    std::fs::create_dir_all(&cfg.state_dir)?;
    let ledger = Ledger::open(&cfg.state_dir.join("ledger.db"))?;
    let ledger = Arc::new(Mutex::new(ledger));

    if let Some(stub) = stub::from_env() {
        let client: Arc<dyn Client> = stub.clone();
        let bridge = Arc::new(Bridge::new(Arc::new(cfg), ledger, client));
        // Repair reservations a previous life left behind before taking work.
        bridge.reconcile_once().await;
        // The signal handlers own a shutdown even before the first job arrives.
        let _signals = bridge.clone().install_signal_handlers(true);
        let loops = bridge.clone().spawn_background();
        tokio::select! {
            _ = bridge.clone().serve(Duration::from_millis(50)) => {}
            _ = stub.wait_terminal() => {}
        }
        bridge.stop();
        bridge.shutdown(libc::SIGTERM, false).await;
        for handle in loops {
            handle.abort();
        }
        return Ok(());
    }

    let mut options = MqttOptions::new(
        format!("pi-bridge-{}", std::process::id()),
        cfg.mqtt_host.clone(),
        cfg.mqtt_port,
    );
    options.set_keep_alive(Duration::from_secs(30));
    options.set_clean_start(true);
    options.set_manual_acks(true);
    // Session expiry has no convenience setter in rumqttc 0.24; set it by hand.
    let properties = ConnectProperties {
        session_expiry_interval: Some(0),
        ..Default::default()
    };
    options.set_connect_properties(properties);
    if let Some(username) = &cfg.mqtt_username {
        options.set_credentials(
            username.clone(),
            cfg.mqtt_password.clone().unwrap_or_default(),
        );
    }

    let client = mqtt::connect(options);
    client
        .subscribe(JOB_TOPIC.to_string(), 1)
        .await
        .map_err(std::io::Error::other)?;
    let client: Arc<dyn Client> = client;

    let bridge = Arc::new(Bridge::new(Arc::new(cfg), ledger, client));
    // Repair reservations a previous life left behind before taking work.
    bridge.reconcile_once().await;
    let _signals = bridge.clone().install_signal_handlers(true);
    let _loops = bridge.clone().spawn_background();
    eprintln!("pi-mqtt-bridge: subscribed to {}", JOB_TOPIC);
    bridge.clone().serve(Duration::from_secs(1)).await;
    // The signal handler owns the exit code; if the loop stopped for another reason
    // this still flushes the ledger and clears the retained heartbeat.
    bridge.shutdown(libc::SIGTERM, false).await;
    Ok(())
}
