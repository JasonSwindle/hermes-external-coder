//! Entry point: configure, connect over MQTT v5, subscribe, poll forever.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use rumqttc::v5::mqttbytes::v5::ConnectProperties;
use rumqttc::v5::mqttbytes::QoS;
use rumqttc::v5::{AsyncClient, Event, Incoming, MqttOptions};

use pi_mqtt_bridge::bridge::Bridge;
use pi_mqtt_bridge::config::Config;
use pi_mqtt_bridge::ledger::Ledger;
use pi_mqtt_bridge::JOB_TOPIC;

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("pi-mqtt-bridge: {error}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = Config::from_env()?;
    std::fs::create_dir_all(&cfg.state_dir)?;
    let ledger = Ledger::open(&cfg.state_dir.join("ledger.db"))?;

    let mut options = MqttOptions::new(
        format!("pi-bridge-{}", std::process::id()),
        cfg.mqtt_host.clone(),
        cfg.mqtt_port,
    );
    options.set_keep_alive(Duration::from_secs(30));
    options.set_clean_start(true);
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

    let (client, mut eventloop) = AsyncClient::new(options, 64);
    client.subscribe(JOB_TOPIC, QoS::AtLeastOnce).await?;

    let bridge = Arc::new(Bridge::new(
        Arc::new(cfg),
        Arc::new(Mutex::new(ledger)),
        client,
    ));
    eprintln!("pi-mqtt-bridge: subscribed to {}", JOB_TOPIC);

    let mut connected_once = false;
    loop {
        match eventloop.poll().await {
            Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                // Clean start means the broker forgets the filter on reconnect.
                if connected_once {
                    if let Err(error) = bridge.client.subscribe(JOB_TOPIC, QoS::AtLeastOnce).await
                    {
                        eprintln!("mqtt: resubscribe: {error}");
                    }
                }
                connected_once = true;
            }
            Ok(Event::Incoming(Incoming::Publish(publish))) => {
                if &publish.topic[..] == JOB_TOPIC.as_bytes() {
                    Arc::clone(&bridge)
                        .handle(&publish.payload[..], publish.retain)
                        .await;
                }
            }
            Ok(_) => {}
            Err(error) => {
                // The event loop reconnects if we keep polling.
                eprintln!("mqtt: {error}; reconnecting");
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
    }
}
