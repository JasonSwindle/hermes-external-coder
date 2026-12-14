//! The real [`Client`] over `rumqttc::v5`.
//!
//! The event loop is pumped by its own task, started before `connect` returns, so
//! the caller can subscribe immediately without parking the packet pump.

use std::future::Future;
use std::io::Read;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rumqttc::v5::mqttbytes::QoS;
use rumqttc::v5::{AsyncClient, Event, Incoming, MqttOptions};
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::Mutex;

use crate::client::{Client, Message};

/// Sanitize the namespace component of an MQTT client id.
///
/// MQTT 3.1.1/5 brokers accept client ids up to 64 characters; keep to a
/// conservative `[A-Za-z0-9_-]` alphabet, cap the namespace at 24 characters,
/// and never return an empty component.
pub fn sanitize_client_namespace(namespace: &str) -> String {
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
    sanitized
}

/// A per-process random suffix for MQTT client ids, so two processes that
/// share a pid across containers still get distinct ids.
pub fn random_nonce() -> u32 {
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

pub struct MqttClient {
    client: AsyncClient,
    inbound: Mutex<mpsc::UnboundedReceiver<Message>>,
}

impl MqttClient {
    /// Convenience alias for the free [`connect`] function.
    pub fn connect(
        options: MqttOptions,
        job_topic: String,
        endpoint: String,
    ) -> (Arc<Self>, tokio::sync::oneshot::Receiver<Result<(), String>>) {
        crate::mqtt::connect(options, job_topic, endpoint)
    }
}

// Musl ships its own resolver instead of glibc's NSS path. For plain A/AAAA
// queries over UDP from `/etc/resolv.conf` that is fine, but it differs on
// search domains, `nsswitch.conf` ordering, mDNS/NSS lookups and UDP->TCP
// fallback. If name resolution misbehaves on musl, the exit is to replace libc
// resolution with a pure-Rust resolver (hickory-dns), resolve once at startup,
// and reconnect to the resolved address. That beats switching to a static glibc
// build: static glibc still needs loadable NSS modules, so it keeps the
// dependency and adds unpredictability instead of removing it.

/// Connect and start pumping before returning. The caller subscribes afterwards.
///
/// The receiver reports the first connection attempt: `Ok(())` once the broker
/// acknowledges, or `Err` on the first failure before a connection. A pump that
/// has never connected does not retry; the caller decides what to do.
pub fn connect(
    options: MqttOptions,
    job_topic: String,
    endpoint: String,
) -> (
    Arc<MqttClient>,
    tokio::sync::oneshot::Receiver<Result<(), String>>,
) {
    let (client, mut eventloop) = AsyncClient::new(options, 64);
    let (tx, rx) = mpsc::unbounded_channel::<Message>();
    let (ready_tx, ready_rx) = oneshot::channel::<Result<(), String>>();
    let pump_client = client.clone();

    tokio::spawn(async move {
        let mut first_connection = true;
        let mut connected = false;
        let mut ready_tx = Some(ready_tx);
        loop {
            match eventloop.poll().await {
                Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                    connected = true;
                    if let Some(sender) = ready_tx.take() {
                        let _ = sender.send(Ok(()));
                    }
                    // A clean start means the broker forgot the filter; the caller
                    // subscribes the first time, so only reconnects need this.
                    if !first_connection {
                        if let Err(error) =
                            pump_client
                                .subscribe(job_topic.clone(), QoS::AtLeastOnce)
                                .await
                        {
                            eprintln!("mqtt: resubscribe: {error}");
                        }
                    }
                    first_connection = false;
                }
                Ok(Event::Incoming(Incoming::Publish(publish))) => {
                    let ack_client = pump_client.clone();
                    let ack_publish = publish.clone();
                    let message = Message::new(
                        String::from_utf8_lossy(&publish.topic).into_owned(),
                        publish.payload.to_vec(),
                        publish.retain,
                    )
                    .with_ack(Arc::new(move || {
                        // `try_ack` is the synchronous form of `AsyncClient::ack`:
                        // it enqueues the PUBACK now, before the next publish.
                        let _ = ack_client.try_ack(&ack_publish);
                    }));
                    if tx.send(message).is_err() {
                        break;
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    if !connected {
                        // A daemon that has never connected must fail, not spin
                        // on a name that will never resolve.
                        eprintln!("mqtt: {endpoint}: {error}");
                        if let Some(sender) = ready_tx.take() {
                            let _ = sender.send(Err(error.to_string()));
                        }
                        break;
                    }
                    eprintln!("mqtt: {endpoint}: {error}; reconnecting");
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            }
        }
    });

    (
        Arc::new(MqttClient {
            client,
            inbound: Mutex::new(rx),
        }),
        ready_rx,
    )
}

fn qos(value: u8) -> QoS {
    match value {
        0 => QoS::AtMostOnce,
        1 => QoS::AtLeastOnce,
        _ => QoS::ExactlyOnce,
    }
}

impl Client for MqttClient {
    fn publish(
        &self,
        topic: String,
        payload: Vec<u8>,
        qos_value: u8,
        retain: bool,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
        Box::pin(async move {
            self.client
                .publish(topic, qos(qos_value), retain, payload)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn subscribe(
        &self,
        topic: String,
        qos_value: u8,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
        Box::pin(async move {
            self.client
                .subscribe(topic, qos(qos_value))
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn next_message(
        &self,
        timeout_ms: u64,
    ) -> Pin<Box<dyn Future<Output = Option<Message>> + Send + '_>> {
        Box::pin(async move {
            let mut inbound = self.inbound.lock().await;
            tokio::time::timeout(Duration::from_millis(timeout_ms), inbound.recv())
                .await
                .unwrap_or_default()
        })
    }

    fn ack(&self, message: &Message) {
        if let Some(handle) = &message.ack {
            handle();
        }
    }

    fn close(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let _ = self.client.disconnect().await;
        })
    }
}
