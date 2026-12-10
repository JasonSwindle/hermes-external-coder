//! The real [`Client`] over `rumqttc::v5`.
//!
//! The event loop is pumped by its own task, started before `connect` returns, so
//! the caller can subscribe immediately without parking the packet pump.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use rumqttc::v5::mqttbytes::QoS;
use rumqttc::v5::{AsyncClient, Event, Incoming, MqttOptions};
use tokio::sync::mpsc;
use tokio::sync::Mutex;

use crate::client::{Client, Message};

pub struct MqttClient {
    client: AsyncClient,
    inbound: Mutex<mpsc::UnboundedReceiver<Message>>,
}

impl MqttClient {
    /// Convenience alias for the free [`connect`] function.
    pub fn connect(options: MqttOptions, job_topic: String) -> Arc<Self> {
        crate::mqtt::connect(options, job_topic)
    }
}

/// Connect and start pumping before returning. The caller subscribes afterwards.
pub fn connect(options: MqttOptions, job_topic: String) -> Arc<MqttClient> {
    let (client, mut eventloop) = AsyncClient::new(options, 64);
    let (tx, rx) = mpsc::unbounded_channel::<Message>();
    let pump_client = client.clone();

    tokio::spawn(async move {
        let mut first_connection = true;
        loop {
            match eventloop.poll().await {
                Ok(Event::Incoming(Incoming::ConnAck(_))) => {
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
                    eprintln!("mqtt: {error}; reconnecting");
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            }
        }
    });

    Arc::new(MqttClient {
        client,
        inbound: Mutex::new(rx),
    })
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
