//! The broker interface the daemon is built on.
//!
//! Run B implements this trait twice: once over `rumqttc` (the real connector) and
//! once as a deterministic fake for the bridge tests. Keeping it object-safe lets
//! [`crate::bridge::Bridge`] hold `Arc<dyn Client>` without an async-trait crate.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// A callback run when the client acknowledges a captured inbound message.
pub type AckHandle = Arc<dyn Fn() + Send + Sync>;

/// One inbound PUBLISH.
#[derive(Clone)]
pub struct Message {
    pub topic: String,
    pub payload: Vec<u8>,
    pub retained: bool,
    /// The acknowledgement handle supplied by the adapter. `Client::ack` invokes it.
    pub ack: Option<AckHandle>,
}

impl Message {
    pub fn new(topic: impl Into<String>, payload: impl Into<Vec<u8>>, retained: bool) -> Self {
        Self {
            topic: topic.into(),
            payload: payload.into(),
            retained,
            ack: None,
        }
    }

    pub fn with_ack(mut self, ack: AckHandle) -> Self {
        self.ack = Some(ack);
        self
    }
}

impl std::fmt::Debug for Message {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Message")
            .field("topic", &self.topic)
            .field("payload_len", &self.payload.len())
            .field("retained", &self.retained)
            .field("ack", &self.ack.is_some())
            .finish()
    }
}

/// A publish/subscribe client with an explicit acknowledgement hook.
///
/// Implementations must make `publish` ownership-bound to the live session: a
/// graceful close settles it rather than leaving an orphaned future behind.
pub trait Client: Send + Sync {
    fn publish(
        &self,
        topic: String,
        payload: Vec<u8>,
        qos: u8,
        retain: bool,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>>;

    fn subscribe(
        &self,
        topic: String,
        qos: u8,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>>;

    /// Next inbound message, or `None` when `timeout_ms` passes.
    fn next_message(
        &self,
        timeout_ms: u64,
    ) -> Pin<Box<dyn Future<Output = Option<Message>> + Send + '_>>;

    /// Acknowledge a captured message. Every inbound message must be acknowledged,
    /// including retained status replays the bridge chooses to ignore.
    fn ack(&self, message: &Message);

    fn close(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}
