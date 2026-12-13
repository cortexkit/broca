//! Events passed from a run loop to its caller.

use broca_protocol::{ControlUnit, DisplayEvent};

/// One event on the runner→caller OutputStream. Display = lossy passthrough;
/// Control = the reliable assembled units.
#[derive(Debug, Clone, PartialEq)]
pub enum OutputEvent {
    /// Queue-ordered transcript position for the following step's advisory display output.
    DisplayContext {
        ordinal: Option<u64>,
    },
    /// The plain display lane: what a subscriber that didn't opt in to block order reads.
    Display(DisplayEvent),
    /// A request to answer once every event sent before it is published: the session sends it
    /// before it appends a record that ends a message or a run, so that message's display events
    /// reach the fanout before its end does. It is never a frame on either display lane.
    Flush(FlushAck),
    Control(ControlUnit),
}

/// The answer to an [`OutputEvent::Flush`]: whoever publishes the run's display events acks it
/// after publishing everything sent before it. Dropping it unanswered answers it too.
#[derive(Clone)]
pub struct FlushAck(std::sync::Arc<std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>>);

impl FlushAck {
    /// A flush request and what its sender awaits.
    pub fn new() -> (Self, tokio::sync::oneshot::Receiver<()>) {
        let (ack, acked) = tokio::sync::oneshot::channel();
        (
            Self(std::sync::Arc::new(std::sync::Mutex::new(Some(ack)))),
            acked,
        )
    }

    /// Answers the request: everything sent before it is published.
    pub fn ack(&self) {
        if let Some(ack) = self.0.lock().unwrap().take() {
            let _ = ack.send(());
        }
    }
}

impl std::fmt::Debug for FlushAck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FlushAck")
    }
}

impl PartialEq for FlushAck {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.0, &other.0)
    }
}

/// Where a run publishes the ordered display lane (llm-runner's `block_order`): what a subscriber
/// that opted in reads. It carries every block announcement, each block's words once the block is
/// announced, and its own resets when an announcement has to be withdrawn; for a message that
/// isn't ordered, the plain lane's events. The run publishes each event as it makes it, before
/// anything it appends afterwards, so the ordered lane keeps its place among the control events;
/// the plain lane's channel never waits on it.
pub trait OrderedDisplaySink: Send + Sync {
    fn publish(&self, event: DisplayEvent);
}
