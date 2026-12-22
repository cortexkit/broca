use std::time::Duration;

use broca_session_store::backend::SessionBackend;

use super::{Exit, StoreActor};
use crate::store_fanout::ParkedSubscription;

pub(super) const PARK_AFTER: Duration = Duration::from_secs(5 * 60);
/// How long an actor closing on a failed write waits for its subscribers to take what is already
/// published. Kept short: the session's next request waits for the close.
const CATCH_UP: Duration = Duration::from_millis(500);

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Attach the waiting subscribers to the live ring before recovery or the first command
    /// can write or announce an admission change. No records were added while closed because
    /// only the actor writes them.
    pub(crate) fn with_parked(mut self, parked: Vec<ParkedSubscription>) -> Self {
        if let Some(fanout) = &mut self.fanout {
            for subscription in parked {
                fanout.attach_ordered(
                    &self.session,
                    subscription.from,
                    subscription.sink,
                    subscription.block_order,
                );
            }
        }
        self
    }

    /// The exit of an actor whose session failed a write, with the subscriptions that can wait
    /// for the session's next open. The run that met the failure has usually just published its
    /// last records, so subscribers get a moment to take them. One still behind after that ends
    /// with the actor instead, and resumes from its last cursor.
    pub(super) async fn write_failed_exit(&mut self) -> Exit {
        let caught_up_by = tokio::time::Instant::now() + CATCH_UP;
        let parked = match &mut self.fanout {
            Some(fanout) if self.registry.is_some() => loop {
                if let Some(parked) = fanout.try_park().await {
                    break parked;
                }
                if tokio::time::Instant::now() >= caught_up_by {
                    break Vec::new();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            },
            _ => Vec::new(),
        };
        Exit::WriteFailed(parked)
    }

    pub(super) async fn at_idle_deadline(&mut self, idle_for: Duration) -> Option<Exit> {
        // A timer or a subscriber that would hold the session open gets nothing more from it.
        if self.run.is_none() && self.session.poisoned() {
            return Some(self.write_failed_exit().await);
        }
        match self.idle_holds().as_slice() {
            [] => Some(Exit::Idle),
            ["live_subscriber"] if idle_for >= PARK_AFTER && self.registry.is_some() => {
                let parked = self.fanout.as_mut()?.try_park().await?;
                Some(if parked.is_empty() {
                    Exit::Idle
                } else {
                    Exit::Parked(parked)
                })
            }
            _ => None,
        }
    }
}

impl Exit {
    pub(super) fn close_reason(&self) -> &'static str {
        match self {
            Self::Cut(_) => "cut",
            Self::Closed => "channel_closed",
            Self::Idle => "idle",
            Self::Parked(_) => "parked",
            Self::WriteFailed(_) => "write_failed",
            Self::Stop => "shutdown",
            Self::Expired(_) => "expired",
        }
    }
}
