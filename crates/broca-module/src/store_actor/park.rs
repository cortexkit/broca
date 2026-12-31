use std::time::Duration;

use broca_session_store::backend::SessionBackend;

use super::{ordered::QueueRunStarts, Exit, StoreActor};
use crate::store_fanout::ParkedSubscription;

pub(super) const PARK_AFTER: Duration = Duration::from_secs(5 * 60);
/// How long an actor closing on a failed write waits for its subscribers to take what is already
/// published. Kept short: the session's next request waits for the close.
const CATCH_UP: Duration = Duration::from_millis(500);

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Work that keeps this session open past its idle deadline: a run, a saved late result
    /// that can resume its run, an owed sign-in probe, a warm, a view whose check reads sealed history, an account-limit timer, a queued
    /// send waiting for a saved reset or its model list, a request that stops everything the session
    /// runs, or a subscriber.
    /// A subscriber holds the actor until the stream can be parked without losing any controls.
    pub(super) fn idle_holds(&mut self) -> Vec<&'static str> {
        let mut holds = Vec::new();
        if self.sign_in_open_owed
            && self
                .sign_in_open_deadline
                .is_some_and(|deadline| tokio::time::Instant::now() < deadline)
        {
            // Waiting for readiness may hold an idle actor for at most two minutes.
            // Shutdown still exits independently of idle holds.
            holds.push("sign_in_probe");
        }
        if self.run.is_some() {
            holds.push("active_run");
        }
        if self.saved_held_ready() {
            holds.push("saved_held_result");
        }
        if self.warm.is_some() {
            holds.push("manual_warm");
        }
        if self.restart_retry.at().is_some() {
            holds.push("restart_retry");
        }
        if self.current_pending_terminal() {
            holds.push("terminal_retry");
        }
        // A send that waits for the credential vault ends when its sender was told, also while it
        // stands behind a paused run and nothing asks for its own.
        if self.queued_send_alarm_holds_open()
            || self.due_list_awaited()
            || self.vault_wait_deadline().is_some()
        {
            holds.push("queued_send_wait");
        }
        // The actor that opens the session next wouldn't know that no run may start yet.
        if self.stop_alls.hold_runs() {
            holds.push("stop_all");
        }
        if self.summary_build.is_some() {
            holds.push("compaction_view");
        }
        // A timer armed before a freeze that keeps its run resumes nothing when it comes due.
        if !self.freeze_keeps_run() {
            if self.account_limit_timer.is_some() {
                holds.push("account_limit_pause");
            }
            if self.spend_limit_timer.is_some() {
                holds.push("spend_limit_pause");
            }
        }
        if self
            .fanout
            .as_mut()
            .is_some_and(crate::store_fanout::StoreFanout::has_live_subscribers)
        {
            holds.push("live_subscriber");
        }
        holds
    }

    /// Whether the actor closes now rather than at its idle timeout: only when
    /// [`StoreActor::close_when_idle`] was set and nothing holds the actor open (an active run,
    /// a live subscriber, a warm or a queued send that starts a run). Billing and cancel
    /// finalization are awaited before this check. The flag is consumed, so an actor a holder
    /// kept open waits for the ordinary idle close.
    pub(super) async fn closes_now(&mut self) -> bool {
        std::mem::take(&mut self.close_when_idle)
            && self.idle_holds().is_empty()
            && matches!(self.queued_run_starts(None).await, Ok(QueueRunStarts::None))
    }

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

    /// [`Self::write_failed_exit`], or `None` while everything the session runs is being stopped: the
    /// next actor would know nothing of the stop and start the messages that wait. A stop that waits
    /// here for a run's end is refused first. It ends only with an answer, and this actor closes only
    /// once the stop has ended.
    pub(super) async fn after_failed_write(&mut self) -> Option<Exit> {
        self.answer_stop_alls().await;
        if self.stop_alls.hold_runs() {
            return None;
        }
        Some(self.write_failed_exit().await)
    }

    pub(super) async fn at_idle_deadline(&mut self, idle_for: Duration) -> Option<Exit> {
        // A timer or a subscriber that would hold the session open gets nothing more from it.
        if self.run.is_none() && self.session.poisoned() {
            return self.after_failed_write().await;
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
