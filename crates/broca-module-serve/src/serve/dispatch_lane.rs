//! The per-session dispatch lane: a session's route requests take their turn in wire-arrival
//! order, and a request cancelled while it waits gives up its place.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tokio::sync::watch;

pub(super) fn dispatch_lane_is_idle(lane: &Arc<DispatchLane>) -> bool {
    // `Routes` is mutated only by the serve-loop task, so no reservation can race this check.
    // Every outstanding DispatchTicket or DispatchTurn owns an Arc clone; a strong count of one
    // therefore proves the map is the sole owner and eviction cannot split same-session FIFO.
    // A ticket's own Arc also keeps the watch sender alive while `wait` is parked, preserving its
    // "lane lives as long as its tickets" expectation even when unrelated idle lanes are swept.
    Arc::strong_count(lane) == 1
}

pub(super) fn dispatch_lane_sweep_target(retained: usize) -> usize {
    retained
        .saturating_mul(2)
        .max(super::DISPATCH_LANE_SWEEP_MIN)
}

pub(super) struct DispatchLane {
    next_ticket: AtomicU64,
    turn: watch::Sender<u64>,
    /// Tickets dropped before their turn came (their request was cancelled while it waited).
    /// The turn skips them instead of waiting on them forever.
    abandoned: std::sync::Mutex<std::collections::BTreeSet<u64>>,
}

impl DispatchLane {
    pub(super) fn new() -> Self {
        let (turn, _) = watch::channel(0);
        Self {
            next_ticket: AtomicU64::new(0),
            turn,
            abandoned: std::sync::Mutex::new(std::collections::BTreeSet::new()),
        }
    }

    pub(super) fn reserve(self: &Arc<Self>) -> DispatchTicket {
        DispatchTicket {
            ticket: self.next_ticket.fetch_add(1, Ordering::Relaxed),
            lane: Some(self.clone()),
        }
    }

    fn abandoned(&self) -> std::sync::MutexGuard<'_, std::collections::BTreeSet<u64>> {
        self.abandoned
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Give the turn after `ticket` to the next ticket still waiting for it.
    fn pass_turn(&self, abandoned: &mut std::collections::BTreeSet<u64>, ticket: u64) {
        let mut next = ticket + 1;
        while abandoned.remove(&next) {
            next += 1;
        }
        self.turn.send_replace(next);
    }
}

pub(super) struct DispatchTicket {
    pub(super) ticket: u64,
    /// Taken when the ticket becomes its turn; still set when the ticket is dropped unused.
    lane: Option<Arc<DispatchLane>>,
}

impl DispatchTicket {
    pub(super) async fn wait(mut self) -> DispatchTurn {
        let lane = self.lane.clone().expect("an unused ticket holds its lane");
        let mut turn = lane.turn.subscribe();
        while *turn.borrow_and_update() != self.ticket {
            turn.changed()
                .await
                .expect("the dispatch lane lives as long as its tickets");
        }
        self.lane = None;
        DispatchTurn {
            ticket: self.ticket,
            lane,
        }
    }
}

impl Drop for DispatchTicket {
    /// A ticket dropped before its turn (its request was cancelled while it waited) must not
    /// hold up the session's later requests: it passes the turn on if the turn is already its
    /// own, and otherwise is skipped when the turn reaches it.
    fn drop(&mut self) {
        let Some(lane) = self.lane.take() else {
            return;
        };
        let mut abandoned = lane.abandoned();
        if *lane.turn.borrow() == self.ticket {
            lane.pass_turn(&mut abandoned, self.ticket);
        } else {
            abandoned.insert(self.ticket);
        }
    }
}

pub(super) struct DispatchTurn {
    ticket: u64,
    lane: Arc<DispatchLane>,
}

impl Drop for DispatchTurn {
    fn drop(&mut self) {
        let mut abandoned = self.lane.abandoned();
        self.lane.pass_turn(&mut abandoned, self.ticket);
    }
}
