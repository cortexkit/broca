//! The model list of a queued send whose turn has come. The send was let in under the list of its
//! time, and nothing of that list was stored with it, so the list is asked about anew before its
//! run is prepared, and once more right before the run's start is written.
//!
//! Reading a new list can take seconds, and the actor serves commands meanwhile. The send is still
//! in the queue then: it can be taken back, an interrupt goes ahead of it, and a send that comes
//! later is queued behind it.
//!
//! Then routing and the vault are asked for its run, which can take seconds too. The send can
//! still be taken back: its retraction is written at once, its start is refused after that, and
//! the account it was given is given back. The session is also read as ever. Every other command
//! waits until the start is decided, with those that came after it. A stop that names the run is
//! one of them: whoever stops it must not see it run, so it ends the run right after its start.

use super::*;
use crate::send_list::{SendListWait, Turn};

/// The queued send that would start first, from the first question about its list until its run
/// has started or was refused for good.
pub(super) struct DueTurn {
    submission: String,
    wait: SendListWait,
    checking: Option<Checking>,
    check_account_again: bool,
}

/// The wait for the list that is going on. It ends when nobody needs its answer any more. The
/// refresh it waits for goes on for whoever else waits for that.
struct Checking(JoinHandle<()>);

impl Drop for Checking {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Whether the run of the send that starts first may be prepared.
pub(super) enum DueList {
    /// With the wait that the run checks the list with once more. `None` when nobody asks.
    Usable(Option<SendListWait>),
    /// Not yet: the actor hears of it as [`Event::ListChecked`].
    Waits,
    Refused(broca_core::RunError),
}

/// Returns once the wait that is going on ends, and never without one.
pub(super) async fn list_checked(due: &mut Option<DueTurn>) {
    match due.as_mut().and_then(|due| due.checking.as_mut()) {
        // The answer is kept in the send's `SendListWait`.
        Some(checking) => drop((&mut checking.0).await),
        None => std::future::pending().await,
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Asks about the model list for `first`, the queued send that would start now.
    pub(super) fn due_list(&mut self, first: &str) -> DueList {
        let Some(check) = self.executor.send_list_check() else {
            return DueList::Usable(None);
        };
        self.due_turn.take_if(|due| due.submission != first);
        let due = self.due_turn.get_or_insert_with(|| DueTurn {
            submission: first.to_owned(),
            wait: SendListWait::for_due_turn(),
            checking: None,
            check_account_again: false,
        });
        if let Some(checking) = &due.checking {
            if !checking.0.is_finished() {
                return DueList::Waits;
            }
            due.checking = None;
        }
        match due.wait.turn(&*check, true) {
            Turn::Now => DueList::Usable(Some(due.wait.clone())),
            Turn::AfterWait => {
                let wait = due.wait.clone();
                let waits = async move { wait.wait_in_line(&*check).await };
                due.checking = Some(Checking(tokio::spawn(waits)));
                DueList::Waits
            }
            Turn::Refused(error) => {
                if self.queued_opted_in(first).is_none() {
                    self.due_turn = None;
                }
                DueList::Refused(error)
            }
        }
    }

    /// The wait for the due send's list is over, so the queue goes on.
    pub(super) async fn due_list_checked(&mut self) {
        if let Some(due) = &mut self.due_turn {
            due.checking = None;
        }
        self.drain().await;
    }

    /// Whether a queued send waits for its model list.
    pub(super) fn due_list_awaited(&self) -> bool {
        self.due_turn
            .as_ref()
            .is_some_and(|due| due.checking.is_some())
    }

    pub(super) fn due_turn_matches(&self, first: &str) -> bool {
        self.due_turn
            .as_ref()
            .is_some_and(|due| due.submission == first)
    }

    pub(super) fn due_submission(&self) -> Option<&str> {
        self.due_turn.as_ref().map(|due| due.submission.as_str())
    }

    pub(super) fn mark_due_account_check(&mut self) -> bool {
        if self
            .due_submission()
            .and_then(|first| self.queued_opted_in(first))
            .is_some()
        {
            if let Some(due) = &mut self.due_turn {
                due.check_account_again = true;
                return true;
            }
        }
        false
    }

    pub(super) fn finish_due_account_check(&mut self, first: &str) -> bool {
        self.due_turn
            .take_if(|due| due.submission == first)
            .is_some_and(|due| due.check_account_again)
    }

    /// Whether the run of the due send may not start under the list it was prepared from. The send
    /// is then still queued and is asked about again, with what is left of its time.
    pub(super) fn is_due_again(&self, active: &ActiveRun) -> bool {
        // For an opted-in send, the refusal decides when or whether to check the list again.
        active.account_attempt.is_none()
            && active
                .submission
                .as_ref()
                .is_some_and(|submission| self.is_queued(&submission.0))
            && active
                .list_wait
                .as_ref()
                .is_some_and(SendListWait::is_undecided)
    }

    pub(super) fn is_queued(&self, submission: &str) -> bool {
        let mut queue = self.session.operations().queue.iter();
        queue.any(|pending| pending.submission_id == submission)
    }

    /// Whether the due send's run is being admitted under its list, and its start isn't decided.
    pub(super) fn admits_due_turn(&self) -> bool {
        self.run.as_ref().is_some_and(|active| {
            !active.started && active.submission.is_some() && active.list_wait.is_some()
        })
    }

    /// Whether a command may be taken now. None is while a run is being admitted, except beside
    /// the due send's, until one comes that waits for its start.
    pub(super) fn serves_commands(&self, commands: &Commands) -> bool {
        match &self.run {
            Some(active) if !active.started => {
                let first = commands.deferred.front();
                self.admits_due_turn()
                    && !first.is_some_and(|first| self.waits_for_due_start(first))
            }
            _ => true,
        }
    }

    /// Whether `command` waits until the start of the due send's run is decided.
    pub(super) fn waits_for_due_start(&self, command: &LineageCmd) -> bool {
        self.admits_due_turn()
            && match command {
                LineageCmd::Status { .. }
                | LineageCmd::StoreRead { .. }
                | LineageCmd::MemoryReport { .. }
                | LineageCmd::Retract { .. } => false,
                LineageCmd::Cancel { .. } | LineageCmd::CancelFrom { .. } => {
                    self.stops_active_run(command)
                }
                _ => true,
            }
    }

    fn stops_active_run(&self, command: &LineageCmd) -> bool {
        match command {
            LineageCmd::Cancel { run_id, .. } | LineageCmd::CancelFrom { run_id, .. } => self
                .run
                .as_ref()
                .is_some_and(|active| active.run_id == *run_id),
            // It says nothing about other runs until this one's start is decided, so one that
            // names another run waits as well, but in its order.
            LineageCmd::StopAll(ask) => self.run.as_ref().is_some_and(|active| {
                let named = ask.run_id.as_ref();
                named.is_none_or(|run_id| *run_id == active.run_id)
            }),
            _ => false,
        }
    }

    /// The stop of the due send's run that waited for its start. It goes before anything the run
    /// asks for next, so the run sends no request.
    pub(super) fn stop_that_waited(&self, commands: &mut Commands) -> Option<LineageCmd> {
        let mut waiting = commands.deferred.iter();
        let at = waiting.position(|command| self.stops_active_run(command))?;
        commands.deferred.remove(at)
    }

    /// Forgets the question about a send that has started or no longer starts first, and starts
    /// what does. Taking a queued send back drains nothing by itself.
    pub(super) async fn settle_due_turn(&mut self) {
        let Some(due) = &self.due_turn else {
            return;
        };
        if let Some(active) = &self.run {
            let own = active
                .submission
                .as_ref()
                .is_some_and(|submission| submission.0 == due.submission);
            if active.started || !own {
                self.due_turn = None;
            } else if !self.is_queued(&due.submission) {
                due.wait.end();
            }
            return;
        }
        if self
            .session
            .operations()
            .bound_send(&due.submission)
            .is_some()
            || !matches!(self.first_to_drain().await, Ok(FirstToDrain::Ready(first, _)) if first == due.submission)
        {
            self.due_turn = None;
            self.drain().await;
        }
    }
}
