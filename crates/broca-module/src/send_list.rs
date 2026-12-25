//! How a new send waits for a model list it may be admitted under. The wait runs in the send's own
//! task, never in the session's actor, which goes on answering stops and reads. The sends of one
//! session wait in a line, so that they are decided in the order they came.
//!
//! The actor decides about a send, because it knows whether the send joins a run or repeats an
//! earlier one (`store_actor::send_list`). When the send has to wait first, the actor gives it back
//! ([`crate::actor::SendOutcome::WaitsForList`]) and gets it again after the wait. A send that would
//! create its session is asked about before that, since opening an actor creates the session.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use broca_core::RunError;
use broca_protocol::{BindPrincipal, SendScope};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::executor::SendListCheck;
use crate::registry::{LineageKey, LineageRegistry};
use crate::serve::{ServeError, ServeHandler as _, StoppingAt, RUN_ADMISSION_RETRY};

/// How long one send may wait for its model list altogether: its own checks and refreshes, and
/// those of the sends before it in line.
pub const SEND_LIST_LIMIT: Duration = Duration::from_secs(3);

/// The sends of one session that wait, oldest first.
#[derive(Default)]
pub(crate) struct SendLine {
    state: Mutex<LineState>,
    /// The first send left, or began or ended its wait for the list.
    changed: watch::Sender<()>,
}

#[derive(Default)]
struct LineState {
    places: VecDeque<u64>,
    last: u64,
    /// How long the first sends have waited for the list so far, without the wait that is going
    /// on. It stands still while the first send is with the actor, which asks routing and the
    /// vault for it: the time a send spends behind that doesn't count.
    waited: Duration,
    waiting_since: Option<Instant>,
}

impl LineState {
    fn waited(&self) -> Duration {
        self.waited + self.waiting_since.map_or(Duration::ZERO, |at| at.elapsed())
    }
}

impl SendLine {
    fn join(self: &Arc<Self>) -> Place {
        let mut state = self.state.lock().unwrap();
        state.last += 1;
        let number = state.last;
        state.places.push_back(number);
        Place {
            line: self.clone(),
            number,
            joined_at: state.waited(),
        }
    }

    /// Whether no send that came earlier than the one at `place` still waits. A send without a
    /// place comes after everyone who has one.
    fn is_next(&self, place: Option<u64>) -> bool {
        let state = self.state.lock().unwrap();
        state
            .places
            .front()
            .is_none_or(|first| Some(*first) == place)
    }

    /// Counts the time until the returned guard is dropped as waiting for the list.
    fn count_wait(&self) -> CountedWait<'_> {
        self.state.lock().unwrap().waiting_since = Some(Instant::now());
        self.changed.send_replace(());
        CountedWait(self)
    }
}

struct CountedWait<'a>(&'a SendLine);

impl Drop for CountedWait<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap();
        state.waited = state.waited();
        state.waiting_since = None;
        drop(state);
        self.0.changed.send_replace(());
    }
}

/// A send's place in the line, given up when the send is answered or its caller goes away.
struct Place {
    line: Arc<SendLine>,
    number: u64,
    /// [`LineState::waited`] when the send joined. What came on top since is its own wait.
    joined_at: Duration,
}

impl Place {
    /// How much longer the send may wait, and whether that time is running.
    fn left(&self) -> (Duration, bool) {
        let state = self.line.state.lock().unwrap();
        let spent = state.waited().saturating_sub(self.joined_at);
        (
            SEND_LIST_LIMIT.saturating_sub(spent),
            state.waiting_since.is_some(),
        )
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut state = self.line.state.lock().unwrap();
        state.places.retain(|place| *place != self.number);
        drop(state);
        self.line.changed.send_replace(());
    }
}

/// One send's wait for its model list. It goes with the send through everything that may make it
/// wait, so that all of it counts toward one limit and the send keeps its place in line. The
/// copies share it.
#[derive(Clone, Default)]
pub struct SendListWait(Arc<Shared>);

#[derive(Default)]
struct Shared {
    line: OnceLock<Arc<SendLine>>,
    state: Mutex<WaitState>,
}

#[derive(Default)]
struct WaitState {
    place: Option<Place>,
    needs_list: bool,
    /// Why the send may not be admitted, from the wait that just ended.
    refusal: Option<RunError>,
}

/// What becomes of a send that no earlier record answers.
pub(crate) enum Turn {
    Now,
    Refused(RunError),
    /// Decide again after [`SendListWait::wait`].
    AfterWait,
}

impl SendListWait {
    /// Waits in `line`, the one of the send's session.
    pub(crate) fn follow(&self, line: Arc<SendLine>) {
        let _ = self.0.line.set(line);
    }

    fn line(&self) -> &Arc<SendLine> {
        self.0.line.get_or_init(Default::default)
    }

    /// Whether the send may be decided now, asked right before that. `needs_list` says whether the
    /// send can start a run, for which the list must be usable. One that can't still waits for the
    /// sends before it.
    pub(crate) fn turn(&self, check: &dyn SendListCheck, needs_list: bool) -> Turn {
        let mut state = self.0.state.lock().unwrap();
        let refusal = state.refusal.take();
        if let Some(refusal) = refusal.filter(|_| needs_list) {
            return Turn::Refused(refusal);
        }
        let place = state.place.as_ref().map(|place| place.number);
        if self.line().is_next(place) && (!needs_list || check.permitted_for().is_some()) {
            return Turn::Now;
        }
        state.place.get_or_insert_with(|| self.line().join());
        state.needs_list = needs_list;
        Turn::AfterWait
    }

    /// Waits until [`Self::turn`] has something new to say: the send is the next one in line and its
    /// list was checked, or its time is up and it can't be admitted without waiting longer.
    pub(crate) async fn wait(
        &self,
        registry: &LineageRegistry,
        check: &dyn SendListCheck,
    ) -> Result<(), StoppingAt> {
        let stopping = registry.handle().seal_signal();
        tokio::select! {
            biased;
            () = stopping.cancelled() => Err(StoppingAt::Admission),
            () = self.wait_in_line(check) => Ok(()),
        }
    }

    async fn wait_in_line(&self, check: &dyn SendListCheck) {
        let line = self.line();
        let (number, needs_list) = {
            let state = self.0.state.lock().unwrap();
            let Some(place) = &state.place else { return };
            (place.number, state.needs_list)
        };
        let mut changes = line.changed.subscribe();
        let answer = loop {
            changes.borrow_and_update();
            let (left, counting) = self.left();
            if line.is_next(Some(number)) {
                if !needs_list {
                    break Ok(());
                }
                let _counted = line.count_wait();
                break check.may_admit(left).await;
            }
            // A send whose time is used up keeps its place only while the list may be used
            // without another check.
            let look_again = match left.is_zero() {
                _ if !needs_list => None,
                false => counting.then_some(left),
                true => match check.permitted_for() {
                    None => break check.may_admit(Duration::ZERO).await,
                    permitted_for => permitted_for,
                },
            };
            tokio::select! {
                _ = changes.changed() => {}
                () = tokio::time::sleep(look_again.unwrap_or_default()), if look_again.is_some() => {}
            }
        };
        self.0.state.lock().unwrap().refusal = answer.err();
    }

    fn left(&self) -> (Duration, bool) {
        let state = self.0.state.lock().unwrap();
        state
            .place
            .as_ref()
            .map_or((SEND_LIST_LIMIT, false), Place::left)
    }
}

/// Asks for a send to `session` before its attachments are checked against the list, and before an
/// actor is opened, because opening one creates the session. A session that is already there
/// leaves the question to its actor.
pub(crate) async fn check_before_creating(
    registry: &LineageRegistry,
    session: &LineageKey,
    wait: &SendListWait,
) -> Result<(), ServeError> {
    let Some(check) = registry.send_list_check() else {
        return Ok(());
    };
    wait.follow(registry.send_line(session));
    loop {
        // An earlier send in line can have created the session.
        if registry.session_written(session)? {
            return Ok(());
        }
        match wait.turn(&*check, true) {
            Turn::Now => return Ok(()),
            Turn::Refused(refusal) => return Err(refused(refusal)),
            Turn::AfterWait => wait
                .wait(registry, &*check)
                .await
                .map_err(ServeError::ModuleStopping)?,
        }
    }
}

/// Asks for a send to a session without a run before the send's plan, whose model comes from the
/// list, is checked. The caller's right to send is settled first. Returns whether the session
/// already holds the send's key, as for one that waits for a restart to start the first run: such
/// a send is answered from the session's records, whatever became of the list.
pub(crate) async fn check_before_plan(
    registry: &LineageRegistry,
    session: &LineageKey,
    send_id: Option<&str>,
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
    wait: &SendListWait,
) -> Result<bool, ServeError> {
    let Some(check) = registry.send_list_check() else {
        return Ok(false);
    };
    registry
        .check_first_send_scope(session, principal, scope)
        .await?;
    wait.follow(registry.send_line(session));
    loop {
        if let Some(send_id) = send_id {
            match registry.send_status(session, send_id, principal).await {
                Err(ServeError::UnknownSend) => {}
                Err(error) => return Err(error),
                Ok(_) => return Ok(true),
            }
        }
        match wait.turn(&*check, true) {
            Turn::Now => return Ok(false),
            Turn::Refused(refusal) => return Err(refused(refusal)),
            Turn::AfterWait => wait
                .wait(registry, &*check)
                .await
                .map_err(ServeError::ModuleStopping)?,
        }
    }
}

fn refused(error: RunError) -> ServeError {
    match error {
        RunError::CatalogWithdrawn(refusal) => ServeError::CatalogWithdrawn(refusal),
        error => {
            tracing::warn!(?error, "no model list for a new session's first send");
            ServeError::Transient(RUN_ADMISSION_RETRY.into())
        }
    }
}

#[cfg(test)]
mod tests;
