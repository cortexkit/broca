//! How a new send waits for a model list it may be admitted under. The wait runs in the send's own
//! task, never in the session's actor, which goes on answering stops and reads. The sends of one
//! session wait in a line, so that they are decided in the order they came.
//!
//! The actor decides about a send, because it knows whether the send joins a run or repeats an
//! earlier one (`store_actor::send_list`). When the send has to wait first, the actor gives it back
//! ([`crate::actor::SendOutcome::WaitsForList`]) and gets it again after the wait. A send that would
//! create its session is asked about before that, since opening an actor creates the session.
//!
//! What a send does after that can outlast the check: the work on a long chat's request, its input
//! hooks, routing and the vault. So the list is checked again right before the send is written down.
//! When it may no longer be used, or is another one, the send goes back to the front of the line and
//! is decided again from the start.
//!
//! A queued send whose turn has come asks in the same way (`store_actor::due_turn`), but on its
//! own and with more time.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use broca_core::RunError;
use broca_protocol::{BindPrincipal, Delivery, Message, SendScope};
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::actor::pre_user::{AskedUnder, PreparedInput};
use crate::executor::SendListCheck;
use crate::registry::{LineageKey, LineageRegistry};
use crate::serve::{ServeError, ServeHandler as _, StoppingAt, RUN_ADMISSION_RETRY};

/// How long one send may wait for its model list altogether: its own checks and refreshes, and
/// those of the sends before it in line.
pub const SEND_LIST_LIMIT: Duration = Duration::from_secs(3);

/// How often a send may be decided again. A list replaced at the wrong moment takes one or two
/// rounds. Each round is short and hardly counts toward the time
/// limit, so two checks that disagree for good would send it round without end.
const MAX_ROUNDS: u32 = 10;

/// How long a queued send whose turn has come may wait for its model list altogether. Nobody waits
/// for its answer, so it gets the whole ten seconds that a refresh may take, and the second of a
/// check before and after that.
pub const DUE_TURN_LIST_LIMIT: Duration = Duration::from_secs(12);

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
    /// How many sends wait for the list now. More than one when a send that was decided already
    /// checks the list once more while the next one began to wait.
    waiting: usize,
}

impl LineState {
    fn waited(&self) -> Duration {
        self.waited + self.waiting_since.map_or(Duration::ZERO, |at| at.elapsed())
    }

    fn set_waiting(&mut self, waiting: usize) {
        self.waited = self.waited();
        self.waiting = waiting;
        self.waiting_since = (waiting > 0).then(Instant::now);
    }
}

/// Which end of the line a send joins.
enum End {
    Back,
    Front,
}

impl SendLine {
    fn join(self: &Arc<Self>, end: End) -> Place {
        let mut state = self.state.lock().unwrap();
        state.last += 1;
        let number = state.last;
        match end {
            End::Back => state.places.push_back(number),
            End::Front => state.places.push_front(number),
        }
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
        let mut state = self.state.lock().unwrap();
        let waiting = state.waiting + 1;
        state.set_waiting(waiting);
        drop(state);
        self.changed.send_replace(());
        CountedWait(self)
    }
}

struct CountedWait<'a>(&'a SendLine);

impl Drop for CountedWait<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap();
        let waiting = state.waiting - 1;
        state.set_waiting(waiting);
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
    /// How much longer a send that may wait for `limit` may wait, and whether that time is running.
    fn left(&self, limit: Duration) -> (Duration, bool) {
        let state = self.line.state.lock().unwrap();
        let spent = state.waited().saturating_sub(self.joined_at);
        (limit.saturating_sub(spent), state.waiting_since.is_some())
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

struct Shared {
    line: OnceLock<Arc<SendLine>>,
    state: Mutex<WaitState>,
    limit: Duration,
    /// Set once a queued send ended while its run was being admitted.
    ended: CancellationToken,
}

impl Default for Shared {
    fn default() -> Self {
        Self {
            line: OnceLock::default(),
            state: Mutex::default(),
            limit: SEND_LIST_LIMIT,
            ended: CancellationToken::default(),
        }
    }
}

#[derive(Default)]
struct WaitState {
    place: Option<Place>,
    needs_list: bool,
    /// Why the send may not be admitted, from the wait that just ended.
    refusal: Option<RunError>,
    /// The list the send was decided under.
    list: Option<String>,
    /// The list may no longer be used for the send, so it has to be decided again.
    undecided: bool,
    /// How often the send was given back to be decided again.
    rounds: u32,
    account_time: AccountTime,
    input: Option<KeptInput>,
}

/// How long a send has waited for routing and for the vault. A send that is decided again gets
/// only what is left of the time for each.
#[derive(Clone, Copy, Default)]
pub struct AccountTime {
    pub routing: Duration,
    pub vault: Duration,
}

/// What the input hooks made of a send. A send that is decided again keeps it: its hooks have
/// already seen the message, and running slow ones again would outlast the next check too. Hooks
/// that changed in the meantime haven't seen it, so they are asked.
struct KeptInput {
    given: Vec<Message>,
    delivery: Delivery,
    under: AskedUnder,
    prepared: PreparedInput,
}

/// What becomes of a send that no earlier record answers.
pub(crate) enum Turn {
    Now,
    Refused(RunError),
    /// Decide again after [`SendListWait::wait`].
    AfterWait,
}

impl SendListWait {
    /// The wait of a queued send whose turn has come. It stands in no line with new sends: none of
    /// them waits for it, and it waits for none of them.
    pub(crate) fn for_due_turn() -> Self {
        Self(Arc::new(Shared {
            limit: DUE_TURN_LIST_LIMIT,
            ..Shared::default()
        }))
    }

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
        state.undecided = false;
        let refusal = state.refusal.take();
        if let Some(refusal) = refusal.filter(|_| needs_list) {
            return Turn::Refused(refusal);
        }
        if needs_list && state.rounds > MAX_ROUNDS {
            tracing::warn!(
                rounds = state.rounds,
                decided_under = ?state.list,
                installed = ?check.list_id(),
                "the checks of the model list keep contradicting each other; the send is refused",
            );
            return Turn::Refused(RunError::WaitingCantHelp(
                "the checks of the model list keep contradicting each other".into(),
            ));
        }
        let place = state.place.as_ref().map(|place| place.number);
        if self.line().is_next(place) && (!needs_list || check.permitted_for().is_some()) {
            state.list = check.list_id();
            return Turn::Now;
        }
        state
            .place
            .get_or_insert_with(|| self.line().join(End::Back));
        state.needs_list = needs_list;
        Turn::AfterWait
    }

    /// Whether the send was decided under the list `id`.
    pub fn was_decided_under(&self, id: Option<&str>) -> bool {
        self.0.state.lock().unwrap().list.as_deref() == id
    }

    /// Whether a send that was decided may be written down now, asked right before that. If not,
    /// it has to be decided again. A check that only ran out meanwhile is no reason for that: in a
    /// long chat every round would outlast its check, and the send would go round without end.
    pub(crate) async fn is_still_permitted(&self, check: &dyn SendListCheck) -> bool {
        let list = self.0.state.lock().unwrap().list.clone();
        let permitted = check.still_permits(list.as_deref()).await;
        if !permitted {
            self.decide_again();
        }
        permitted
    }

    /// Checks the list once more for a run that is about to start. `permitted` gets the time the
    /// send has left. If the list may not be used, the send has to be decided again.
    pub async fn check_before_start<F>(&self, permitted: impl FnOnce(Duration) -> F) -> bool
    where
        F: std::future::Future<Output = bool>,
    {
        let permitted = self.check_again(permitted).await;
        if !permitted {
            self.decide_again();
        }
        permitted
    }

    /// Asks `permitted`, which gets the time the send has left, and counts how long that takes as
    /// waiting for the list.
    pub async fn check_again<F>(&self, permitted: impl FnOnce(Duration) -> F) -> bool
    where
        F: std::future::Future<Output = bool>,
    {
        self.take_front_place();
        let (left, _) = self.left();
        let _counted = self.line().count_wait();
        permitted(left).await
    }

    /// Whether the send may not wait for its list any longer.
    pub fn is_out_of_time(&self) -> bool {
        self.left().0.is_zero()
    }

    /// The send goes back to waiting, before every send that came after it.
    pub fn decide_again(&self) {
        self.take_front_place();
        let mut state = self.0.state.lock().unwrap();
        state.needs_list = true;
        state.undecided = true;
        state.rounds += 1;
    }

    /// A send that didn't have to wait has no place, and nobody was before it.
    fn take_front_place(&self) {
        let mut state = self.0.state.lock().unwrap();
        state
            .place
            .get_or_insert_with(|| self.line().join(End::Front));
    }

    /// The send's run has started, so the next send in line may be decided. The run goes on holding
    /// this wait, which would otherwise keep the place, and the sender's words from before the
    /// hooks, until the run ends.
    pub(crate) fn leave_line(&self) {
        let (place, input) = {
            let mut state = self.0.state.lock().unwrap();
            (state.place.take(), state.input.take())
        };
        drop((place, input));
    }

    /// The queued send was taken back, or ended in another way, while its run was being admitted.
    /// The run isn't wanted any more, so nothing more is asked for it.
    pub(crate) fn end(&self) {
        self.0.ended.cancel();
    }

    pub fn has_ended(&self) -> bool {
        self.0.ended.is_cancelled()
    }

    /// Returns once the send has ended without a run.
    pub async fn ended(&self) {
        self.0.ended.cancelled().await;
    }

    /// Whether [`Self::decide_again`] was called since the send was last decided.
    pub fn is_undecided(&self) -> bool {
        self.0.state.lock().unwrap().undecided
    }

    pub fn account_time(&self) -> AccountTime {
        self.0.state.lock().unwrap().account_time
    }

    pub fn add_account_time(&self, spent: AccountTime) {
        let time = &mut self.0.state.lock().unwrap().account_time;
        time.routing += spent.routing;
        time.vault += spent.vault;
    }

    /// Keeps what the input hooks made of `given`, if any was asked. A hook that left the message as
    /// it was counts, too: asked again, a slow one would outlast the next check as well.
    pub(crate) fn keep_input(
        &self,
        given: Vec<Message>,
        delivery: Delivery,
        under: AskedUnder,
        prepared: &PreparedInput,
    ) {
        if prepared.asked {
            self.0.state.lock().unwrap().input = Some(KeptInput {
                given,
                delivery,
                under,
                prepared: prepared.clone(),
            });
        }
    }

    pub(crate) fn kept_input(
        &self,
        given: &[Message],
        delivery: Delivery,
        under: &AskedUnder,
    ) -> Option<PreparedInput> {
        let state = self.0.state.lock().unwrap();
        let kept = state.input.as_ref()?;
        let same = kept.given == given && kept.delivery == delivery && kept.under == *under;
        same.then(|| kept.prepared.clone())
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

    pub(crate) async fn wait_in_line(&self, check: &dyn SendListCheck) {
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
            .map_or((self.0.limit, false), |place| place.left(self.0.limit))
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
            match registry
                .read_send_status(session, send_id, principal, false)
                .await
            {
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
