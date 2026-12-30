//! Model-step reservations are held in memory across executor jobs, never in the log.

use std::future::Future;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::time::Instant;

use broca_protocol::spend_budget::{
    CardPolicy, Kind, SpendLimitReached, UnpricedVerdictRequest, Verdict, VerdictRequest, MAX_NANOS,
};
use broca_protocol::{BindIdentity, SessionScope, Usage};
use broca_provider::spec::{CostSchedule, ONE_HOUR_WRITE_PER_INPUT};
use broca_records::record::AuthSelection;
use broca_session_store::record::{RunStart, SpendLimitPause, SpendLimitQuestion};

/// How long a question to the spending service may take. Without an answer by then the step goes
/// on unchecked.
pub const CHECK_BOUND: Duration = Duration::from_millis(300);
const RELEASE_WINDOW: Duration = Duration::from_secs(120);

pub enum BudgetReply {
    Answer(Box<Verdict>),
    /// A successful catalog read found no provider at all, even stopped.
    Removed,
    Unavailable,
}

impl BudgetReply {
    pub fn answer(verdict: Verdict) -> Self {
        Self::Answer(Box::new(verdict))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Question {
    Dispatch,
    Paused,
    Release,
}

#[async_trait::async_trait]
pub trait BudgetOwner: Send + Sync {
    /// Only confirmed plan coverage exempts a sign-in. A provider or login method alone
    /// cannot tell us whether the account selected for this step is covered.
    fn needs_check(&self, selection: &AuthSelection) -> bool;
    /// [`CHECK_BOUND`], unless a test's owner has to answer on a loaded machine too.
    fn bound(&self) -> Duration {
        CHECK_BOUND
    }
    /// Only a complete roster without a spending service proves that no limit applies.
    async fn removed(&self) -> bool {
        false
    }
    fn rates(&self, catalog_provider: &str, model: &str) -> Option<CostSchedule>;
    /// Rates for one standard step, including any separately quoted reasoning
    /// at this prompt size. A flat schedule needs no additional lookup.
    fn step_rates(&self, provider: &str, model: &str, _context: u64) -> Option<CostSchedule> {
        self.rates(provider, model)
    }
    /// What a render at a nonstandard service level is reserved at: the level's own rates with
    /// the context prices resolved, or the Standard schedule for a level that costs less.
    /// `None` when the catalog no longer prices the level as this render sends it, and then a
    /// metered step cannot dispatch.
    fn accelerated_rates(
        &self,
        _catalog_provider: &str,
        _model: &str,
        _applied_render: &serde_json::Value,
        _context: u64,
    ) -> Option<CostSchedule> {
        None
    }
    async fn verdict(
        &self,
        session: &BindIdentity,
        scope: Option<&SessionScope>,
        request: VerdictRequest,
        question: Question,
        deadline: Instant,
    ) -> BudgetReply;
    /// A batch has no session. Its caller supplies the agent and project from the daemon's route.
    async fn batch_verdict(&self, _request: VerdictRequest, _deadline: Instant) -> BudgetReply {
        BudgetReply::Unavailable
    }
    async fn batch_unpriced_verdict(
        &self,
        _request: UnpricedVerdictRequest,
        _deadline: Instant,
    ) -> Option<BudgetReply> {
        None
    }
    /// Asks for a request whose price nobody knows, optionally added to an existing hold.
    /// `None` means that the owner doesn't declare that it takes such a question, and then
    /// nothing was asked.
    async fn unpriced_verdict(
        &self,
        _session: &BindIdentity,
        _scope: Option<&SessionScope>,
        _request: UnpricedVerdictRequest,
        _question: Question,
        _deadline: Instant,
    ) -> Option<BudgetReply> {
        None
    }
    fn verdict_timed_out(&self) {}
    /// True for any acknowledged release, including a hold already gone on the owner.
    async fn release(&self, run_id: &str, hold_id: String) -> bool;
}

#[derive(Default)]
struct State {
    hold_id: Option<String>,
    checked_step: Option<u64>,
    held_request: Option<(u64, Quote)>,
    latest: Option<SpendLimitReached>,
    // Keep the hold for cleanup, but look it up again before authorizing a new step.
    reopen: bool,
    last_checked: Option<HoldLookup>,
}

pub struct RunBudget {
    owner: Arc<dyn BudgetOwner>,
    session: BindIdentity,
    state: Mutex<State>,
    /// The id that the run's hold was placed under, once the run's start was read.
    hold_request_id: OnceLock<String>,
}

#[derive(Clone)]
pub(crate) struct Quote {
    pub request: VerdictRequest,
    // Keep the counts, not just the amount: on a spending pause we must check
    // that the catalog can still price this step, without rendering it again.
    pub reprice_usage: Option<Usage>,
    /// The catalog doesn't know the price, so the step's question goes out without an estimate
    /// if the owner takes one. Once the step was asked about, this says how: a repeat must have
    /// or lack the estimate exactly as the first question did, whatever the catalog says by then.
    pub unpriced: bool,
}

/// The longest request id the budget contract allows, in bytes.
const MAX_REQUEST_ID_BYTES: usize = 128;

/// The id of the question about step `step` with an estimate.
fn priced_step_id(run_id: &str, step: u64) -> String {
    format!("{run_id}:step-{step}")
}

/// The id of the question about step `step` without an estimate. It's an id of its own, so an id
/// always stands for the same form of question: the owner refuses a repeat that adds an estimate,
/// and a pause recorded under either id says how to ask again after a restart. `None` when the id
/// would be longer than the contract allows; such a step is asked about with an estimate of 0.
fn unpriced_step_id(run_id: &str, step: u64) -> Option<String> {
    let id = format!("{}:unpriced", priced_step_id(run_id, step));
    (id.len() <= MAX_REQUEST_ID_BYTES).then_some(id)
}

/// Whether the question `request_id` about step `step` had no estimate. `None` when it isn't a
/// question about that step.
pub(crate) fn asked_unpriced(run_id: &str, step: u64, request_id: &str) -> Option<bool> {
    if request_id == priced_step_id(run_id, step) {
        Some(false)
    } else if unpriced_step_id(run_id, step).as_deref() == Some(request_id) {
        Some(true)
    } else {
        None
    }
}

/// A recorded sign-in for looking up the run's hold after a restart.
pub struct ReleaseAccount {
    pub scope: Option<SessionScope>,
    pub selection: AuthSelection,
}

#[derive(Clone)]
struct HoldLookup {
    scope: Option<SessionScope>,
    request: VerdictRequest,
}

pub enum Recheck {
    Ready,
    Waiting,
    Refused(Box<SpendLimitPause>),
}

enum Authorization {
    Ready,
    Paused(Box<SpendLimitPause>),
    Removed,
    Unavailable,
}

impl RunBudget {
    pub fn new(owner: Arc<dyn BudgetOwner>, session: BindIdentity) -> Self {
        Self {
            owner,
            session,
            state: Mutex::new(State::default()),
            hold_request_id: OnceLock::new(),
        }
    }

    /// Notes the id that the run's hold was placed under, from the run's start. That is the run id,
    /// unless routing admitted the run under a second id: then routing placed the hold under that
    /// one, and a question under the run id would place another hold beside it, which nothing the
    /// run costs is matched with. A later move to another account changes nothing here, because the
    /// run keeps its hold.
    pub fn started_with(&self, start: &RunStart) {
        self.hold_request_id.get_or_init(|| {
            let selection = start.auth_selection.as_ref().and_then(|selection| {
                serde_json::from_value::<AuthSelection>(selection.clone())
                    .map_err(|error| {
                        tracing::warn!(target: "budget", run_id = %start.run_id, %error,
                            "could not read the account the run started with");
                    })
                    .ok()
            });
            broca_records::admission_id::hold_id_besides_run_id(selection.as_ref(), &start.run_id)
                .unwrap_or(&start.run_id)
                .to_owned()
        });
    }

    /// The id of the question that opens the run's hold or finds it again.
    fn hold_request_id<'a>(&'a self, run_id: &'a str) -> &'a str {
        self.hold_request_id.get().map_or(run_id, String::as_str)
    }

    pub fn learn_hold(&self, hold_id: String) {
        let mut state = self.state.lock().unwrap();
        state.hold_id = Some(hold_id);
        state.reopen = false;
    }

    pub fn latest(&self) -> Option<SpendLimitReached> {
        self.state.lock().unwrap().latest.clone()
    }

    pub fn set_latest(&self, latest: SpendLimitReached) {
        self.state.lock().unwrap().latest = Some(latest);
    }

    pub fn has_hold(&self) -> bool {
        self.state.lock().unwrap().hold_id.is_some()
    }

    /// Read the run only when neither its hold nor a checked sign-in is still in memory.
    /// An error reading the run is retryable; `Ok(None)` means no lookup is needed.
    pub async fn release<F, Read>(self: &Arc<Self>, run_id: &str, account: F)
    where
        F: Fn() -> Read + Send + Sync + 'static,
        Read: Future<Output = Result<Option<ReleaseAccount>, String>> + Send + 'static,
    {
        let deadline = Instant::now() + RELEASE_WINDOW;
        if self.try_cleanup(run_id, &account, deadline).await {
            return;
        }
        let budget = self.clone();
        let run_id = run_id.to_owned();
        // The end is already durable. A crash before release succeeds can lose this in-memory
        // retry; the owner's expiry then counts the unspent remainder of the hold.
        tokio::spawn(async move {
            let mut delay = Duration::from_secs(1);
            loop {
                let retry_at = Instant::now() + delay;
                if retry_at >= deadline {
                    break;
                }
                tokio::time::sleep_until(retry_at).await;
                if Instant::now() >= deadline
                    || budget.try_cleanup(&run_id, &account, deadline).await
                {
                    break;
                }
                delay = (delay * 2).min(Duration::from_secs(30));
            }
        });
    }

    async fn try_cleanup<F, Read>(&self, run_id: &str, account: &F, deadline: Instant) -> bool
    where
        F: Fn() -> Read,
        Read: Future<Output = Result<Option<ReleaseAccount>, String>>,
    {
        let (hold, lookup) = {
            let state = self.state.lock().unwrap();
            (state.hold_id.clone(), state.last_checked.clone())
        };
        let hold_id = if let Some(hold) = hold {
            hold
        } else {
            let lookup = match lookup {
                Some(lookup) => lookup,
                None => match tokio::time::timeout_at(
                    deadline.min(Instant::now() + self.owner.bound()),
                    account(),
                )
                .await
                {
                    Ok(Ok(Some(account))) => {
                        let lookup = HoldLookup {
                            scope: account.scope,
                            request: request(self.hold_request_id(run_id), &account.selection, 0),
                        };
                        self.state.lock().unwrap().last_checked = Some(lookup.clone());
                        lookup
                    }
                    Ok(Ok(None)) => return true,
                    Ok(Err(error)) => {
                        tracing::warn!(target: "budget.release", %run_id, %error, "could not read the finished run's sign-ins");
                        return false;
                    }
                    Err(_) => {
                        tracing::warn!(target: "budget.release", %run_id, "reading the finished run's sign-ins exceeded its bound");
                        return false;
                    }
                },
            };
            match self
                .ask(
                    lookup.scope.as_ref(),
                    lookup.request,
                    Question::Release,
                    deadline.min(Instant::now() + self.owner.bound()),
                )
                .await
            {
                BudgetReply::Answer(verdict) => match *verdict {
                    Verdict::Allow {
                        hold_id: Some(hold),
                        ..
                    } => {
                        self.learn_hold(hold.clone());
                        hold
                    }
                    Verdict::Allow { .. } => return true,
                    _ => {
                        tracing::warn!(target: "budget.release", %run_id, "budget owner refused or carded a zero-estimate hold lookup during release");
                        return false;
                    }
                },
                BudgetReply::Removed | BudgetReply::Unavailable => return false,
            }
        };
        self.try_release(run_id, &hold_id, deadline).await
    }

    async fn try_release(&self, run_id: &str, hold_id: &str, deadline: Instant) -> bool {
        let attempt_bound = deadline.min(Instant::now() + self.owner.bound());
        match tokio::time::timeout_at(
            attempt_bound,
            self.owner.release(run_id, hold_id.to_owned()),
        )
        .await
        {
            Ok(true) => {}
            Ok(false) => return false,
            Err(_) => {
                tracing::warn!(target: "budget.release", %run_id, "budget release did not answer within its bound");
                return false;
            }
        }
        let mut state = self.state.lock().unwrap();
        if state.hold_id.as_deref() == Some(hold_id) {
            state.hold_id = None;
        }
        true
    }

    pub fn needs_check(&self, selection: &AuthSelection) -> bool {
        self.owner.needs_check(selection)
    }

    /// An accelerated price can be missing on a plan route. If there is no spending
    /// service at all, this estimate is not needed. Never assume that on a timeout.
    pub(crate) async fn owner_removed(&self) -> bool {
        tokio::time::timeout(self.owner.bound(), self.owner.removed())
            .await
            .unwrap_or(false)
    }

    /// A hold lookup is recorded for cleanup even when nobody answered. Only
    /// a completed check means this process got past the saved pause. A later
    /// step can have its own outstanding refusal in the same process.
    pub(crate) fn needs_pause_read(&self, step: u64) -> bool {
        let state = self.state.lock().unwrap();
        state.checked_step.is_none() || state.held_request.as_ref().is_some_and(|(n, _)| *n == step)
    }

    pub(crate) fn is_checked(&self, step: u64) -> bool {
        self.state.lock().unwrap().checked_step == Some(step)
    }

    pub(crate) fn rates(&self, provider: &str, model: &str) -> CostSchedule {
        self.owner.rates(provider, model).unwrap_or_default()
    }

    pub(crate) fn step_rates(&self, provider: &str, model: &str, context: u64) -> CostSchedule {
        self.owner
            .step_rates(provider, model, context)
            .unwrap_or_default()
    }

    pub(crate) fn accelerated_rates(
        &self,
        provider: &str,
        model: &str,
        applied_render: &serde_json::Value,
        context: u64,
    ) -> Option<CostSchedule> {
        self.owner
            .accelerated_rates(provider, model, applied_render, context)
    }

    fn checked(&self, step: u64) {
        let mut state = self.state.lock().unwrap();
        state.checked_step = Some(step);
        state.held_request = None;
        state.latest = None;
    }

    pub(crate) fn held_request(&self, step: u64) -> Option<Quote> {
        self.state
            .lock()
            .unwrap()
            .held_request
            .as_ref()
            .filter(|(held_step, _)| *held_step == step)
            .map(|(_, request)| request.clone())
    }

    async fn ask(
        &self,
        scope: Option<&SessionScope>,
        request: VerdictRequest,
        question: Question,
        deadline: Instant,
    ) -> BudgetReply {
        let ask = self
            .owner
            .verdict(&self.session, scope, request, question, deadline);
        self.within(deadline, ask)
            .await
            .unwrap_or(BudgetReply::Unavailable)
    }

    /// The question's answer, or `None` once `deadline` has passed.
    async fn within<T>(&self, deadline: Instant, ask: impl Future<Output = T>) -> Option<T> {
        if Instant::now() < deadline {
            if let Ok(answer) = tokio::time::timeout_at(deadline, ask).await {
                return Some(answer);
            }
        }
        self.owner.verdict_timed_out();
        None
    }

    /// Asks about a step on the run's hold: without an estimate when the price is unknown and the
    /// owner takes such a question, else with one. `quote` then holds the question as asked.
    async fn ask_step(
        &self,
        scope: Option<&SessionScope>,
        (run_id, step): (&str, u64),
        quote: &mut Quote,
        question: Question,
        deadline: Instant,
    ) -> BudgetReply {
        if let Some(id) = unpriced_step_id(run_id, step).filter(|_| quote.unpriced) {
            let request = without_estimate(&id, &quote.request);
            let ask =
                self.owner
                    .unpriced_verdict(&self.session, scope, request, question, deadline);
            match self.within(deadline, ask).await {
                // A step previously asked without an estimate must not become a
                // different, zero-priced question after an owner downgrade.
                Some(None) if quote.request.request_id == id => return BudgetReply::Unavailable,
                // The owner takes no such question on this first attempt.
                Some(None) => {}
                asked => {
                    quote.request.request_id = id;
                    return asked.flatten().unwrap_or(BudgetReply::Unavailable);
                }
            }
        }
        quote.unpriced = false;
        quote.request.request_id = priced_step_id(run_id, step);
        self.ask(scope, quote.request.clone(), question, deadline)
            .await
    }

    pub(crate) async fn check(
        &self,
        scope: Option<&SessionScope>,
        run_id: &str,
        selection: &AuthSelection,
        step: u64,
        cost: StepCost,
        reprice_usage: Option<Usage>,
    ) -> Option<Box<SpendLimitPause>> {
        let request = request(run_id, selection, cost.nanos);
        self.remember_lookup(run_id, scope, &request);
        match self
            .authorize(
                scope,
                run_id,
                step,
                Quote {
                    request,
                    reprice_usage,
                    unpriced: cost.unpriced,
                },
                Question::Dispatch,
            )
            .await
        {
            Authorization::Paused(pause) => Some(pause),
            _ => {
                // If a run crashes after a refusal or card but before its pause is durable,
                // replay asks again. An owner outage at replay still allows that dispatch.
                self.checked(step);
                None
            }
        }
    }

    fn remember_lookup(
        &self,
        run_id: &str,
        scope: Option<&SessionScope>,
        request: &VerdictRequest,
    ) {
        let mut open = request.clone();
        open.request_id = self.hold_request_id(run_id).to_owned();
        open.hold_id = None;
        open.est_cost_nanos = 0;
        self.state.lock().unwrap().last_checked = Some(HoldLookup {
            scope: scope.cloned(),
            request: open,
        });
    }

    async fn authorize(
        &self,
        scope: Option<&SessionScope>,
        run_id: &str,
        step: u64,
        mut quote: Quote,
        question: Question,
    ) -> Authorization {
        let deadline = Instant::now() + self.owner.bound();
        let hold_id = match self.usable_hold() {
            Some(hold) => hold,
            None => {
                let mut open = quote.request.clone();
                open.request_id = self.hold_request_id(run_id).to_owned();
                open.hold_id = None;
                open.est_cost_nanos = 0;
                match self.ask(scope, open, question, deadline).await {
                    BudgetReply::Answer(verdict) => match *verdict {
                        Verdict::Allow {
                            hold_id: Some(hold),
                            ..
                        } => {
                            self.learn_hold(hold.clone());
                            hold
                        }
                        Verdict::Allow { .. } => return Authorization::Ready,
                        verdict => {
                            tracing::warn!(target: "budget", %run_id, "budget owner refused or carded a zero-estimate hold lookup");
                            quote.request.request_id = self.hold_request_id(run_id).to_owned();
                            return self.park(step, quote, verdict);
                        }
                    },
                    other => return self.unanswered(other),
                }
            }
        };
        quote.request.hold_id = Some(hold_id);
        match self
            .ask_step(scope, (run_id, step), &mut quote, question, deadline)
            .await
        {
            BudgetReply::Answer(verdict) => match *verdict {
                Verdict::Allow { hold_id, .. } => {
                    if let Some(hold) = hold_id {
                        self.learn_hold(hold);
                    } else {
                        self.state.lock().unwrap().reopen = true;
                    }
                    Authorization::Ready
                }
                verdict => self.park(step, quote, verdict),
            },
            BudgetReply::Unavailable if question == Question::Paused => {
                // The lookup may have been refused before the step had a
                // price. The extension that just went unanswered now fixes
                // the form of its retry, not that earlier lookup quote.
                self.state.lock().unwrap().held_request = Some((step, quote));
                Authorization::Unavailable
            }
            other => self.unanswered(other),
        }
    }

    /// The run's hold, unless it must be looked up again before more is added to it.
    fn usable_hold(&self) -> Option<String> {
        let state = self.state.lock().unwrap();
        state.hold_id.clone().filter(|_| !state.reopen)
    }

    /// Reserves the `nth` send of a refused step to a refusal fallback, on the run's hold.
    /// `false` means a spending limit has no room for it. No card is asked for: the fallback is
    /// optional, so nobody would be waiting on the person's answer.
    pub(crate) async fn reserve_fallback(
        &self,
        scope: Option<&SessionScope>,
        run_id: &str,
        step: u64,
        nth: u32,
        selection: &AuthSelection,
        estimate: u64,
    ) -> bool {
        let deadline = Instant::now() + self.owner.bound();
        let ask =
            |id: String, estimate| request(&id, selection, estimate).with_card(CardPolicy::Never);
        let hold_id = match self.usable_hold() {
            Some(hold) => hold,
            None => {
                let open = ask(self.hold_request_id(run_id).to_owned(), 0);
                match self.ask(scope, open, Question::Dispatch, deadline).await {
                    BudgetReply::Answer(verdict) => match *verdict {
                        Verdict::Allow {
                            hold_id: Some(hold),
                            ..
                        } => {
                            self.learn_hold(hold.clone());
                            hold
                        }
                        // No limit applies.
                        Verdict::Allow { .. } => return true,
                        _ => return false,
                    },
                    // As for any other send, a spending service that doesn't answer holds
                    // nothing back.
                    BudgetReply::Removed | BudgetReply::Unavailable => return true,
                }
            }
        };
        let extend = ask(
            format!("{}:fallback-{nth}", priced_step_id(run_id, step)),
            estimate,
        )
        .with_hold_id(hold_id);
        match self.ask(scope, extend, Question::Dispatch, deadline).await {
            BudgetReply::Answer(verdict) => match *verdict {
                Verdict::Allow { hold_id, .. } => {
                    match hold_id {
                        Some(hold) => self.learn_hold(hold),
                        None => self.state.lock().unwrap().reopen = true,
                    }
                    true
                }
                _ => false,
            },
            BudgetReply::Removed | BudgetReply::Unavailable => true,
        }
    }

    fn unanswered(&self, reply: BudgetReply) -> Authorization {
        // A missing extension reply does not invalidate its known hold. If there is a hold,
        // the next step can use its whole deadline for the extension, not a second lookup.
        if matches!(reply, BudgetReply::Removed) {
            Authorization::Removed
        } else {
            Authorization::Unavailable
        }
    }

    fn park(&self, step: u64, quote: Quote, verdict: Verdict) -> Authorization {
        let Some(detail) = detail(verdict) else {
            return Authorization::Unavailable;
        };
        let request_id = quote.request.request_id.clone();
        let mut state = self.state.lock().unwrap();
        state.held_request = Some((step, quote));
        state.latest = Some(detail.clone());
        Authorization::Paused(Box::new(SpendLimitPause {
            detail,
            request_id,
            question: SpendLimitQuestion::BudgetOwner,
        }))
    }

    pub(crate) async fn recheck(
        &self,
        scope: Option<&SessionScope>,
        run_id: &str,
        step: u64,
        quote: Quote,
    ) -> Recheck {
        self.remember_lookup(run_id, scope, &quote.request);
        match self
            .authorize(scope, run_id, step, quote, Question::Paused)
            .await
        {
            Authorization::Ready => {
                self.checked(step);
                Recheck::Ready
            }
            Authorization::Removed => self.resume_without_owner(run_id, step),
            Authorization::Paused(pause) => Recheck::Refused(pause),
            Authorization::Unavailable => Recheck::Waiting,
        }
    }

    fn resume_without_owner(&self, run_id: &str, step: u64) -> Recheck {
        tracing::warn!(target: "budget", %run_id, "budget owner was removed; resuming the spend-limited run");
        self.checked(step);
        Recheck::Ready
    }

    pub(crate) fn continuation_ready(&self, step: u64) {
        // The step was already authorized before the quota wall, and routing just granted
        // the account move. Continuing the same step does not extend its hold again.
        self.checked(step);
    }
}

pub(crate) fn request(id: &str, selection: &AuthSelection, estimate: u64) -> VerdictRequest {
    VerdictRequest::new(id, Kind::Model, estimate).with_credential_id(
        selection
            .resolved_credential_id
            .as_ref()
            .unwrap_or(&selection.credential_id),
    )
}

/// The question `priced` about a step, as `id` and without its estimate.
fn without_estimate(id: &str, priced: &VerdictRequest) -> UnpricedVerdictRequest {
    let mut request = UnpricedVerdictRequest::new(id, priced.kind);
    request.credential_id.clone_from(&priced.credential_id);
    request.hold_id.clone_from(&priced.hold_id);
    request
}

/// What a step is expected to cost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StepCost {
    pub nanos: u64,
    /// The catalog doesn't know the price, so `nanos` is 0 for want of one.
    pub unpriced: bool,
}

fn detail(verdict: Verdict) -> Option<SpendLimitReached> {
    match verdict {
        Verdict::Refuse { limit } => Some(SpendLimitReached::new(limit)),
        Verdict::Pending { limit, card_id } => {
            Some(SpendLimitReached::new(limit).with_card_id(card_id))
        }
        _ => None,
    }
}

mod reservation;
pub use reservation::Reservation;

/// The output tokens to expect for a first step or a side question. Routing can lower the
/// requested maximum. Only the provider knows whether the renderer actually sends that cap.
pub fn output_estimate<P: broca_core::Provider + ?Sized>(
    provider: &P,
    opts: &broca_protocol::CallOptions,
) -> u64 {
    let requested = opts.generation.max_output_tokens.unwrap_or(4096).min(4096);
    provider
        .output_limits()
        .map_or(requested, |limit| requested.min(u64::from(limit.max)))
}

/// The service level to price, also for runs recorded before the applied level was stored.
pub fn accelerated_tier(render: &serde_json::Value) -> Option<&str> {
    if let Some(level) = broca_protocol::frozen_applied_service_tier(render) {
        return (level != "standard").then_some(level);
    }
    if render.get("wire_mode").and_then(serde_json::Value::as_str) == Some("ultrafast") {
        return Some("ultrafast");
    }
    match broca_protocol::frozen_service_tier(render) {
        tier @ ("fast" | "ultrafast") => Some(tier),
        _ => None,
    }
}

/// Prices estimated usage in nanodollars, rounding up and respecting the budget wire maximum.
pub fn estimate(rates: &CostSchedule, usage: Usage) -> u64 {
    estimate_step(rates, usage).nanos
}

/// A first request may use a partial estimate. A repeat of a priced question
/// needs the complete price, computed from the same snapshot and context band.
#[derive(Clone, Copy)]
pub(crate) struct StepEstimate {
    pub nanos: u64,
    pub complete: bool,
}

pub(crate) fn estimate_step(rates: &CostSchedule, usage: Usage) -> StepEstimate {
    let input = usage.input_tokens.unwrap_or(0);
    let reads = usage.cached_input_tokens.unwrap_or(0);
    let writes = usage.cache_write_tokens.unwrap_or(0);
    let tier = rates
        .tiers
        .iter()
        .rev()
        .find(|tier| input.saturating_add(reads).saturating_add(writes) >= tier.min_context);
    let output = usage.output_tokens.unwrap_or(0);
    let split = usage.reasoning_tokens.unwrap_or(0);
    let reasoning = if rates.reasoning.is_some() {
        split.min(output)
    } else {
        0
    };
    let input_rate = tier.map_or(rates.input, |tier| tier.input);
    let output_rate = tier.map_or(rates.output, |tier| tier.output);
    let write_rate = tier.map_or(rates.cache_write, |tier| tier.cache_write);
    // The one-hour writes are part of all writes. A caller can pass the writes of another request
    // than the one-hour writes came from, so they never count for more than all of them.
    let hour = usage.cache_write_1h_tokens.unwrap_or(0).min(writes);
    let hour_rate = input_rate.map_or(write_rate, |rate| Some(rate * ONE_HOUR_WRITE_PER_INPUT));
    let usable = |rate: &f64| rate.is_finite() && *rate >= 0.0;
    // Keep the inclusive output estimate on a first request without a split
    // price. That estimate is not proof the catalog still prices a repeat.
    let mut complete = input_rate.filter(usable).is_some()
        && output_rate.filter(usable).is_some()
        && split == reasoning;
    let cost = [
        (input, input_rate),
        (reads, tier.map_or(rates.cache_read, |tier| tier.cache_read)),
        (writes - hour, write_rate),
        (hour, hour_rate),
        (output - reasoning, output_rate),
        (reasoning, rates.reasoning),
    ]
    .into_iter()
    .map(|(tokens, rate)| match rate.filter(usable) {
        Some(rate) => tokens as f64 * rate * 1_000.0,
        None => {
            if tokens != 0 {
                complete = false;
            }
            0.0
        }
    })
    .sum::<f64>();
    // The catalog prices a million tokens in dollars; the wire carries integer nanodollars.
    StepEstimate {
        nanos: (cost.ceil() as u64).min(MAX_NANOS),
        complete,
    }
}

#[cfg(test)]
#[path = "spend_limit_audit_tests.rs"]
mod audit;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spend_limit_budget_reply_stays_pointer_sized_plus_tag() {
        assert!(std::mem::size_of::<BudgetReply>() <= 2 * std::mem::size_of::<usize>());
    }

    #[derive(Default)]
    struct Owner {
        requests: Mutex<Vec<VerdictRequest>>,
        reservations: Mutex<std::collections::BTreeMap<String, u64>>,
    }

    #[async_trait::async_trait]
    impl BudgetOwner for Owner {
        fn needs_check(&self, _: &AuthSelection) -> bool {
            true
        }
        fn rates(&self, _: &str, _: &str) -> Option<CostSchedule> {
            None
        }
        async fn verdict(
            &self,
            _: &BindIdentity,
            _: Option<&SessionScope>,
            request: VerdictRequest,
            _: Question,
            _: Instant,
        ) -> BudgetReply {
            self.reservations
                .lock()
                .unwrap()
                .entry(request.request_id.clone())
                .or_insert(request.est_cost_nanos);
            self.requests.lock().unwrap().push(request);
            BudgetReply::answer(Verdict::allow_with_hold("run-hold", 60_000))
        }
        async fn release(&self, _: &str, _: String) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn spend_limit_step_extension_id_survives_loss_of_the_checked_step() {
        let selection = serde_json::from_value(
            serde_json::json!({"credential_id": "example-key", "auth_method": "apikey"}),
        )
        .unwrap();
        let owner = Arc::new(Owner::default());
        let session = BindIdentity::new("/example", "budget", "session");
        let run = RunBudget::new(owner.clone(), session.clone());
        let run_id = "example-run";
        assert!(run
            .check(
                None,
                run_id,
                &selection,
                1,
                StepCost {
                    nanos: 21,
                    unpriced: false
                },
                None
            )
            .await
            .is_none());
        assert!(run
            .check(
                None,
                run_id,
                &selection,
                2,
                StepCost {
                    nanos: 34,
                    unpriced: false
                },
                None
            )
            .await
            .is_none());
        // The check answered, but the sending process loses all its memory before dispatch.
        drop(run);
        let resumed = RunBudget::new(owner.clone(), session);
        assert!(resumed
            .check(
                None,
                run_id,
                &selection,
                2,
                StepCost {
                    nanos: 34,
                    unpriced: false
                },
                None
            )
            .await
            .is_none());
        let requests = owner.requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .map(|request| request.request_id.as_str())
                .collect::<Vec<_>>(),
            [
                run_id,
                "example-run:step-1",
                "example-run:step-2",
                run_id,
                "example-run:step-2"
            ]
        );
        assert_eq!(requests[0].est_cost_nanos, 0);
        assert_eq!(requests[3].est_cost_nanos, 0);
        assert_eq!(requests[2], requests[4]);
        assert_eq!(requests[4].hold_id.as_deref(), Some("run-hold"));
        assert_eq!(owner.reservations.lock().unwrap().values().sum::<u64>(), 55);
        assert!(resumed.is_checked(2));
        assert!(!resumed.is_checked(3));
    }
}
