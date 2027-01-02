//! Model-step reservations are held in memory across executor jobs, never in the log.

use std::convert::Infallible;
use std::future::Future;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use broca_protocol::spend_budget::{
    CardPolicy, Kind, SpendLimitReached, UnpricedVerdictRequest, Verdict, VerdictRequest, MAX_NANOS,
};
use broca_protocol::{BindIdentity, SessionScope, Usage};
use broca_provider::spec::{CostSchedule, ONE_HOUR_WRITE_PER_INPUT};
use broca_records::record::AuthSelection;
use broca_session_store::head::SessionTriple;
use broca_session_store::record::{RunStart, SpendLimitPause, SpendLimitQuestion};

use crate::payer_confirmation::{ConfirmationRefusal, PayerConfirmation, PayerPermit};

use authorization::{Fallback, Ordinary};
use paused::Paused;
#[cfg(test)]
pub(crate) mod approval_test_owner;
mod exact;
mod extra;
mod first_step;
mod key_search;
mod paid_move;
mod repeat;
mod run_names;
mod wait;
pub(crate) use exact::step_question_params;
pub use exact::{ExactPayer, SpendCheckOwner, SpendCheckReply, SpendCheckStamp, TrackerDamage};
pub use extra::{check_call, CallQuestion, CallSpendContext, LateCallHolds, SpendUnavailable};
pub use first_step::FirstStepGrant;
pub use repeat::{RepeatedDecline, RepeatedHold, StepRepeat, WaitingStepQuestion};
pub use wait::{check_deadline, spending_unsettled_error, CheckWait};

/// How long a spending check may take, including hold recovery and extension. On an outage, an
/// ordinary run may dispatch unchecked, but a marked placement needs an answer about the send.
pub const CHECK_BOUND: Duration = Duration::from_millis(300);
const RELEASE_WINDOW: Duration = Duration::from_secs(120);

pub use broca_protocol::stored_spend_limit_detail;

pub enum BudgetReply {
    Answer(Box<Verdict>),
    /// A successful catalog read found no provider at all, even stopped.
    Removed,
    Unavailable,
}

/// Whether any model request under the reservation may have reached the transport.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ModelDispatch {
    #[default]
    Unknown,
    NothingSent,
    Sent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReleaseMode {
    Ordinary,
    EndedRun,
    /// Stop retrying once the release itself has been handed off, even without a reply. It names
    /// the run to the owner only when that run has `ended`.
    LinkedRun {
        ended: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HoldRelease<'a> {
    pub run_id: &'a str,
    pub hold_id: &'a str,
    pub issuer: Option<&'a str>,
    pub mode: ReleaseMode,
    pub dispatch: ModelDispatch,
}

impl<'a> HoldRelease<'a> {
    pub fn ordinary(run_id: &'a str, hold_id: &'a str) -> Self {
        Self {
            run_id,
            hold_id,
            issuer: None,
            mode: ReleaseMode::Ordinary,
            dispatch: ModelDispatch::Unknown,
        }
    }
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

pub enum RecheckRequest {
    Priced(VerdictRequest),
    Unpriced(UnpricedVerdictRequest),
}

/// Stop may arrive before the client has sent the question, or while only its reply is
/// outstanding. The session actor returns its known hold when the turn ends. Only a
/// different hold from an outstanding reply needs separate cleanup.
#[derive(Clone, Copy)]
pub struct RecheckGuard<'a> {
    pub cancel: &'a tokio_util::sync::CancellationToken,
    pub known_hold: Option<&'a str>,
    /// An unanswered check needs a catalog that confirms the Tracker was removed. Its declaration
    /// can be missing while it is still starting.
    pub confirm_removal: bool,
    pub dispatch: ModelDispatch,
}

/// A checked candidate is never used for cleanup of an existing hold.
#[derive(Clone, Copy)]
pub enum CheckedQuestion<'a> {
    Dispatch,
    Paused,
    LinkedDispatch(Handoff<'a>),
    LinkedFallback(&'a (dyn Fn(&str) + Send + Sync)),
}

type Handoff<'a> = &'a (dyn Fn(&str, bool) + Send + Sync);

impl CheckedQuestion<'_> {
    /// Record the actual ID and whether the question was unpriced, at the first transport poll.
    pub fn handed_off(self, request_id: &str, unpriced: bool) {
        if let Self::LinkedDispatch(record) = self {
            record(request_id, unpriced);
        }
    }

    pub fn note_issuer(self, issuer: &str) {
        if let Self::LinkedFallback(record) = self {
            record(issuer);
        }
    }
}

impl From<CheckedQuestion<'_>> for Question {
    fn from(question: CheckedQuestion<'_>) -> Self {
        match question {
            CheckedQuestion::Dispatch
            | CheckedQuestion::LinkedDispatch(_)
            | CheckedQuestion::LinkedFallback(_) => Self::Dispatch,
            CheckedQuestion::Paused => Self::Paused,
        }
    }
}

/// No question was submitted. These refusals must not enter budget owner outage handling.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckedNonpayment {
    Unsupported,
    WrongSession,
    NoConfirmation,
    Expired,
    Confirmation(ConfirmationRefusal),
    Encoding,
    RequestIdTooLong,
}

/// The same single-use payer candidate, narrowed to the priced form. There is no way to turn
/// it back into a candidate for an unpriced question.
pub struct PricedPermit(PayerPermit);

impl PricedPermit {
    pub fn candidate(&self) -> &PayerPermit {
        &self.0
    }
}

impl From<PayerPermit> for PricedPermit {
    fn from(permit: PayerPermit) -> Self {
        Self(permit)
    }
}

pub enum CheckedUnpricedReply {
    Reply(BudgetReply),
    /// The owner did not declare support for the unpriced form of this question. Nothing was sent.
    NeedsPriced(PricedPermit),
}

#[async_trait::async_trait]
pub trait BudgetOwner: Send + Sync {
    /// Ask about the session's own scope. An adapter that cannot verify a payer supplies no
    /// observation; the linked paths must not substitute a cached account or ordinary verdict.
    async fn observe_payer(
        &self,
        _scope: &SessionScope,
        _deadline: Instant,
    ) -> Option<broca_core::payer_observation::PayerObservation> {
        None
    }

    /// Only the opted-in turn driver uses durable questions. Other consumers retain their own
    /// policy for a missing verdict.
    fn writes_spend_checks(&self) -> bool {
        false
    }
    fn spend_roster_changes(&self) -> Option<tokio::sync::watch::Receiver<()>> {
        None
    }
    async fn spend_check_owner(&self) -> Option<SpendCheckOwner> {
        None
    }
    async fn spend_check_stamp(
        &self,
        _session: &BindIdentity,
        _scope: Option<&SessionScope>,
        _deadline: Instant,
    ) -> SpendCheckStamp {
        SpendCheckStamp::default()
    }
    async fn exact_step_verdict(
        &self,
        _owner: &SpendCheckOwner,
        _params: serde_json::Value,
        _guard: RecheckGuard<'_>,
        _deadline: Instant,
        payer: Option<ExactPayer<'_>>,
    ) -> SpendCheckReply {
        if payer.is_some() {
            SpendCheckReply::PayerRefused(broca_core::payer_observation::PayerFailure::Pending)
        } else {
            SpendCheckReply::Unanswered
        }
    }
    /// Ask an immutable non-turn question. An implementation that can receive an outstanding
    /// reply after the attempt times out uses `late` before releasing its hold.
    async fn exact_call_verdict(
        &self,
        owner: &SpendCheckOwner,
        params: serde_json::Value,
        unpriced: bool,
        cancel: &CancellationToken,
        deadline: Instant,
        _late: LateCallHolds,
    ) -> SpendCheckReply {
        if unpriced && !owner.accepts_unpriced {
            return SpendCheckReply::Unanswered;
        }
        self.exact_step_verdict(
            owner,
            params,
            RecheckGuard {
                cancel,
                known_hold: None,
                confirm_removal: true,
                dispatch: ModelDispatch::NothingSent,
            },
            deadline,
            None,
        )
        .await
    }
    fn call_verdict_missing(&self) {}
    /// An unanswered spending question is not permission if a limit may still apply.
    fn must_wait_for_verdict(&self) -> bool {
        false
    }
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
    async fn confirmed_removed(&self) -> bool {
        self.removed().await
    }
    fn rates(&self, catalog_provider: &str, model: &str) -> Option<CostSchedule>;

    fn credit_price(&self, _request: crate::paid_extras::CreditRequest<'_>) -> Option<u64> {
        None
    }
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
    /// Only a live direct spending pause can ask again. None means the unpriced form was
    /// unsupported, not that an answer was lost or the run was stopped.
    async fn recheck_verdict(
        &self,
        session: &BindIdentity,
        scope: Option<&SessionScope>,
        request: RecheckRequest,
        guard: RecheckGuard<'_>,
        deadline: Instant,
    ) -> Option<BudgetReply> {
        if guard.cancel.is_cancelled() {
            return Some(BudgetReply::Unavailable);
        }
        match request {
            RecheckRequest::Priced(request) => Some(
                self.verdict(session, scope, request, Question::Paused, deadline)
                    .await,
            ),
            RecheckRequest::Unpriced(request) => {
                self.unpriced_verdict(session, scope, request, Question::Paused, deadline)
                    .await
            }
        }
    }
    /// Ask one priced question, including a zero-estimate hold lookup. Implementations must not
    /// use the ordinary question as a fallback for an unsupported checked operation.
    async fn checked_verdict(
        &self,
        _permit: PricedPermit,
        _confirmation: &dyn PayerConfirmation,
        _request: VerdictRequest,
        _question: CheckedQuestion<'_>,
        _deadline: Instant,
    ) -> Result<BudgetReply, CheckedNonpayment> {
        Err(CheckedNonpayment::Unsupported)
    }
    async fn checked_unpriced_verdict(
        &self,
        _permit: PayerPermit,
        _confirmation: &dyn PayerConfirmation,
        _request: UnpricedVerdictRequest,
        _question: CheckedQuestion<'_>,
        _deadline: Instant,
    ) -> Result<CheckedUnpricedReply, CheckedNonpayment> {
        Err(CheckedNonpayment::Unsupported)
    }
    /// Look up a lost hold id at the end of a run. `None` means the owner cannot do this
    /// without disturbing a pending approval. The hold must then expire on its own.
    async fn lookup_for_release(
        &self,
        session: &BindIdentity,
        scope: Option<&SessionScope>,
        request: VerdictRequest,
        deadline: Instant,
    ) -> Option<BudgetReply> {
        Some(
            self.verdict(session, scope, request, Question::Release, deadline)
                .await,
        )
    }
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
    /// True only when the original service answered the withdrawal for this question.
    async fn withdraw(&self, _issuer: &str, _request_id: &str) -> bool {
        false
    }
    /// True for an acknowledged release, or for a linked release that was handed off.
    async fn release(&self, release: HoldRelease<'_>) -> bool;

    /// Return a hold that no provider could have used, to its original issuer only.
    async fn release_unused_at(&self, run_id: &str, hold_id: &str, issuer: &str) -> bool {
        self.release(HoldRelease {
            issuer: Some(issuer),
            dispatch: ModelDispatch::NothingSent,
            ..HoldRelease::ordinary(run_id, hold_id)
        })
        .await
    }
}

#[derive(Default)]
struct State {
    hold_id: Option<String>,
    hold_issuer: Option<String>,
    replacement_placement: Option<String>,
    settled_key_replacements: std::collections::BTreeSet<String>,
    key_search_refusal: Option<(
        Box<broca_session_store::record::StepSpendQuestion>,
        broca_protocol::json::Json,
    )>,
    hold_expires_at_ms: Option<u64>,
    first_step: Option<(String, FirstStepGrant)>,
    named_target: run_names::Targets,
    ended: bool,
    dispatch: ModelDispatch,
    exact_step: bool,
    exact_owner: Option<SpendCheckOwner>,
    exact_limit_question: Option<Box<broca_session_store::record::StepSpendQuestion>>,
    repeated_decline: Option<(u64, RepeatedDecline)>,
    checked_step: Option<u64>,
    held_request: Option<HeldRequest>,
    latest: Option<SpendLimitReached>,
    // Keep the hold for cleanup, but look it up again before authorizing a new step.
    reopen: bool,
    disputed: bool,
    last_checked: Option<HoldLookup>,
}

pub struct RunBudget {
    payer_fence: Option<crate::payer_fence::PayerFence>,
    payer_clock: Option<broca_core::Clock>,
    owner: Arc<dyn BudgetOwner>,
    session: BindIdentity,
    state: Mutex<State>,
    /// The id that the run's hold was placed under, once the run's start was read.
    placement: OnceLock<HoldPlacement>,
}

#[derive(Debug)]
enum HoldPlacement {
    Legacy(String),
    Marked(String),
    Unusable,
}

/// A single step question. On a budget reply, `request.request_id` and `unpriced` say which form
/// was selected, so a pause can be recorded under the same ID.
pub struct CheckedStep<'a> {
    pub run_id: &'a str,
    pub step: u64,
    pub request: VerdictRequest,
    pub unpriced: bool,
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

#[derive(Clone)]
struct HeldRequest {
    step: u64,
    quote: Quote,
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
    let id = full_unpriced_step_id(run_id, step);
    (id.len() <= MAX_REQUEST_ID_BYTES).then_some(id)
}

fn full_unpriced_step_id(run_id: &str, step: u64) -> String {
    format!("{}:unpriced", priced_step_id(run_id, step))
}

/// Whether the question `request_id` about step `step` had no estimate. `None` when it isn't a
/// question about that step.
pub fn asked_unpriced(run_id: &str, step: u64, request_id: &str) -> Option<bool> {
    step_form(run_id, step, request_id)
        .filter(|&unpriced| !unpriced || request_id.len() <= MAX_REQUEST_ID_BYTES)
}

fn step_form(run_id: &str, step: u64, request_id: &str) -> Option<bool> {
    if request_id == priced_step_id(run_id, step) {
        Some(false)
    } else if request_id == full_unpriced_step_id(run_id, step) {
        Some(true)
    } else {
        None
    }
}

fn require_id_length(id: &str) -> Result<(), CheckedNonpayment> {
    if id.len() > MAX_REQUEST_ID_BYTES {
        return Err(CheckedNonpayment::RequestIdTooLong);
    }
    Ok(())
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
    Declined(broca_protocol::SpendDeclined),
}

enum Authorization {
    Ready,
    Paused(Box<SpendLimitPause>),
    Declined(broca_protocol::SpendDeclined),
    Refused,
    Removed,
    Unavailable,
    HoldUnconfirmed,
}

#[derive(Debug)]
pub(crate) enum DispatchBlocked {
    Declined(broca_protocol::SpendDeclined),
    AwaitingVerdict,
    InvalidPlacement,
    HoldUnconfirmed,
    ExtensionUnconfirmed,
}

impl RunBudget {
    pub fn with_payer_fence(
        mut self,
        fence: Option<crate::payer_fence::PayerFence>,
        clock: Option<broca_core::Clock>,
    ) -> Self {
        self.payer_fence = fence;
        if self.payer_fence.is_some() {
            self.payer_clock = clock;
        }
        self
    }

    pub(crate) fn payer_clock(&self) -> Option<&broca_core::Clock> {
        self.payer_clock.as_ref()
    }

    fn payer_locked(&self) -> bool {
        self.payer_fence
            .as_ref()
            .is_some_and(|fence| fence.check().is_err())
    }
    pub(crate) fn payer_source(&self) -> BudgetPayerSource {
        BudgetPayerSource(self.owner.clone())
    }
    pub fn new(owner: Arc<dyn BudgetOwner>, session: BindIdentity) -> Self {
        Self {
            payer_fence: None,
            payer_clock: None,
            owner,
            session,
            state: Mutex::new(State::default()),
            placement: OnceLock::new(),
        }
    }

    pub fn mark_model_sent(&self) {
        self.state.lock().unwrap().dispatch = ModelDispatch::Sent;
    }

    pub(crate) fn model_dispatch(&self) -> ModelDispatch {
        self.state.lock().unwrap().dispatch
    }

    pub fn recover_model_dispatch(&self, dispatch: ModelDispatch) {
        let mut state = self.state.lock().unwrap();
        if state.dispatch == ModelDispatch::Unknown {
            state.dispatch = dispatch;
        }
    }

    /// Ask one priced question without changing the run's hold or approval state.
    pub async fn checked_verdict(
        &self,
        permit: PayerPermit,
        confirmation: Option<&dyn PayerConfirmation>,
        request: VerdictRequest,
        question: CheckedQuestion<'_>,
        deadline: Instant,
    ) -> Result<BudgetReply, CheckedNonpayment> {
        self.check_target(&permit)?;
        let confirmation = confirmation.ok_or(CheckedNonpayment::NoConfirmation)?;
        self.owner
            .checked_verdict(permit.into(), confirmation, request, question, deadline)
            .await
    }

    /// Ask one step question. Only an explicit lack of unpriced capability allows the same
    /// candidate to be used for the priced form. A hold lookup, if needed, is a separate question.
    pub async fn checked_step(
        &self,
        permit: PayerPermit,
        confirmation: Option<&dyn PayerConfirmation>,
        step: &mut CheckedStep<'_>,
        question: CheckedQuestion<'_>,
        deadline: Instant,
    ) -> Result<BudgetReply, CheckedNonpayment> {
        self.check_target(&permit)?;
        let confirmation = confirmation.ok_or(CheckedNonpayment::NoConfirmation)?;
        let priced = if step.unpriced {
            let id = unpriced_step_id(step.run_id, step.step)
                .ok_or(CheckedNonpayment::RequestIdTooLong)?;
            let mut request = without_estimate(&id, &step.request);
            request.card.clone_from(&step.request.card);
            match self
                .owner
                .checked_unpriced_verdict(permit, confirmation, request, question, deadline)
                .await?
            {
                CheckedUnpricedReply::Reply(reply) => {
                    step.request.request_id = id;
                    return Ok(reply);
                }
                CheckedUnpricedReply::NeedsPriced(permit) => permit,
            }
        } else {
            permit.into()
        };
        let id = priced_step_id(step.run_id, step.step);
        require_id_length(&id)?;
        let mut request = step.request.clone();
        request.request_id.clone_from(&id);
        let reply = self
            .owner
            .checked_verdict(priced, confirmation, request, question, deadline)
            .await?;
        step.request.request_id = id;
        step.unpriced = false;
        Ok(reply)
    }

    fn check_target(&self, permit: &PayerPermit) -> Result<(), CheckedNonpayment> {
        self.check_address(permit.triple())
    }

    pub(crate) fn check_address(&self, triple: &SessionTriple) -> Result<(), CheckedNonpayment> {
        // The stored project root uses Path::display formatting, matching the session address.
        let project_root = self.session.project_root.display().to_string();
        if triple.project_root != project_root
            || triple.harness != self.session.harness
            || triple.session != self.session.session
        {
            return Err(CheckedNonpayment::WrongSession);
        }
        Ok(())
    }

    /// Notes the id that the run's hold was placed under, from the run's start. That is the run id,
    /// unless the start records a second id for a routing grant or a saved routing pause. Asking
    /// under the run id instead could open a second hold. A later move to another account does not
    /// change the placement, because the run keeps its hold.
    pub fn started_with(&self, start: &RunStart) {
        self.placement.get_or_init(|| {
            match start.queued_placement_id() {
                Ok(Some(id)) => return HoldPlacement::Marked(id.to_owned()),
                Err(error) => {
                    tracing::warn!(target: "budget", run_id = %start.run_id, %error,
                        "could not read the run's saved spending placement");
                    return HoldPlacement::Unusable;
                }
                Ok(None) => {}
            }
            let selection = start.auth_selection.as_ref().and_then(|selection| {
                serde_json::from_value::<AuthSelection>(selection.clone())
                    .map_err(|error| {
                        tracing::warn!(target: "budget", run_id = %start.run_id, %error,
                            "could not read the account the run started with");
                    })
                    .ok()
            });
            HoldPlacement::Legacy(
                broca_records::admission_id::hold_id_besides_run_id(
                    selection.as_ref(),
                    &start.run_id,
                )
                .unwrap_or(&start.run_id)
                .to_owned(),
            )
        });
    }

    /// The resumed turn has a different placement than the one in its original start.
    /// The actor calls this on a fresh budget, before any lookup can choose an id.
    pub fn started_with_model_placement(&self, run: &broca_session_store::fold::operations::Run) {
        if let Some(placement) = run.model_placement() {
            self.placement
                .get_or_init(|| match placement.admission_id() {
                    Some(id) => HoldPlacement::Marked(id.to_owned()),
                    None => HoldPlacement::Legacy(run.run_id.clone()),
                });
        }
    }

    /// The placement begins before its new settings are installed in the fold.
    pub fn model_placement(&self, admission_id: String) {
        let _ = self.placement.set(HoldPlacement::Marked(admission_id));
    }

    pub(crate) fn has_usable_placement(&self) -> bool {
        !matches!(self.placement.get(), Some(HoldPlacement::Unusable))
    }

    fn is_marked(&self) -> bool {
        matches!(self.placement.get(), Some(HoldPlacement::Marked(_)))
            || self.state.lock().unwrap().replacement_placement.is_some()
    }

    /// The id of the question that opens the run's hold or finds it again.
    fn hold_request_id<'a>(&'a self, run_id: &'a str) -> Option<std::borrow::Cow<'a, str>> {
        use std::borrow::Cow;
        if let Some(id) = self.state.lock().unwrap().replacement_placement.clone() {
            return Some(Cow::Owned(id));
        }
        match self.placement.get() {
            Some(HoldPlacement::Legacy(id) | HoldPlacement::Marked(id)) => Some(Cow::Borrowed(id)),
            Some(HoldPlacement::Unusable) => None,
            None => Some(Cow::Borrowed(run_id)),
        }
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

    /// The earlier approval may still be in use, even if cancellation wins the race to end the run.
    pub fn dispute_placement(&self) {
        self.state.lock().unwrap().disputed = true;
    }

    pub fn disputed(&self) -> bool {
        self.state.lock().unwrap().disputed
    }

    pub(crate) fn has_asked(&self) -> bool {
        self.state.lock().unwrap().last_checked.is_some()
    }

    /// Return a known hold without waiting or asking about a question the run abandoned.
    pub fn release_abandoned_hold(&self, run_id: &str) {
        let (hold, issuer, ended, dispatch) = {
            let mut state = self.state.lock().unwrap();
            (
                state.hold_id.take(),
                state.hold_issuer.take(),
                state.ended,
                state.dispatch,
            )
        };
        let Some(hold) = hold else { return };
        // Reservation releases only this exact hold, detached on drop, and asks again when the
        // service doesn't answer.
        drop(
            Reservation::at(
                self.owner.clone(),
                self.session.clone(),
                run_id.to_owned(),
                Some(hold),
                issuer.as_deref(),
            )
            .for_run(ended, dispatch),
        );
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
        let Some(hold_request_id) = self.hold_request_id(run_id) else {
            return true;
        };
        let (hold, lookup, exact_step) = {
            let state = self.state.lock().unwrap();
            (
                state.hold_id.clone(),
                state.last_checked.clone(),
                state.exact_step,
            )
        };
        let hold_id = if let Some(hold) = hold {
            hold
        } else {
            if exact_step {
                // An ended step no longer has a spending question. Only release a known hold.
                return true;
            }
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
                            request: request(&hold_request_id, &account.selection, 0),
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
            let until = deadline.min(Instant::now() + self.owner.bound());
            let ask = self.owner.lookup_for_release(
                &self.session,
                lookup.scope.as_ref(),
                lookup.request,
                until,
            );
            let Some(answer) = self.within(until, ask).await else {
                return false;
            };
            match answer {
                None => return true,
                Some(BudgetReply::Answer(verdict)) => match *verdict {
                    Verdict::Allow {
                        hold_id: Some(hold),
                        ..
                    } => {
                        self.learn_hold(hold.clone());
                        hold
                    }
                    // A cleanup lookup also gets a refusal while a card is open. Retrying
                    // after the person answers could claim an approval for a finished run.
                    Verdict::Allow { .. } | Verdict::Refuse { .. } => return true,
                    _ => {
                        tracing::warn!(target: "budget.release", %run_id, "budget owner refused or carded a zero-estimate hold lookup during release");
                        return false;
                    }
                },
                Some(BudgetReply::Removed | BudgetReply::Unavailable) => return false,
            }
        };
        self.try_release(run_id, &hold_id, deadline).await
    }

    async fn try_release(&self, run_id: &str, hold_id: &str, deadline: Instant) -> bool {
        let attempt_bound = deadline.min(Instant::now() + self.owner.bound());
        let (issuer, ended, dispatch) = {
            let state = self.state.lock().unwrap();
            (state.hold_issuer.clone(), state.ended, state.dispatch)
        };
        let mode = if ended {
            ReleaseMode::EndedRun
        } else {
            ReleaseMode::Ordinary
        };
        let release = self.owner.release(HoldRelease {
            run_id,
            hold_id,
            issuer: issuer.as_deref(),
            mode,
            dispatch,
        });
        match tokio::time::timeout_at(attempt_bound, release).await {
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
            state.hold_issuer = None;
        }
        true
    }

    pub fn needs_check(&self, selection: &AuthSelection) -> bool {
        crate::paid_extras::marked(selection) || self.owner.needs_check(selection)
    }

    /// An accelerated price can be missing on a plan route. If there is no spending
    /// service at all, this estimate is not needed. Never assume that on a timeout.
    pub(crate) async fn owner_removed(&self) -> bool {
        self.owner_absent(false).await
    }

    pub(crate) async fn owner_absent(&self, confirm_removal: bool) -> bool {
        // A saved placement requires an answer about the send, even with a known hold.
        if !self.has_usable_placement() || self.is_marked() {
            return false;
        }
        let removal = async {
            if confirm_removal {
                self.owner.confirmed_removed().await
            } else {
                self.owner.removed().await
            }
        };
        tokio::time::timeout(self.owner.bound(), removal)
            .await
            .unwrap_or(false)
    }

    /// A hold lookup is recorded for cleanup even when nobody answered. Only
    /// a completed check means this process got past the saved pause. A later
    /// step can have its own outstanding refusal in the same process.
    pub(crate) fn needs_pause_read(&self, step: u64) -> bool {
        let state = self.state.lock().unwrap();
        state.checked_step.is_none()
            || state
                .held_request
                .as_ref()
                .is_some_and(|held| held.step == step)
    }

    pub(crate) fn is_checked(&self, step: u64) -> bool {
        self.state.lock().unwrap().checked_step == Some(step)
    }

    pub(crate) fn rates(&self, provider: &str, model: &str) -> CostSchedule {
        self.owner.rates(provider, model).unwrap_or_default()
    }

    pub(crate) fn credit_price(
        &self,
        request: crate::paid_extras::CreditRequest<'_>,
    ) -> Option<u64> {
        self.owner.credit_price(request)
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
        state.exact_limit_question = None;
    }

    pub(crate) fn held_request(&self, step: u64) -> Option<Quote> {
        self.state
            .lock()
            .unwrap()
            .held_request
            .as_ref()
            .filter(|held| held.step == step)
            .map(|held| held.quote.clone())
    }

    async fn ask(
        &self,
        scope: Option<&SessionScope>,
        request: VerdictRequest,
        paused: Option<Paused<'_>>,
        deadline: Instant,
    ) -> BudgetReply {
        if self.payer_locked() {
            return BudgetReply::Unavailable;
        }
        let answer = match paused {
            Some(paused) => paused
                .ask(self, scope, RecheckRequest::Priced(request), deadline)
                .await
                .flatten(),
            None => {
                let ask =
                    self.owner
                        .verdict(&self.session, scope, request, Question::Dispatch, deadline);
                self.within(deadline, ask).await
            }
        };
        answer.unwrap_or(BudgetReply::Unavailable)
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

    /// `None` means the owner does not take this form of question, not that it failed to answer.
    async fn ask_unpriced(
        &self,
        scope: Option<&SessionScope>,
        request: UnpricedVerdictRequest,
        question: Question,
        deadline: Instant,
    ) -> Option<BudgetReply> {
        if self.payer_locked() {
            return Some(BudgetReply::Unavailable);
        }
        let ask = self
            .owner
            .unpriced_verdict(&self.session, scope, request, question, deadline);
        self.within(deadline, ask)
            .await
            .unwrap_or(Some(BudgetReply::Unavailable))
    }

    /// Asks about a step on the run's hold: without an estimate when the price is unknown and the
    /// owner takes such a question, else with one. `quote` then holds the question as asked.
    async fn ask_step(
        &self,
        scope: Option<&SessionScope>,
        (run_id, step): (&str, u64),
        quote: &mut Quote,
        paused: Option<Paused<'_>>,
        deadline: Instant,
    ) -> BudgetReply {
        if self.payer_locked() {
            return BudgetReply::Unavailable;
        }
        if let Some(id) = unpriced_step_id(run_id, step).filter(|_| quote.unpriced) {
            let request = without_estimate(&id, &quote.request);
            let answer = match paused {
                Some(paused) => {
                    paused
                        .ask(self, scope, RecheckRequest::Unpriced(request), deadline)
                        .await
                }
                None => {
                    let ask = self.owner.unpriced_verdict(
                        &self.session,
                        scope,
                        request,
                        Question::Dispatch,
                        deadline,
                    );
                    self.within(deadline, ask).await
                }
            };
            match answer {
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
        self.ask(scope, quote.request.clone(), paused, deadline)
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
    ) -> Result<Option<Box<SpendLimitPause>>, DispatchBlocked> {
        let hold_request_id = self
            .hold_request_id(run_id)
            .ok_or(DispatchBlocked::InvalidPlacement)?;
        let request = request(run_id, selection, cost.nanos);
        self.remember_lookup(&hold_request_id, scope, &request);
        match self
            .authorize_step(
                run_id,
                &hold_request_id,
                HeldRequest {
                    step,
                    quote: Quote {
                        request,
                        reprice_usage,
                        unpriced: cost.unpriced,
                    },
                },
                Ordinary {
                    scope,
                    paused: None,
                },
            )
            .await
            .unwrap_or_else(infallible)
        {
            Authorization::Paused(pause) => Ok(Some(pause)),
            Authorization::Declined(declined) => Err(DispatchBlocked::Declined(declined)),
            Authorization::HoldUnconfirmed => Err(DispatchBlocked::HoldUnconfirmed),
            Authorization::Refused => Err(DispatchBlocked::ExtensionUnconfirmed),
            Authorization::Removed | Authorization::Unavailable if self.is_marked() => {
                Err(DispatchBlocked::ExtensionUnconfirmed)
            }
            Authorization::Unavailable if self.owner.must_wait_for_verdict() => {
                Err(DispatchBlocked::AwaitingVerdict)
            }
            Authorization::Ready | Authorization::Removed | Authorization::Unavailable => {
                self.checked(step);
                Ok(None)
            }
        }
    }

    fn remember_lookup(
        &self,
        hold_request_id: &str,
        scope: Option<&SessionScope>,
        request: &VerdictRequest,
    ) {
        self.state.lock().unwrap().last_checked = Some(HoldLookup {
            scope: scope.cloned(),
            request: Self::opening_request(hold_request_id, request),
        });
    }

    fn opening_request(hold_request_id: &str, request: &VerdictRequest) -> VerdictRequest {
        let mut open = request.clone();
        open.request_id = hold_request_id.to_owned();
        open.hold_id = None;
        open.est_cost_nanos = 0;
        open
    }

    /// The run's hold, unless it must be looked up again before more is added to it.
    fn usable_hold(&self) -> Option<String> {
        let state = self.state.lock().unwrap();
        state.hold_id.clone().filter(|_| !state.reopen)
    }

    fn learn_step_hold(&self, hold_id: Option<String>) {
        if let Some(hold) = hold_id {
            self.learn_hold(hold);
        } else {
            self.state.lock().unwrap().reopen = true;
        }
    }

    /// Reserves the `nth` send of a refused step to a refusal fallback, on the run's hold.
    /// `false` means the fallback did not get spending authorization. No card is asked for: the
    /// fallback is optional, so nobody would be waiting on the person's answer.
    pub(crate) async fn reserve_fallback(
        &self,
        scope: Option<&SessionScope>,
        run_id: &str,
        step: u64,
        nth: u32,
        selection: &AuthSelection,
        estimate: impl Into<Option<u64>>,
    ) -> bool {
        let estimate = estimate.into();
        let Some(hold_request_id) = self.hold_request_id(run_id) else {
            return false;
        };
        match self
            .authorize_fallback(
                run_id,
                &hold_request_id,
                Fallback {
                    step,
                    nth,
                    selection,
                    estimate,
                },
                Ordinary {
                    scope,
                    paused: None,
                },
            )
            .await
            .unwrap_or_else(infallible)
        {
            Authorization::Ready => true,
            Authorization::Removed => !self.is_marked(),
            Authorization::Unavailable => {
                estimate.is_some() && !self.is_marked() && !self.owner.must_wait_for_verdict()
            }
            Authorization::Paused(_)
            | Authorization::Declined(_)
            | Authorization::Refused
            | Authorization::HoldUnconfirmed => false,
        }
    }

    pub(crate) async fn recheck(
        &self,
        scope: Option<&SessionScope>,
        run_id: &str,
        step: u64,
        quote: Quote,
        cancel: &CancellationToken,
        confirm_removal: bool,
    ) -> Recheck {
        if cancel.is_cancelled() {
            return Recheck::Waiting;
        }
        let Some(hold_request_id) = self.hold_request_id(run_id) else {
            return Recheck::Waiting;
        };
        self.remember_lookup(&hold_request_id, scope, &quote.request);
        let answer = self
            .authorize_step(
                run_id,
                &hold_request_id,
                HeldRequest { step, quote },
                Ordinary {
                    scope,
                    paused: Some(Paused {
                        run_id,
                        cancel,
                        confirm_removal,
                    }),
                },
            )
            .await
            .unwrap_or_else(infallible);
        if cancel.is_cancelled() {
            return Recheck::Waiting;
        }
        match answer {
            Authorization::Ready => {
                self.checked(step);
                Recheck::Ready
            }
            Authorization::Removed if !self.is_marked() => self.resume_without_owner(run_id, step),
            Authorization::Paused(pause) => Recheck::Refused(pause),
            Authorization::Declined(declined) => Recheck::Declined(declined),
            Authorization::Removed
            | Authorization::Unavailable
            | Authorization::Refused
            | Authorization::HoldUnconfirmed => Recheck::Waiting,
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

fn infallible<T>(never: Infallible) -> T {
    match never {}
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

pub(crate) fn step_limit_detail(verdict: Verdict) -> Option<SpendLimitReached> {
    detail(verdict)
}

mod authorization;
mod linked;
mod paused;
mod payer_source;
mod reservation;
pub use linked::{LinkedReservation, LinkedReservationError, PayerObservationSource, PayerRefusal};
pub use payer_source::BudgetPayerSource;
pub use reservation::Reservation;

mod optional;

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
        async fn release(&self, _: crate::spend_limit::HoldRelease<'_>) -> bool {
            true
        }
    }

    async fn checked_candidate(session: &BindIdentity) -> PayerPermit {
        use broca_core::payer_observation::{
            ObservedPayer, PayerObservation, PayerObservationKind,
        };
        use broca_session_store::backend::{MemoryBackend, SessionAddr};
        use broca_session_store::head::SessionTriple;
        use broca_session_store::keys::{Cipher, DeploymentKey};
        use broca_session_store::session::Session;
        use cortexkit_role_llm_runner::BillingOwner;

        let store = MemoryBackend::default();
        let mut writer = Session::create(
            &store,
            SessionAddr("checked-budget".into()),
            SessionTriple {
                project_root: session.project_root.display().to_string(),
                harness: session.harness.clone(),
                session: session.session.clone(),
            },
            &DeploymentKey::new(1, &[6; 32]).creating(Cipher::None),
            false,
        )
        .await
        .unwrap();
        let scope = SessionScope {
            owner: broca_protocol::BindPrincipal::Reserved {
                module_id: "prefrontal-core".into(),
            },
            scope_ref: "fixture-scope".into(),
            scope_epoch: 1,
            flow_id: None,
            sender: None,
            agent_id: None,
            run_id: None,
            agent_id_frozen: false,
        };
        let observation = PayerObservation::from_service(
            scope.clone(),
            Instant::now() + Duration::from_secs(60),
            PayerObservationKind::Live {
                epoch: 1,
                payer: ObservedPayer::Linked(BillingOwner::from_stamp(
                    Some("fixture"),
                    None,
                    None,
                    true,
                )),
            },
        );
        let crate::session_payer::PayerDecision::Linked(permit) =
            crate::session_payer::decide_payer(&mut writer, &scope, Some(observation))
                .await
                .unwrap()
        else {
            panic!("the synthetic observation links a new session");
        };
        permit
    }

    struct NoSnapshotExpected;

    impl PayerConfirmation for NoSnapshotExpected {
        fn confirm_payer<'a>(
            &'a self,
            _: &'a PayerPermit,
        ) -> crate::payer_confirmation::ConfirmationFuture<'a> {
            panic!("a refused question should never ask for a snapshot");
        }
    }

    #[derive(Default)]
    struct RecordsCheckedForms(Mutex<Vec<(bool, String)>>);

    // The stand-in records which checked entry point RunBudget calls, without using a transport.
    #[async_trait::async_trait]
    impl BudgetOwner for RecordsCheckedForms {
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
            _: VerdictRequest,
            _: Question,
            _: Instant,
        ) -> BudgetReply {
            panic!("a checked step must not use the ordinary question");
        }

        async fn checked_verdict(
            &self,
            _: PricedPermit,
            _: &dyn PayerConfirmation,
            request: VerdictRequest,
            question: CheckedQuestion<'_>,
            _: Instant,
        ) -> Result<BudgetReply, CheckedNonpayment> {
            question.handed_off(&request.request_id, false);
            self.0.lock().unwrap().push((false, request.request_id));
            Ok(BudgetReply::answer(Verdict::allow()))
        }

        async fn checked_unpriced_verdict(
            &self,
            _: PayerPermit,
            _: &dyn PayerConfirmation,
            request: UnpricedVerdictRequest,
            question: CheckedQuestion<'_>,
            _: Instant,
        ) -> Result<CheckedUnpricedReply, CheckedNonpayment> {
            question.handed_off(&request.request_id, true);
            self.0.lock().unwrap().push((true, request.request_id));
            Ok(CheckedUnpricedReply::Reply(BudgetReply::answer(
                Verdict::allow(),
            )))
        }

        async fn release(&self, _: crate::spend_limit::HoldRelease<'_>) -> bool {
            panic!("one checked step must not release a hold");
        }
    }

    #[tokio::test]
    async fn checked_budget_unpriced_step_id_respects_the_limit() {
        assert_checked_step_id_limit(true, ":step-42:unpriced").await;
    }

    #[tokio::test]
    async fn checked_budget_priced_step_id_respects_the_limit() {
        assert_checked_step_id_limit(false, ":step-42").await;
    }

    async fn assert_checked_step_id_limit(unpriced: bool, suffix: &str) {
        let session = BindIdentity::new("/synthetic", "budget", "session");
        let owner = Arc::new(RecordsCheckedForms::default());
        let run = RunBudget::new(owner.clone(), session.clone());
        run.learn_hold("run-hold".into());

        for bytes in [MAX_REQUEST_ID_BYTES + 1, MAX_REQUEST_ID_BYTES] {
            let run_id = "r".repeat(bytes - suffix.len());
            let mut step = CheckedStep {
                run_id: &run_id,
                step: 42,
                request: VerdictRequest::new("original", Kind::Model, 0).with_hold_id("run-hold"),
                unpriced,
            };
            let original = serde_json::to_value(&step.request).unwrap();
            let reply = run
                .checked_step(
                    checked_candidate(&session).await,
                    Some(&NoSnapshotExpected),
                    &mut step,
                    CheckedQuestion::Dispatch,
                    Instant::now() + CHECK_BOUND,
                )
                .await;
            if bytes > MAX_REQUEST_ID_BYTES {
                assert!(
                    matches!(reply, Err(CheckedNonpayment::RequestIdTooLong)),
                    "unpriced: {unpriced}"
                );
                assert!(owner.0.lock().unwrap().is_empty());
                assert_eq!(serde_json::to_value(&step.request).unwrap(), original);
            } else {
                assert!(
                    matches!(reply, Ok(BudgetReply::Answer(_))),
                    "unpriced: {unpriced}"
                );
                let id = format!("{run_id}{suffix}");
                assert_eq!(step.request.request_id, id);
                assert_eq!(*owner.0.lock().unwrap(), [(unpriced, id)]);
            }
            assert_eq!(step.unpriced, unpriced);
            assert_eq!(run.usable_hold().as_deref(), Some("run-hold"));
            assert!(!run.has_asked() && run.latest().is_none());
        }
    }

    #[tokio::test]
    async fn checked_budget_default_is_unsupported_for_both_forms() {
        let owner = Arc::new(Owner::default());
        let session = BindIdentity::new("/synthetic", "budget", "session");
        let run = RunBudget::new(owner.clone(), session.clone());
        let deadline = Instant::now() + CHECK_BOUND;
        let request = VerdictRequest::new("run", Kind::Model, 0);
        let reply = run
            .checked_verdict(
                checked_candidate(&session).await,
                Some(&NoSnapshotExpected),
                request.clone(),
                CheckedQuestion::Dispatch,
                deadline,
            )
            .await;
        assert!(matches!(reply, Err(CheckedNonpayment::Unsupported)));
        let mut step = CheckedStep {
            run_id: "run",
            step: 1,
            request,
            unpriced: true,
        };
        let reply = run
            .checked_step(
                checked_candidate(&session).await,
                Some(&NoSnapshotExpected),
                &mut step,
                CheckedQuestion::Paused,
                deadline,
            )
            .await;
        assert!(matches!(reply, Err(CheckedNonpayment::Unsupported)));
        assert!(owner.requests.lock().unwrap().is_empty());
        assert_eq!(step.request.request_id, "run");
        assert!(step.unpriced);
        assert!(!run.has_hold() && !run.has_asked() && run.latest().is_none());
    }

    #[tokio::test]
    async fn checked_budget_matches_all_three_session_fields_and_requires_confirmation() {
        let owner = Arc::new(Owner::default());
        let session = BindIdentity::new("/synthetic", "budget", "session");
        for other in [
            BindIdentity::new("/other", "budget", "session"),
            BindIdentity::new("/synthetic", "other", "session"),
            BindIdentity::new("/synthetic", "budget", "other"),
        ] {
            let run = RunBudget::new(owner.clone(), other);
            let permit = checked_candidate(&session).await;
            let reply = run
                .checked_verdict(
                    permit,
                    Some(&NoSnapshotExpected),
                    VerdictRequest::new("run", Kind::Model, 0),
                    CheckedQuestion::Dispatch,
                    Instant::now() + CHECK_BOUND,
                )
                .await;
            assert!(matches!(reply, Err(CheckedNonpayment::WrongSession)));
        }
        let run = RunBudget::new(owner.clone(), session.clone());
        let permit = checked_candidate(&session).await;
        let reply = run
            .checked_verdict(
                permit,
                None,
                VerdictRequest::new("run", Kind::Model, 0),
                CheckedQuestion::Dispatch,
                Instant::now() + CHECK_BOUND,
            )
            .await;
        assert!(matches!(reply, Err(CheckedNonpayment::NoConfirmation)));
        assert!(owner.requests.lock().unwrap().is_empty());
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
            .unwrap()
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
            .unwrap()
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
            .unwrap()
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
