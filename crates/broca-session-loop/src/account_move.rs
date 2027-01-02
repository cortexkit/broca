//! Moving a run to another provider account inside a step, when the provider refuses the step's
//! request because the run's account has spent its usage window (a quota wall), or the
//! credential needs sign-in and has no unexpired token.
//!
//! The loop can't reach routing or the credential vault; the session's executor can. So the
//! executor answers one question through [`AccountContinue`]: given this wall, which account may
//! the run move to, with a provider already built for it. The loop decides whether to ask,
//! checks the answer, makes the move durable, and only then sends anything on the new account:
//!
//! 1. The refused attempt is already durable: a failed attempt's record is appended with a
//!    barrier as it ends.
//! 2. The executor is asked. Nothing it prepares is used yet.
//! 3. `AuthRefrozen` naming the new account is appended with a barrier, after `ConfigRefrozen`
//!    when the render config names the account too (the Claude Code persona does).
//! 4. Only then does the loop switch to the new provider and prepare the step's request again,
//!    as the next attempt of the same step.
//!
//! If the records of step 3 can't be written, the prepared provider is dropped with the error,
//! so nothing is left that would send on the new account.
//!
//! A run asks only where it would otherwise end: a wall that calls for a timed pause on the same
//! account keeps that pause, and a hold, a refusal, an answer that doesn't arrive or an offer
//! the loop can't accept all end the run, with routing's answer on the error where there was
//! one. One answer doesn't end it: while routing has a saved reset used, the step waits where
//! it is and asks again (see `reset_wait`).
//!
//! Sign-in failures reuse the offer checks and durable move. Without an offer they retain
//! the auth pause; a typed in-memory outcome tells the run loop when that pause may ask again.

use std::sync::Arc;

use broca_core::account_limit_pause::FailedAccountLimitAttempt;
use broca_protocol::error::{AccountContinueAnswer, ProviderError};
use broca_session_store::record::{AuthRefrozen, ConfigRefrozen, Record};
use serde_json::Value;

use crate::run::{Admission, LoopError, Seams};
use crate::writer::Writer;

mod key_search;
pub mod paid;
pub use key_search::KeyRoute;
mod refusals;
mod reset_wait;
pub use refusals::{refused_in_step, Refusal, RefusalCause};

/// The quota windows routing's continue request takes. A credit wall (the account has no money
/// left) and any other window are never continued.
const CONTINUED_WINDOWS: [&str; 2] = ["five_hour", "seven_day"];
/// What a [`Wall`] names in place of a window when the account needs sign-in.
const SIGNED_OUT: &str = "signed_out";

/// One wall, as the refused attempt's own record and the run's current selection state it.
pub struct Wall<'a> {
    pub run_id: &'a str,
    pub step_id: u64,
    /// The selection the refused attempt was sent under.
    pub selection: &'a broca_records::record::AuthSelection,
    /// The decision routing's continue request names as the run's predecessor (see
    /// [`predecessor`]).
    pub predecessor: &'a str,
    /// The credential and account that hit the wall.
    pub credential_id: &'a str,
    pub account: &'a str,
    /// `five_hour`, `seven_day`, or `signed_out` without usage timing evidence.
    pub limit_window: &'a str,
    pub resets_at_ms: Option<u64>,
    /// The provider's own retry-after on the refused attempt's error, in whole seconds rounded
    /// up, when it gave one.
    pub retry_after_s: Option<u64>,
    pub observed_at_ms: u64,
    /// The seq of the refused attempt's record: it names this wall, so an id derived from it is
    /// the same however often the question is sent.
    pub attempt_seq: u64,
    /// Every refusal of this step so far, oldest first, the one of the account above included.
    /// They decide which offers are not taken (see [`Wall::excludes`]).
    pub refusals: &'a [Refusal],
    /// The render config the run renders under now, for a provider that must render the same
    /// request on the new account.
    pub renderer_version: u32,
    pub render_config: &'a Value,
    /// The run's frozen config as a resume would read it now (see
    /// [`crate::run::run_config_of_run`]): what the executor admits the new account's provider
    /// from.
    pub run_config: &'a broca_records::record::RunConfig,
    /// Runs admitted without resolved limits keep their historical limits on a move.
    pub routed_limits: bool,
    /// The run is a head's turn (see `Admission::head_turn`).
    pub head_turn: bool,
    /// Set when routing is asked a second time at this wall because the account it offered
    /// first was no longer reserved when the run could take it. The question is the same, under
    /// a new selection id, and shares the first ask's budget.
    pub reask: bool,
    /// How often the step waited for a saved reset at this wall and asked again. Each time is a
    /// question of its own, with its own selection id and budget.
    pub waited: u32,
}

impl Wall<'_> {
    /// Whether an offer of the account that `is_it` recognises is not taken: at a usage limit
    /// when it refused this step twice or needed sign-in, at a lost sign-in when it refused the
    /// step at all.
    pub fn excludes(&self, is_it: impl Fn(&str) -> bool) -> bool {
        refusals::exclude(self.refusals, self.limit_window != SIGNED_OUT, is_it)
    }

    pub fn matched_account<'a>(
        &self,
        selection: &'a broca_records::record::AuthSelection,
        offered: &str,
    ) -> Option<&'a str> {
        if self.limit_window == broca_protocol::error::BILLING_EXHAUSTED {
            paid::matched_account(self, selection, offered)
        } else {
            selection.account_ref.as_deref()
        }
    }

    pub fn matched_replacement_account<'a>(
        &self,
        selection: &'a broca_records::record::AuthSelection,
        offered: &str,
        admission: &str,
    ) -> Option<&'a str> {
        // Routing reserves a new admission for the other key; the grant's reason is not the run's decision.
        let prior = self.selection.account_decision.as_ref()?;
        let next = selection.account_decision.as_ref()?;
        if next.admission_id.as_deref() != Some(admission)
            || next.admission_id == prior.admission_id
            || !broca_records::admission_id::is_of_run(admission, self.run_id)
        {
            return None;
        }
        paid::matched_paid_key(self, selection, offered)
    }
}

/// What the executor answers.
pub enum Answer<P> {
    /// Routing offered an account, and the executor resolved its credential and built the
    /// provider that sends on it.
    Move(Box<Move<P>>),
    /// An exchange completed without a move. `Some` carries routing's refusal; `None`
    /// means a request was sent but no usable answer arrived within its budget.
    Stay(Option<AccountContinueAnswer>),
    /// Routing has no compatible account yet; an absent deadline waits for a credential re-check.
    Hold(AccountContinueAnswer),
    /// Routing is having a saved reset used and wants to be asked again at `at_ms`. `answer` is
    /// what the same words mean to a caller that doesn't wait: a refusal, or else a hold.
    AskAgain {
        at_ms: u64,
        answer: AccountContinueAnswer,
        refusal: bool,
    },
    /// No authoritative continuation answer: no exchange, or an offer refused locally.
    Ignored,
    /// The run may not go on. It ends with this error at once, whatever it would wait for
    /// otherwise.
    End(Box<ProviderError>),
    SpendDeclined(broca_protocol::SpendDeclined),
}

/// Scheduling information for the actor owning a sign-in pause. Never persisted or inferred
/// from the public error detail, which does not distinguish an untimed hold from a refusal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignInOutcome {
    Hold {
        until_ms: Option<u64>,
        answered_at_ms: u64,
    },
    Refuse,
    Unreachable,
}

impl SignInOutcome {
    pub fn hold(until_ms: Option<u64>, now_ms: u64) -> Self {
        Self::Hold {
            until_ms,
            answered_at_ms: now_ms,
        }
    }
}

/// An account the run may move to, ready to use once the move is durable.
pub struct Move<P> {
    /// The selection the run renders and bills under from the move on, with the offer's
    /// decision id.
    pub selection: broca_records::record::AuthSelection,
    /// The account routing offered, which the selection names.
    pub account: String,
    /// When routing's reservation of the account ends.
    pub valid_until_ms: u64,
    /// The render config the run renders with on the new account, when it differs from the
    /// current one: a Claude Code persona names its account in the request body.
    pub render: Option<(u32, Value)>,
    /// A smaller window supplied by routing, to be frozen with the account change.
    pub context_limit: Option<u64>,
    /// The provider that sends on the new account.
    pub provider: P,
}

/// A request about to be sent: the model it goes to and the render it was frozen with. Both are
/// the refusal fallback's own when the step is sent to one.
pub struct Sending<'a> {
    pub admission: &'a Admission,
    pub selection: Option<&'a broca_records::record::AuthSelection>,
    pub model: &'a broca_protocol::request::ModelHandle,
    pub render: &'a Value,
}

/// The executor's side of a move at a wall (see the module docs).
#[async_trait::async_trait]
pub trait AccountContinue<P>: Send + Sync {
    fn is_metered_key(&self, _selection: &broca_records::record::AuthSelection) -> bool {
        false
    }

    /// Ask without a card only when Routing has already declared it can find another key.
    async fn routes_other_keys(&self, _selection: &broca_records::record::AuthSelection) -> bool {
        false
    }

    async fn other_key_question(
        &self,
        _wall: &Wall<'_>,
        _round: &crate::key_search::Round<'_>,
        _limited: &[broca_session_store::record::KeySearchLimit],
    ) -> Result<broca_session_store::record::RoutingAdmission, LoopError> {
        Err(LoopError::Unsupported(
            "routing does not support a search for another key",
        ))
    }

    async fn ask_other_key(
        &self,
        _wall: &Wall<'_>,
        _question: &broca_session_store::record::RoutingAdmission,
    ) -> KeyRoute {
        KeyRoute::Waiting
    }

    async fn prepare_other_key(
        &self,
        _wall: &Wall<'_>,
        _grant: &broca_session_store::record::KeySearchGrant,
    ) -> Answer<P> {
        Answer::Ignored
    }

    async fn give_back_other_key(&self, _admission: &str) -> bool {
        false
    }

    async fn report_other_key_started(&self, _admission: &str, _run_id: &str) -> bool {
        false
    }

    async fn end_replaced_key(
        &self,
        _replaced: &broca_session_store::record::AuthReplaced,
    ) -> bool {
        false
    }

    fn model_changes(&self) -> Option<&dyn crate::model_change::Service<P>> {
        None
    }

    fn model_budget(&self) -> Option<Arc<crate::spend_limit::RunBudget>> {
        None
    }

    /// Permit a paid continuation only when the writer's feature is enabled.
    fn paid_key_enabled(&self) -> bool {
        false
    }

    /// The caller's auth before selection. The outer `None` means it was not established.
    fn initial_auth(&self) -> Option<Option<&broca_protocol::request::AuthRequest>> {
        None
    }

    async fn report_prepaid(&self, _event_id: &str, _wall: &Wall<'_>) {}

    async fn ask_paid(&self, _wall: &Wall<'_>, _question: paid::Question) -> Answer<P> {
        Answer::Ignored
    }

    /// Asks routing for another account at `wall`, within the same budget an admission has.
    async fn ask(&self, wall: &Wall<'_>) -> Answer<P>;
    /// The move to `selection` is durable and the run sends on it from now on. Called once per
    /// move, after the records and before any request on the new account.
    fn adopted(&self, selection: &broca_records::record::AuthSelection);
    /// The executor re-admitted a paused run onto a different account and lowered its cap.
    fn lowered_output_on_resume(&self) -> bool {
        false
    }
    /// The lower window routing supplied when it re-admitted the run onto a new account.
    fn lowered_window_on_resume(&self) -> Option<u64> {
        None
    }
    /// Whether this credential re-check may ask again for an already parked sign-in pause.
    fn recheck_sign_in(&self) -> bool {
        true
    }
    /// Whether this is a look at the sign-in of a paused run that nobody sent again.
    fn probe_only(&self) -> bool {
        false
    }
    /// Whether such a look goes on with the run when its own sign-in works again.
    fn probe_goes_on(&self) -> bool {
        false
    }
    /// The clock a wait for a saved reset is measured on. Without it the wait sleeps for the
    /// time left by the run's own timestamps.
    fn clock(&self) -> Option<&broca_core::Clock> {
        None
    }
    fn spend_budget(&self) -> Option<&crate::spend_limit::RunBudget> {
        None
    }

    /// The returning placement's budget becomes the actor's after approval is durable.
    fn return_budget(&self) -> Option<std::sync::Arc<crate::spend_limit::RunBudget>> {
        None
    }
    fn payer_fence(&self) -> Option<&crate::payer_fence::PayerFence> {
        None
    }

    /// What to ask right before each attempt at sending `sending`, or `None` when nothing about
    /// it can have changed since it was frozen.
    fn before_attempt(
        &self,
        _sending: &Sending<'_>,
    ) -> Option<std::sync::Arc<dyn broca_core::provider::BeforeAttempt>> {
        None
    }
    /// The account was not selected because routing reached a spend limit during admission.
    fn spend_at_admission(&self) -> Option<&broca_session_store::record::SpendLimitPause> {
        None
    }
    fn spend_declined_at_admission(&self) -> Option<&broca_protocol::SpendDeclined> {
        None
    }
    /// The exact request routing refused at that spending limit, which the run's new pause
    /// keeps so the same request can be asked again once the spend is approved.
    fn refused_admission(&self) -> Option<&broca_session_store::record::RoutingAdmission> {
        None
    }
    /// Only the pause timer authorizes asking again; an ordinary resume cannot release the step.
    fn recheck_spend_limit(&self) -> bool {
        false
    }
    /// The frozen vault id, if a current listing proves it is no longer available for sign-in.
    async fn missing_login(
        &self,
        _selection: &broca_records::record::AuthSelection,
    ) -> Option<String> {
        None
    }
}

/// What the loop did at a wall it asked about.
pub(crate) enum AtWall<P> {
    /// The move is durable: the step is prepared again on `Move::provider`.
    Moved(Box<Move<P>>),
    /// No move; routing's answer, if it gave one, for the run's error.
    Stayed(Option<AccountContinueAnswer>),
    Held(AccountContinueAnswer),
    Ignored,
    /// The run ends with this error, in place of the one it met at the wall.
    Ended(Box<ProviderError>),
    SpendDeclined(broca_protocol::SpendDeclined),
    /// The run was cancelled, or the runner asked to stop, while routing was being asked:
    /// nothing was recorded and the question was dropped. The run ends or pauses as it would
    /// at a step's boundary.
    Stopped,
}

/// How the loop enters a step again, after a move or after the model provider refused its
/// request as too long. No step boundary is written: the step started already, and messages a
/// caller steered into the run meanwhile wait for the next step's boundary. The step's request
/// is prepared again, on the new account or after an `over_limit` ride.
pub(crate) struct Reentry {
    pub step_id: u64,
    /// The refusals of this step so far.
    pub refused: Vec<Refusal>,
    /// The retries the step's refused attempts used, which the step's count includes.
    pub retries: u32,
    /// The ordinal the next attempt is recorded with, after the refused one.
    pub first_attempt: u32,
    /// The run's admission before this step's first move. The run's last request the provider
    /// accepted was sent under it, so the compaction provider compares the new account with
    /// its account.
    pub accepted_under: Box<Admission>,
    /// The model's original length refusal, kept in case the `over_limit` ride goes unanswered.
    pub overflow: Option<Box<ProviderError>>,
    /// Media rides and the one resend are independent of account and context-limit reentry.
    pub media: crate::compaction::media::Step,
    /// The held-release steer baseline the step's start took, which the step keeps when it is
    /// entered again: a steer meanwhile still waits for the next boundary.
    pub release_baseline: Option<u64>,
}

/// A move the loop made, for the driver to continue on.
pub(crate) struct Moving<P> {
    pub moved: Box<Move<P>>,
    pub reentry: Reentry,
}

/// Asks at a wall when the run may: the refused attempt is a quota wall on a window routing
/// continues, the run's selection came from routing (a fixed key or a single candidate has no
/// decision to continue), and the session's executor can ask. `None` when it may not, so the
/// run ends exactly as before. `refused` gains this refusal of the walled account.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn at_wall<W: Writer, P, T>(
    writer: &mut W,
    parts: &dyn crate::parts::Parts,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    step_id: u64,
    limited: &FailedAccountLimitAttempt,
    retry_after_secs: Option<f64>,
    refused: &mut Vec<Refusal>,
) -> Result<Option<AtWall<P>>, LoopError> {
    let Some(limit) = limited.attempt.account_observation.limit.as_ref() else {
        return Ok(None);
    };
    let Some(wall) = QuotaWall::new(limited, limit, retry_after_secs) else {
        return Ok(None);
    };
    let answer = prepare_quota(
        writer,
        parts,
        seams,
        admission,
        step_id,
        &wall,
        refused,
        Some(limited.attempt.attempt.saturating_add(1)),
    )
    .await?;
    if let Some(AtWall::Moved(moved)) = &answer {
        record_move(writer, seams, admission, moved).await?;
    }
    Ok(answer)
}

/// The part of a quota continuation question that the run start and attempt codecs don't keep.
/// Only a durable spend-limit continuation pause needs it after the attempt leaves memory.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct QuotaWall {
    pub attempt_seq: u64,
    /// Whether the runner checked this step against the spending limit before the quota wall.
    /// `Some(true)`: it did. `Some(false)`: the first sign-in was exempt (plan-covered), so the
    /// step was never checked, and routing approving the account move does not count as a
    /// check; the step is checked on the new sign-in before it is sent. `None`: a pause written
    /// before this field existed, which can't tell an exemption from a check, so the step is
    /// checked again under the same step id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_checked: Option<bool>,
    account: Option<String>,
    limit_window: String,
    resets_at_ms: Option<u64>,
    observed_at_ms: u64,
    retry_after_s: Option<u64>,
}

impl QuotaWall {
    pub(crate) fn new(
        limited: &FailedAccountLimitAttempt,
        limit: &broca_protocol::AttemptAccountLimit,
        retry_after_secs: Option<f64>,
    ) -> Option<Self> {
        let window = limit
            .limit_window
            .as_deref()
            .filter(|window| CONTINUED_WINDOWS.contains(window))?;
        Some(Self {
            attempt_seq: limited.seq,
            step_checked: None,
            account: limited.attempt.served_account_ref.clone(),
            limit_window: window.to_owned(),
            resets_at_ms: limit.resets_at_ms,
            observed_at_ms: limit.observed_at_ms,
            retry_after_s: retry_after_seconds(retry_after_secs),
        })
    }
}

/// Asks routing for another account at the usage limit `evidence` describes. `next_attempt` is
/// the ordinal of the step's next attempt when the step may wait here for a saved reset; `None`
/// when the run is paused already and its own timer asks again.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn prepare_quota<W: Writer, P, T>(
    writer: &W,
    parts: &dyn crate::parts::Parts,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    step_id: u64,
    evidence: &QuotaWall,
    refused: &mut Vec<Refusal>,
    next_attempt: Option<u32>,
) -> Result<Option<AtWall<P>>, LoopError> {
    if seams.account_continue.is_none()
        || !CONTINUED_WINDOWS.contains(&evidence.limit_window.as_str())
    {
        return Ok(None);
    }
    let Some(selection) = crate::run::run_selection(seams, admission) else {
        return Ok(None);
    };
    let routed = selection.account_decision.as_ref().is_some_and(|decision| {
        decision.path == broca_records::record::ACCOUNT_DECISION_ROUTED
            && decision.decision_id.is_some()
            && decision.admission_id.is_some()
    });
    if !routed {
        return Ok(None);
    }
    let Some(predecessor) = predecessor(
        start_selection(writer).as_ref(),
        admission.route_decision_id.as_deref(),
        selection,
    ) else {
        return Ok(None);
    };
    // The account the refused attempt was served by, as its own record names it.
    let Some(account) = evidence
        .account
        .as_deref()
        .or(selection.account_ref.as_deref())
        .map(str::to_owned)
    else {
        return Ok(None);
    };
    refused.push(Refusal::usage_limit(&*account));
    let run_config = crate::run::run_config_of_run(crate::run::run_state(writer), parts)?;
    let wall = Wall {
        run_id: &admission.run_id,
        step_id,
        selection,
        predecessor: &predecessor,
        credential_id: &selection.credential_id,
        account: &account,
        limit_window: &evidence.limit_window,
        resets_at_ms: evidence.resets_at_ms,
        retry_after_s: evidence.retry_after_s,
        observed_at_ms: evidence.observed_at_ms,
        attempt_seq: evidence.attempt_seq,
        refusals: refused,
        renderer_version: admission.renderer_version,
        render_config: &admission.render_config,
        run_config: &run_config,
        routed_limits: admission.routed_limits,
        head_turn: admission.head_turn,
        reask: false,
        waited: 0,
    };
    // An offer is taken only while routing still reserves its account. One that lapsed before
    // the move could be written is dead: routing is asked once more, under a new selection id,
    // within what is left of the wall's budget, and a second unusable answer ends the run.
    Ok(Some(prepare(seams, wall, next_attempt, None).await))
}

async fn prepare<P, T>(
    seams: &Seams<'_, P, T>,
    mut wall: Wall<'_>,
    next_attempt: Option<u32>,
    paid: Option<paid::Question>,
) -> AtWall<P> {
    let continuer = seams
        .account_continue
        .expect("the caller checked continuation");
    let mut waiting: Option<reset_wait::ResetWait<'_, P, T>> = None;
    let moved = loop {
        // A cancel or a stop does not wait for routing: an answer that arrives after either
        // would move a run that must end or pause.
        let answer = tokio::select! {
            answer = async {
                match paid {
                    Some(question) => continuer.ask_paid(&wall, question).await,
                    None => continuer.ask(&wall).await,
                }
            } => answer,
            () = seams.cancel.cancelled() => return AtWall::Stopped,
            () = seams.stop.cancelled() => return AtWall::Stopped,
        };
        if let Answer::Hold(answer) | Answer::Stay(Some(answer)) | Answer::AskAgain { answer, .. } =
            &answer
        {
            if let Some(detail) = &answer.spend_limit {
                if let Some(declined) = broca_protocol::SpendDeclined::from_answer(detail) {
                    return AtWall::SpendDeclined(declined);
                }
            }
        }
        let moved = match answer {
            Answer::Stay(answer) => return AtWall::Stayed(answer),
            Answer::Hold(answer) => return AtWall::Held(answer),
            Answer::Ignored => return AtWall::Ignored,
            Answer::End(error) => return AtWall::Ended(error),
            Answer::SpendDeclined(declined) => return AtWall::SpendDeclined(declined),
            Answer::AskAgain {
                at_ms,
                answer,
                refusal,
            } => {
                let now = (seams.now_ms)();
                let again = next_attempt.and_then(|attempt| {
                    let waiting = waiting.get_or_insert_with(|| {
                        reset_wait::ResetWait::start(seams, wall.run_id, wall.step_id, attempt, now)
                    });
                    Some((waiting.ask_again_at(now, at_ms)?, waiting))
                });
                let Some((at_ms, waiting)) = again else {
                    return if refusal {
                        AtWall::Stayed(Some(answer))
                    } else {
                        AtWall::Held(answer)
                    };
                };
                // Boxed: a step's future carries this only while it waits.
                if !Box::pin(waiting.until(at_ms, continuer.clock())).await {
                    return AtWall::Stopped;
                }
                wall.waited += 1;
                wall.reask = false;
                continue;
            }
            Answer::Move(moved) => moved,
        };
        // The executor checks these too, before it reads the offered credential, and logs what
        // it refuses; they are checked again here because the loop is what must never send on
        // an account this step can't go back to. Check both the offer and the served spelling,
        // and make sure they still name the same account.
        let account_matches = |left: &str, right: &str| {
            left == right
                || (broca_records::account_identity::selection_uses_oauth(wall.selection)
                    && broca_records::account_identity::same_account(left, right))
        };
        let Some(served) = wall.matched_account(&moved.selection, &moved.account) else {
            return AtWall::Ignored;
        };
        let excluded = if paid.is_some() {
            wall.excludes(|key| key == moved.selection.credential_id)
        } else {
            wall.excludes(|account| {
                account_matches(account, &moved.account) || account_matches(account, served)
            })
        };
        if excluded || !account_matches(served, &moved.account) {
            return AtWall::Ignored;
        }
        let now = (seams.now_ms)();
        if now < moved.valid_until_ms {
            break moved;
        }
        if paid.is_some() || wall.reask {
            return AtWall::Ignored;
        }
        wall.reask = true;
    };
    if let Some(waiting) = waiting {
        Box::pin(waiting.finish()).await;
    }
    AtWall::Moved(moved)
}

/// Prepare the same account move for a definite sign-in failure. A paused caller appends
/// the refreezes together with its resume, rather than lifting the pause in a separate batch.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn signed_out<W: Writer, P: broca_core::Provider, T>(
    writer: &W,
    parts: &dyn crate::parts::Parts,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    step_id: u64,
    error: &broca_protocol::ProviderError,
    refused: &mut Vec<Refusal>,
) -> Result<Option<AtWall<P>>, LoopError> {
    let Some(selection) = signed_out_selection(seams, admission, error, step_id) else {
        return Ok(None);
    };
    let account = selection
        .account_ref
        .as_deref()
        .expect("eligible selection names an account");
    let Some(predecessor) = predecessor(
        start_selection(writer).as_ref(),
        admission.route_decision_id.as_deref(),
        selection,
    ) else {
        return Ok(None);
    };
    let refusal = Refusal::signed_out(account);
    if !refused.contains(&refusal) {
        refused.push(refusal);
    }
    let run_config = crate::run::run_config_of_run(crate::run::run_state(writer), parts)?;
    Ok(Some(
        prepare(
            seams,
            Wall {
                run_id: &admission.run_id,
                step_id,
                selection,
                predecessor: &predecessor,
                credential_id: &selection.credential_id,
                account,
                limit_window: SIGNED_OUT,
                resets_at_ms: None,
                retry_after_s: None,
                observed_at_ms: (seams.now_ms)(),
                attempt_seq: writer.next_seq(),
                refusals: refused,
                renderer_version: admission.renderer_version,
                render_config: &admission.render_config,
                run_config: &run_config,
                routed_limits: admission.routed_limits,
                head_turn: admission.head_turn,
                reask: false,
                waited: 0,
            },
            None,
            None,
        )
        .await,
    ))
}

/// What `at`, which moved nothing and ended nothing, leaves on a sign-in pause: routing's words go
/// on the pause's `error`, and the answer says when the pause may ask again.
pub(crate) fn sign_in_outcome<P>(
    at: Option<AtWall<P>>,
    error: &mut ProviderError,
    now_ms: u64,
) -> Option<SignInOutcome> {
    let (outcome, answer) = match at? {
        AtWall::Held(answer) => (SignInOutcome::hold(answer.until_ms, now_ms), Some(answer)),
        AtWall::Stayed(Some(answer)) => (SignInOutcome::Refuse, Some(answer)),
        AtWall::Stayed(None) => (SignInOutcome::Unreachable, None),
        AtWall::Moved(_)
        | AtWall::Ended(_)
        | AtWall::SpendDeclined(_)
        | AtWall::Ignored
        | AtWall::Stopped => return None,
    };
    error.account_continue = answer.map(Box::new);
    Some(outcome)
}

pub(crate) fn signed_out_selection<'a, P: broca_core::Provider, T>(
    seams: &'a Seams<'_, P, T>,
    admission: &'a Admission,
    error: &broca_protocol::ProviderError,
    step_id: u64,
) -> Option<&'a broca_records::record::AuthSelection> {
    if seams.account_continue.is_none() || error.class != broca_protocol::ErrorClass::Auth {
        return None;
    }
    // Keep the run's recorded routing decision and admission id. An unsuccessful vault
    // read may give the executor only a credential id, which cannot identify the run to routing.
    let selection = admission
        .auth_selection
        .as_ref()
        .or(seams.auth_selection.as_ref())
        .filter(|selection| {
            selection.account_decision.as_ref().is_some_and(|decision| {
                decision.path == broca_records::record::ACCOUNT_DECISION_ROUTED
                    && decision.decision_id.is_some()
                    && decision.admission_id.is_some()
            })
        })
        .filter(|selection| selection.account_ref.is_some())?;
    ((error.provider_code.as_deref() == Some("needs_reauth") && error.status.is_none())
        || (matches!(error.status, Some(401 | 403))
            && seams
                .provider
                .definite_auth_failure(broca_protocol::StepId(step_id))))
    .then_some(selection)
}

pub(crate) async fn record_move<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    moved: &Move<P>,
) -> Result<(), LoopError> {
    record_move_replacing(writer, seams, admission, moved, None)
        .await
        .map(|_| ())
}

pub(crate) async fn record_move_replacing<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    moved: &Move<P>,
    replaces: Option<Box<broca_session_store::record::AuthReplaced>>,
) -> Result<bool, LoopError> {
    let now = (seams.now_ms)();
    let replaced_admission = replaces.is_some();
    let ts_ms = Some(now);
    let mut records = Vec::with_capacity(2);
    if moved.render.is_some() || moved.context_limit.is_some() {
        let (renderer_version, render_config) = moved.render.as_ref().map_or(
            (admission.renderer_version, admission.render_config.as_ref()),
            |(version, config)| (*version, config),
        );
        records.push(Record::ConfigRefrozen(ConfigRefrozen {
            run_id: admission.run_id.clone(),
            ts_ms,
            renderer_version,
            render_config: render_config.clone(),
            context_limit: moved.context_limit,
        }));
    }
    records.push(Record::AuthRefrozen(AuthRefrozen {
        replaces,
        run_id: admission.run_id.clone(),
        ts_ms,
        auth_selection: serde_json::to_value(&moved.selection)
            .map_err(|e| LoopError::Parts(e.to_string()))?,
    }));
    // Durable before anything is sent on the new account. On an error the move, and the
    // provider built for it, are dropped here.
    let count = records.len() as u64;
    let first_seq = if replaced_admission {
        let mut first_seq = 0;
        let appended = writer
            .append_with(
                &mut |_, operations, seq| {
                    if operations
                        .run
                        .as_ref()
                        .is_some_and(|run| run.cancel.is_none())
                    {
                        first_seq = seq;
                        std::mem::take(&mut records)
                    } else {
                        Vec::new()
                    }
                },
                true,
            )
            .await?;
        if appended.is_empty() {
            return Ok(false);
        }
        first_seq
    } else {
        writer.append(&records, true).await?
    };
    // Routing hears of the move, after the refused attempt's report and before any attempt on
    // the new account: the account refreeze names it.
    if let Some(reports) = &seams.account_reports {
        let seq = first_seq + count - 1;
        if replaced_admission {
            reports.admission_replaced(&moved.selection);
        } else {
            reports.account_moved(
                &format!("{}:{seq}", writer.account_report_prefix()),
                seq,
                &moved.selection,
            );
        }
    }
    seams
        .account_continue
        .expect("prepared move")
        .adopted(&moved.selection);
    Ok(true)
}

/// The decision routing knows a run by when broca asks it to continue the run elsewhere
/// (routing contract 0.7.34, the continue request's predecessor). While the run still sends
/// under the account decision its start froze, that is the caller's routing selection the run was
/// admitted under (`route_decision_id`), when the send carried one: routing chose the account
/// for that selection. A run admitted without one names its account decision. After a move, or
/// a resume routing gave another account, `selection` holds the decision of that offer, which
/// is the predecessor from then on. `None` when the selection has no decision id.
pub fn predecessor(
    start_selection: Option<&Value>,
    route_decision_id: Option<&str>,
    selection: &broca_records::record::AuthSelection,
) -> Option<String> {
    let current = selection
        .account_decision
        .as_ref()?
        .decision_id
        .as_deref()?;
    let admitted = start_selection
        .and_then(|start| start.get("account_decision"))
        .and_then(|decision| decision.get("decision_id"))
        .and_then(Value::as_str);
    Some(match route_decision_id {
        Some(select) if admitted == Some(current) => select.to_owned(),
        _ => current.to_owned(),
    })
}

/// The account selection the run's start froze, before any move or resume refroze it.
fn start_selection<W: Writer>(writer: &W) -> Option<Value> {
    crate::run::run_state(writer)
        .start
        .as_ref()
        .and_then(|start| start.auth_selection.clone())
}

/// A provider's retry-after in whole seconds, rounded up, as routing's continue request takes
/// it. A value that isn't a finite, non-negative number of seconds is left out.
fn retry_after_seconds(secs: Option<f64>) -> Option<u64> {
    let secs = secs?.ceil();
    (secs.is_finite() && secs >= 0.0 && secs < u64::MAX as f64).then_some(secs as u64)
}

/// Whether run `run_id` moved to another account at a quota wall, read from its records.
pub fn moved_at_a_wall(run_id: &str, records: &[(u64, Record)]) -> bool {
    broca_session_store::record::moved_at_a_wall(run_id, records.iter().map(|(seq, r)| (*seq, r)))
}

/// Whether a resume of `run` can durably record a change of account before it calls the
/// provider: the run is paused for a sign-in or for a restart, whose resume writes the account
/// and the config that names it together with its `Resumed` record. Every other resume (a run
/// waiting on a held tool call, a crash's resume, a timed pause on the account's limit, which
/// may only continue on its own account) records no such change, so it must continue on the
/// account it recorded.
pub fn resume_can_record_account_change(run: &broca_session_store::fold::operations::Run) -> bool {
    matches!(
        run.resolution(),
        broca_session_store::fold::operations::Resolution::Paused(
            broca_protocol::PauseReason::AuthRequired | broca_protocol::PauseReason::Restart
        )
    )
}

/// A resume may refreeze its Claude Code persona when routing selected another account,
/// except for a quota pause, which must continue on the account that reached its limit.
pub(crate) fn resumed_persona_account_changed(
    reason: broca_protocol::PauseReason,
    current: Option<&broca_records::record::AuthSelection>,
    frozen: Option<&broca_records::record::AuthSelection>,
) -> bool {
    reason != broca_protocol::PauseReason::AccountLimit
        && current
            .and_then(|selection| selection.account_ref.as_deref())
            .is_some_and(|account| {
                frozen
                    .and_then(|selection| selection.account_ref.as_deref())
                    .is_none_or(|previous| {
                        !broca_records::account_identity::same_account(previous, account)
                    })
            })
}

/// The account `run` sends on now: its newest `AuthRefrozen` (a move to another account at a
/// quota wall, or a resume on the account routing gave it), else the one its start froze. A
/// reader that checks something against the run's account, such as a steer's auth pin, reads it
/// here rather than from the start.
pub fn current_auth_selection(
    run: &broca_session_store::fold::operations::Run,
    parts: &dyn crate::parts::Parts,
) -> Result<Option<broca_records::record::AuthSelection>, LoopError> {
    if let Some(refrozen) = &run.refrozen_auth {
        return serde_json::from_value(refrozen.clone())
            .map(Some)
            .map_err(|e| LoopError::Parts(format!("the run's account refreeze: {e}")));
    }
    let start = run.start.as_ref().ok_or(LoopError::Unsupported(
        "a run whose start isn't in the fold",
    ))?;
    Ok(crate::run::admission_of_start(start, parts)?.auth_selection)
}

/// Stores routing's answer in `account_continue` on the error that ends a run whose account
/// spent its usage window and which routing didn't move. A hold that names when an account
/// should have room (`until_ms`) also tells the caller when to try again: `retry_after_secs`
/// becomes the whole seconds from `now_ms`, when the run ends with the error, to that time,
/// rounded up and never below zero, unless the provider's own retry-after is already sooner.
/// `resets_at_ms` stays the spent account's own reset. A hold without a time, and a refusal,
/// leave `retry_after_secs` as it was.
pub fn with_routing_answer(
    error: &mut broca_protocol::ProviderError,
    answer: AccountContinueAnswer,
    now_ms: u64,
) {
    if let Some(until_ms) = answer.until_ms.filter(|_| !answer.is_concurrency_refusal()) {
        let retry = until_ms.saturating_sub(now_ms).div_ceil(1000) as f64;
        if error.retry_after_secs.is_none_or(|own| retry < own) {
            error.retry_after_secs = Some(retry);
        }
    }
    error.account_continue = Some(Box::new(answer));
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const NOW: u64 = 1_000_000;

    #[test]
    fn spend_limit_wall_preserves_whether_the_step_was_checked() {
        let legacy = json!({
            "attempt_seq": 12, "account": "fixture", "limit_window": "five_hour",
            "resets_at_ms": null, "observed_at_ms": NOW, "retry_after_s": null
        });
        for checked in [None, Some(false), Some(true)] {
            let mut stored = legacy.clone();
            if let Some(checked) = checked {
                stored["step_checked"] = json!(checked);
            }
            let wall: QuotaWall = serde_json::from_value(stored.clone()).unwrap();
            assert_eq!(serde_json::to_value(wall).unwrap(), stored);
        }
        let mut malformed = legacy;
        malformed["step_checked"] = json!("false");
        assert!(serde_json::from_value::<QuotaWall>(malformed).is_err());
    }

    fn refrozen(run_id: &str) -> Record {
        Record::AuthRefrozen(AuthRefrozen {
            replaces: None,
            run_id: run_id.into(),
            ts_ms: None,
            auth_selection: json!({"credential_id": "c"}),
        })
    }

    fn resumed(run_id: &str, resumed_from_seq: u64) -> Record {
        Record::Resumed(broca_session_store::record::Resumed {
            run_id: run_id.into(),
            resumed_from_seq,
            messages: 0,
            model_steps: 0,
            tool_results: 0,
            redone: Vec::new(),
            indeterminate: Vec::new(),
            terminal_batch: None,
        })
    }

    fn config_refrozen(run_id: &str) -> Record {
        Record::ConfigRefrozen(ConfigRefrozen {
            run_id: run_id.into(),
            ts_ms: None,
            renderer_version: 1,
            render_config: json!({}),
            context_limit: None,
        })
    }

    /// The provider's retry-after goes to routing in whole seconds, rounded up; an unusable
    /// value is left out.
    #[test]
    fn a_retry_after_is_sent_in_whole_seconds_rounded_up() {
        assert_eq!(retry_after_seconds(None), None);
        assert_eq!(retry_after_seconds(Some(604_800.0)), Some(604_800));
        assert_eq!(retry_after_seconds(Some(1.2)), Some(2));
        assert_eq!(retry_after_seconds(Some(0.0)), Some(0));
        assert_eq!(retry_after_seconds(Some(-1.0)), None);
        assert_eq!(retry_after_seconds(Some(f64::NAN)), None);
        assert_eq!(retry_after_seconds(Some(f64::INFINITY)), None);
    }

    /// A refreeze a resume wrote with its `Resumed` is not a move; one written on its own, as
    /// a move at a wall writes it, is, also when a later resume of the moved run follows it.
    #[test]
    fn only_a_refreeze_outside_a_resume_is_a_move_at_a_wall() {
        // A sign-in pause's resume on another account: the refreezes ride the resume's append.
        let resumed_on_another = vec![
            (10, config_refrozen("run")),
            (11, refrozen("run")),
            (12, resumed("run", 9)),
        ];
        assert!(!moved_at_a_wall("run", &resumed_on_another));
        // A move at a wall, then a restart pause's resume with no refreeze, its batch starting
        // right after the move.
        let moved_then_resumed = vec![
            (20, config_refrozen("run")),
            (21, refrozen("run")),
            (22, resumed("run", 21)),
        ];
        assert!(moved_at_a_wall("run", &moved_then_resumed));
        // A move followed by a resume that refroze again: the run did move at a wall.
        let moved_then_refrozen = vec![
            (30, refrozen("run")),
            (40, refrozen("run")),
            (41, resumed("run", 39)),
        ];
        assert!(moved_at_a_wall("run", &moved_then_refrozen));
        // Another run's records say nothing about this one.
        assert!(!moved_at_a_wall("other", &moved_then_resumed));
        assert!(!moved_at_a_wall("run", &[]));
    }

    fn limit_error(retry_after_secs: Option<f64>) -> broca_protocol::ProviderError {
        let mut error = json!({
            "class": "transient",
            "message": "the account's usage window is spent",
            "status": 429,
            "provider_code": "account_limit_exhausted",
            "resets_at_ms": NOW + 3 * 86_400_000,
            "limit_window": "seven_day",
        });
        if let Some(secs) = retry_after_secs {
            error["retry_after_secs"] = json!(secs);
        }
        serde_json::from_value(error).unwrap()
    }

    fn hold(until_ms: Option<u64>) -> AccountContinueAnswer {
        AccountContinueAnswer {
            routing_code: "no_compatible_account".into(),
            until_ms,
            reason: None,
            spend_limit: None,
        }
    }

    /// A hold sooner than anything the provider said sets the retry time to it, rounded up to
    /// whole seconds; the account's own reset is kept.
    #[test]
    fn a_hold_with_a_time_sets_the_retry_time() {
        let mut error = limit_error(None);
        with_routing_answer(&mut error, hold(Some(NOW + 90_001)), NOW);
        assert_eq!(error.retry_after_secs, Some(91.0));
        assert_eq!(error.resets_at_ms, Some(NOW + 3 * 86_400_000));
        assert_eq!(
            error.account_continue,
            Some(Box::new(hold(Some(NOW + 90_001))))
        );

        let mut sooner = limit_error(Some(600.0));
        with_routing_answer(&mut sooner, hold(Some(NOW + 60_000)), NOW);
        assert_eq!(sooner.retry_after_secs, Some(60.0));

        // A time already past retries at once.
        let mut past = limit_error(None);
        with_routing_answer(&mut past, hold(Some(NOW - 5_000)), NOW);
        assert_eq!(past.retry_after_secs, Some(0.0));
    }

    /// The provider's own retry-after wins when it is sooner than the hold's time.
    #[test]
    fn a_later_hold_keeps_the_providers_sooner_retry_time() {
        let mut error = limit_error(Some(30.0));
        with_routing_answer(&mut error, hold(Some(NOW + 3_600_000)), NOW);
        assert_eq!(error.retry_after_secs, Some(30.0));
        assert!(error.account_continue.is_some());
    }

    /// A hold without a time and a refusal carry routing's answer and leave the retry time as
    /// it was.
    #[test]
    fn a_hold_without_a_time_or_a_refusal_leaves_the_retry_time() {
        for own in [None, Some(30.0)] {
            let mut held = limit_error(own);
            with_routing_answer(&mut held, hold(None), NOW);
            assert_eq!(held.retry_after_secs, own);
            assert_eq!(held.account_continue, Some(Box::new(hold(None))));

            let refusal = AccountContinueAnswer {
                routing_code: "account_pinned".into(),
                until_ms: None,
                reason: None,
                spend_limit: None,
            };
            let mut refused = limit_error(own);
            with_routing_answer(&mut refused, refusal.clone(), NOW);
            assert_eq!(refused.retry_after_secs, own);
            assert_eq!(refused.account_continue, Some(Box::new(refusal)));
        }
    }

    /// The selection a run's start froze, routed under account decision `decision`.
    fn routed(decision: Option<&str>) -> broca_records::record::AuthSelection {
        serde_json::from_value(json!({
            "credential_id": "c",
            "account_decision": {"path": "routed", "admission_id": "a", "decision_id": decision},
        }))
        .unwrap()
    }

    #[test]
    fn a_continue_names_the_runs_selection_until_it_sends_under_another_decision() {
        let start = serde_json::to_value(routed(Some("acd-1"))).unwrap();
        // Still on its admitted account: the caller's selection, else its account decision.
        assert_eq!(
            predecessor(Some(&start), Some("dec-1"), &routed(Some("acd-1"))).as_deref(),
            Some("dec-1")
        );
        assert_eq!(
            predecessor(Some(&start), None, &routed(Some("acd-1"))).as_deref(),
            Some("acd-1")
        );
        // Moved, or resumed on another account: the offer's decision.
        assert_eq!(
            predecessor(Some(&start), Some("dec-1"), &routed(Some("acd-2"))).as_deref(),
            Some("acd-2")
        );
        // A selection without a decision gives routing nothing to continue.
        assert_eq!(
            predecessor(Some(&start), Some("dec-1"), &routed(None)),
            None
        );
    }
}
