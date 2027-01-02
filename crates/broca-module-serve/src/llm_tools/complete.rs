//! The `llm.complete/v1` tool: one completion for a codemode program or a flow, on a model the
//! caller never names.
//!
//! The caller states a demand (`iq`, `eq`). Routing picks a route for consumer
//! `broca.complete.<caller>.<run|flow>`, where `<caller>` is the module the daemon stamped on the
//! route's bind and the scope kind comes from its scope stamp, so no argument or prompt can
//! choose another caller's routing policy. broca checks the route's price against the caller's
//! ceiling before anything is sent, then runs the call as one run with no tools in a session of
//! its own, through the same send path a `session.send` takes: credentials, account routing,
//! at-most-once dispatch, crash recovery and attempt facts all come with it. The session is kept
//! 7 days and closes when its run ends.
//!
//! The call's admission (the frozen route and rates) and its final answer are recorded in the
//! System One batch store under [`STORE_ROLE`], keyed like a classify batch: by the caller, its
//! scope and its `call_key`. A repeat of the key answers the recorded result and is never billed
//! twice. A repeat that finds an admission without an answer (broca stopped while the call ran,
//! or couldn't read its run's end) joins the run that admission started: the repeat's send names
//! the same send id in the same session, which answers the existing run instead of starting one.
//!
//! The call runs in a session of its own, `llm-complete:<key>:<admitted_at_ms>:<turn>`, and
//! its run's end is recorded as the key's outcome. Every recorded outcome is final, a transient
//! refusal too: a repeat of the key answers it with the same spend mark (`cost_usd`,
//! `cost_unmeasured`, `cost_unknown` or `no_spend`) and runs nothing, as the
//! cortexkit-llm-tools contract requires. A caller that wants another try sends a new `call_key`.
//! A send the session runtime could not take just then (the store's key not loaded, broca
//! stopping, routing unreachable) is no outcome: an earlier try under the key may have started a
//! run, so the refusal is not recorded, and a repeat gets that run's answer or starts it. Neither
//! is a send that broca took back because a restart kept it from starting: a repeat makes the call
//! again in its next session, `<turn>` one higher, since a withdrawn send id never runs.
//! The record is kept seven days from the call's admission; the admission time in the session
//! name keeps a key used again after that from reaching the old call's session.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use broca_module::{LineageKey, RetractResponse, SendRequest, SendResponse, ServeError};
use broca_protocol::{BindPrincipal, RunId, SendScope, SubmissionId};
use broca_store::system_one::{
    BatchClaim, BatchScope, Claimed, FrozenChoice, Outcome, StoredOutcome, SystemOneStore,
};
use broca_wire::RunResultResponse;
use cortexkit_llm_tools::complete;
use cortexkit_llm_tools::errors::{COST_UNMEASURED, COST_UNPRICEABLE, NO_ROUTE, OUTPUT_INVALID};
use cortexkit_model_batch::errors as batch;
use cortexkit_model_batch::estimate::{
    cost_nanos, nanos_to_usd, usd_to_nanos, RateNanosPerMtok, Rounding, Tokens,
};
use cortexkit_role_classifier::errors::Refusal;
use cortexkit_role_routing::price::{Price, PriceBasis};
use cortexkit_role_routing::select::{Requirements, RunnerAuth, SelectAnswer, SelectRequest};
use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue, Value};
use tokio::sync::watch;

use super::spend::Spend;
use crate::account_routing::RoutingCallError;
use crate::{catalog_trust::SendList, system_one::list_admission};

/// The tool's catalog name. Codemode programs call tools as `tools.<name>`, so it is a plain
/// identifier; the contract's tag goes in `capabilities`.
pub const COMPLETE_TOOL_NAME: &str = "llm_complete";

/// The tool's description, the same in broca's daemon manifest and its route's catalog.
pub const COMPLETE_DESCRIPTION: &str =
    "Ask a model routing picks for your demand to complete one prompt, as text or as JSON matching a schema.";

/// The System One store role completions are recorded under, apart from classify's batches.
pub const STORE_ROLE: &str = "llm.complete";

/// The routing consumer every caller's name hangs under.
pub(crate) const CONSUMER_ROOT: &str = "broca.complete";

/// The send id of an attempt's one send. A repeat of the send after a restart finds the run the
/// first one started instead of starting another.
const SEND_ID: &str = "complete";

/// How long a completion's session is kept, in seconds: the same 7 days its answer is kept.
const RETENTION_SECS: u64 = 7 * 24 * 60 * 60;

/// The largest result broca answers, encoded: the 64 KiB a tool result may carry.
pub const MAX_ANSWER_BYTES: usize = 64 * 1024;

/// Tokens allowed for what broca adds to the caller's text in the request: role framing, and
/// for a JSON answer the sentence that introduces the schema. The prompt, system text and
/// schema are bounded by their byte lengths, which no tokenizer exceeds.
const OVERHEAD_TOKENS: u64 = 512;

/// How long a completion may run before broca stops it and answers `provider_error`.
const MAX_RUN: Duration = Duration::from_secs(15 * 60);

/// How long broca waits for a run it cancelled to stop. A cancel that hasn't landed by then is
/// not waited on further: the call answers its spend unknown, and a repeat of its key reads the
/// same run again.
const STOP_WAIT: Duration = Duration::from_secs(60);

type Answer = Result<Box<RawValue>, Vec<u8>>;

/// Routing's `route.select`, which picks the completion's model.
#[async_trait]
pub trait Select: Send + Sync {
    async fn select(&self, request: &SelectRequest) -> Result<SelectAnswer, RoutingCallError>;

    /// Translate a model-list refusal only when this selector follows the runner's trust reader.
    fn list_block(&self, _error: &RoutingCallError) -> Option<String> {
        None
    }
}

#[async_trait]
impl Select for crate::account_routing::RoutingClient {
    async fn select(&self, request: &SelectRequest) -> Result<SelectAnswer, RoutingCallError> {
        self.classifier_select(request).await
    }

    fn list_block(&self, error: &RoutingCallError) -> Option<String> {
        self.system_one_list_block(error)
    }
}

/// Whether a call's scope may send its text to `provider`: the private-content admission classify
/// uses. A refusal body states its spend (none).
#[async_trait]
pub trait Gate: Send + Sync {
    async fn admit(&self, scope: &SendScope, provider: &str) -> Result<(), Vec<u8>>;
}

#[async_trait]
impl Gate for super::private_content::PrivateContent {
    async fn admit(&self, scope: &SendScope, provider: &str) -> Result<(), Vec<u8>> {
        super::private_content::PrivateContent::admit(self, scope, provider).await
    }
}

/// The held-call key a completion waits under for the person's consent: apart from classify's
/// batches, which share the grants store's keys.
pub fn held_batch_id(key: &str) -> String {
    format!("{STORE_ROLE}:{key}")
}

/// The completion key a held-call key names, when it is a completion's.
pub fn held_key(batch_id: &str) -> Option<&str> {
    batch_id.strip_prefix(STORE_ROLE)?.strip_prefix(':')
}

/// What became of a call the private-content gate refused for want of the person's consent.
pub enum Consented {
    /// A grant the person gave earlier releases it: the call runs now.
    Released,
    /// It is refused, or held for the person's answer: this is the caller's answer.
    Answered(Answer),
}

/// A completion refused for want of consent, as its consent card and held row record it: an
/// approval runs it on the route and at the prices it was admitted with, never on a route routing
/// picks again, since the person consented to that route's provider.
pub struct ConsentCall<'a> {
    /// [`held_batch_id`] of the call's key.
    pub batch_id: String,
    pub batch_scope: &'a BatchScope,
    pub provider: &'a str,
    /// The route as `<provider>/<model>[:<variant>]`, as the held row records it.
    pub model: String,
    /// The route's Model Catalog row, `<provider>/<model>` without the variant: the catalog
    /// keys rows by model, so this is where the consent card's display names are read.
    pub catalog_model: String,
    /// The arguments as the caller sent them.
    pub request: &'a str,
    pub args_digest: &'a str,
    /// The frozen route and prices, as the completion record keeps them.
    pub frozen_row: String,
}

/// Consent holds, shared with classify: a standing deny refuses, a standing grant releases, and
/// otherwise a consent card is filed and the call held until the person answers. Given only for
/// a caller that reads held replies and named a `call_key`.
#[async_trait]
pub trait Consent: Send + Sync {
    /// The held call's answer when a call waits under `batch_id` (held, or settled while
    /// held), so a repeat of its key answers that instead of running. A repeat whose arguments
    /// or scope are not the held call's is refused as a reused key.
    fn held(&self, batch_id: &str, batch_scope: &BatchScope, args_digest: &str) -> Option<Answer>;
    /// What becomes of `call`, which the gate refused with `refused` under `scope`.
    async fn consent(
        &self,
        refused: Vec<u8>,
        scope: &SendScope,
        call: ConsentCall<'_>,
    ) -> Consented;
}

/// A held completion the person approved, as its held row recorded it.
pub struct Approved {
    pub batch_id: String,
    pub batch_scope: BatchScope,
    pub principal: Option<BindPrincipal>,
    pub request: String,
    pub args_digest: String,
    pub frozen_row: String,
}

/// The session runtime a completion's run goes through: the same calls a `session.send`,
/// `session.retract`, `run.result` and `run.cancel` reach.
#[async_trait]
pub trait Sessions: Send + Sync {
    async fn send(&self, request: SendRequest) -> Result<SendResponse, ServeError>;
    async fn retract(
        &self,
        session: &LineageKey,
        submission_id: SubmissionId,
    ) -> Result<RetractResponse, ServeError>;
    async fn run_result(
        &self,
        session: &LineageKey,
        run_id: RunId,
    ) -> Result<RunResultResponse, ServeError>;
    async fn cancel(&self, session: &LineageKey, run_id: RunId) -> Result<(), ServeError>;
    /// What became of the session's send `send_id`; `Err(UnknownSend)` when it records none.
    async fn send_status(
        &self,
        session: &LineageKey,
        send_id: &str,
        principal: Option<&BindPrincipal>,
    ) -> Result<broca_wire::SendResult, ServeError>;
    /// Whether this process is about to end, so that a run paused for the restart goes on only in
    /// the next one.
    fn restarting(&self) -> bool {
        false
    }
}

#[async_trait]
impl Sessions for broca_module::LineageRegistry {
    fn restarting(&self) -> bool {
        self.leaves_paused_runs_to_the_next_process()
    }

    async fn send(&self, request: SendRequest) -> Result<SendResponse, ServeError> {
        broca_module::ServeHandler::send(self, request).await
    }

    async fn retract(
        &self,
        session: &LineageKey,
        submission_id: SubmissionId,
    ) -> Result<RetractResponse, ServeError> {
        broca_module::ServeHandler::retract(self, session, submission_id).await
    }

    async fn run_result(
        &self,
        session: &LineageKey,
        run_id: RunId,
    ) -> Result<RunResultResponse, ServeError> {
        broca_module::ServeHandler::run_result(self, session, run_id).await
    }

    async fn cancel(&self, session: &LineageKey, run_id: RunId) -> Result<(), ServeError> {
        broca_module::ServeHandler::cancel(self, session, run_id)
            .await
            .map(|_| ())
    }

    async fn send_status(
        &self,
        session: &LineageKey,
        send_id: &str,
        principal: Option<&BindPrincipal>,
    ) -> Result<broca_wire::SendResult, ServeError> {
        broca_module::ServeHandler::send_status(self, session, send_id, principal)
            .await
            .map(|reply| reply.result)
    }
}

/// A completion's admitted route and price from Routing. A run that already started keeps both.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Frozen {
    model: complete::Model,
    /// The select's decision. Every attempt's send names it, so routing admits the run on the
    /// account it chose and priced the route for, not on an account it picks afresh.
    decision_id: String,
    /// The key pool and credential routing chose with the route, when its policy names a key
    /// pool. Every attempt's send names them as its account hints.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    auth: Option<RunnerAuth>,
    /// `metered` or `subscription_equivalent`, as routing priced the route.
    basis: String,
    /// Nanodollars per million tokens. Subscription-equivalent rates arrive already divided by
    /// the plan's multiplier.
    input_rate: RateNanosPerMtok,
    output_rate: RateNanosPerMtok,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cache_read_rate: Option<RateNanosPerMtok>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cache_write_rate: Option<RateNanosPerMtok>,
    /// Also carried while the call is held for consent, before there is a System One row for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    list_id: Option<String>,
}

/// A call that passed admission: its checked request and where it is recorded.
struct Admitted {
    request: complete::Request,
    /// The arguments as the caller sent them, for the record's identity.
    identity: String,
    /// The JCS digest of the arguments: a repeat of the key with other arguments is refused.
    digest: String,
    /// The record key, derived from the caller, its scope and the `call_key`; random for a call
    /// without a key, which is never replayed.
    key: String,
    /// The key an earlier version recorded this call under; see
    /// [`CallId::earlier`](super::admission::CallId::earlier).
    earlier_key: Option<String>,
    keyed: bool,
    scope: BatchScope,
    /// `broca.complete.<caller>.<run|flow>`.
    consumer: String,
    /// The caller's ceiling in nanodollars, rounded down so it is never raised.
    ceiling_nanos: u64,
}

struct Admission<'a> {
    gate: &'a dyn Gate,
    consent: Option<&'a dyn Consent>,
    approved: bool,
    was_stored: bool,
    wait: list_admission::Wait,
}

pub struct Complete {
    store: Option<Arc<SystemOneStore>>,
    /// This process's name on a record it holds.
    owner: String,
    select: Arc<dyn Select>,
    sessions: Arc<dyn Sessions>,
    send_list: Option<Arc<SendList>>,
    /// The runner module routing may answer: this broca.
    runner: String,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    /// How often a running call's run is read.
    poll: Duration,
    /// How long a run broca cancelled is waited on to stop; [`STOP_WAIT`] unless a test sets it.
    stop_wait: Duration,
    spending_wait: bool,
    /// Calls running in this process, by key: a concurrent repeat of a key with the same
    /// arguments and scope waits for the first.
    flights: Mutex<HashMap<String, Flight>>,
}

/// A call running in this process: what a repeat of its key must match to join it, and where its
/// answer arrives.
struct Flight {
    digest: String,
    scope: BatchScope,
    answer: watch::Receiver<Option<Answer>>,
}

/// Takes a call out of the running calls however its run ends, a panic included, so a later
/// repeat of the key runs rather than joining a call that will never answer.
struct Landing<'a> {
    flights: &'a Mutex<HashMap<String, Flight>>,
    key: &'a str,
}

impl Drop for Landing<'_> {
    fn drop(&mut self) {
        self.flights
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(self.key);
    }
}

impl Complete {
    pub fn new(
        store: impl Into<Option<Arc<SystemOneStore>>>,
        owner: impl Into<String>,
        select: Arc<dyn Select>,
        sessions: Arc<dyn Sessions>,
        runner: impl Into<String>,
    ) -> Self {
        Self {
            store: store.into(),
            owner: owner.into(),
            select,
            sessions,
            send_list: None,
            runner: runner.into(),
            clock: Arc::new(crate::system_one::now_ms),
            poll: Duration::from_millis(250),
            stop_wait: STOP_WAIT,
            spending_wait: broca_module::spend_card::waits_for_spending_checks(),
            flights: Mutex::new(HashMap::new()),
        }
    }

    fn store(&self) -> &Arc<SystemOneStore> {
        self.store
            .as_ref()
            .expect("completion requires the batch store")
    }

    pub fn with_clock(mut self, clock: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        self.clock = clock;
        self
    }

    pub(crate) fn with_send_list(mut self, list: Option<Arc<SendList>>) -> Self {
        self.send_list = list;
        self
    }

    pub(super) fn in_flight(&self) -> usize {
        self.flights.lock().unwrap_or_else(|p| p.into_inner()).len()
    }

    pub fn with_poll(mut self, poll: Duration) -> Self {
        self.poll = poll;
        self
    }

    pub fn with_stop_wait(mut self, stop_wait: Duration) -> Self {
        self.stop_wait = stop_wait;
        self
    }

    /// The tool's input schema, as the catalog lists it and a pin's digest covers.
    pub fn input_schema() -> Value {
        complete::input_schema()
    }

    /// Answer one `llm_complete` call: the result object, or a refusal body stating its spend.
    /// `gate` decides whether the scope may reach the provider routing chose. A scope that read
    /// the person's private content is refused here; completion files no consent card yet.
    pub async fn answer(
        self: &Arc<Self>,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
        arguments: &RawValue,
        call_key: Option<&str>,
        gate: &dyn Gate,
        consent: Option<&dyn Consent>,
    ) -> Answer {
        if self.store.is_none() {
            return Err(super::route::store_damaged_body());
        }
        let mut call = admit(principal, scope, arguments, call_key).map_err(unspent)?;
        if let Some(earlier) = call.earlier_key.take() {
            let now = (self.clock)();
            let stored = self.stored(&earlier, now).await?;
            // Also one without an answer: its run may still be going on, or have answered.
            if stored.is_some_and(|stored| !expired(stored.admitted_at_ms, now)) {
                call.key = earlier;
            }
        }
        // A call held for the person's consent answers as held, or with the answer it settled
        // with, until its record has an outcome: nothing runs it but the approval.
        if call.keyed {
            if let Some(answer) = consent.and_then(|consent| {
                consent.held(&held_batch_id(&call.key), &call.scope, &call.digest)
            }) {
                return answer;
            }
        }
        let flight = {
            let mut flights = self.flights.lock().unwrap_or_else(|p| p.into_inner());
            match flights.get(&call.key) {
                // The key alone doesn't name the call: a repeat with other arguments is refused
                // as a repeat after the call ended would be, rather than given this call's answer.
                Some(running) if running.digest != call.digest || running.scope != call.scope => {
                    return Err(key_reused());
                }
                Some(running) => Err(running.answer.clone()),
                None => {
                    let (sender, receiver) = watch::channel(None);
                    flights.insert(
                        call.key.clone(),
                        Flight {
                            digest: call.digest.clone(),
                            scope: call.scope.clone(),
                            answer: receiver,
                        },
                    );
                    Ok(sender)
                }
            }
        };
        let sender = match flight {
            Ok(sender) => sender,
            Err(running) => return await_flight(running).await,
        };
        let landing = Landing {
            flights: &self.flights,
            key: &call.key,
        };
        let answer = self.run(&call, principal, scope, gate, consent).await;
        drop(landing);
        let _ = sender.send(Some(answer.clone()));
        answer
    }

    async fn run(
        &self,
        call: &Admitted,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
        gate: &dyn Gate,
        consent: Option<&dyn Consent>,
    ) -> Answer {
        let now = (self.clock)();
        // A recorded answer replays before either model-list or Routing work.
        let stored = if call.keyed {
            self.stored(&call.key, now).await?
        } else {
            None
        };
        let mut wait = list_admission::Wait::new();
        let frozen = match &stored {
            Some(stored) if expired(stored.admitted_at_ms, now) => {
                return Err(unspent(being_cleared()))
            }
            Some(stored) => {
                if stored.args_digest != call.digest || stored.scope.as_ref() != Some(&call.scope) {
                    return Err(key_reused());
                }
                if let Some(answer) = replay(&stored.outcomes) {
                    return answer;
                }
                serde_json::from_str::<Frozen>(&stored.frozen_row)
                    .map_err(|_| unspent(internal("the completion record is unreadable")))?
            }
            None => {
                let id = self.current_list(&mut wait).await?;
                let mut frozen = self
                    .price(call, None, call.ceiling_nanos)
                    .await
                    .map_err(unspent)?;
                frozen.list_id = id;
                frozen
            }
        };
        // A resumed call gates whichever provider its claimed row actually admits, after
        // establishing whether there is already a run to join.
        if stored.is_none() || self.send_list.is_none() {
            if let Err(answer) = self.gate_route(call, scope, gate, consent, &frozen).await {
                return answer;
            }
        }
        self.run_on(
            call,
            frozen,
            principal,
            scope,
            Admission {
                gate,
                consent,
                approved: false,
                was_stored: stored.is_some(),
                wait,
            },
        )
        .await
    }

    /// The completion recorded under `key`, if there is one.
    async fn stored(
        &self,
        key: &str,
        now: i64,
    ) -> Result<Option<broca_store::system_one::StoredBatch>, Vec<u8>> {
        let (store, key) = (Arc::clone(self.store()), key.to_owned());
        tokio::task::spawn_blocking(move || store.lookup_live(STORE_ROLE, &key, now))
            .await
            .map_err(|_| unspent(internal("the completion record is unavailable")))?
            .map_err(|_| unspent(internal("the completion record is unavailable")))
    }

    async fn gate_route(
        &self,
        call: &Admitted,
        scope: &SendScope,
        gate: &dyn Gate,
        consent: Option<&dyn Consent>,
        frozen: &Frozen,
    ) -> Result<(), Answer> {
        // Every call that may send text is gated, a resumed one too: a scope may have read the
        // person's private content since the call was first admitted. A replay is not. A call
        // the person may still consent to is held for them, when its caller can wait.
        if let Err(refused) = gate.admit(scope, &frozen.model.provider).await {
            let Some(consent) = consent.filter(|_| call.keyed) else {
                return Err(Err(refused));
            };
            let held = ConsentCall {
                batch_id: held_batch_id(&call.key),
                batch_scope: &call.scope,
                provider: &frozen.model.provider,
                model: route_key(&frozen.model),
                catalog_model: catalog_key(&frozen.model),
                request: &call.identity,
                args_digest: &call.digest,
                frozen_row: serde_json::to_string(&frozen).expect("a frozen route encodes"),
            };
            match consent.consent(refused, scope, held).await {
                Consented::Released => {}
                Consented::Answered(answer) => return Err(answer),
            }
        }
        Ok(())
    }

    /// Whether the call `key` has a recorded outcome: one that every repeat of the key answers.
    /// A store that can't be read counts as none, so a held call stays approved for another try,
    /// which finds the record if there is one.
    pub async fn recorded(&self, key: &str) -> bool {
        let Some(store) = self.store.clone() else {
            return false;
        };
        let (key, now) = (key.to_owned(), (self.clock)());
        tokio::task::spawn_blocking(move || store.lookup_live(STORE_ROLE, &key, now))
            .await
            .ok()
            .and_then(Result::ok)
            .flatten()
            .is_some_and(|stored| !stored.outcomes.is_empty())
    }

    /// Runs a held completion the person approved, on the model it was held with. It keeps the
    /// prices it was held at, unless the model list was replaced before the send: routing then
    /// prices the same model again, and the call is refused when it may cost more than its ceiling
    /// or routing no longer offers that model. `scope` is the caller's stamp when this process
    /// kept it beside the hold, and
    /// [`SendScope::Internal`] otherwise: a stamp is the daemon's word and a stored row can't
    /// carry it, so after a restart the run is not charged to the caller's run or flow.
    pub async fn approved(self: &Arc<Self>, held: Approved, scope: &SendScope) -> Answer {
        if self.store.is_none() {
            return Err(super::route::store_damaged_body());
        }
        let call = readmit(&held).map_err(unspent)?;
        let frozen: Frozen = serde_json::from_str(&held.frozen_row)
            .map_err(|_| unspent(internal("the held completion's route is unreadable")))?;
        if matches!(scope, SendScope::Internal) {
            tracing::info!(target: "llm_tools", key = %call.key,
                "an approved completion runs without its caller's stamp; its spend is not \
                 charged to the caller's run or flow");
        }
        let flight = {
            let mut flights = self.flights.lock().unwrap_or_else(|p| p.into_inner());
            if flights.contains_key(&call.key) {
                return Err(still_running());
            }
            let (sender, receiver) = watch::channel(None);
            flights.insert(
                call.key.clone(),
                Flight {
                    digest: call.digest.clone(),
                    scope: call.scope.clone(),
                    answer: receiver,
                },
            );
            sender
        };
        let landing = Landing {
            flights: &self.flights,
            key: &call.key,
        };
        // The person approved this route's provider: a record that froze another one (another
        // process admitted the key differently) is not what they approved.
        let answer = self
            .run_on(
                &call,
                frozen,
                held.principal.as_ref(),
                scope,
                Admission {
                    gate: &Approval,
                    consent: None,
                    approved: true,
                    was_stored: true,
                    wait: list_admission::Wait::new(),
                },
            )
            .await;
        drop(landing);
        let _ = flight.send(Some(answer.clone()));
        answer
    }

    /// Claims the call's record on `frozen` and runs it. `gate` decides a recorded route whose
    /// provider is not `frozen`'s.
    async fn run_on(
        &self,
        call: &Admitted,
        mut frozen: Frozen,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
        Admission {
            gate,
            consent,
            approved,
            was_stored,
            mut wait,
        }: Admission<'_>,
    ) -> Answer {
        let now = (self.clock)();
        if !was_stored {
            self.check_row_list(&frozen, &mut wait).await?;
        }
        let approved_route = approved.then(|| frozen.clone());
        let frozen_row = serde_json::to_string(&frozen).expect("a frozen route encodes");
        let model_key = route_key(&frozen.model);
        let claim = BatchClaim {
            role: STORE_ROLE,
            batch_id: &call.key,
            model: &model_key,
            identity: &call.identity,
            body_digest: &call.digest,
            frozen_row: &frozen_row,
            // The runner's permitted list at admission, used to detect a change before a run
            // starts. Routing supplies the price independently; this id doesn't certify it.
            trust_id: frozen.list_id.as_deref(),
            scope: &call.scope,
            ceiling_nanos: Some(call.ceiling_nanos),
            owner: &self.owner,
            now_ms: now,
        };
        let resumed = match self.store().claim(&claim) {
            Ok(Claimed::Fresh) => None,
            Ok(Claimed::Resumed(record)) => Some(record),
            Ok(Claimed::InProgress) => return Err(still_running()),
            Ok(Claimed::Reuse { .. } | Claimed::ScopeMismatch | Claimed::Expired) => {
                return Err(key_reused())
            }
            Err(_) => return Err(unspent(internal("the completion record is unavailable"))),
        };
        let hold = Hold {
            store: self.store(),
            key: &call.key,
            owner: &self.owner,
        };
        // The claimed record is the one that counts, not the lookup above: another process
        // sharing the store may have run and recorded the call in between. Only a key without
        // a run can be admitted again on another list.
        let fresh = resumed.is_none();
        // An outcome and its spend are stored together, and a stored outcome is replayed,
        // so an unanswered key has spent nothing.
        let (attempt, admitted_at, ceiling) = match resumed {
            None => (0, now, call.ceiling_nanos),
            Some(record) => {
                if expired(record.admitted_at_ms, now) {
                    return Err(unspent(being_cleared()));
                }
                if let Some(answer) = replay(&record.outcomes) {
                    return answer;
                }
                let recorded: Frozen = serde_json::from_str(&record.frozen_row)
                    .map_err(|_| unspent(internal("the completion record is unreadable")))?;
                if self.send_list.is_none() && recorded.model.provider != frozen.model.provider {
                    gate.admit(scope, &recorded.model.provider).await?;
                }
                frozen = Frozen {
                    list_id: record.trust_id,
                    ..recorded
                };
                (
                    record.outcomes.len() as u64,
                    record.admitted_at_ms,
                    record.ceiling_nanos.unwrap_or(call.ceiling_nanos),
                )
            }
        };
        let mut turn = attempt;
        if self.send_list.is_some() && (!fresh || was_stored) {
            // A send that ended undelivered cost nothing; one that may have a run can have cost.
            let mut started = false;
            let idle = if fresh {
                true
            } else {
                let status = loop {
                    let session = session_of(&call.key, admitted_at, turn);
                    let status = self
                        .sessions
                        .send_status(&session, SEND_ID, principal)
                        .await;
                    match status {
                        // Withdrawn before it ran, so the call goes on in its next session.
                        Err(ServeError::SendRetracted { .. }) => turn += 1,
                        status => break status,
                    }
                };
                match status {
                    Err(ServeError::UnknownSend) => true,
                    Ok(_) => {
                        started = true;
                        false
                    }
                    Err(error) if undelivered(&error).is_some() => false,
                    Err(error) if error.delivery_unknown() => return Err(delivery_unknown(&error)),
                    Err(_) => return Err(still_running()),
                }
            };
            if idle {
                let id = self.current_list(&mut wait).await?;
                let accepted = approved_route.as_ref().unwrap_or(&frozen);
                let next = if accepted.list_id != id {
                    let pin = approved_route.as_ref().map(|route| route_key(&route.model));
                    let mut next = self
                        .price(call, pin.as_deref(), ceiling)
                        .await
                        .map_err(unspent)?;
                    next.list_id = id;
                    next
                } else {
                    accepted.clone()
                };
                // The person approved this model, and `next` still names it: another list only
                // prices it anew.
                if approved_route.is_none() {
                    if let Err(answer) = self.gate_route(call, scope, gate, consent, &next).await {
                        return answer;
                    }
                }
                self.check_row_list(&next, &mut wait).await?;
                if next != frozen {
                    self.replace_row(call, &next).await?;
                    frozen = next;
                }
            } else if approved_route
                .as_ref()
                .is_some_and(|route| route.model != frozen.model)
            {
                return Err(serialize(Spend::unmarked(started).mark(refused(
                    NO_ROUTE,
                    "the started completion did not use the approved model",
                ))));
            }
        }
        let (answer, ended) = self
            .execute(call, &frozen, (admitted_at, turn, fresh), principal, scope)
            .await;
        // An attempt whose run ended is recorded, a transient failure too: it is the key's final
        // outcome, which every repeat answers without running anything. One whose end broca
        // didn't see (its run couldn't be read, or didn't stop when cancelled, or waits for the
        // restarted broca, or the send was refused without proof that the key has no run) is not
        // recorded: that run may still be running or may have answered, so a repeat reads the same
        // attempt's session again rather than answering a failure that isn't the run's. Neither is
        // a send withdrawn because of a restart: a repeat makes the call again.
        if let Some(Ended {
            spend_nanos,
            tokens,
        }) = ended
        {
            let outcome = StoredOutcome {
                index: attempt,
                outcome: match &answer {
                    Ok(result) => Outcome::Answered(result.get().to_owned()),
                    Err(body) => Outcome::Failed(String::from_utf8_lossy(body).into_owned()),
                },
                input_tokens: tokens.0,
                output_tokens: tokens.1,
            };
            if let Err(error) = self.store().record(
                STORE_ROLE,
                &call.key,
                &self.owner,
                &outcome,
                spend_nanos,
                (self.clock)(),
            ) {
                tracing::warn!(target: "llm_tools", %error,
                    "could not record a completion's outcome; a repeat of its key joins its run");
            }
        }
        drop(hold);
        answer
    }

    /// Ask routing for a route meeting the demand, and check its price against the ceiling.
    async fn price(
        &self,
        call: &Admitted,
        pin: Option<&str>,
        ceiling: u64,
    ) -> Result<Frozen, Refusal> {
        let request = &call.request;
        let input_tokens = input_bound(request);
        let mut requirements = Requirements::iq(demand(request.demand.iq));
        requirements.eq = request.demand.eq.map(demand);
        requirements.max_output_tokens = Some(request.max_output_tokens);
        requirements.input_tokens = Some(input_tokens);
        requirements.max_cost_usd = Some(request.max_cost_usd.clone());
        requirements.structured_output = request.output_schema.is_some().then_some(true);
        let mut query = SelectRequest::new(call.consumer.clone(), requirements)
            .with_runners(vec![self.runner.clone()]);
        if let Some(pin) = pin {
            query = query.with_pin(pin);
        }
        let answer = self.select.select(&query).await.map_err(|error| {
            if let Some(message) = self.select.list_block(&error) {
                refused(batch::PROVIDER_ERROR, message)
            } else {
                select_refusal(error)
            }
        })?;
        let route = &answer.runner.model;
        let model = complete::Model {
            provider: route.provider.clone(),
            model: route.model.clone(),
            variant: route.variant.clone(),
        };
        if pin.is_some_and(|pin| pin != route_key(&model)) {
            return Err(refused(
                NO_ROUTE,
                "routing no longer serves the approved completion model",
            ));
        }
        let Some(price) = &answer.price else {
            return Err(refused(
                COST_UNPRICEABLE,
                format!(
                    "routing chose {}, which it could not price",
                    route_key(&model)
                ),
            ));
        };
        let frozen = freeze(
            model,
            answer.decision_id.clone(),
            answer.runner.auth.clone(),
            price,
        )?;
        let estimate = cost_bound(request, &frozen);
        if estimate > ceiling {
            let mut refusal = refused(
                batch::COST_EXCEEDED,
                format!(
                    "{} may cost up to ${} for this call, over max_cost_usd",
                    route_key(&frozen.model),
                    nanos_to_usd(estimate)
                ),
            );
            refusal.detail.estimate_usd = Some(nanos_to_usd(estimate));
            return Err(refusal);
        }
        Ok(frozen)
    }

    async fn current_list(
        &self,
        wait: &mut list_admission::Wait,
    ) -> Result<Option<String>, Vec<u8>> {
        match &self.send_list {
            Some(list) => wait.current(list).await.map_err(|_| list_unavailable()),
            None => Ok(None),
        }
    }

    async fn check_row_list(
        &self,
        frozen: &Frozen,
        wait: &mut list_admission::Wait,
    ) -> Result<(), Vec<u8>> {
        // Check before storing the price. A subsequent list change is handled by session.send's
        // own admission: it checks the settings it will freeze, and the price is Routing's either way.
        if let Some(list) = &self.send_list {
            if !list_admission::still_current(list, frozen.list_id.as_deref())
                && self.current_list(wait).await? != frozen.list_id
            {
                return Err(list_unavailable());
            }
        }
        Ok(())
    }

    async fn replace_row(&self, call: &Admitted, frozen: &Frozen) -> Result<(), Vec<u8>> {
        let (store, key, owner) = (self.store().clone(), call.key.clone(), self.owner.clone());
        let model = route_key(&frozen.model);
        let row = serde_json::to_string(frozen).expect("a frozen completion route encodes");
        let trust_id = frozen.list_id.clone();
        if tokio::task::spawn_blocking(move || {
            store.relist(
                STORE_ROLE,
                &key,
                &owner,
                FrozenChoice {
                    model: &model,
                    frozen_row: &row,
                    trust_id: trust_id.as_deref(),
                },
            )
        })
        .await
        .ok()
        .and_then(Result::ok)
            == Some(true)
        {
            Ok(())
        } else {
            Err(unspent(internal(
                "the completion record could not be updated",
            )))
        }
    }

    /// Run one attempt and turn its end into the answer and what the ended run spent. If broca
    /// can't establish an outcome, the reply is not recorded so a repeat can read the same run.
    /// `turn` numbers the call's session: it is one higher for each session whose send was withdrawn
    /// before it ran. `fresh` says this process admitted the key just now, so no earlier send can
    /// have used that session.
    async fn execute(
        &self,
        call: &Admitted,
        frozen: &Frozen,
        (admitted_at, mut turn, fresh): (i64, u64, bool),
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
    ) -> (Answer, Option<Ended>) {
        let nothing = Some(Ended {
            spend_nanos: 0,
            tokens: (None, None),
        });
        let (session, sent) = loop {
            let session = session_of(&call.key, admitted_at, turn);
            let send = match send_request(&session, call, frozen, principal, scope) {
                Ok(send) => send,
                Err(refusal) if fresh => return (Err(unspent(refusal)), nothing),
                Err(refusal) => return (Err(serialize(Spend::Unknown.mark(refusal))), None),
            };
            match self.sessions.send(send).await {
                // An earlier call withdrew this session's send before it ran, and a withdrawn
                // send id never runs again.
                Err(ServeError::SendRetracted { .. }) => turn += 1,
                sent => break (session, sent),
            }
        };
        let run_id = match sent {
            Ok(SendResponse::Pending { submission_id, .. }) => {
                let submission = SubmissionId(submission_id);
                match self.sessions.retract(&session, submission.clone()).await {
                    // A queued send survives a restart. Only a durable retraction proves it
                    // won't run. It isn't the key's outcome: only the restart kept the call from
                    // starting, so a repeat runs it.
                    Ok(RetractResponse::Retracted) => return (Err(withdrawn()), None),
                    // The queued entry already named the run as `sub-<run_id>`.
                    Ok(RetractResponse::AlreadyStarted) => RunId(
                        submission
                            .0
                            .strip_prefix("sub-")
                            .unwrap_or(&submission.0)
                            .into(),
                    ),
                    Ok(RetractResponse::NotPending) | Err(_) => {
                        let status = self
                            .sessions
                            .send_status(&session, SEND_ID, principal)
                            .await;
                        if matches!(status, Err(ServeError::SendRetracted { .. })) {
                            return (Err(withdrawn()), None);
                        }
                        if let Err(error @ ServeError::ReplacedChatOutcomeUnknown) = &status {
                            return (Err(delivery_unknown(error)), None);
                        }
                        if let Some(refusal) = status.err().as_ref().and_then(undelivered) {
                            return (Err(refusal), nothing);
                        }
                        let refusal = internal("broca could not withdraw the queued completion");
                        return (Err(serialize(Spend::Unknown.mark(refusal))), None);
                    }
                }
            }
            Ok(
                SendResponse::Active { run_id, .. }
                | SendResponse::Paused { run_id, .. }
                | SendResponse::Finished { run_id, .. },
            ) => RunId(run_id),
            // The completion may have incurred provider charges, so don't record it with zero cost.
            Err(error) if error.delivery_unknown() => return (Err(delivery_unknown(&error)), None),
            Err(error) => {
                // The queued send's end may have been synced before broca recorded the tool's
                // answer.
                if let Some(refusal) = undelivered(&error) {
                    return (Err(refusal), nothing);
                }
                // What the refusal says about this send says nothing about an earlier one under
                // the same key, whose run may be going on. Only the session's records do.
                let earlier = if fresh {
                    Err(ServeError::UnknownSend)
                } else {
                    self.sessions
                        .send_status(&session, SEND_ID, principal)
                        .await
                };
                if let Some(refusal) = earlier.as_ref().err().and_then(undelivered) {
                    return (Err(refusal), nothing);
                }
                use broca_wire::SendResult::{Active, Finished, Paused};
                match earlier {
                    Ok(Active { run_id } | Paused { run_id, .. } | Finished { run_id, .. }) => {
                        RunId(run_id)
                    }
                    // Withdrawn between this call's two questions: the key has no run.
                    Err(ServeError::SendRetracted { .. }) => return (Err(withdrawn()), None),
                    Err(error) if error.delivery_unknown() => {
                        return (Err(delivery_unknown(&error)), None);
                    }
                    Err(ServeError::UnknownSend) if refuses_for_good(&error) => {
                        return (Err(unspent(send_refusal(&error))), nothing);
                    }
                    Err(ServeError::UnknownSend)
                        if matches!(
                            error,
                            ServeError::CatalogWithdrawn(_) | ServeError::Transient(_)
                        ) =>
                    {
                        // This admission did not start a run; a repeat can still start one.
                        return (Err(unspent(send_refusal(&error))), None);
                    }
                    // A store error without a class may have followed the run's start.
                    Err(ServeError::UnknownSend)
                        if fresh && !matches!(error, ServeError::Open(_, None)) =>
                    {
                        return (Err(unspent(send_refusal(&error))), None);
                    }
                    _ => {
                        let refusal = Spend::Unknown.mark(send_refusal(&error));
                        return (Err(serialize(refusal)), None);
                    }
                }
            }
        };
        match self.wait(&session, &run_id).await {
            Ok((result, stop)) => {
                let spending_end = self
                    .spending_wait
                    .then(|| finish_spending(frozen, &result, stop.as_ref(), call.ceiling_nanos))
                    .flatten();
                let (answer, spend_nanos, tokens) = spending_end.unwrap_or_else(|| {
                    finish(&call.request, frozen, &result, stop, call.ceiling_nanos)
                });
                (
                    answer,
                    Some(Ended {
                        spend_nanos,
                        tokens,
                    }),
                )
            }
            // The run may have reached the provider, and nothing here measured it.
            Err(refusal) => (Err(serialize(Spend::Unknown.mark(refusal))), None),
        }
    }

    /// Wait for the run to end, and say whether broca stopped it. A tool call can't wait for a
    /// person to sign in or approve spending. It can wait for the run's first spending check,
    /// which already has its own bound. A run paused for a restart is left alone: the restarted
    /// broca goes on with it, and a repeat of the key reads its answer there. A stopped run that is
    /// still active or paused after `stop_wait` is answered as unread: broca didn't see it end.
    async fn wait(
        &self,
        session: &LineageKey,
        run_id: &RunId,
    ) -> Result<(RunResultResponse, Option<Stop>), Refusal> {
        let deadline = tokio::time::Instant::now() + MAX_RUN;
        let context = broca_session_loop::spend_limit::CallSpendContext::current();
        let spending_end = context.deadline.map_or(deadline, |end| end.min(deadline));
        let mut stop = None;
        let mut stop_by = None;
        loop {
            let result = self
                .sessions
                .run_result(session, run_id.clone())
                .await
                .map_err(|error| {
                    refused(
                        batch::PROVIDER_ERROR,
                        format!("the completion's run could not be read: {error}"),
                    )
                })?;
            let checking_spend = result.state == "paused"
                && (matches!(result.reason.as_deref(), Some("spending_unsettled"))
                    || (self.spending_wait
                        && matches!(result.reason.as_deref(), Some("spend_check"))));
            match (result.state.as_str(), &stop) {
                ("completed", Some(Stop::SpendCheck)) => return Ok((result, None)),
                ("active" | "paused", Some(_)) => {
                    if stop_by.is_some_and(|by| tokio::time::Instant::now() >= by) {
                        return Err(refused(
                            batch::PROVIDER_ERROR,
                            "the completion's run did not stop when broca cancelled it",
                        ));
                    }
                }
                ("paused", None) if paused_for_restart(&result) && self.sessions.restarting() => {
                    return Err(refused(
                        batch::PROVIDER_ERROR,
                        "Model Runner is restarting and finishes this call afterwards; repeat it \
                         with the same call_key",
                    ));
                }
                ("active", None) if tokio::time::Instant::now() < deadline => {}
                ("paused", None)
                    if paused_for_restart(&result) && tokio::time::Instant::now() < deadline => {}
                ("paused", None) if checking_spend => {
                    if context.cancel.is_cancelled() || tokio::time::Instant::now() >= spending_end
                    {
                        stop = Some(Stop::SpendCheck);
                        stop_by = Some(tokio::time::Instant::now() + self.stop_wait);
                        let _ = self.sessions.cancel(session, run_id.clone()).await;
                    } else {
                        tokio::select! {
                            () = context.cancel.cancelled() => {},
                            () = tokio::time::sleep_until(spending_end) => {},
                            () = tokio::time::sleep(self.poll) => {},
                        }
                        continue;
                    }
                }
                ("active", None) => {
                    stop = Some(Stop::TimedOut);
                    stop_by = Some(tokio::time::Instant::now() + self.stop_wait);
                    let _ = self.sessions.cancel(session, run_id.clone()).await;
                }
                ("paused", None) => {
                    stop = Some(Stop::Paused(result.reason.clone().unwrap_or_default()));
                    stop_by = Some(tokio::time::Instant::now() + self.stop_wait);
                    let _ = self.sessions.cancel(session, run_id.clone()).await;
                }
                _ => return Ok((result, stop)),
            }
            tokio::time::sleep(self.poll).await;
        }
    }
}

/// What an attempt whose run ended spent, in nanodollars, and its measured input and output
/// tokens.
struct Ended {
    spend_nanos: u64,
    tokens: (Option<u64>, Option<u64>),
}

type FinishedAttempt = (Answer, u64, (Option<u64>, Option<u64>));

/// Why broca stopped a completion's run before it ended on its own.
#[derive(Debug, PartialEq)]
enum Stop {
    /// The run paused, for this reason.
    Paused(String),
    /// The run ran past [`MAX_RUN`].
    TimedOut,
    /// The caller stopped waiting while the run was checking spending.
    SpendCheck,
}

/// Releases the record's hold when the call ends, whichever way it ends.
struct Hold<'a> {
    store: &'a SystemOneStore,
    key: &'a str,
    owner: &'a str,
}

impl Drop for Hold<'_> {
    fn drop(&mut self) {
        if let Err(error) = self.store.release(STORE_ROLE, self.key, self.owner) {
            tracing::warn!(target: "llm_tools", %error, "could not release a completion's record");
        }
    }
}

/// Scope, argument and schema admission, before anything is read or written.
fn admit(
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
    arguments: &RawValue,
    call_key: Option<&str>,
) -> Result<Admitted, Refusal> {
    let (batch_scope, stamp) = super::admission::admit_scope(principal, scope)?;
    let value: Value = serde_json::from_str(arguments.get())
        .map_err(|error| Refusal::invalid_params("arguments", error.to_string()))?;
    let object = value
        .as_object()
        .ok_or_else(|| Refusal::invalid_params("arguments", "arguments must be an object"))?;
    const MEMBERS: &[&str] = &[
        "demand",
        "prompt",
        "system",
        "output_schema",
        "max_output_tokens",
        "max_cost_usd",
    ];
    if let Some(field) = object
        .keys()
        .find(|field| !MEMBERS.contains(&field.as_str()))
    {
        return Err(Refusal::invalid_params(
            field,
            format!("unknown argument {field}"),
        ));
    }
    for field in ["demand", "prompt", "max_output_tokens", "max_cost_usd"] {
        if !object.contains_key(field) {
            return Err(Refusal::invalid_params(
                field,
                format!("{field} is required"),
            ));
        }
    }
    if !object.get("max_cost_usd").is_some_and(Value::is_number) {
        return Err(Refusal::invalid_params(
            "max_cost_usd",
            "max_cost_usd is a required non-negative number",
        ));
    }
    let request: complete::Request = serde_json::from_value(value.clone())
        .map_err(|error| Refusal::invalid_params("arguments", error.to_string()))?;
    complete::validate_request(&request).map_err(validation_refusal)?;
    if let Some(schema) = &request.output_schema {
        let structured = broca_protocol::structured_output::StructuredOutput::new(
            broca_protocol::structured_output::Mode::FinalText,
            Value::Object(schema.clone()),
        );
        broca_protocol::structured_output::check_compiles(&structured).map_err(|_| {
            Refusal::invalid_params(
                "output_schema",
                "output_schema must be a draft 2020-12 JSON Schema broca can compile, with no \
                 reference outside itself",
            )
        })?;
    }
    let ceiling_nanos = usd_to_nanos(&request.max_cost_usd, Rounding::Down)
        .ok_or_else(|| Refusal::invalid_params("max_cost_usd", "max_cost_usd is out of range"))?;
    let id = super::admission::call_id(principal, stamp, call_key)?;
    Ok(Admitted {
        identity: serde_json::to_string(&value).expect("JSON values encode"),
        digest: super::admission::hash(&value),
        request,
        key: id.key,
        earlier_key: id.earlier,
        keyed: id.keyed,
        consumer: consumer(principal, &batch_scope),
        scope: batch_scope,
        ceiling_nanos,
    })
}

/// The admission of a held completion the person approved, from its held row: the arguments it
/// was admitted with, checked again, under the key and scope it was held with.
fn readmit(held: &Approved) -> Result<Admitted, Refusal> {
    let key = held_key(&held.batch_id)
        .ok_or_else(|| internal("the held call is not a completion"))?
        .to_owned();
    let value: Value = serde_json::from_str(&held.request)
        .map_err(|_| internal("the held completion's arguments are unreadable"))?;
    let request: complete::Request = serde_json::from_value(value)
        .map_err(|_| internal("the held completion's arguments are unreadable"))?;
    complete::validate_request(&request).map_err(validation_refusal)?;
    let ceiling_nanos = usd_to_nanos(&request.max_cost_usd, Rounding::Down)
        .ok_or_else(|| Refusal::invalid_params("max_cost_usd", "max_cost_usd is out of range"))?;
    Ok(Admitted {
        identity: held.request.clone(),
        digest: held.args_digest.clone(),
        request,
        key,
        earlier_key: None,
        keyed: true,
        consumer: consumer(held.principal.as_ref(), &held.batch_scope),
        scope: held.batch_scope.clone(),
        ceiling_nanos,
    })
}

/// `broca.complete.<caller>.<run|flow>`: the caller is the module the daemon stamped on the
/// route's bind, or `direct`.
fn consumer(principal: Option<&BindPrincipal>, scope: &BatchScope) -> String {
    super::admission::scoped_consumer(CONSUMER_ROOT, principal, scope)
}

/// The gate of a run the person approved: they approved one route's provider, so a record that
/// froze another is refused rather than gated again.
struct Approval;

#[async_trait]
impl Gate for Approval {
    async fn admit(&self, _scope: &SendScope, _provider: &str) -> Result<(), Vec<u8>> {
        Err(unspent(internal(
            "the completion's record names another route than the one the person approved",
        )))
    }
}

fn validation_refusal(error: cortexkit_llm_tools::ValidationError) -> Refusal {
    use cortexkit_llm_tools::ValidationError as E;
    match error {
        E::DemandOutOfRange { field } => {
            Refusal::invalid_params(field, "a demand is an integer from 0 to 100")
        }
        E::EmptyPrompt => Refusal::invalid_params("prompt", "prompt must not be empty"),
        E::ZeroMaxOutputTokens => {
            Refusal::invalid_params("max_output_tokens", "max_output_tokens must be at least 1")
        }
        E::OutputSchemaTooLarge { size, limit } => Refusal::invalid_params(
            "output_schema",
            format!("output_schema is {size} bytes, over the {limit}-byte limit"),
        ),
        E::NegativeCost { field } => Refusal::invalid_params(field, "cost must not be negative"),
        E::Role(refusal) => refusal,
        other => Refusal::invalid_params("arguments", other.to_string()),
    }
}

/// A demand score as routing takes it; admission has checked it is in 0..=100.
fn demand(score: i64) -> u8 {
    u8::try_from(score.clamp(0, 100)).expect("a clamped demand fits")
}

/// An upper bound on the call's input tokens: the byte lengths of everything the caller sent
/// that reaches the model, plus broca's own framing.
fn input_bound(request: &complete::Request) -> u64 {
    let schema = request.output_schema.as_ref().map_or(0, |schema| {
        Tokens::bound_of_json(schema).map_or(u64::MAX, Tokens::count)
    });
    Tokens::bound_of_text(&request.prompt)
        .count()
        .saturating_add(
            request
                .system
                .as_deref()
                .map_or(0, |system| Tokens::bound_of_text(system).count()),
        )
        .saturating_add(schema)
        .saturating_add(OVERHEAD_TOKENS)
}

fn cost_bound(request: &complete::Request, frozen: &Frozen) -> u64 {
    cost_nanos(input_bound(request), frozen.input_rate)
        .ok()
        .zip(cost_nanos(request.max_output_tokens, frozen.output_rate).ok())
        .and_then(|(input, output)| input.checked_add(output))
        .unwrap_or(u64::MAX)
}

/// The select answer's price as integer rates, rounded up so a cost is never lowered.
fn freeze(
    model: complete::Model,
    decision_id: String,
    auth: Option<RunnerAuth>,
    price: &Price,
) -> Result<Frozen, Refusal> {
    let unpriceable = || {
        refused(
            COST_UNPRICEABLE,
            format!("routing's price for {} is not usable", route_key(&model)),
        )
    };
    let rate = |usd: &serde_json::Number| {
        usd_to_nanos(usd, Rounding::Up).and_then(|nanos| RateNanosPerMtok::try_from(nanos).ok())
    };
    let rates = &price.rates_per_mtok;
    let basis = match price.basis {
        PriceBasis::Metered => "metered",
        PriceBasis::SubscriptionEquivalent => "subscription_equivalent",
        #[allow(unreachable_patterns)]
        _ => return Err(unpriceable()),
    };
    Ok(Frozen {
        input_rate: rate(&rates.input).ok_or_else(unpriceable)?,
        output_rate: rate(&rates.output).ok_or_else(unpriceable)?,
        cache_read_rate: rates.cache_read.as_ref().and_then(rate),
        cache_write_rate: rates.cache_write.as_ref().and_then(rate),
        basis: basis.to_owned(),
        decision_id,
        auth,
        model,
        list_id: None,
    })
}

fn route_key(model: &complete::Model) -> String {
    match &model.variant {
        Some(variant) => format!("{}/{}:{variant}", model.provider, model.model),
        None => catalog_key(model),
    }
}

/// The Model Catalog id of the route's model, `<provider>/<model>`. A variant selects how the
/// model is run, not another catalog row, so it is left out.
fn catalog_key(model: &complete::Model) -> String {
    format!("{}/{}", model.provider, model.model)
}

/// The session that call `key` runs in, its `turn`th. `admitted_at` is the record's first
/// admission, in milliseconds: a session outlives the record it ran for (its seven days count
/// from its run's end, the record's from the call's admission), so a key used again after its
/// record expired must name new sessions rather than reach the old call's run. It is in
/// broca's folderless namespace: a completion reads no files, and its spend is attributed by
/// the caller's scope.
fn session_of(key: &str, admitted_at: i64, turn: u64) -> LineageKey {
    broca_module::completion_session::completion_session(key, admitted_at, turn)
}

/// The attempt's one send: the caller's text on the frozen route, no tools, the output cap,
/// no prompt cache, a JSON answer when the call has a schema, and the caller's principal and
/// scope, so the run's spend is the caller's. It names routing's decision and the key pool and
/// credential routing chose with it, so the account the run is admitted on is the one its
/// price was frozen for.
fn send_request(
    session: &LineageKey,
    call: &Admitted,
    frozen: &Frozen,
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
) -> Result<SendRequest, Refusal> {
    use crate::wire::{SendParams, SendParamsExt};
    let request = &call.request;
    let mut params = json!({
        "model": frozen.model,
        "prompt": request.prompt,
        "send_id": SEND_ID,
        "title": "llm.complete",
        "tools": [],
        "generation": {"max_output_tokens": request.max_output_tokens},
        "cache": {"ttl": "none"},
        "retention": RETENTION_SECS,
        "one_shot": true,
        "route_decision_id": frozen.decision_id,
    });
    // Routing names a key pool and credential only for a provider whose policy pools API keys,
    // so the hints go with the API-key method; a route without them (a subscription account)
    // is tied to its account by the decision alone.
    if let Some(auth) = &frozen.auth {
        params["auth"] = json!({
            "method": "apikey",
            "pool": auth.pool,
            "credential_id": auth.credential_id,
        });
    }
    if let Some(system) = &request.system {
        params["system"] = json!(system);
    }
    if let Some(schema) = &request.output_schema {
        params["structured_output"] = json!({"mode": "final_text", "schema": schema});
    }
    let params: SendParams = serde_json::from_value(params)
        .map_err(|error| internal(&format!("the completion's send did not encode: {error}")))?;
    let mut send = params
        .into_send_request(session.clone(), None)
        .map_err(|error| internal(&format!("the completion's send was refused: {error}")))?;
    send.request.principal = principal.cloned();
    send.request.scope = scope.clone();
    Ok(send)
}

/// A stopped or unanswered spending check cannot bill the caller for a model request that
/// never went out. Preserve the original error wording and any repair detail.
fn finish_spending(
    frozen: &Frozen,
    result: &RunResultResponse,
    stop: Option<&Stop>,
    ceiling: u64,
) -> Option<FinishedAttempt> {
    use broca_session_loop::spend_limit::{CheckWait, SpendUnavailable};
    let (message, causes) = match &result.error {
        Some(error)
            if error.as_inner().provider_code.as_deref() == Some(SpendUnavailable::CODE) =>
        {
            let wire = serde_json::to_value(error).ok()?;
            (
                error.as_inner().message.clone(),
                wire["detail"].get("causes").cloned(),
            )
        }
        _ if stop == Some(&Stop::SpendCheck) && result.state == "cancelled" => {
            (CheckWait::unavailable().message, None)
        }
        _ => return None,
    };
    let no_usage = broca_protocol::usage::RunUsage::default();
    let usage = result.usage.as_ref().unwrap_or(&no_usage);
    let measured = tool_usage(usage);
    let (spend, debit) = match cost_of(usage, frozen) {
        Some(nanos) => (Spend::Measured(usd(nanos)), nanos),
        None if usage.steps == 0 && usage.stopped_steps.unwrap_or(0) == 0 => (Spend::Nothing, 0),
        None => (Spend::Unknown, ceiling),
    };
    let refusal = spend.mark(
        Refusal::new(SpendUnavailable::CODE, message)
            .with_detail(batch::RefusalDetail::new(batch::ErrorClass::Permanent)),
    );
    let mut body = serde_json::to_value(refusal).expect("refusal encodes");
    if let Some(causes) = causes {
        body["detail"]["causes"] = causes;
    }
    Some((
        Err(serde_json::to_vec(&body).expect("refusal encodes")),
        debit,
        (measured.input_tokens, measured.output_tokens),
    ))
}

/// The answer, spend and measured tokens of an attempt whose run ended.
fn finish(
    request: &complete::Request,
    frozen: &Frozen,
    result: &RunResultResponse,
    stop: Option<Stop>,
    ceiling_nanos: u64,
) -> FinishedAttempt {
    let no_usage = broca_protocol::usage::RunUsage::default();
    let usage = result.usage.as_ref().unwrap_or(&no_usage);
    let measured = tool_usage(usage);
    let tokens = (measured.input_tokens, measured.output_tokens);
    let ran = usage.steps > 0 || usage.stopped_steps.unwrap_or(0) > 0;
    let cost = cost_of(usage, frozen);
    let spent = cost.unwrap_or(ceiling_nanos);
    if stop.is_some() || result.state != "completed" {
        let (refusal, unbilled) = match stop {
            Some(Stop::Paused(reason)) => pause_refusal(&reason),
            Some(Stop::TimedOut) => (
                refused(
                    batch::PROVIDER_ERROR,
                    "the completion ran longer than broca allows and was stopped",
                ),
                false,
            ),
            Some(Stop::SpendCheck) | None => run_refusal(result),
        };
        // A free refusal does not erase an earlier stream or a possibly sent attempt recovered
        // after a crash.
        let spend = match cost {
            Some(nanos) => Spend::Measured(usd(nanos)),
            None if unbilled && !ran => Spend::Nothing,
            _ => Spend::Unknown,
        };
        let debit = if spend == Spend::Nothing { 0 } else { spent };
        return (Err(serialize(spend.mark(refusal))), debit, tokens);
    }
    let spend = match cost {
        Some(nanos) => Spend::Measured(usd(nanos)),
        None => Spend::Unknown,
    };
    let (text, json) = match &request.output_schema {
        None => (
            Some(
                result
                    .final_message
                    .as_ref()
                    .map(|message| message.text.clone())
                    .unwrap_or_default(),
            ),
            None,
        ),
        Some(_) => {
            let structured = result.structured_output.as_ref();
            match structured
                .filter(|so| so.validation == broca_protocol::structured_output::validation::PASSED)
            {
                Some(so) => (None, Some(so.value.clone().unwrap_or(Value::Null))),
                None => {
                    let first = structured
                        .and_then(|so| so.errors.as_ref())
                        .and_then(|errors| errors.first())
                        .map_or_else(|| "it gave no JSON value".to_owned(), Clone::clone);
                    let refusal = refused(
                        OUTPUT_INVALID,
                        format!("the model's answer does not match output_schema: {first}"),
                    );
                    return (Err(serialize(spend.mark(refusal))), spent, tokens);
                }
            }
        }
    };
    let Some(nanos) = cost else {
        // The provider answered, but a count the price needs is missing: the answer is withheld
        // rather than returned with a guessed cost.
        let refusal = refused(
            COST_UNMEASURED,
            "the provider did not report the token counts this call is priced by",
        );
        return (Err(serialize(refusal)), spent, tokens);
    };
    let model = usage
        .by_model
        .last()
        .map(|used| complete::Model {
            provider: used.provider.clone(),
            model: used.model.clone(),
            variant: used.variant.clone(),
        })
        .unwrap_or_else(|| frozen.model.clone());
    let answer = complete::Result {
        text,
        json,
        model,
        usage: measured,
        cost_usd: nanos_to_usd(nanos),
    };
    if let Err(error) = complete::validate_result_for_request(request, &answer) {
        let refusal = internal(&format!("the completion's result is malformed: {error}"));
        return (
            Err(serialize(Spend::Measured(usd(nanos)).mark(refusal))),
            nanos,
            tokens,
        );
    }
    let encoded = serde_json::to_string(&answer).expect("a result encodes");
    if encoded.len() > MAX_ANSWER_BYTES {
        let refusal = refused(
            batch::ANSWER_TOO_LARGE,
            format!(
                "the answer is {} bytes, over broca's {MAX_ANSWER_BYTES}-byte limit",
                encoded.len()
            ),
        );
        return (
            Err(serialize(Spend::Measured(usd(nanos)).mark(refusal))),
            nanos,
            tokens,
        );
    }
    (
        Ok(RawValue::from_string(encoded).expect("an encoded result is JSON")),
        nanos,
        tokens,
    )
}

/// The run's cost at the frozen rates, or `None` when the price needs an unmeasured count. A
/// cache count the provider didn't report contributes nothing: such a provider counts the whole
/// input as input. A cache count it did report needs that rate.
fn cost_of(usage: &broca_protocol::usage::RunUsage, frozen: &Frozen) -> Option<u64> {
    let stopped = u64::from(usage.stopped_steps.unwrap_or(0));
    let calls = usage.steps.saturating_add(stopped);
    // A total across a retry cannot tell us whether the stopped attempt contributed to every
    // priced count. The later attempt's report does not measure the earlier one's missing counts.
    if calls == 0 || usage.unreported_steps > 0 || (stopped > 0 && calls > 1) {
        return None;
    }
    if [
        "input_tokens",
        "output_tokens",
        "cached_input_tokens",
        "cache_write_tokens",
    ]
    .into_iter()
    .any(|count| is_estimated(usage, count))
    {
        return None;
    }
    let part = |tokens: Option<u64>, rate: Option<RateNanosPerMtok>| match tokens {
        None | Some(0) => Some(0),
        Some(tokens) => cost_nanos(tokens, rate?).ok(),
    };
    [
        cost_nanos(usage.input_tokens?, frozen.input_rate).ok(),
        cost_nanos(usage.output_tokens?, frozen.output_rate).ok(),
        part(usage.cached_input_tokens, frozen.cache_read_rate),
        part(usage.cache_write_tokens, frozen.cache_write_rate),
    ]
    .into_iter()
    .try_fold(0u64, |total, part| total.checked_add(part?))
}

fn is_estimated(usage: &broca_protocol::usage::RunUsage, count: &str) -> bool {
    usage.estimated.iter().flatten().any(|name| name == count)
}

fn tool_usage(usage: &broca_protocol::usage::RunUsage) -> cortexkit_llm_tools::Usage {
    // Run totals can include guessed counters from interrupted streams. The tool's usage and
    // the measured counts stored for replay must never include those estimates.
    let measured = |count, value: Option<u64>| value.filter(|_| !is_estimated(usage, count));
    let output_tokens = measured("output_tokens", usage.output_tokens);
    cortexkit_llm_tools::Usage {
        input_tokens: measured("input_tokens", usage.input_tokens),
        cached_input_tokens: measured("cached_input_tokens", usage.cached_input_tokens),
        cache_write_tokens: measured("cache_write_tokens", usage.cache_write_tokens),
        output_tokens,
        // A breakdown of the output count only; a provider that reports it otherwise is left out.
        reasoning_tokens: measured("reasoning_tokens", usage.reasoning_tokens)
            .filter(|reasoning| output_tokens.is_some_and(|output| *reasoning <= output)),
    }
}

fn usd(nanos: u64) -> f64 {
    nanos_to_usd(nanos).as_f64().unwrap_or(f64::INFINITY)
}

/// The refusal for a run that ended without completing, and whether its cause is one a
/// provider doesn't bill.
fn run_refusal(result: &RunResultResponse) -> (Refusal, bool) {
    match result.state.as_str() {
        "context_ceiling" => (too_long(), true),
        "error" => match &result.error {
            Some(error) => provider_refusal(error),
            None => (
                refused(
                    batch::PROVIDER_ERROR,
                    "the completion's run ended in an error",
                ),
                false,
            ),
        },
        state => (
            refused(
                batch::PROVIDER_ERROR,
                format!("the completion's run ended {state}"),
            ),
            false,
        ),
    }
}

fn too_long() -> Refusal {
    Refusal::invalid_params(
        "prompt",
        "the prompt and system text don't fit the chosen model's context",
    )
}

/// The completion code for a provider error, and whether this attempt could not bill: a local
/// model-list block or a provider refusal before model work.
fn provider_refusal(error: &broca_protocol::caller::SharedProviderError) -> (Refusal, bool) {
    use cortexkit_role_llm_runner::errors::provider_codes as codes;
    let inner = error.as_inner();
    let message = inner.message.clone();
    let no_list = broca_module::serve::admission_refusal::no_catalog_error();
    let (code, unbilled) = match inner.provider_code.as_deref().unwrap_or_default() {
        codes::CATALOG_WITHDRAWN => (batch::PROVIDER_ERROR, true),
        _ if inner.provider_code == no_list.provider_code && message == no_list.message => {
            (batch::PROVIDER_ERROR, true)
        }
        codes::ACCOUNT_LIMIT_EXHAUSTED | codes::INSUFFICIENT_QUOTA => {
            (batch::ACCOUNT_LIMIT_EXHAUSTED, true)
        }
        codes::BILLING_EXHAUSTED => (batch::ACCOUNT_WALLED, true),
        codes::ACCESS_TERMINATED_ERROR => (batch::ACCOUNT_NOT_ENTITLED, true),
        codes::CONCURRENCY_FULL => (batch::RATE_LIMITED, true),
        codes::CONTEXT_OVERFLOW => return (too_long(), true),
        codes::OUTPUT_CEILING => (batch::ANSWER_TOO_LARGE, false),
        codes::CYBER_POLICY
        | codes::BIO_POLICY
        | codes::MISALIGNMENT_POLICY_VIOLATION
        | codes::CONTENT_FILTER
        | codes::HOST_POLICY_REFUSED => (batch::PROVIDER_REFUSED, false),
        _ => match error.class_wire() {
            "auth_required" => (batch::AUTH_FAILED, true),
            "context_overflow" => return (too_long(), true),
            "permanent" => (batch::INVALID_ITEM, true),
            _ => (batch::PROVIDER_ERROR, false),
        },
    };
    (refused(code, message), unbilled)
}

fn paused_for_restart(result: &RunResultResponse) -> bool {
    result.reason.as_deref() == Some(broca_protocol::PauseReason::Restart.as_str())
}

/// The refusal for a run broca stopped because it paused, and whether its cause is unbilled.
fn pause_refusal(reason: &str) -> (Refusal, bool) {
    match reason {
        "auth_required" => (
            refused(
                batch::AUTH_FAILED,
                "the chosen account needs signing in again",
            ),
            true,
        ),
        "account_limit" => (
            refused(
                batch::ACCOUNT_LIMIT_EXHAUSTED,
                "the chosen account is at its usage limit until it resets",
            ),
            true,
        ),
        other => (
            refused(
                batch::PROVIDER_ERROR,
                format!("the completion's run paused ({other}) and was stopped"),
            ),
            false,
        ),
    }
}

/// Whether a refused send was decided against, so that recording the refusal as the key's
/// outcome is right once no earlier run exists. Anything else, an error this list doesn't know
/// included, may be answered differently in a moment and leaves the key open.
fn refuses_for_good(error: &ServeError) -> bool {
    use broca_core::run::ReasoningModeRefusalKind;
    match error {
        ServeError::InvalidParams { .. }
        | ServeError::ContextCeiling(_)
        | ServeError::RetentionInvalid(_)
        | ServeError::VariantUnsupported(_)
        | ServeError::ProviderUrlUnresolved(_)
        | ServeError::ProviderNotSignedIn(_)
        | ServeError::ModelUnknown(_)
        | ServeError::ServiceTierInvalid { .. }
        | ServeError::NotServedOnNewStorage { .. }
        | ServeError::ScopeRefused(_)
        | ServeError::PlanRefused(_)
        | ServeError::DeliveryRefused { .. }
        | ServeError::CredentialAmbiguous { .. }
        | ServeError::AccountSelectionRefused(_) => true,
        ServeError::ReasoningModeRefused(refusal) => {
            matches!(refusal.kind, ReasoningModeRefusalKind::Problem(_))
        }
        ServeError::Open(_, Some(class)) => *class != broca_protocol::ErrorClass::Transient,
        _ => false,
    }
}

fn send_refusal(error: &ServeError) -> Refusal {
    refused(
        batch::PROVIDER_ERROR,
        format!("the completion's run could not start: {error}"),
    )
}

/// The key's final refusal when `error` proves that its queued send was never delivered and never
/// will be: no request left broca, so nothing was spent. `None` for every other error, which
/// leaves open whether a run started, and for a withdrawn send, which a repeat of the call makes
/// again.
fn undelivered(error: &ServeError) -> Option<Vec<u8>> {
    use broca_records::record::SendEndReason;
    let (outcome, reason) = match error {
        ServeError::SendEnded {
            outcome, reason, ..
        } => (*outcome, *reason),
        _ => return None,
    };
    let refusal = || Some(unspent(send_refusal(error)));
    // A send left behind by a session that went on elsewhere has no recorded end, so this reason
    // is the only one that no `SendEndReason` names.
    if matches!(
        reason,
        Some(
            cortexkit_role_llm_runner::send::REASON_SESSION_MOVED
                | broca_protocol::error::SPEND_CHECK_UNAVAILABLE
        )
    ) {
        return refusal();
    }
    // The error carries the end only by name: the reason, or the outcome when there is none. It
    // is read back as the recorded reason so that the match below lists them all, and a new
    // reason doesn't compile until someone decides here whether it proves the send undelivered.
    // `by` is a member of `superseded` alone; the other reasons ignore it.
    let named = json!({"kind": reason.unwrap_or(outcome), "by": ""});
    match serde_json::from_value::<SendEndReason>(named).ok()? {
        SendEndReason::Superseded { .. }
        | SendEndReason::Expired
        | SendEndReason::CatalogWithdrawn
        | SendEndReason::RoutingRefused
        | SendEndReason::StartRefused
        | SendEndReason::SpendLimitReached
        | SendEndReason::CredentialVaultUnavailable
        | SendEndReason::SelectionChanged => refusal(),
        // It may have run. The error names it by an outcome of its own (`delivery_unknown`).
        SendEndReason::DeliveryUnknown => None,
    }
}

/// The call runs elsewhere, so what it spends isn't known here yet.
fn still_running() -> Vec<u8> {
    serialize(Spend::Unknown.mark(refused(
        batch::PROVIDER_ERROR,
        "this call is still running; repeat it with the same call_key later",
    )))
}

/// A damaged or replaced chat cannot establish whether the completion ran or what it cost.
/// Permanent, so that nobody makes the call again on this answer.
fn delivery_unknown(error: &ServeError) -> Vec<u8> {
    let mut refusal = match error {
        ServeError::ReplacedChatOutcomeUnknown => internal(&error.to_string()),
        _ => internal(
            "the completion's stored session was damaged or came from a backup, so broca can't tell \
             whether it ran",
        ),
    };
    refusal.detail.class = batch::ErrorClass::Permanent;
    serialize(Spend::Unknown.mark(refusal))
}

fn withdrawn() -> Vec<u8> {
    unspent(internal(
        "Model Runner is about to restart and took this call back before it started; repeat it \
         with the same call_key",
    ))
}

fn select_refusal(error: RoutingCallError) -> Refusal {
    match error {
        RoutingCallError::Refused { code, message, .. } if code == "no_route" => {
            refused(NO_ROUTE, message)
        }
        RoutingCallError::Refused { code, message, .. } if code == "account_pool_exhausted" => {
            refused(batch::ACCOUNT_LIMIT_EXHAUSTED, message)
        }
        RoutingCallError::Refused { code, message, .. } => refused(
            batch::PROVIDER_ERROR,
            format!("routing refused the selection ({code}): {message}"),
        ),
        RoutingCallError::Unavailable(message) | RoutingCallError::Invalid(message) => refused(
            batch::PROVIDER_ERROR,
            format!("routing did not choose a model: {message}"),
        ),
    }
}

/// A refusal in the completion vocabulary, with its published class.
fn refused(code: &str, message: impl Into<String>) -> Refusal {
    cortexkit_llm_tools::errors::refusal(code, message)
        .unwrap_or_else(|| panic!("{code} is a completion code"))
}

fn internal(message: &str) -> Refusal {
    crate::system_one::internal_refusal(message)
}

/// The refusal of a call whose key names a call made with other arguments or in another scope. It
/// spent nothing.
pub(super) fn key_reused() -> Vec<u8> {
    unspent(Refusal::invalid_params(
        "call_key",
        "call_key names a call made with other arguments or in another scope",
    ))
}

/// Whether a record first admitted at `admitted_at` is past its seven days at `now`. The store
/// hides only routed rows past their window, and its sweep runs hourly, so a completion checks
/// the age itself.
fn expired(admitted_at: i64, now: i64) -> bool {
    now.saturating_sub(admitted_at) >= broca_store::system_one::RETENTION_MS
}

/// The refusal for a key whose record is past its seven days but not yet removed. A repeat
/// after seven days is a new call, which can't start until the old record is gone.
fn being_cleared() -> Refusal {
    refused(
        batch::PROVIDER_ERROR,
        "this call_key's record has expired and is being cleared; repeat the call shortly",
    )
}

fn serialize(refusal: Refusal) -> Vec<u8> {
    serde_json::to_vec(&refusal).expect("a refusal encodes")
}

fn unspent(refusal: Refusal) -> Vec<u8> {
    serialize(Spend::Nothing.mark(refusal))
}

fn list_unavailable() -> Vec<u8> {
    unspent(refused(batch::PROVIDER_ERROR, list_admission::UNAVAILABLE))
}

/// The recorded outcome, if the record holds one. Every outcome is final for its key, a
/// transient refusal too: the cortexkit-llm-tools contract answers a repeat of a key with the
/// same refusal and the same spend mark, and never bills it twice. A caller that wants another
/// try sends a new `call_key`.
fn replay(outcomes: &[StoredOutcome]) -> Option<Answer> {
    let last = outcomes.iter().max_by_key(|outcome| outcome.index)?;
    match &last.outcome {
        Outcome::Answered(text) => Some(Ok(RawValue::from_string(text.clone()).ok()?)),
        Outcome::Failed(body) => Some(Err(body.clone().into_bytes())),
    }
}

async fn await_flight(mut receiver: watch::Receiver<Option<Answer>>) -> Answer {
    loop {
        if let Some(answer) = receiver.borrow().clone() {
            return answer;
        }
        if receiver.changed().await.is_err() {
            return receiver.borrow().clone().unwrap_or_else(|| {
                Err(serialize(Spend::Unknown.mark(internal(
                    "the call this repeat joined stopped without an answer",
                ))))
            });
        }
    }
}

#[cfg(test)]
#[path = "complete_tests.rs"]
pub(super) mod tests;
