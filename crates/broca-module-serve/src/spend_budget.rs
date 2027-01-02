use std::collections::HashMap;
use std::future::{poll_fn, Future};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;
use tokio::time::Instant;

use broca_catalog::runtime::CatalogSnapshot;
use broca_core::payer_observation::PayerObservation;
use broca_core::{AuthSelection, ChargeBasis};
use broca_module_serve::account_routing::ListingCache;
use broca_protocol::spend_budget::{
    self as wire, ReleaseReply, ReleaseRequest, UnpricedVerdictRequest, VerdictRequest,
    WithdrawReply, WithdrawRequest,
};
use broca_protocol::{BindIdentity, SessionScope};
use broca_provider::spec::CostSchedule;
use broca_session_loop::payer_confirmation::{ConfirmationGuard, PayerConfirmation, PayerPermit};
use broca_session_loop::spend_limit::{
    BudgetOwner, BudgetReply, CheckedNonpayment, CheckedQuestion, CheckedUnpricedReply,
    HoldRelease, ModelDispatch, PayerObservationSource, PricedPermit, Question, RecheckGuard,
    RecheckRequest, ReleaseMode, CHECK_BOUND,
};
use broca_subc::{
    CatalogEntry, ConnError, RouteHandle, RouteOpenRetry, ScopeDescriber, SubcConnection,
};
use serde::Serialize;
use serde_json::Value;
use subc_protocol::scope::ScopeStatus;

mod learned;
mod run_approval;
use run_approval::release_request;

static OUTAGE: Mutex<bool> = Mutex::new(false);

mod exact;
pub(crate) mod paid_extras;
mod recheck;

pub(crate) struct Client {
    learned: Option<learned::Learned>,
    conn: Arc<SubcConnection>,
    identity: BindIdentity,
    scope: Arc<dyn ScopeDescriber>,
    billing_fields_declared: bool,
    listing: Arc<ListingCache>,
    confirmed: LastConfirmed,
    route: tokio::sync::Mutex<Option<BudgetRoute>>,
    damaged_starts: Mutex<exact::DamagedStarts>,
    bound: Duration,
    #[cfg(test)]
    checked_outage: Option<Mutex<bool>>,
    #[cfg(test)]
    checked_events: Option<tokio::sync::mpsc::UnboundedSender<CheckedEvent>>,
}

struct BudgetRoute {
    issuer: String,
    instance: Option<String>,
    handle: RouteHandle,
}

#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CheckedEvent {
    Observation(Box<SessionScope>, Instant),
    Question(Instant),
    Handoff(String, bool),
    CleanupLookup(String, Option<String>),
}

/// The spending service's module, and what it declares that it takes.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Owner {
    module: String,
    reports_limits: bool,
    /// It takes a question without an estimate that places a new hold.
    accepts_unpriced: bool,
    /// It takes a question without an estimate that adds to a hold.
    extends_unpriced: bool,
    withdraws_cards: bool,
    /// A zero estimate with `card: never` looks up a hold without replacing a pending card.
    replays_placement: bool,
    approves_runs: bool,
    releases_unused: bool,
}

impl Owner {
    fn takes_unpriced(&self, extending: bool) -> bool {
        self.accepts_unpriced && (!extending || self.extends_unpriced)
    }
}

/// The agent and project a question is about, as far as the daemon confirms them.
#[derive(Clone, Default)]
struct Attribution {
    agent_id: Option<String>,
    project_id: Option<String>,
}

/// The last attribution the daemon confirmed for each scope, by the scope's ref.
///
/// After a restart the daemon knows no scope until the scope's owner has told it again, which has
/// taken 40 s. Without this, the limits set for one agent or project would not be checked in that
/// time. A scope's agent and project rarely change, so the last answer about it is a good one while
/// there is no new one.
#[derive(Default)]
struct LastConfirmed(Mutex<HashMap<String, (SessionScope, Attribution)>>);

impl LastConfirmed {
    /// Each worker's scope is new, so all are dropped once this many have come together. A scope
    /// that still sends requests is noted again when its next one is checked.
    const MAX: usize = 4096;

    fn note(&self, scope: &SessionScope, attribution: &Attribution) {
        let mut confirmed = self.0.lock().unwrap();
        if confirmed.len() >= Self::MAX && !confirmed.contains_key(&scope.scope_ref) {
            confirmed.clear();
        }
        let known = (scope.clone(), attribution.clone());
        confirmed.insert(scope.scope_ref.clone(), known);
    }

    fn get(&self, scope: &SessionScope) -> Option<Attribution> {
        let confirmed = self.0.lock().unwrap();
        let (known, attribution) = confirmed.get(&scope.scope_ref)?;
        (known == scope).then(|| attribution.clone())
    }

    fn forget(&self, scope: &SessionScope) {
        let mut confirmed = self.0.lock().unwrap();
        if (confirmed.get(&scope.scope_ref)).is_some_and(|(known, _)| known == scope) {
            confirmed.remove(&scope.scope_ref);
        }
    }
}

enum Unanswered {
    Removed,
    Unavailable(String),
}

type TransportReply = Result<Result<Vec<u8>, subc_protocol::ErrorBody>, ConnError>;

fn encode_call(method: &str, params: impl Serialize) -> Result<Vec<u8>, serde_json::Error> {
    let envelope = Value::Object(serde_json::Map::from_iter([
        ("method".into(), method.into()),
        ("params".into(), serde_json::to_value(params)?),
    ]));
    serde_json::to_vec(&envelope)
}

fn decode_call<T>(
    reply: TransportReply,
    decode: impl FnOnce(&[u8]) -> Result<T, Unanswered>,
) -> Result<T, Unanswered> {
    let reply = reply
        .map_err(unavailable)?
        .map_err(|error| unavailable(error.code))?;
    decode(&reply)
}

impl Client {
    pub(crate) fn new(
        conn: Arc<SubcConnection>,
        identity: BindIdentity,
        scope: Arc<dyn ScopeDescriber>,
        listing: Arc<ListingCache>,
    ) -> Self {
        Self {
            learned: None,
            conn,
            identity,
            scope,
            billing_fields_declared: broca_module::billing_owner::bills_linked_chats(),
            listing,
            confirmed: Default::default(),
            route: Default::default(),
            damaged_starts: Default::default(),
            bound: CHECK_BOUND,
            #[cfg(test)]
            checked_outage: None,
            #[cfg(test)]
            checked_events: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_billing_declarations(mut self, declared: bool) -> Self {
        self.billing_fields_declared = declared;
        self
    }

    #[cfg(test)]
    pub(crate) fn record_checked_events(
        mut self,
        events: tokio::sync::mpsc::UnboundedSender<CheckedEvent>,
    ) -> Self {
        self.checked_events = Some(events);
        self
    }

    #[cfg(test)]
    fn note_checked_event(&self, event: impl FnOnce() -> CheckedEvent) {
        if let Some(events) = self.checked_events.as_ref() {
            events
                .send(event())
                .expect("checked event receiver dropped");
        }
    }

    /// Waits long enough for a stand-in on a loaded machine, in tests that need its answer.
    #[cfg(test)]
    pub(crate) fn patient(mut self) -> Self {
        self.bound = Duration::from_secs(30);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_isolated_checked_outage(mut self) -> Self {
        self.checked_outage = Some(Mutex::new(false));
        self
    }

    /// Consume the previous process's answer under the state-root lock, before
    /// this client is shared with the executor and the decision service.
    pub(crate) async fn start_locked(mut self, root: &std::path::Path) -> std::io::Result<Self> {
        let root = root.to_path_buf();
        let learned = tokio::task::spawn_blocking(move || learned::Learned::open_locked(&root))
            .await
            .map_err(std::io::Error::other)??;
        self.learned = Some(learned);
        Ok(self)
    }

    /// Save a previous “no limits” answer only after a clean stop. After a crash the
    /// next process must ask again before spending while the Tracker is unavailable.
    pub(crate) async fn save_after_drain(self: Arc<Self>) {
        let result = tokio::task::spawn_blocking(move || {
            self.learned.as_ref().expect("started client").close()
        })
        .await
        .map_err(std::io::Error::other)
        .and_then(|result| result);
        if let Err(error) = result {
            tracing::warn!(target: "budget", %error, "could not save the last spending check for the next start");
        }
    }

    #[cfg(test)]
    pub(crate) fn observe_limits(mut self, root: &std::path::Path) -> Self {
        self.learned = Some(learned::Learned::open_locked(root).unwrap());
        self
    }

    #[cfg(test)]
    pub(crate) fn checked_outage_recorded(&self) -> bool {
        *self.checked_outage_state().lock().unwrap()
    }

    fn checked_outage_state(&self) -> &Mutex<bool> {
        #[cfg(test)]
        if let Some(state) = &self.checked_outage {
            return state;
        }
        &OUTAGE
    }

    #[cfg(test)]
    pub(crate) fn must_wait(&self) -> bool {
        self.learned.as_ref().unwrap().must_wait()
    }

    #[cfg(test)]
    pub(crate) fn close_observer(&self) {
        self.learned.as_ref().unwrap().close().unwrap();
    }

    async fn owner(&self) -> Result<Owner, Unanswered> {
        self.owner_for(false).await
    }

    async fn owner_for(&self, confirm_removal: bool) -> Result<Owner, Unanswered> {
        if confirm_removal {
            let (entries, installed, complete) = self
                .conn
                .catalog_installation(wire::CONTRACT)
                .await
                .map_err(unavailable)?;
            let result = owner(&entries);
            return if matches!(result, Err(Unanswered::Removed))
                && (installed || complete != Some(true))
            {
                Err(unavailable("the current catalog does not prove removal"))
            } else {
                result
            };
        }
        if let Some(learned) = &self.learned {
            let ticket = learned
                .begin()
                .ok_or_else(|| unavailable("the runner is stopping"))?;
            let (entries, installed, complete) = match self
                .conn
                .catalog_installation(wire::LIMITS_KNOWN_CAPABILITY)
                .await
            {
                Ok(roster) => roster,
                Err(error) => {
                    ticket.roster_failed();
                    return Err(unavailable(error));
                }
            };
            ticket.roster(installed, complete);
            let result = owner(&entries);
            if matches!(result, Err(Unanswered::Removed)) && (installed || complete == Some(false))
            {
                return Err(unavailable("the current catalog does not prove removal"));
            }
            return result;
        }
        let entries = self.conn.catalog_roster().await.map_err(unavailable)?;
        owner(&entries)
    }

    async fn route(&self, module: &str) -> Result<RouteHandle, Unanswered> {
        self.budget_route(module, None).await.map_err(unavailable)
    }

    async fn budget_route(
        &self,
        module: &str,
        instance: Option<&str>,
    ) -> Result<RouteHandle, ConnError> {
        let mut cached = self.route.lock().await;
        if let Some(route) = cached.as_ref() {
            if route.issuer == module
                && (instance.is_none() || route.instance.as_deref() == instance)
                && self.conn.route_is_open(&route.handle)
            {
                return Ok(route.handle);
            }
        }
        if let Some(route) = cached.take() {
            let _ = self.conn.route_close(&route.handle).await;
        }
        // This is the runner's reserved principal, not a route acting as the spending agent.
        let retry = RouteOpenRetry::within(Duration::ZERO, Duration::ZERO);
        let route = if self.learned.is_some() {
            self.conn
                .route_open_budget_within(module, &self.identity, retry)
                .await
        } else {
            self.conn
                .route_open_spending_within(module, &self.identity, retry)
                .await
        }?;
        *cached = Some(BudgetRoute {
            issuer: module.to_owned(),
            instance: instance.map(str::to_owned),
            handle: route,
        });
        Ok(route)
    }

    async fn attribute(
        &self,
        session: &BindIdentity,
        scope: Option<&SessionScope>,
        deadline: Instant,
    ) -> Attribution {
        let Some(scope) = scope else {
            return Attribution::default();
        };
        // A slow describe must leave time for the owner to check overall and sign-in limits.
        let describe_budget = deadline.saturating_duration_since(Instant::now()) / 2;
        let described = tokio::time::timeout(describe_budget, async {
            let principal: subc_protocol::Principal = serde_json::to_value(&scope.owner)
                .and_then(serde_json::from_value)
                .map_err(|error| format!("unreadable scope owner: {error}"))?;
            let described = self.scope.describe(&principal, &scope.scope_ref).await?;
            Ok::<_, String>((principal, described))
        })
        .await
        .unwrap_or_else(|_| Err("the daemon did not answer in time".into()));
        // Only an answer about the scope itself may end what an earlier one confirmed.
        let (stamp, reason, answered) = match described {
            Ok((_, described))
                if described.status == ScopeStatus::NotLive
                    && !described.owner_synced
                    && described.owner_configured =>
            {
                let reason = "the scope's owner has not synced since the daemon started";
                (None, reason.to_owned(), false)
            }
            Ok((principal, described)) => {
                let reason = format!(
                    "the daemon does not confirm the recorded scope: {:?}",
                    described.status
                );
                let stamp = broca_subc::subc_plane::current_stamp(scope, &principal, &described);
                (stamp, reason, true)
            }
            Err(reason) => (None, reason, false),
        };
        let Some(stamp) = stamp else {
            if answered {
                self.confirmed.forget(scope);
            } else if let Some(known) = self.confirmed.get(scope) {
                tracing::info!(target: "budget", session = %session.session, %reason, "checking spend with the agent and project the daemon confirmed last");
                return known;
            }
            tracing::warn!(target: "budget", session = %session.session, %reason, "could not confirm the session scope; checking spend without agent or project attribution");
            return Attribution::default();
        };
        let attrs = stamp.attributes;
        let agent = attrs.agent_id.or(attrs.on_behalf_of_agent);
        // Ordinary head scopes don't freeze an agent ID. The daemon keeps the scoped agent
        // stable within an epoch, and routing attributes from the same confirmed stamp.
        let confirmed = scope
            .agent_id
            .as_ref()
            .is_none_or(|frozen| Some(frozen) == agent.as_ref());
        if !confirmed {
            tracing::warn!(target: "budget", session = %session.session, "session scope no longer names its frozen agent; checking spend without agent attribution");
        }
        let attribution = Attribution {
            agent_id: agent.filter(|_| confirmed),
            project_id: stamp.project_id,
        };
        self.confirmed.note(scope, &attribution);
        attribution
    }

    async fn call<T>(
        &self,
        module: &str,
        method: &str,
        params: impl Serialize,
        decode: fn(&[u8]) -> Result<T, Unanswered>,
    ) -> Result<T, Unanswered> {
        let route = self.route(module).await?;
        let body = encode_call(method, params).map_err(unavailable)?;
        decode_call(self.send(&route, body).await, decode)
    }

    async fn model_verdict(
        &self,
        owner: &Owner,
        request: impl Serialize,
    ) -> Result<wire::Verdict, Unanswered> {
        let route = self.route(&owner.module).await?;
        let body = encode_call(wire::VERDICT, request).map_err(unavailable)?;
        let ticket = self.model_ticket(owner)?;
        decode_call(self.send(&route, body).await, |bytes| {
            decode_model_verdict(bytes, ticket)
        })
    }

    fn model_ticket(&self, owner: &Owner) -> Result<Option<learned::Ticket<'_>>, Unanswered> {
        Ok(
            match self.learned.as_ref().filter(|_| owner.reports_limits) {
                Some(learned) => Some(
                    learned
                        .begin()
                        .ok_or_else(|| unavailable("the runner is stopping"))?,
                ),
                None => None,
            },
        )
    }

    fn send<'a>(
        &'a self,
        route: &'a RouteHandle,
        body: Vec<u8>,
    ) -> impl Future<Output = TransportReply> + 'a {
        self.conn.route_unary_reply(route, body, self.bound)
    }

    /// Only the service that asked for spending approval can confirm the user no longer
    /// has a question to answer. A different service may not know this request at all.
    pub(crate) async fn withdraw(&self, issuer: &str, request_id: &str) -> bool {
        #[cfg(all(debug_assertions, feature = "test-clock"))]
        if broca_module::spend_card::cut_here("transport") {
            return std::future::pending().await;
        }
        if request_id.is_empty() || issuer.is_empty() {
            return false;
        }
        let owner = match self.owner().await {
            Ok(owner) if owner.withdraws_cards && owner.module == issuer => owner,
            _ => return false,
        };
        self.call(
            &owner.module,
            wire::WITHDRAW,
            WithdrawRequest::new(request_id),
            decode_withdraw_reply,
        )
        .await
        .is_ok()
    }
}

fn owner(entries: &[CatalogEntry]) -> Result<Owner, Unanswered> {
    let mut providers = entries
        .iter()
        .filter(|entry| broca_subc::catalog_entry_provides(entry, wire::CONTRACT))
        .peekable();
    if providers.peek().is_none() {
        return Err(Unanswered::Removed);
    }
    let mut present = providers.filter(|entry| broca_subc::catalog_entry_is_present(entry));
    let owner = present
        .next()
        .ok_or_else(|| unavailable("no budget provider is present"))?;
    if present.next().is_some() {
        return Err(unavailable("more than one budget provider is present"));
    }
    // The contract lets a spender leave the estimate out under the first name, and name a hold
    // in such a question only under the second as well.
    let accepts_unpriced =
        broca_subc::catalog_entry_provides(owner, wire::BUDGET_UNPRICED_CAPABILITY);
    let extends_unpriced = accepts_unpriced
        && broca_subc::catalog_entry_provides(owner, wire::BUDGET_UNPRICED_EXTEND_CAPABILITY);
    Ok(Owner {
        module: owner.module_id.clone(),
        reports_limits: broca_subc::catalog_entry_provides(owner, wire::LIMITS_KNOWN_CAPABILITY),
        accepts_unpriced,
        extends_unpriced,
        withdraws_cards: broca_subc::catalog_entry_provides(
            owner,
            wire::BUDGET_CARD_WAIT_CAPABILITY,
        ),
        replays_placement: broca_subc::catalog_entry_provides(
            owner,
            wire::BUDGET_RUN_ESTIMATE_CAPABILITY,
        ),
        approves_runs: broca_subc::catalog_entry_provides(
            owner,
            wire::BUDGET_RUN_APPROVAL_CAPABILITY,
        ),
        releases_unused: broca_subc::catalog_entry_provides(
            owner,
            wire::BUDGET_RELEASE_UNUSED_CAPABILITY,
        ),
    })
}

fn unavailable(error: impl std::fmt::Display) -> Unanswered {
    Unanswered::Unavailable(error.to_string())
}

fn decode_verdict_reply(reply: &[u8]) -> Result<wire::Verdict, Unanswered> {
    wire::decode_verdict_reply(reply).map_err(reply_unavailable)
}

fn decode_model_verdict(
    reply: &[u8],
    ticket: Option<learned::Ticket<'_>>,
) -> Result<wire::Verdict, Unanswered> {
    if let Some(ticket) = ticket {
        let (verdict, limits) =
            wire::decode_verdict_reply_with_limits(reply).map_err(reply_unavailable)?;
        ticket.answered(&verdict, limits);
        Ok(verdict)
    } else {
        decode_verdict_reply(reply)
    }
}

fn decode_release_reply(reply: &[u8]) -> Result<ReleaseReply, Unanswered> {
    wire::decode_release_reply(reply).map_err(reply_unavailable)
}

fn decode_withdraw_reply(reply: &[u8]) -> Result<WithdrawReply, Unanswered> {
    wire::decode_withdraw_reply(reply).map_err(reply_unavailable)
}

/// Route the recorded question back to the service that filed its card. Time limits cover
/// discovery and route opening as well as the request itself.
pub(crate) async fn withdraw_pause(
    owner: Option<&dyn BudgetOwner>,
    routing: Option<&broca_module_serve::account_routing::RoutingClient>,
    issuer: &str,
    pause: &broca_session_store::record::SpendLimitPause,
) {
    use broca_session_store::record::SpendLimitQuestion;

    let owner = match pause.question {
        SpendLimitQuestion::BudgetOwner => match owner {
            Some(owner) => owner,
            None => return,
        },
        SpendLimitQuestion::RoutingAdmission | SpendLimitQuestion::RoutingContinuation { .. } => {
            if let Some(routing) = routing {
                routing.release_with_retry(&pause.request_id).await;
            }
            return;
        }
    };
    for delay_ms in [0, 100, 200] {
        if delay_ms != 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        let attempt = owner.withdraw(issuer, &pause.request_id);
        if matches!(
            tokio::time::timeout(Duration::from_secs(2), attempt).await,
            Ok(true)
        ) {
            return;
        }
    }
    tracing::warn!(target: "budget", request_id = %pause.request_id, question = ?pause.question,
        "spending card withdrawal did not receive an answer");
}

fn reply_unavailable(error: wire::ReplyDecodeError) -> Unanswered {
    match error {
        // An owner refusal means no verdict was issued; fail soft and log its code.
        wire::ReplyDecodeError::Refused { code, .. } => unavailable(code),
        wire::ReplyDecodeError::Unreadable(error) => unavailable(error),
        error => unavailable(error),
    }
}

fn outage(state: &Mutex<bool>, reachable: bool, reason: &str) {
    let mut outage = state.lock().unwrap();
    match (reachable, *outage) {
        (false, false) => tracing::warn!(target: "budget", %reason, "budget owner unavailable"),
        (true, true) => tracing::info!(target: "budget", "budget owner answered again"),
        _ => {}
    }
    *outage = !reachable;
}

async fn bounded_verdict(
    call: impl Future<Output = Result<wire::Verdict, Unanswered>>,
    question: Question,
    state: &Mutex<bool>,
    deadline: Instant,
) -> BudgetReply {
    let result = tokio::time::timeout_at(deadline, call)
        .await
        .unwrap_or_else(|_| Err(unavailable("no budget answer within 300 ms")));
    verdict_reply(result, question, state)
}

fn verdict_reply(
    result: Result<wire::Verdict, Unanswered>,
    question: Question,
    state: &Mutex<bool>,
) -> BudgetReply {
    match result {
        Ok(answer) => {
            outage(state, true, "");
            BudgetReply::answer(answer)
        }
        Err(Unanswered::Removed) => {
            if question == Question::Dispatch {
                outage(state, false, "no registered budget/v1 provider");
            }
            BudgetReply::Removed
        }
        Err(Unanswered::Unavailable(reason)) => {
            outage(state, false, &reason);
            BudgetReply::Unavailable
        }
    }
}

fn apply_completion_card_policy(session: &BindIdentity, card: &mut Option<wire::CardPolicy>) {
    if broca_module::completion_session::is_completion_session(session) {
        *card = Some(wire::CardPolicy::Never);
    }
}

struct CheckedCall<'a> {
    permit: &'a PayerPermit,
    confirmation: &'a dyn PayerConfirmation,
    question: CheckedQuestion<'a>,
    deadline: Instant,
}

impl CheckedCall<'_> {
    fn handoff_deadline(&self) -> Instant {
        self.deadline.min(self.permit.deadline())
    }

    async fn before_handoff<T>(
        &self,
        future: impl Future<Output = T>,
    ) -> Result<T, CheckedNonpayment> {
        let until = self.handoff_deadline();
        if Instant::now() >= until {
            return Err(CheckedNonpayment::Expired);
        }
        let result = tokio::time::timeout_at(until, future)
            .await
            .map_err(|_| CheckedNonpayment::Expired)?;
        // A ready future can win Tokio's timeout on the same poll that reaches the deadline.
        if Instant::now() >= until {
            return Err(CheckedNonpayment::Expired);
        }
        Ok(result)
    }

    async fn confirm(&self) -> Result<ConfirmationGuard, CheckedNonpayment> {
        self.before_handoff(self.confirmation.confirm_payer(self.permit))
            .await?
            .map_err(CheckedNonpayment::Confirmation)
    }

    fn apply_session_fields(
        &self,
        agent: &mut Option<String>,
        project: &mut Option<String>,
        card: &mut Option<wire::CardPolicy>,
    ) {
        let target = self.permit.triple();
        let session = BindIdentity::new(&target.project_root, &target.harness, &target.session);
        apply_completion_card_policy(&session, card);
        let payer = self.permit.payer();
        agent.clone_from(&payer.agent_id);
        project.clone_from(&payer.project_id);
    }
}

pub(crate) fn accelerated_rates(
    catalog: &CatalogSnapshot,
    provider: &str,
    model: &str,
    render: &Value,
    context: u64,
) -> Option<CostSchedule> {
    broca_catalog::live::reserved_rates(catalog, provider, model, render, context)
}

impl PayerObservationSource for Client {
    async fn observe(&self, scope: &SessionScope, deadline: Instant) -> PayerObservation {
        #[cfg(test)]
        self.note_checked_event(|| CheckedEvent::Observation(Box::new(scope.clone()), deadline));
        let observation = broca_subc::subc_plane::describe_payer(
            self.scope.as_ref(),
            scope,
            self.billing_fields_declared,
            deadline,
        )
        .await;
        #[cfg(all(debug_assertions, feature = "test-hooks"))]
        let observation = broca_session_loop::billing_evidence::observe_service_answer(observation);
        observation
    }
}

#[async_trait::async_trait]
impl BudgetOwner for Client {
    async fn observe_payer(
        &self,
        scope: &SessionScope,
        deadline: Instant,
    ) -> Option<PayerObservation> {
        Some(self.observe(scope, deadline).await)
    }

    fn writes_spend_checks(&self) -> bool {
        self.learned.is_some()
    }

    fn spend_roster_changes(&self) -> Option<tokio::sync::watch::Receiver<()>> {
        self.learned.as_ref().map(|_| self.conn.catalog_changes())
    }

    async fn spend_check_owner(&self) -> Option<broca_session_loop::spend_limit::SpendCheckOwner> {
        self.exact_owner().await
    }

    async fn spend_check_stamp(
        &self,
        session: &BindIdentity,
        scope: Option<&SessionScope>,
        deadline: Instant,
    ) -> broca_session_loop::spend_limit::SpendCheckStamp {
        self.exact_stamp(session, scope, deadline).await
    }

    async fn exact_step_verdict(
        &self,
        owner: &broca_session_loop::spend_limit::SpendCheckOwner,
        params: Value,
        guard: RecheckGuard<'_>,
        deadline: Instant,
        payer: Option<broca_session_loop::spend_limit::ExactPayer<'_>>,
    ) -> broca_session_loop::spend_limit::SpendCheckReply {
        self.exact_verdict(owner, params, guard, deadline, None, payer)
            .await
    }

    async fn exact_call_verdict(
        &self,
        owner: &broca_session_loop::spend_limit::SpendCheckOwner,
        params: Value,
        unpriced: bool,
        cancel: &tokio_util::sync::CancellationToken,
        deadline: Instant,
        late: broca_session_loop::spend_limit::LateCallHolds,
    ) -> broca_session_loop::spend_limit::SpendCheckReply {
        let guard = RecheckGuard {
            cancel,
            known_hold: None,
            confirm_removal: true,
            dispatch: ModelDispatch::NothingSent,
        };
        self.exact_verdict(owner, params, guard, deadline, Some((late, unpriced)), None)
            .await
    }

    fn call_verdict_missing(&self) {
        self.exact_missing("no spending service answered for this model call");
    }

    fn must_wait_for_verdict(&self) -> bool {
        self.learned
            .as_ref()
            .is_some_and(learned::Learned::must_wait)
    }

    async fn withdraw(&self, issuer: &str, request_id: &str) -> bool {
        Client::withdraw(self, issuer, request_id).await
    }

    fn bound(&self) -> Duration {
        self.bound
    }

    fn needs_check(&self, selection: &AuthSelection) -> bool {
        if broca_session_loop::paid_extras::marked(selection) {
            return true;
        }
        // Without a frozen method the old routing key is not a vault id. Do not infer
        // plan coverage from a coincidentally identical spelling in the listing.
        let id = selection.resolved_credential_id.as_deref().or_else(|| {
            selection
                .auth_method
                .as_ref()
                .map(|_| selection.credential_id.as_str())
        });
        id.and_then(|id| self.listing.charge_basis(id)) != Some(ChargeBasis::SubscriptionIncluded)
    }

    async fn removed(&self) -> bool {
        // A stopped owner still has limits. Only an unfiltered roster can prove absence.
        if matches!(self.owner().await, Err(Unanswered::Removed)) {
            outage(&OUTAGE, false, "no registered budget/v1 provider");
            true
        } else {
            false
        }
    }

    async fn confirmed_removed(&self) -> bool {
        matches!(self.owner_for(true).await, Err(Unanswered::Removed))
    }

    /// From the newest list, also for a run frozen under another one: the provider bills each
    /// request at its price of now. The run's own list may be gone, and then nothing would be
    /// reserved.
    fn rates(&self, provider: &str, model: &str) -> Option<CostSchedule> {
        broca_catalog::runtime::catalog()
            .ok()?
            .warm_cost_schedule(provider, model)
    }

    fn credit_price(
        &self,
        request: broca_session_loop::paid_extras::CreditRequest<'_>,
    ) -> Option<u64> {
        paid_extras::quote(&broca_catalog::runtime::catalog().ok()?, request)
    }

    fn step_rates(&self, provider: &str, model: &str, context: u64) -> Option<CostSchedule> {
        broca_catalog::runtime::catalog()
            .ok()?
            .spend_standard_rates(provider, model, context)
    }

    /// From the newest list, for the reason given at `rates`.
    fn accelerated_rates(
        &self,
        provider: &str,
        model: &str,
        render: &Value,
        context: u64,
    ) -> Option<CostSchedule> {
        accelerated_rates(
            &broca_catalog::runtime::catalog().ok()?,
            provider,
            model,
            render,
            context,
        )
    }

    async fn verdict(
        &self,
        session: &BindIdentity,
        scope: Option<&SessionScope>,
        request: VerdictRequest,
        question: Question,
        deadline: Instant,
    ) -> BudgetReply {
        self.priced(session, scope, request, question, deadline)
            .await
            .unwrap_or(BudgetReply::Unavailable)
    }

    async fn recheck_verdict(
        &self,
        session: &BindIdentity,
        scope: Option<&SessionScope>,
        request: RecheckRequest,
        guard: RecheckGuard<'_>,
        deadline: Instant,
    ) -> Option<BudgetReply> {
        self.direct_recheck(session, scope, request, guard, deadline)
            .await
    }

    async fn checked_verdict(
        &self,
        permit: PricedPermit,
        confirmation: &dyn PayerConfirmation,
        mut request: VerdictRequest,
        question: CheckedQuestion<'_>,
        deadline: Instant,
    ) -> Result<BudgetReply, CheckedNonpayment> {
        #[cfg(test)]
        self.note_checked_event(|| CheckedEvent::Question(deadline));
        let call = CheckedCall {
            permit: permit.candidate(),
            confirmation,
            question,
            deadline,
        };
        let owner = call.before_handoff(self.owner()).await?;
        call.apply_session_fields(
            &mut request.agent_id,
            &mut request.project_id,
            &mut request.card,
        );
        self.submit_checked(call, owner, &request, &request.request_id, false)
            .await
    }

    async fn checked_unpriced_verdict(
        &self,
        permit: PayerPermit,
        confirmation: &dyn PayerConfirmation,
        mut request: UnpricedVerdictRequest,
        question: CheckedQuestion<'_>,
        deadline: Instant,
    ) -> Result<CheckedUnpricedReply, CheckedNonpayment> {
        #[cfg(test)]
        self.note_checked_event(|| CheckedEvent::Question(deadline));
        let call = CheckedCall {
            permit: &permit,
            confirmation,
            question,
            deadline,
        };
        let owner = call.before_handoff(self.owner()).await?;
        if owner
            .as_ref()
            .is_ok_and(|owner| !owner.takes_unpriced(request.hold_id.is_some()))
        {
            // Confirm the payer did not change during owner discovery before returning a candidate.
            drop(call.confirm().await?);
            return Ok(CheckedUnpricedReply::NeedsPriced(permit.into()));
        }
        call.apply_session_fields(
            &mut request.agent_id,
            &mut request.project_id,
            &mut request.card,
        );
        self.submit_checked(call, owner, &request, &request.request_id, true)
            .await
            .map(CheckedUnpricedReply::Reply)
    }

    async fn lookup_for_release(
        &self,
        session: &BindIdentity,
        scope: Option<&SessionScope>,
        request: VerdictRequest,
        deadline: Instant,
    ) -> Option<BudgetReply> {
        #[cfg(test)]
        self.note_checked_event(|| {
            CheckedEvent::CleanupLookup(request.request_id.clone(), request.credential_id.clone())
        });
        self.priced(session, scope, request, Question::Release, deadline)
            .await
    }

    async fn batch_verdict(&self, request: VerdictRequest, deadline: Instant) -> BudgetReply {
        bounded_verdict(
            async {
                let owner = self.owner().await?;
                self.model_verdict(&owner, request).await
            },
            Question::Dispatch,
            &OUTAGE,
            deadline,
        )
        .await
    }

    async fn batch_unpriced_verdict(
        &self,
        request: UnpricedVerdictRequest,
        deadline: Instant,
    ) -> Option<BudgetReply> {
        self.unpriced(None, request, Question::Dispatch, deadline)
            .await
    }

    async fn unpriced_verdict(
        &self,
        session: &BindIdentity,
        scope: Option<&SessionScope>,
        request: UnpricedVerdictRequest,
        question: Question,
        deadline: Instant,
    ) -> Option<BudgetReply> {
        self.unpriced(Some((session, scope)), request, question, deadline)
            .await
    }

    fn verdict_timed_out(&self) {
        outage(&OUTAGE, false, "no budget answer within 300 ms");
    }

    async fn release_unused_at(&self, _run_id: &str, hold_id: &str, issuer: &str) -> bool {
        Box::pin(self.release_unused_reservation(hold_id, issuer)).await
    }

    async fn release(&self, release: HoldRelease<'_>) -> bool {
        match release.mode {
            ReleaseMode::LinkedRun { .. } => return self.submit_linked_release(release).await,
            ReleaseMode::EndedRun => return self.release_after_run(release).await,
            ReleaseMode::Ordinary => {}
        }
        if let Some(issuer) = release.issuer {
            return self.release_to_issuer(release, issuer).await;
        }
        let run_id = release.run_id;
        let result = tokio::time::timeout(self.bound, async {
            let owner = self.owner().await?;
            self.call(
                &owner.module,
                wire::RELEASE,
                release_request(release, false, owner.releases_unused),
                decode_release_reply,
            )
            .await
        })
        .await;
        match result {
            Ok(Ok(reply)) => {
                tracing::debug!(target: "budget", %run_id, released = reply.released, "budget release answered");
                true
            }
            Ok(Err(Unanswered::Unavailable(reason))) => {
                tracing::warn!(target: "budget.release", %run_id, %reason, "budget release failed");
                false
            }
            Ok(Err(Unanswered::Removed)) => {
                tracing::warn!(target: "budget.release", %run_id, "budget release could not find an owner");
                false
            }
            Err(_) => {
                tracing::warn!(target: "budget.release", %run_id, "budget release exceeded 300 ms");
                false
            }
        }
    }
}

impl Client {
    async fn release_to_issuer(&self, hold: HoldRelease<'_>, issuer: &str) -> bool {
        let release = async {
            let owner = self
                .exact_owner()
                .await
                .filter(|owner| owner.running && owner.issuer == issuer);
            let Some(owner) = owner else { return false };
            self.call(
                &owner.issuer,
                wire::RELEASE,
                release_request(hold, false, owner.releases_unused),
                decode_release_reply,
            )
            .await
            .is_ok()
        };
        tokio::time::timeout(self.bound, release)
            .await
            .unwrap_or(false)
    }

    async fn submit_checked(
        &self,
        call: CheckedCall<'_>,
        owner: Result<Owner, Unanswered>,
        request: &(impl Serialize + Sync),
        request_id: &str,
        unpriced: bool,
    ) -> Result<BudgetReply, CheckedNonpayment> {
        let observes = owner.as_ref().is_ok_and(|owner| owner.reports_limits);
        let issuer = owner.as_ref().ok().map(|owner| owner.module.clone());
        let route = match owner {
            Ok(owner) => call.before_handoff(self.route(&owner.module)).await?,
            Err(error) => Err(error),
        };
        let route = match route {
            Ok(route) => route,
            Err(error) => {
                drop(call.confirm().await?);
                return Ok(verdict_reply(
                    Err(error),
                    call.question.into(),
                    self.checked_outage_state(),
                ));
            }
        };
        let body = encode_call(wire::VERDICT, request).map_err(|_| CheckedNonpayment::Encoding)?;
        let transport = self.send(&route, body);
        tokio::pin!(transport);
        let held = call.confirm().await?;
        let ticket = if let Some(learned) = self.learned.as_ref().filter(|_| observes) {
            Some(learned.begin().ok_or(CheckedNonpayment::Expired)?)
        } else {
            None
        };
        // The first poll hands off the question. Drop the confirmation guard even if the
        // transport is still waiting for queue space; a later billing lock cannot retract it.
        let first = poll_fn(|cx| {
            Poll::Ready(if Instant::now() >= call.handoff_deadline() {
                Err(CheckedNonpayment::Expired)
            } else {
                call.question.handed_off(request_id, unpriced);
                if let Some(issuer) = &issuer {
                    call.question.note_issuer(issuer);
                }
                #[cfg(test)]
                self.note_checked_event(|| CheckedEvent::Handoff(request_id.to_owned(), unpriced));
                Ok(transport.as_mut().poll(cx))
            })
        })
        .await;
        drop(held);
        let first = first?;
        let answer = async {
            let reply = match first {
                Poll::Ready(reply) => reply,
                Poll::Pending => transport.await,
            };
            decode_call(reply, |reply| decode_model_verdict(reply, ticket))
        };
        Ok(bounded_verdict(
            answer,
            call.question.into(),
            self.checked_outage_state(),
            call.deadline,
        )
        .await)
    }

    async fn priced(
        &self,
        session: &BindIdentity,
        scope: Option<&SessionScope>,
        mut request: VerdictRequest,
        question: Question,
        deadline: Instant,
    ) -> Option<BudgetReply> {
        let owner = tokio::time::timeout_at(deadline, self.owner())
            .await
            .unwrap_or_else(|_| Err(unavailable("no module roster in time")));
        if question == Question::Release {
            // An older budget owner can replace a pending approval with a hold for zero. Ask
            // only an owner that looks up the original request first, even after a sign-in change.
            if owner.as_ref().is_ok_and(|owner| !owner.replays_placement) {
                return None;
            }
            request.credential_id = None;
        }
        if question == Question::Release {
            request.card = Some(wire::CardPolicy::Never);
        } else {
            apply_completion_card_policy(session, &mut request.card);
        }
        let ask = async {
            let owner = owner?;
            let about = self.attribute(session, scope, deadline).await;
            request.agent_id = about.agent_id;
            request.project_id = about.project_id;
            self.model_verdict(&owner, request).await
        };
        Some(bounded_verdict(ask, question, &OUTAGE, deadline).await)
    }

    async fn unpriced(
        &self,
        session: Option<(&BindIdentity, Option<&SessionScope>)>,
        mut request: UnpricedVerdictRequest,
        question: Question,
        deadline: Instant,
    ) -> Option<BudgetReply> {
        let owner = tokio::time::timeout_at(deadline, self.owner())
            .await
            .unwrap_or_else(|_| Err(unavailable("no module roster in time")));
        if owner
            .as_ref()
            .is_ok_and(|owner| !owner.takes_unpriced(request.hold_id.is_some()))
        {
            return None;
        }
        let ask = async {
            let owner = owner?;
            if let Some((session, scope)) = session {
                apply_completion_card_policy(session, &mut request.card);
                let about = self.attribute(session, scope, deadline).await;
                request.agent_id = about.agent_id;
                request.project_id = about.project_id;
            }
            self.model_verdict(&owner, request).await
        };
        Some(bounded_verdict(ask, question, &OUTAGE, deadline).await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing_subscriber::prelude::*;

    #[test]
    fn spend_limit_budget_discovery_distinguishes_stopped_from_removed() {
        let entry = |id, state, provides| {
            let mut entry = serde_json::to_value(CatalogEntry::new(id, vec![], vec![])).unwrap();
            entry["state"] = serde_json::json!(state);
            entry["capabilities"] = serde_json::json!({"provides": [provides]});
            serde_json::from_value(entry).unwrap()
        };
        let other = entry("not-budget", "running", "tool-provider/v1");
        let stopped = entry("installed", "stopped", wire::CONTRACT);
        let running = entry("ready", "running", wire::CONTRACT);
        assert!(matches!(
            owner(std::slice::from_ref(&other)),
            Err(Unanswered::Removed)
        ));
        assert!(matches!(
            owner(&[other, stopped.clone()]),
            Err(Unanswered::Unavailable(_))
        ));
        assert!(matches!(owner(&[stopped, running]), Ok(owner) if owner.module == "ready"));
    }

    /// Placing an unpriced hold needs one capability. Extending one needs both.
    #[test]
    fn only_an_owner_that_declares_it_is_asked_without_an_estimate() {
        for (declared, extends) in [
            (vec![], false),
            (vec!["budget-unpriced/v1"], false),
            (vec!["budget-unpriced-extend/v1"], false),
            (
                vec!["budget-unpriced/v1", "budget-unpriced-extend/v1"],
                true,
            ),
        ] {
            let mut provides = vec![wire::CONTRACT];
            provides.extend(&declared);
            let mut entry =
                serde_json::to_value(CatalogEntry::new("tracker", vec![], vec![])).unwrap();
            entry["state"] = serde_json::json!("running");
            entry["capabilities"] = serde_json::json!({"provides": provides});
            let entry: CatalogEntry = serde_json::from_value(entry).unwrap();
            let Ok(owner) = owner(&[entry]) else {
                panic!("a running owner is found")
            };
            assert_eq!(
                owner.accepts_unpriced,
                declared.contains(&"budget-unpriced/v1")
            );
            assert_eq!(owner.extends_unpriced, extends, "{declared:?}");
        }
    }

    #[test]
    fn spend_limit_budget_owner_is_still_discoverable_during_restart() {
        let body = include_str!(
            "../../broca-subc/tests/fixtures/catalog-state-v1/catalog-list.accepting.reply.json"
        );
        let mut reply: serde_json::Value = serde_json::from_str(body).unwrap();
        for state in ["restarting", "starting"] {
            let entry = &mut reply["modules"][0];
            entry["state"] = serde_json::json!(state);
            entry["capabilities"]["provides"] = serde_json::json!([wire::CONTRACT]);
            let entry: CatalogEntry = serde_json::from_value(entry.clone()).unwrap();
            assert!(matches!(owner(&[entry]), Ok(owner) if owner.module == "sample-reader"));
        }
    }

    struct Levels(Arc<Mutex<Vec<tracing::Level>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Levels {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if event.metadata().target() == "budget" {
                self.0.lock().unwrap().push(*event.metadata().level());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn spend_limit_budget_timeout_warns_once_until_the_owner_answers() {
        let events = Arc::new(Mutex::new(Vec::new()));
        broca_test_support::keep_log_interest();
        let subscriber = tracing_subscriber::registry().with(Levels(events.clone()));
        let _subscriber = tracing::subscriber::set_default(subscriber);
        let state = Mutex::new(false);
        let slow = bounded_verdict(
            std::future::pending(),
            Question::Dispatch,
            &state,
            Instant::now() + CHECK_BOUND,
        );
        tokio::pin!(slow);
        assert!(futures::poll!(&mut slow).is_pending());
        tokio::time::advance(Duration::from_millis(299)).await;
        assert!(futures::poll!(&mut slow).is_pending());
        assert!(events.lock().unwrap().is_empty());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(matches!(slow.await, BudgetReply::Unavailable));
        let reply = bounded_verdict(
            std::future::ready(Err(Unanswered::Removed)),
            Question::Dispatch,
            &state,
            Instant::now() + CHECK_BOUND,
        )
        .await;
        assert!(matches!(reply, BudgetReply::Removed));
        for _ in 0..2 {
            let reply = bounded_verdict(
                std::future::ready(Ok(wire::Verdict::allow())),
                Question::Dispatch,
                &state,
                Instant::now() + CHECK_BOUND,
            )
            .await;
            assert!(matches!(
                reply,
                BudgetReply::Answer(verdict) if matches!(*verdict, wire::Verdict::Allow { .. })
            ));
        }
        bounded_verdict(
            std::future::ready(Err(unavailable("route refused"))),
            Question::Dispatch,
            &state,
            Instant::now() + CHECK_BOUND,
        )
        .await;
        assert_eq!(
            *events.lock().unwrap(),
            [
                tracing::Level::WARN,
                tracing::Level::INFO,
                tracing::Level::WARN
            ]
        );
    }

    #[test]
    fn spend_limit_budget_reads_reservations_from_newer_owners() {
        let check = |body: &[u8]| {
            let raw: serde_json::Value = serde_json::from_slice(body).unwrap();
            let mut expected = raw["result"].clone();
            let fields = expected.as_object_mut().unwrap();
            fields.remove("approval");
            fields.remove("card_expires_at_ms");
            fields.remove("later_member");
            if let Some(limit) = fields.get_mut("limit") {
                let limit = limit.as_object_mut().unwrap();
                limit.remove("later_member");
            }
            let verdict = decode_verdict_reply(body)
                .unwrap_or_else(|_| panic!("the spending verdict decodes"));
            assert_eq!(serde_json::to_value(verdict).unwrap(), expected);
        };
        check(br#"{"result":{"decision":"refuse","later_member":1,"limit":{"scope":"overall","period":"day","limit_nanos":20,"spent_nanos":19,"held_nanos":17,"resets_at_ms":30,"later_member":1}}}"#);
        if let Some(path) = std::env::var_os("BROCA_HELD_VERDICT_SAMPLES") {
            let path = std::path::PathBuf::from(path);
            for name in [
                "refuse-allow",
                "refuse-next",
                "card-allow",
                "card-next",
                "card-linked",
                "card-expiry",
                "card-cleanup",
                "card-still-open",
            ] {
                check(&std::fs::read(path.join(format!("{name}.reply.json"))).unwrap());
            }
        }
    }

    #[test]
    fn spend_limit_budget_typed_owner_refusal_is_unavailable_by_code() {
        let body = br#"{"code":"not_permitted","message":"reserved principal required"}"#;
        assert!(matches!(
            decode_verdict_reply(body),
            Err(Unanswered::Unavailable(code)) if code == "not_permitted"
        ));
        assert!(matches!(
            decode_release_reply(body),
            Err(Unanswered::Unavailable(code)) if code == "not_permitted"
        ));
    }

    #[tokio::test]
    async fn spend_limit_budget_unreadable_verdicts_count_as_no_answer() {
        for body in [
            "not JSON",
            r#"{"decision":"allow","hold_id":"example-hold"}"#,
            r#"{"result":{"decision":"allow"},"extra":true}"#,
            r#"{"result":null,"result":{"decision":"allow"}}"#,
        ] {
            let state = Mutex::new(false);
            let reply = bounded_verdict(
                std::future::ready(decode_verdict_reply(body.as_bytes())),
                Question::Dispatch,
                &state,
                Instant::now() + CHECK_BOUND,
            )
            .await;
            assert!(matches!(reply, BudgetReply::Unavailable), "{body}");
            assert!(*state.lock().unwrap(), "{body} starts an outage");
        }
    }

    #[test]
    fn spend_limit_budget_unreadable_releases_count_as_no_answer() {
        for body in [
            r#"{"result":{"released":"yes"}}"#,
            r#"{"released":true}"#,
            r#"{"result":[true]}"#,
        ] {
            assert!(
                matches!(
                    decode_release_reply(body.as_bytes()),
                    Err(Unanswered::Unavailable(_))
                ),
                "{body}"
            );
        }
    }

    /// What a question without an estimate looks like on the wire, and how the owner answers it,
    /// from the owner's own samples.
    #[test]
    fn spend_limit_unpriced_samples_match_what_this_client_sends_and_reads() {
        let sample = |bytes: &[u8]| -> Value { serde_json::from_slice(bytes).unwrap() };
        let step = sample(include_bytes!(
            "../tests/fixtures/budget-unpriced-extend-v1/unpriced-step.json"
        ));
        let ours = UnpricedVerdictRequest::new("example-run:step-1", wire::Kind::Embedding)
            .with_project_id("pj-example")
            .with_hold_id("example-hold");
        assert_eq!(
            step["request"]["params"],
            serde_json::to_value(&ours).unwrap()
        );
        let decode =
            |sample: &Value| decode_verdict_reply(&serde_json::to_vec(&sample["reply"]).unwrap());
        let repeat = sample(include_bytes!(
            "../tests/fixtures/budget-unpriced-extend-v1/repeat.json"
        ));
        assert_eq!(repeat["request"], step["request"]);
        for allowed in [&step, &repeat] {
            assert!(matches!(
                decode(allowed),
                Ok(wire::Verdict::Allow { hold_id: Some(hold), .. }) if hold == "example-hold"
            ));
        }
        let refused = sample(include_bytes!(
            "../tests/fixtures/budget-unpriced-extend-v1/refuse-at-limit.json"
        ));
        assert!(matches!(
            decode(&refused),
            Ok(wire::Verdict::Refuse { limit }) if limit.spent_nanos == 5_000_000_000
        ));
        // A repeat that adds an estimate gets no verdict, which is why a step's question keeps
        // its form.
        let changed = sample(include_bytes!(
            "../tests/fixtures/budget-unpriced-extend-v1/malformed-added-estimate.json"
        ));
        assert_eq!(
            changed["request"]["params"]["request_id"],
            step["request"]["params"]["request_id"]
        );
        assert!(matches!(
            decode(&changed),
            Err(Unanswered::Unavailable(code)) if code == "malformed"
        ));
    }

    /// The owner's sample replies decode through the same `result`-unwrapping path production
    /// uses, so a bare-body reader cannot pass these fixtures while misreading live answers.
    #[test]
    fn spend_limit_budget_owner_samples_decode_through_result_envelope() {
        // Each file is the Spending Tracker's published sample set `budget-owner-v1`, read as
        // exact bytes so the test pins the wire shape, not a re-serialized copy of it.
        const ALLOW_NO_HOLD: &[u8] =
            include_bytes!("../tests/fixtures/budget-owner-v1/allow-no-hold.reply.json");
        const EXTEND: &[u8] = include_bytes!("../tests/fixtures/budget-owner-v1/extend.reply.json");
        const REFUSE: &[u8] = include_bytes!("../tests/fixtures/budget-owner-v1/refuse.reply.json");
        const PENDING: &[u8] =
            include_bytes!("../tests/fixtures/budget-owner-v1/pending.reply.json");
        const REPEAT_PENDING: &[u8] =
            include_bytes!("../tests/fixtures/budget-owner-v1/repeat-pending.reply.json");
        const RETRY_NO_HOLD: &[u8] =
            include_bytes!("../tests/fixtures/budget-owner-v1/retry-no-hold.reply.json");
        const RELEASE: &[u8] =
            include_bytes!("../tests/fixtures/budget-owner-v1/release.reply.json");

        let verdict: wire::Verdict = decode_verdict_reply(ALLOW_NO_HOLD)
            .unwrap_or_else(|_: Unanswered| panic!("allow-no-hold decodes"));
        assert!(matches!(
            verdict,
            wire::Verdict::Allow {
                hold_id: None,
                hold_expires_at_ms: None
            }
        ));

        for (name, bytes, expires_at_ms) in [
            ("extend", EXTEND, 1_767_270_602_000_u64),
            ("retry-no-hold", RETRY_NO_HOLD, 1_767_270_600_000_u64),
        ] {
            let verdict: wire::Verdict = decode_verdict_reply(bytes)
                .unwrap_or_else(|_: Unanswered| panic!("{name} decodes"));
            match verdict {
                wire::Verdict::Allow {
                    hold_id,
                    hold_expires_at_ms,
                } => {
                    assert_eq!(hold_id.as_deref(), Some("example-hold"), "{name} hold");
                    assert_eq!(hold_expires_at_ms, Some(expires_at_ms), "{name} expiry");
                }
                _ => panic!("{name} is an allow with a hold"),
            }
        }

        let verdict: wire::Verdict =
            decode_verdict_reply(REFUSE).unwrap_or_else(|_: Unanswered| panic!("refuse decodes"));
        match verdict {
            wire::Verdict::Refuse { limit } => {
                assert_eq!(limit.scope, wire::Scope::Overall);
                assert_eq!(limit.period, wire::Period::Day);
                assert_eq!(limit.limit_nanos, 10_000_000_000);
                assert_eq!(limit.spent_nanos, 9_000_000_000);
                assert_eq!(limit.resets_at_ms, 1_767_312_000_000);
            }
            _ => panic!("refuse carries its limit"),
        }

        for (name, bytes) in [("pending", PENDING), ("repeat-pending", REPEAT_PENDING)] {
            let verdict: wire::Verdict = decode_verdict_reply(bytes)
                .unwrap_or_else(|_: Unanswered| panic!("{name} decodes"));
            match verdict {
                wire::Verdict::Pending { limit, card_id } => {
                    assert_eq!(card_id, "example-card", "{name} card");
                    assert_eq!(limit.scope, wire::Scope::Overall);
                    assert_eq!(limit.period, wire::Period::Day);
                    assert_eq!(limit.limit_nanos, 11_000_000_000);
                    assert_eq!(limit.spent_nanos, 9_000_000_000);
                    assert_eq!(limit.resets_at_ms, 1_767_312_000_000);
                }
                _ => panic!("{name} is a pending with a card"),
            }
        }

        let reply: wire::ReleaseReply =
            decode_release_reply(RELEASE).unwrap_or_else(|_: Unanswered| panic!("release decodes"));
        assert!(reply.released);
    }
}
