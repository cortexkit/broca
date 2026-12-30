use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

use broca_catalog::runtime::CatalogSnapshot;
use broca_core::{AuthSelection, ChargeBasis};
use broca_module_serve::account_routing::ListingCache;
use broca_protocol::spend_budget::{
    self as wire, ReleaseReply, ReleaseRequest, UnpricedVerdictRequest, VerdictRequest,
};
use broca_protocol::{BindIdentity, SessionScope};
use broca_provider::spec::CostSchedule;
use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question, CHECK_BOUND};
use broca_subc::{CatalogEntry, RouteHandle, RouteOpenRetry, ScopeDescriber, SubcConnection};
use serde::Serialize;
use serde_json::Value;
use subc_protocol::scope::ScopeStatus;

static OUTAGE: Mutex<bool> = Mutex::new(false);

pub(crate) struct Client {
    conn: Arc<SubcConnection>,
    identity: BindIdentity,
    scope: Arc<dyn ScopeDescriber>,
    listing: Arc<ListingCache>,
    confirmed: LastConfirmed,
    route: tokio::sync::Mutex<Option<(String, RouteHandle)>>,
    bound: Duration,
}

/// The spending service's module, and what it declares that it takes.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Owner {
    module: String,
    /// It takes a question without an estimate that places a new hold.
    accepts_unpriced: bool,
    /// It takes a question without an estimate that adds to a hold.
    extends_unpriced: bool,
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

impl Client {
    pub(crate) fn new(
        conn: Arc<SubcConnection>,
        identity: BindIdentity,
        scope: Arc<dyn ScopeDescriber>,
        listing: Arc<ListingCache>,
    ) -> Self {
        Self {
            conn,
            identity,
            scope,
            listing,
            confirmed: Default::default(),
            route: Default::default(),
            bound: CHECK_BOUND,
        }
    }

    /// Waits long enough for a stand-in on a loaded machine, in tests that need its answer.
    #[cfg(test)]
    pub(crate) fn patient(mut self) -> Self {
        self.bound = Duration::from_secs(30);
        self
    }

    async fn owner(&self) -> Result<Owner, Unanswered> {
        let entries = self.conn.catalog_roster().await.map_err(unavailable)?;
        owner(&entries)
    }

    async fn route(&self, module: &str) -> Result<RouteHandle, Unanswered> {
        let mut cached = self.route.lock().await;
        if let Some((cached_module, route)) = cached.as_ref() {
            if cached_module == module && self.conn.route_is_open(route) {
                return Ok(*route);
            }
        }
        if let Some((_, route)) = cached.take() {
            let _ = self.conn.route_close(&route).await;
        }
        // This is the runner's reserved principal, not a route acting as the spending agent.
        let route = self
            .conn
            .route_open_spending_within(
                module,
                &self.identity,
                RouteOpenRetry::within(Duration::ZERO, Duration::ZERO),
            )
            .await
            .map_err(unavailable)?;
        *cached = Some((module.to_owned(), route));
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
        let body = serde_json::to_vec(&serde_json::json!({"method": method, "params": params}))
            .map_err(unavailable)?;
        let reply = self
            .conn
            .route_unary_reply(&route, body, self.bound)
            .await
            .map_err(unavailable)?
            .map_err(|error| unavailable(error.code))?;
        decode(&reply)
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
        accepts_unpriced,
        extends_unpriced,
    })
}

fn unavailable(error: impl std::fmt::Display) -> Unanswered {
    Unanswered::Unavailable(error.to_string())
}

fn decode_verdict_reply(reply: &[u8]) -> Result<wire::Verdict, Unanswered> {
    wire::decode_verdict_reply(reply).map_err(reply_unavailable)
}

fn decode_release_reply(reply: &[u8]) -> Result<ReleaseReply, Unanswered> {
    wire::decode_release_reply(reply).map_err(reply_unavailable)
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
    match tokio::time::timeout_at(deadline, call).await {
        Ok(Ok(answer)) => {
            outage(state, true, "");
            BudgetReply::answer(answer)
        }
        Ok(Err(Unanswered::Removed)) => {
            if question == Question::Dispatch {
                outage(state, false, "no registered budget/v1 provider");
            }
            BudgetReply::Removed
        }
        Ok(Err(Unanswered::Unavailable(reason))) => {
            outage(state, false, &reason);
            BudgetReply::Unavailable
        }
        Err(_) => {
            outage(state, false, "no budget answer within 300 ms");
            BudgetReply::Unavailable
        }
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

#[async_trait::async_trait]
impl BudgetOwner for Client {
    fn bound(&self) -> Duration {
        self.bound
    }

    fn needs_check(&self, selection: &AuthSelection) -> bool {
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

    /// From the newest list, also for a run frozen under another one: the provider bills each
    /// request at its price of now. The run's own list may be gone, and then nothing would be
    /// reserved.
    fn rates(&self, provider: &str, model: &str) -> Option<CostSchedule> {
        broca_catalog::runtime::catalog()
            .ok()?
            .warm_cost_schedule(provider, model)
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
        mut request: VerdictRequest,
        question: Question,
        deadline: Instant,
    ) -> BudgetReply {
        bounded_verdict(
            async {
                let owner = self.owner().await?;
                let about = self.attribute(session, scope, deadline).await;
                request.agent_id = about.agent_id;
                request.project_id = about.project_id;
                self.call(&owner.module, wire::VERDICT, request, decode_verdict_reply)
                    .await
            },
            question,
            &OUTAGE,
            deadline,
        )
        .await
    }

    async fn batch_verdict(&self, request: VerdictRequest, deadline: Instant) -> BudgetReply {
        bounded_verdict(
            async {
                let owner = self.owner().await?;
                self.call(&owner.module, wire::VERDICT, request, decode_verdict_reply)
                    .await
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

    async fn release(&self, run_id: &str, hold_id: String) -> bool {
        let result = tokio::time::timeout(self.bound, async {
            let owner = self.owner().await?;
            self.call(
                &owner.module,
                wire::RELEASE,
                ReleaseRequest::new(hold_id),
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
        if owner.as_ref().is_ok_and(|owner| {
            !owner.accepts_unpriced || (request.hold_id.is_some() && !owner.extends_unpriced)
        }) {
            return None;
        }
        let ask = async {
            let owner = owner?;
            if let Some((session, scope)) = session {
                let about = self.attribute(session, scope, deadline).await;
                request.agent_id = about.agent_id;
                request.project_id = about.project_id;
            }
            self.call(&owner.module, wire::VERDICT, request, decode_verdict_reply)
                .await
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
