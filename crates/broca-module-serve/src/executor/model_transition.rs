use std::borrow::Cow;

use broca_core::{provider::Provider, RunControl, RunRequest};
use broca_module_serve::account_routing::{
    new_model_admission_id,
    queued::{propose_queued_account, QueuedProposalOptions},
    replay_saved_admission_with_end, ChoiceInputs, ChoiceRefusal, ADMISSION_BUDGET,
};
use broca_session_loop::{
    model_change::{Choice, Granted, Quote, Service},
    run::Admission,
    spend_limit::RunBudget,
};
use broca_session_store::record::AccountQuestion;
use cortexkit_role_llm_runner::service_tier::ServiceTier;
use serde_json::{json, Value};

use super::*;

mod readiness;
mod reports;
mod retirement;
mod return_wait;
mod unanswered;
pub(super) use reports::{Reports, SentCredentials, StoreAccountReports};
pub(super) use retirement::recover_retirements;
pub(super) use return_wait::{pending_return_id, release_return, wait_for_return};
pub(super) use unanswered::release_unanswered;

pub(super) struct Returning {
    pub(super) media: Option<Arc<broca_module::store_media::LazyRenderer>>,
    pub(super) acknowledged: bool,
}

pub(super) fn reports(
    executor: &LiveLoopExecutor,
    writer: &broca_session_loop::shared::ActorWriter,
    req: &RunRequest,
    durable: &Arc<AtomicU64>,
    fresh: bool,
) -> Option<Reports> {
    use broca_session_loop::Writer;
    if !broca_module::model_change::changes_model_in_a_run() {
        return None;
    }
    let client = executor.routing.as_ref()?;
    let routing = match client.for_session(&executor.plane, &req.session, req.scope.as_ref()) {
        Cow::Owned(scoped) => Arc::new(scoped),
        Cow::Borrowed(_) if req.scope.is_none() => client.clone(),
        Cow::Borrowed(_) => return None,
    };
    Some(Reports::new(
        routing,
        durable.clone(),
        writer.account_report_prefix(),
        req.run_id.0.clone(),
        !fresh
            && writer
                .operations()
                .run
                .as_ref()
                .is_some_and(|run| run.provider_call_started),
    ))
}

pub(super) fn current_selection(
    writer: &impl broca_session_loop::Writer,
) -> Option<broca_core::AuthSelection> {
    let run = writer.operations().run.as_ref()?;
    run.model_placement()?;
    serde_json::from_value(
        run.refrozen_auth
            .as_ref()
            .or_else(|| run.start.as_ref()?.auth_selection.as_ref())?
            .clone(),
    )
    .ok()
}

pub(super) fn restore_return_request(
    req: &mut RunRequest,
    writer: &impl broca_session_loop::Writer,
    parts: &dyn broca_session_loop::parts::Parts,
) -> Result<(), broca_module::executor::StoreRunError> {
    let start = writer
        .operations()
        .run
        .as_ref()
        .and_then(|run| run.start.as_ref())
        .ok_or(broca_session_loop::LoopError::Unsupported(
            "a returning model needs a recorded start",
        ))
        .map_err(store_run_error)?;
    let saved =
        broca_session_loop::run::admission_of_start(start, parts).map_err(store_run_error)?;
    req.model = saved.model;
    req.tools = (*saved.tools).clone();
    req.policy_allowed = req.tools.iter().map(|tool| tool.name.clone()).collect();
    req.tool_choice = saved.tool_choice;
    req.generation = saved.generation;
    req.budget = saved.budget;
    req.stop_when = saved.stop_when;
    req.context_limit = saved.asked_context_limit;
    req.variant = saved.variant;
    req.account_route = saved.account_route;
    req.service_tier = saved.service_tier;
    Ok(())
}

pub(super) fn run_media(
    carried: Option<Arc<broca_module::store_media::LazyRenderer>>,
    wait: Option<broca_module::store_media::StoreRunMediaWait>,
) -> Result<Arc<broca_module::store_media::LazyRenderer>, broca_module::executor::StoreRunError> {
    if let Some(carried) = carried {
        return Ok(carried);
    }
    let wait = wait.ok_or_else(|| {
        broca_module::executor::StoreRunError::Admission(RunError::Log(
            "store_media_unavailable: the run was started without its media index".into(),
        ))
    })?;
    Ok(broca_module::store_media::LazyRenderer::new(
        wait,
        Box::new(|media| Ok(media.renderer())),
    ))
}

type Causes = Vec<Value>;
type LiveProvider = Box<dyn Provider>;

fn cause(module: &str, code: &str) -> Causes {
    vec![json!({"module": module, "group": "account", "code": code, "values": {}})]
}

fn refused(error: ChoiceRefusal) -> Causes {
    match error {
        ChoiceRefusal::Refused(error) => error
            .routing_detail
            .as_deref()
            .and_then(|detail| detail.get("causes"))
            .and_then(Value::as_array)
            .filter(|causes| !causes.is_empty())
            .cloned()
            .unwrap_or_else(|| cause("routing", &error.routing_code)),
        ChoiceRefusal::Unavailable(_) => cause("routing", "unavailable"),
        ChoiceRefusal::ScopeEnded { code } => cause("routing", &code),
        ChoiceRefusal::CatalogWithdrawn => cause("routing", "catalog_withdrawn"),
        ChoiceRefusal::ServiceTier(_) => cause("routing", "unsupported_tier"),
    }
}

impl AccountMoves<'_> {
    fn model_request(&self, choice: &Choice, running: &Admission) -> (RunRequest, Option<String>) {
        let mut selected = choice.selected.clone();
        let caller = choice.caller.tier.as_deref().and_then(ServiceTier::parse);
        let target = self
            .executor
            .cached_model_cost_target(&mut selected, caller);
        let level = caller
            .filter(|_| target.tier_override_supported)
            .or(selected.service_tier);
        let mut req = self.req.clone();
        req.model = broca_protocol::request::ModelHandle {
            provider_module_id: selected.provider,
            model_id: selected.model,
        };
        req.variant = selected.variant;
        req.input.clear();
        req.tools = (*running.tools).clone();
        req.tool_choice = running.tool_choice.clone();
        req.generation = running.generation.clone();
        req.context_limit = running.asked_context_limit;
        req.context_management = running.context_management.clone();
        req.account_route = None;
        req.route_decision_id = None;
        req.service_tier = None;
        req.inherit_frozen_cache = false;
        (req, level.map(|level| level.as_str().to_owned()))
    }

    async fn freeze(
        &self,
        req: &mut RunRequest,
        list: &AdmissionList,
        level: Option<String>,
        offer: &AccountChoice,
        running: &Admission,
    ) -> Result<(LiveProvider, Admission), Causes> {
        let history = EpisodeHistory {
            prior_run: None,
            prior_folded_run: None,
            first_step: None,
            last_config: None,
            head_seq: 0,
            persona: PersonaHistory {
                first_user: None,
                first_user_sealed: false,
                human_prompts: 0,
            },
        };
        let admitted = self
            .executor
            .admit_episode(
                EpisodeJob {
                    payer: &self.payer,
                    model_list: list,
                    req,
                    kind: RunKind::FreshOrResume,
                    auth: &None,
                    conversation_key: &None,
                    queued_service_tier: &level,
                    media_profile: &None,
                    compaction_media_limits: false,
                    clock: self.clock,
                    continue_offer: Some(offer),
                    routing_serves_continuation: false,
                    probe_sign_in: false,
                    spend_budget: None,
                    recheck_spend_admission: false,
                    saved_admission: None,
                    moved_here: false,
                    send_disabled_tools: false,
                    selected_turn: false,
                    queued: false,
                },
                &history,
            )
            .await
            .map_err(|_| cause("broca", "model_admission_refused"))?;
        if admitted.resolution.pause.is_some()
            || admitted.routing_decision_error.is_some()
            || admitted.resolution.selection.is_none()
        {
            return Err(cause("broca", "credentials_unavailable"));
        }
        let provider = admitted.resolved.provider;
        provider.set_chatgpt_https_policy(broca_module_serve::transport_config::default_policy());
        if let Some(media) = &self.media {
            provider.set_media_request_renderer(media.renderer());
        }
        req.context_management = Some(admitted.episode_context_management);
        let control = RunControl {
            manifest: running.manifest.clone(),
            hooks_manifest: running.hooks_manifest.clone(),
            hook_plane: self.executor.hook_plane(),
            auth_selection: admitted.resolution.selection,
            admitted_context_limit: admitted.context_limit,
            served_provider: admitted.served_provider,
            routed_limits: admitted.routed_limits,
            route_limits: admitted.route_limits,
            trust_id: admitted.resolved.trust_id,
            new_log_compaction_plan_version: running.compaction_plan_version,
            account_limit_pause: self.executor.max_same_account_wait.enabled(),
            ..Default::default()
        };
        let mut admission = broca_session_loop::admit::admission(
            req,
            &control,
            &provider,
            &Default::default(),
            self.clock.map(|clock| clock.now_ms()),
        )
        .map_err(|_| cause("broca", "model_admission_refused"))?;
        admission.transport.clone_from(&running.transport);
        use broca_protocol::request::ServiceTier as RequestedTier;
        admission.service_tier =
            match broca_protocol::frozen_applied_service_tier(&admission.render_config) {
                Some("standard" | "default") => Some(RequestedTier::Default),
                Some("fast" | "priority") => Some(RequestedTier::Priority),
                Some("flex") => Some(RequestedTier::Flex),
                _ => None,
            };
        Ok((provider, admission))
    }
}

#[async_trait]
impl Service<LiveProvider> for AccountMoves<'_> {
    async fn ready_to_ask(&self, choice: &Choice) -> bool {
        self.model_routing_ready(&choice.run_id).await
    }

    async fn question(
        &self,
        choice: &Choice,
        running: &Admission,
        quote: Quote<'_>,
    ) -> Result<AccountQuestion, Causes> {
        let (req, level) = self.model_request(choice, running);
        self.placement_question(&req, level, running, quote).await
    }

    async fn return_question(
        &self,
        running: &Admission,
        quote: Quote<'_>,
    ) -> Result<AccountQuestion, Causes> {
        let mut req = self.req.clone();
        req.model = running.model.clone();
        req.input.clear();
        req.tools = (*running.tools).clone();
        req.generation = running.generation.clone();
        self.placement_question(
            &req,
            running.service_tier.map(|level| level.as_str().to_owned()),
            running,
            quote,
        )
        .await
    }

    async fn release_selection(&self, selection: &broca_core::AuthSelection) {
        let Some(id) = selection
            .account_decision
            .as_ref()
            .and_then(|decision| decision.admission_id.as_deref())
            .filter(|id| broca_records::admission_id::is_of_run(id, &self.req.run_id.0))
        else {
            return;
        };
        if let Some(routing) = self.executor.routing.as_ref() {
            routing
                .for_session(
                    &self.executor.plane,
                    &self.req.session,
                    self.req.scope.as_ref(),
                )
                .release_with_retry(id)
                .await;
        }
    }

    async fn release_recovered(&self, retired: broca_session_loop::model_change::Retirement<'_>) {
        retirement::retire_recovered(self.executor, self.req, retired).await;
    }

    async fn replay(
        &self,
        choice: &Choice,
        question: &AccountQuestion,
        running: &Admission,
    ) -> Result<Granted<LiveProvider>, Causes> {
        self.replay_model(choice, question, running).await
    }

    async fn release(&self, question: &AccountQuestion) {
        if let Ok(saved) = question.validated(&format!("sub-{}", self.req.run_id.0), true) {
            if let Some(routing) = self.executor.routing.as_ref() {
                routing
                    .for_session(
                        &self.executor.plane,
                        &self.req.session,
                        saved.scope.as_ref(),
                    )
                    .release_with_retry(&saved.admission.params.admission_id)
                    .await;
            }
        }
    }

    async fn release_unanswered(&self, asked: &broca_session_store::record::ModelChange) {
        if let Ok(Some(saved)) = asked.validated_question(true) {
            if saved.scope == self.req.scope {
                release_unanswered(self.executor, &self.req.session, saved).await;
            }
        }
    }
}

impl AccountMoves<'_> {
    async fn placement_question(
        &self,
        req: &RunRequest,
        level: Option<String>,
        running: &Admission,
        quote: Quote<'_>,
    ) -> Result<AccountQuestion, Causes> {
        let vault = self
            .executor
            .vault
            .as_ref()
            .ok_or_else(|| cause("broca", "credentials_unavailable"))?;
        let routing = self
            .executor
            .routing
            .as_ref()
            .ok_or_else(|| cause("routing", "unavailable"))?;
        let routing = routing.for_session(&self.executor.plane, &req.session, req.scope.as_ref());
        if req.scope.is_some() && matches!(routing, Cow::Borrowed(_)) {
            return Err(cause("routing", "scope_unavailable"));
        }
        let deadline = tokio::time::Instant::now() + ADMISSION_BUDGET;
        let listing = latest_listing(Arc::clone(vault))
            .await
            .ok_or_else(|| cause("broca", "credentials_unavailable"))?;
        let list = AdmissionList::default();
        let catalog = list.read().ok();
        let provider = req.model.provider_module_id.as_str();
        let model = req.model.model_id.as_str();
        let served = self
            .executor
            .served_provider_for(provider, model, catalog)
            .await
            .map_err(|_| cause("broca", "model_unavailable"))?;
        let method = self
            .executor
            .model_auth_method(provider, model, None, &list)
            .map_err(|_| cause("broca", "credentials_unavailable"))?;
        let credential = broca_module_serve::auth_routing::resolve_credential_id(
            provider,
            method,
            None,
            &vault.methods,
            FALLBACK_METHOD,
        );
        let inherited_key = running
            .auth_selection
            .as_ref()
            .and_then(|auth| auth.account_decision.as_ref())
            .and_then(|decision| decision.conversation_key.as_deref());
        let control = RunControl {
            manifest: running.manifest.clone(),
            compaction_session: quote.compaction,
            ..Default::default()
        };
        let estimate =
            first_step_price::History::of(quote.conversation, quote.operations, &control, None)
                .estimate(req, None);
        let mut proposal = propose_queued_account(
            &routing,
            ChoiceInputs {
                catalog_serves: &|id| catalog.is_some_and(|catalog| catalog.serves_provider(id)),
                account_route: None,
                decision_id: None,
                service_tier: level.as_deref(),
                pool: None,
                credential_id: None,
                conversation_key: None,
                inherited_conversation_key: inherited_key,
                static_credential: &credential,
                caller_named_account: false,
                model,
                session: &req.session,
                send_id: req.send_id.as_deref(),
                run_id: &running.run_id,
                initial_input_bytes: estimate.input_tokens.saturating_mul(4),
                hold_cap: Default::default(),
                head_turn: running.head_turn,
                warm_credential: None,
            },
            listing,
            QueuedProposalOptions {
                catalog_provider: served.as_deref().unwrap_or(provider),
                scope: req.scope.as_ref(),
                base_wire_model_id: None,
                requires_no_card: true,
                deadline,
            },
        )
        .await
        .map_err(|_| cause("routing", "question_unavailable"))?;
        proposal.params.admission_id = new_model_admission_id(&running.run_id);
        proposal.params.run_id = Some(running.run_id.clone());
        proposal.params.request_input_tokens = Some(estimate.input_tokens);
        AccountQuestion::new(&format!("sub-{}", running.run_id), proposal)
            .map_err(|_| cause("routing", "question_invalid"))
    }

    async fn replay_model(
        &self,
        choice: &Choice,
        question: &AccountQuestion,
        running: &Admission,
    ) -> Result<Granted<LiveProvider>, Causes> {
        let (mut req, level) = self.model_request(choice, running);
        let saved = question
            .validated(&format!("sub-{}", choice.run_id), true)
            .map_err(|_| cause("routing", "question_invalid"))?;
        if saved.scope != req.scope
            || saved.model != req.model.model_id
            || saved.admission.params.run_id.as_deref() != Some(&choice.run_id)
            || !saved.admission.params.card_never()
        {
            return Err(cause("routing", "question_invalid"));
        }
        let vault = self
            .executor
            .vault
            .as_ref()
            .ok_or_else(|| cause("broca", "credentials_unavailable"))?;
        let routing = self
            .executor
            .routing
            .as_ref()
            .ok_or_else(|| cause("routing", "unavailable"))?;
        let routing = routing.for_session(&self.executor.plane, &req.session, req.scope.as_ref());
        if req.scope.is_some() && matches!(routing, Cow::Borrowed(_)) {
            return Err(cause("routing", "scope_unavailable"));
        }
        if latest_listing(Arc::clone(vault)).await.is_none() {
            return Err(cause("broca", "credentials_unavailable"));
        }
        let list = AdmissionList::default();
        let catalog = list.read().ok();
        let budget = self.executor.spend_budget.clone().map(|owner| {
            Arc::new(
                RunBudget::new(owner, req.session.clone())
                    .from_recovery(false)
                    .with_payer_fence(self.payer.fence().cloned(), self.clock.cloned()),
            )
        });
        if let Some(budget) = &budget {
            budget.model_placement(saved.admission.params.admission_id.clone());
        }
        let offer = replay_saved_admission_with_end(
            &routing,
            &saved.admission,
            &vault.listing,
            &|id| catalog.is_some_and(|catalog| catalog.serves_provider(id)),
            budget.as_deref(),
        )
        .await;
        let (offer, end) = match offer {
            Ok(offer) => offer,
            Err(error) => {
                // A yes for a now-missing credential can leave a hold even
                // though validation refuses to freeze that placement.
                if let Some(budget) = &budget {
                    budget.release_abandoned_hold(&choice.run_id);
                }
                return Err(refused(error));
            }
        };
        if let (
            Some(budget),
            AccountChoice::Routed {
                budget_hold: Some(hold),
                credential_id,
                ..
            },
        ) = (&budget, &offer)
        {
            budget.learn_routed_hold(hold.hold_id.clone(), hold.owner());
            if let Some(grant) = hold.first_step_grant(None) {
                budget.granted_first_step(credential_id, grant);
            }
        }
        let next = self.freeze(&mut req, &list, level, &offer, running).await;
        match next {
            Ok((provider, admission)) => Ok(Granted {
                provider,
                admission,
                valid_until_ms: end,
                budget,
            }),
            Err(error) => {
                if let Some(budget) = budget {
                    budget.release_abandoned_hold(&choice.run_id);
                }
                Err(error)
            }
        }
    }
}
