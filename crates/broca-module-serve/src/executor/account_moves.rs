use super::*;
use broca_session_loop::account_move::paid::{continues_on_another_paid_key, Question};
use broca_session_loop::{shared::ActorWriter, Writer};

mod key_search;
pub(super) use key_search::keeps_key_search_selection;

pub(super) fn keeps_paid_selection(writer: &ActorWriter) -> bool {
    continues_on_another_paid_key()
        && writer
            .operations()
            .run
            .as_ref()
            .is_some_and(broca_session_loop::account_move::paid::keep_recorded_account)
}

/// What a run that moved reports at its end in place of what it was admitted with: the
/// credential it sends on now and the token version and refresher the vault served for it.
pub(super) struct MovedCredential {
    pub(super) selection: broca_core::AuthSelection,
    pub(super) record_version: Option<u64>,
    pub(super) in_run_refresh: Option<InRunRefresh>,
}

/// A store run's moves to another account at a quota wall (see
/// `broca_session_loop::account_move`). It asks routing with `mode: "continue"`, and admits
/// the offered account the way a resume of the run on that account would be admitted: the
/// offered credential read from the vault and checked to belong to the offered account, and
/// a provider built from the run's recorded render config, with the Claude Code persona, when
/// the config has one, refrozen for the new account.
pub(super) struct AccountMoves<'a> {
    pub(super) payer: payer_client::RunPayer,
    pub(super) executor: &'a LiveLoopExecutor,
    pub(super) req: &'a broca_core::RunRequest,
    pub(super) clock: Option<&'a broca_core::Clock>,
    /// The media renderer the run's provider was given, which the new provider needs too.
    pub(super) media: Option<Arc<broca_module::store_media::LazyRenderer>>,
    /// The end of each question's budget, by the refused attempt's seq and how often the step
    /// waited for a saved reset there. A question repeated because its offer lapsed shares the
    /// first one's budget; one asked after a wait has its own.
    pub(super) deadlines: std::sync::Mutex<HashMap<(u64, u32), tokio::time::Instant>>,
    pub(super) model_routing_wait_logged: std::sync::Once,
    /// The credentials of moves prepared but not yet durable, and of the newest durable one.
    pub(super) prepared: std::sync::Mutex<Vec<MovedCredential>>,
    pub(super) adopted: std::sync::Mutex<Option<MovedCredential>>,
    pub(super) recheck_sign_in: bool,
    pub(super) probe_only: bool,
    pub(super) probe_goes_on: bool,
    pub(super) spend_budget: Option<Arc<broca_session_loop::spend_limit::RunBudget>>,
    pub(super) spend_at_admission: Option<Box<broca_session_store::record::SpendLimitPause>>,
    pub(super) spend_declined_at_admission: Option<broca_protocol::SpendDeclined>,
    pub(super) routing_admission: Option<Box<broca_session_store::record::RoutingAdmission>>,
    pub(super) recheck_spend_limit: bool,
    pub(super) lowered_output_on_resume: bool,
    pub(super) lowered_window_on_resume: Option<u64>,
    pub(super) sent: Option<Arc<std::sync::Mutex<SentCredentials>>>,
    initiating_auth: Option<Option<&'a broca_protocol::AuthRequest>>,
}

impl<'a> AccountMoves<'a> {
    pub(super) fn new(
        executor: &'a LiveLoopExecutor,
        req: &'a broca_core::RunRequest,
        clock: Option<&'a broca_core::Clock>,
        media: Option<Arc<broca_module::store_media::LazyRenderer>>,
    ) -> Self {
        Self {
            executor,
            payer: Default::default(),
            req,
            clock,
            media,
            deadlines: Default::default(),
            model_routing_wait_logged: std::sync::Once::new(),
            prepared: Default::default(),
            adopted: Default::default(),
            recheck_sign_in: true,
            probe_only: false,
            probe_goes_on: false,
            spend_budget: None,
            spend_at_admission: None,
            spend_declined_at_admission: None,
            routing_admission: None,
            recheck_spend_limit: false,
            lowered_output_on_resume: false,
            lowered_window_on_resume: None,
            sent: None,
            initiating_auth: None,
        }
    }

    /// The credential of the run's newest durable move, if it moved.
    pub(super) fn moved(&self) -> Option<MovedCredential> {
        self.adopted.lock().unwrap().take()
    }

    /// Routing's answer at `wall`, read as the loop acts on it, and the offer if there is
    /// one to admit.
    #[cfg(test)]
    pub(super) async fn offer(
        &self,
        wall: &broca_session_loop::account_move::Wall<'_>,
    ) -> Result<
        cortexkit_role_routing::account_continue::ContinueOffer,
        broca_session_loop::account_move::Answer<Box<dyn broca_core::provider::Provider>>,
    > {
        self.offer_at(wall, None).await
    }

    async fn offer_at(
        &self,
        wall: &broca_session_loop::account_move::Wall<'_>,
        paid: Option<Question>,
    ) -> Result<
        cortexkit_role_routing::account_continue::ContinueOffer,
        broca_session_loop::account_move::Answer<Box<dyn broca_core::provider::Provider>>,
    > {
        use broca_module_serve::account_routing::{ContinueOutcome, CONTINUE_BUDGET};
        use broca_session_loop::account_move::Answer;
        use cortexkit_role_routing::account_continue::ContinueAnswer;
        let Some(routing) = self.executor.routing.as_ref() else {
            return Err(Answer::Ignored);
        };
        if self.req.route_decision_id.is_some()
            && (wall.run_id != self.req.run_id.0
                || !wall
                    .selection
                    .account_decision
                    .as_ref()
                    .is_some_and(|grant| {
                        grant.admission_id.as_deref().is_some_and(|admission| {
                            broca_records::admission_id::is_of_run(admission, wall.run_id)
                        })
                    }))
        {
            return Err(Answer::Ignored);
        }
        let request = match paid {
            Some(question) => {
                broca_module_serve::account_routing::paid_continue_request(wall, question.hold_seq)
            }
            None => broca_module_serve::account_routing::continue_request(wall),
        };
        let Some(mut request) = request else {
            tracing::warn!(
                target: "accounts",
                run_id = wall.run_id,
                "the run's selection lacks the admission, conversation key or decision \
                 routing knows it by, or no fresh selection id could be made; continuation was not sent"
            );
            return Err(Answer::Ignored);
        };
        if self.recheck_spend_limit && paid.is_none() {
            // Routing replays an answer for an existing selection id. Each timer tick is a
            // new question; the routing client's transport retries still use this same id.
            let Ok(id) = broca_core::attempt_id::mint_attempt_id() else {
                return Err(Answer::Ignored);
            };
            request.selection_id = id.as_str().to_owned();
        }
        if let Some(error) = self.executor.frozen_list_refusal(wall.run_config).await {
            // Looking whether a sign-in is back sends nothing, so it leaves the run paused. An
            // approval that a run waits for can't bring its list back.
            if paid.is_some() && list_check::is_momentary(&error) {
                return Err(Answer::Stay(None));
            }
            let waits_on = self.recheck_sign_in
                || (self.recheck_spend_limit && list_check::is_momentary(&error));
            return Err(match waits_on {
                true => Answer::Ignored,
                false => Answer::End(Box::new(error)),
            });
        }
        let deadline = *self
            .deadlines
            .lock()
            .unwrap()
            .entry((wall.attempt_seq, wall.waited))
            .or_insert_with(|| tokio::time::Instant::now() + CONTINUE_BUDGET);
        let routing = routing.for_session(
            &self.executor.plane,
            &self.req.session,
            self.req.scope.as_ref(),
        );
        let card_policy = match paid {
            Some(question) => question.refuse_at_limit.then_some(true),
            None => refused_admission::continuation_policy(self.req, wall),
        };
        let outcome = routing
            .account_continue_for_turn(&request, deadline, card_policy)
            .await;
        let refuse_at_limit = card_policy.is_some();
        if wall.limit_window == "signed_out"
            && !matches!(
                &outcome,
                ContinueOutcome::NotAsked | ContinueOutcome::NotDeclared
            )
        {
            tracing::info!(target: "accounts", run_id = wall.run_id, "routing sign-in continuation exchange completed");
        }
        let answer = match outcome {
            ContinueOutcome::Answered(answer) => answer,
            ContinueOutcome::NotAsked if paid.is_some() => return Err(Answer::Stay(None)),
            ContinueOutcome::NotDeclared | ContinueOutcome::NotAsked => {
                return Err(Answer::Ignored)
            }
            ContinueOutcome::CatalogWithdrawn => {
                return Err(Answer::End(Box::new(next_request_withdrawn(None))))
            }
            outcome => {
                tracing::warn!(
                    target: "accounts",
                    run_id = wall.run_id,
                    session = %self.req.session.session,
                    credential_id = wall.credential_id,
                    head_turn = wall.head_turn,
                    ?outcome,
                    limit_window = wall.limit_window,
                    "routing gave no answer to the run's account-continuation request"
                );
                return Err(Answer::Stay(None));
            }
        };
        // Routing's answer travels on the run's error, which only the caller reads; the log
        // keeps it beside the run for an operator.
        match answer {
            // A continuation offer is the reply to this admission and predecessor on this
            // RPC. The replacement needs its own serving decision, not a replay of the wall's.
            ContinueAnswer::Offer(offer)
                if self.req.route_decision_id.is_some()
                    && (offer.decision_id.trim().is_empty()
                        || offer.decision_id == wall.predecessor
                        || self.req.route_decision_id.as_deref()
                            == Some(offer.decision_id.as_str())) =>
            {
                Err(Answer::Stay(None))
            }
            ContinueAnswer::Offer(offer) => Ok(offer),
            ContinueAnswer::Hold(hold) => {
                let ask_again = saved_reset::hold_asks_again_at(&hold);
                let spend_limit = if hold.routing_code == SPEND_LIMIT_REACHED {
                    match serde_json::from_value::<Box<broca_protocol::SpendLimitReached>>(
                        hold.detail,
                    ) {
                        Ok(mut detail) => {
                            // This answer also goes into the provider error, outside the pause.
                            detail.causes = None;
                            Some(detail)
                        }
                        Err(error) => {
                            tracing::warn!(target: "accounts", %error, "routing returned invalid spend-limit evidence for a continuation hold");
                            None
                        }
                    }
                } else {
                    None
                };
                tracing::info!(
                    target: "accounts",
                    run_id = wall.run_id,
                    session = %self.req.session.session,
                    credential_id = wall.credential_id,
                    head_turn = wall.head_turn,
                    routing_code = %hold.routing_code,
                    until_ms = ?hold.until_ms,
                    spend_limit = spend_limit.is_some(),
                    limit_window = wall.limit_window,
                    "routing held the run's account-continuation request"
                );
                let answer = broca_protocol::error::AccountContinueAnswer {
                    routing_code: hold.routing_code,
                    until_ms: hold.until_ms,
                    reason: None,
                    spend_limit,
                };
                Err(saved_reset::hold(
                    answer,
                    ask_again.filter(|_| paid.is_none()),
                    refuse_at_limit,
                ))
            }
            ContinueAnswer::Refuse(refusal) => {
                tracing::warn!(
                    target: "accounts",
                    run_id = wall.run_id,
                    session = %self.req.session.session,
                    credential_id = wall.credential_id,
                    head_turn = wall.head_turn,
                    routing_code = %refusal.routing_code,
                    limit_window = wall.limit_window,
                    "routing refused the run's account-continuation request"
                );
                Err(saved_reset::refusal(
                    refusal,
                    self.spend_budget.as_deref(),
                    refuse_at_limit,
                ))
            }
            other => {
                tracing::warn!(
                    target: "accounts",
                    run_id = wall.run_id,
                    answer = ?other,
                    "routing answered the run's account-continuation request with nothing \
                     broca can act on"
                );
                Err(Answer::Ignored)
            }
        }
    }

    pub(super) fn set_initial_auth(
        &mut self,
        auth: Option<&'a broca_protocol::AuthRequest>,
        fresh: bool,
    ) {
        self.initiating_auth = fresh.then_some(auth);
    }

    /// The run's recorded config with the offered account in place of the walled one: the
    /// selection names the offered credential and account under the offer's decision, and a
    /// Claude Code persona, which the request body carries, is refrozen for that account.
    /// The persona keeps its version, session id, pinned `cc_version` suffix and prompt
    /// ordinal; its device id and account id are the new account's, and its prompt id is
    /// new, as a fresh run on that account would freeze them.
    pub(super) fn moved_config(
        &self,
        wall: &broca_session_loop::account_move::Wall<'_>,
        offer: &cortexkit_role_routing::account_continue::ContinueOffer,
        decision: &broca_core::AccountDecision,
        keeps_model: bool,
    ) -> Result<broca_records::record::RunConfig, String> {
        let mut config = wall.run_config.clone();
        if wall.routed_limits && !keeps_model {
            routed_limits::bound_moved(&mut config, offer.limits.as_deref())?;
        }
        config.auth_selection = Some(broca_core::AuthSelection {
            credential_id: offer.credential_id.clone(),
            account_ref: Some(offer.account.clone()),
            resolved_credential_id: Some(offer.credential_id.clone()),
            vault_request: None,
            account_decision: Some(decision.clone()),
            auth_method: wall.selection.auth_method.clone(),
            billing_vault_facts: None,
        });
        let recorded = config
            .frozen_render_config
            .get("claude_code_persona")
            .filter(|persona| !persona.is_null())
            .cloned();
        if let Some(recorded) = recorded {
            let persona: broca_provider::wire::ClaudeCodePersona = serde_json::from_value(recorded)
                .map_err(|error| format!("the recorded persona doesn't decode: {error}"))?;
            let install_id = self
                .executor
                .claude_code_install_id
                .as_deref()
                .ok_or("no installation id to derive the new account's persona from")?;
            let persona = broca_module_serve::claude_code_identity::moved_persona(
                &persona,
                install_id,
                Some(&offer.account),
                &offer.credential_id,
                &self.req.session,
            )
            .map_err(|error| format!("the new account's persona: {error}"))?;
            refreeze_persona(
                &mut config.frozen_render_config,
                serde_json::to_value(&persona)
                    .map_err(|error| format!("the new account's persona: {error}"))?,
            );
        }
        Ok(config)
    }
    async fn prepare_offer(
        &self,
        wall: &broca_session_loop::account_move::Wall<'_>,
        paid: Option<Question>,
    ) -> broca_session_loop::account_move::Answer<Box<dyn broca_core::provider::Provider>> {
        use broca_session_loop::account_move::Answer;
        if let Some(error) = self.payer.fence().and_then(|fence| fence.check().err()) {
            return Answer::End(Box::new(error.provider_error()));
        }
        let offer = match self.offer_at(wall, paid).await {
            Ok(offer) => offer,
            Err(answer) => return answer,
        };
        self.prepare_chosen(wall, paid.is_some(), offer, None).await
    }

    async fn prepare_chosen(
        &self,
        wall: &broca_session_loop::account_move::Wall<'_>,
        paid: bool,
        offer: cortexkit_role_routing::account_continue::ContinueOffer,
        replacement_admission: Option<&str>,
    ) -> broca_session_loop::account_move::Answer<Box<dyn broca_core::provider::Provider>> {
        use broca_session_loop::account_move::{Answer, Move};
        let refuse = |reason: &str| {
            tracing::warn!(
                target: "accounts",
                run_id = wall.run_id,
                step_id = wall.step_id,
                offered = %offer.account,
                limit_window = wall.limit_window,
                reason = %reason,
                "routing offered an account for continuation, and the run does not take it",
            );
            Answer::Ignored
        };
        // The loop checks the reservation just before it writes the move, and asks again
        // once if it lapsed.
        let method = wall
            .selection
            .auth_method
            .as_deref()
            .and_then(AuthMethod::from_token)
            .or_else(|| {
                broca_module_serve::auth_routing::CredentialId::parse(&wall.selection.credential_id)
                    .map(|id| id.method)
            });
        let (Some(method), Some(previous)) = (method, wall.selection.account_decision.as_ref())
        else {
            return refuse("the run's credential names no auth method");
        };
        if paid
            && (!self
                .spend_budget
                .as_deref()
                .is_some_and(|budget| budget.writes_spend_checks())
                || method != AuthMethod::ApiKey
                || offer.credential_id == wall.credential_id)
        {
            return refuse("the offered key does not have a new paid selection and spending gate");
        }
        if wall.excludes(|account| routed_account_matches(method, account, &offer.account)) {
            return refuse("the step can't go back to the offered account, which refused it");
        }
        let Some(vault) = self.executor.vault.as_ref() else {
            return refuse("the offered credential's vault metadata is unavailable");
        };
        // Credential ids encode <method>:<provider>:<label>; changing a row's type is an
        // operator edit bounded by the listing refresh, not ordinary token renewal.
        // Use the last-known listing while its normal background refresh runs; refuse
        // without a listing or compatible row. Provider-unmapped API keys cannot move.
        let Some(listing) = latest_listing(Arc::clone(vault)).await else {
            return refuse("the offered credential's vault metadata is unavailable");
        };
        let provider = wall.run_config.model.provider_module_id.as_str();
        if paid {
            let catalog = broca_catalog::catalog().ok().filter(|list| {
                wall.run_config.trust_id.is_none()
                    || wall.run_config.trust_id.as_deref() == list.trust_id()
            });
            let serves = |id: &str| {
                catalog
                    .as_ref()
                    .is_some_and(|list| list.serves_provider(id))
            };
            if !broca_module_serve::account_routing::Candidates::api_keys(
                &listing, provider, &serves,
            )
            .offers(&offer.account, &offer.credential_id)
            {
                return refuse(
                    "the exact account and paid key are not an eligible vault candidate",
                );
            }
        }
        if !paid
            && !listing.credentials.iter().any(|row| {
                row.id == offer.credential_id
                    && row.auth_method.as_deref() == Some(method.as_token())
                    && row.provider_ids.iter().any(|id| id == provider)
            })
        {
            return refuse(
                "the offered credential's provider or auth method does not match the run",
            );
        }
        let decision = broca_module_serve::account_routing::routed_decision(
            &broca_core::AccountDecision {
                decision_id: (!offer.decision_id.is_empty()).then(|| offer.decision_id.clone()),
                admission_id: replacement_admission
                    .map(str::to_owned)
                    .or_else(|| previous.admission_id.clone()),
                paid_credits: offer.paid_credits.then_some(broca_records::PaidCredits),
                ..previous.clone()
            },
            &offer.account,
            &offer.credential_id,
        );
        let config =
            match self.moved_config(wall, &offer, &decision, replacement_admission.is_some()) {
                Ok(config) => config,
                Err(error) => return refuse(&error),
            };
        let context_limit = config
            .context_limit
            .filter(|limit| Some(*limit) != wall.run_config.context_limit);
        let choice = AccountChoice::Routed {
            account_id: offer.account.clone(),
            credential_id: offer.credential_id.clone(),
            method,
            decision,
            admission_valid_until_ms: None,
            // The listing digest of the run's first choice isn't kept; routing names the
            // offer by its decision instead.
            view_digest: String::new(),
            service_tier_chosen: None,
            budget_hold: None,
            limits: None,
        };
        let history = EpisodeHistory {
            prior_folded_run: None,
            first_step: None,
            prior_run: Some(PriorRunView {
                run_id: self.req.run_id.clone(),
                config: config.clone(),
                idle: false,
                moved: true,
                records_account_change: false,
                routed_limits: wall.routed_limits,
            }),
            last_config: Some(&config),
            head_seq: 0,
            persona: PersonaHistory {
                first_user: None,
                first_user_sealed: false,
                human_prompts: 0,
            },
        };
        // A fresh run's admission moved the send's model out of its request, so the move
        // re-admits the run with the model its config froze.
        let req = broca_core::RunRequest {
            model: wall.run_config.model.clone(),
            ..self.req.clone()
        };
        let queued_service_tier = None;
        let admitted = self
            .executor
            .admit_episode(
                EpisodeJob {
                    payer: &self.payer,
                    model_list: &Default::default(),
                    req: &req,
                    kind: RunKind::FreshOrResume,
                    // The offer authorizes this account; the fresh send's auth hints
                    // are admission-only, not a new pin on this resumed episode.
                    auth: &None,
                    conversation_key: &None,
                    queued_service_tier: &queued_service_tier,
                    media_profile: &None,
                    compaction_media_limits: false,
                    clock: self.clock,
                    // Only a run in the session store moves.
                    continue_offer: Some(&choice),
                    // The offer is the account: the moved config already names it, so
                    // the resume rule that would ask routing again doesn't apply.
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
            .await;
        // The vault refusing the credential, or serving it for another account than the
        // offer names, ends here: nothing is sent on an account routing didn't offer.
        let admitted = match admitted {
            Ok(admitted) => admitted,
            Err(error) => return refuse(&format!("its credential wasn't admitted: {error}")),
        };
        let selection = match admitted.resolution.selection.clone() {
            Some(selection)
                if !admitted.fresh_episode
                    && admitted.resolution.pause.is_none()
                    && admitted.routing_decision_error.is_none()
                    && replacement_admission
                        .map_or_else(
                            || wall.matched_account(&selection, &offer.account),
                            |id| wall.matched_replacement_account(&selection, &offer.account, id),
                        )
                        .is_some_and(|account| {
                            routed_account_matches(method, account, &offer.account)
                        }) =>
            {
                selection
            }
            _ => return refuse("its credential isn't usable for the offered account"),
        };
        if selection.account_ref.as_deref().is_some_and(|served| {
            wall.excludes(|account| routed_account_matches(method, account, served))
        }) {
            return refuse("the step can't go back to the served account, which refused it");
        }
        let provider = admitted.resolved.provider;
        provider.set_chatgpt_https_policy(broca_module_serve::transport_config::default_policy());
        if let Some(media) = &self.media {
            provider.set_media_request_renderer(media.renderer());
        }
        let blob = provider.render_config_blob();
        let renderer_version = provider.renderer_version();
        let render = (blob != wall.run_config.frozen_render_config
            || renderer_version != wall.run_config.renderer_version)
            .then_some((renderer_version, blob));
        self.prepared.lock().unwrap().push(MovedCredential {
            selection: selection.clone(),
            record_version: admitted.resolution.record_version,
            in_run_refresh: admitted.resolution.in_run_refresh,
        });
        Answer::Move(Box::new(Move {
            selection,
            account: offer.account,
            valid_until_ms: offer.valid_until_ms,
            render,
            context_limit,
            provider,
        }))
    }
}

#[async_trait]
impl broca_session_loop::account_move::AccountContinue<Box<dyn broca_core::provider::Provider>>
    for AccountMoves<'_>
{
    fn payer_fence(&self) -> Option<&broca_session_loop::payer_fence::PayerFence> {
        self.payer.fence()
    }

    async fn routes_other_keys(&self, selection: &broca_core::AuthSelection) -> bool {
        self.key_search_capability(selection)
    }

    fn is_metered_key(&self, selection: &broca_core::AuthSelection) -> bool {
        self.metered_key(selection)
    }

    async fn other_key_question(
        &self,
        wall: &broca_session_loop::account_move::Wall<'_>,
        round: &broca_session_loop::key_search::Round<'_>,
        limited: &[broca_session_store::record::KeySearchLimit],
    ) -> Result<broca_session_store::record::RoutingAdmission, broca_session_loop::run::LoopError>
    {
        self.key_search_question(wall, round, limited).await
    }

    async fn ask_other_key(
        &self,
        wall: &broca_session_loop::account_move::Wall<'_>,
        question: &broca_session_store::record::RoutingAdmission,
    ) -> broca_session_loop::account_move::KeyRoute {
        self.key_search_admission(wall, question).await
    }

    async fn prepare_other_key(
        &self,
        wall: &broca_session_loop::account_move::Wall<'_>,
        grant: &broca_session_store::record::KeySearchGrant,
    ) -> broca_session_loop::account_move::Answer<Box<dyn broca_core::provider::Provider>> {
        self.key_search_prepare(wall, grant).await
    }

    async fn give_back_other_key(&self, admission: &str) -> bool {
        self.key_search_release(admission).await
    }

    async fn report_other_key_started(&self, admission: &str, run_id: &str) -> bool {
        self.key_search_started(admission, run_id).await
    }

    async fn end_replaced_key(&self, replaced: &broca_session_store::record::AuthReplaced) -> bool {
        self.key_search_finished(replaced).await
    }

    fn model_changes(
        &self,
    ) -> Option<
        &dyn broca_session_loop::model_change::Service<Box<dyn broca_core::provider::Provider>>,
    > {
        (self.executor.routing.is_some() && self.executor.vault.is_some()).then_some(self as _)
    }

    fn model_budget(&self) -> Option<Arc<broca_session_loop::spend_limit::RunBudget>> {
        self.spend_budget.clone()
    }

    fn paid_key_enabled(&self) -> bool {
        continues_on_another_paid_key()
    }

    fn initial_auth(&self) -> Option<Option<&broca_protocol::AuthRequest>> {
        self.initiating_auth
    }

    async fn report_prepaid(&self, id: &str, wall: &broca_session_loop::account_move::Wall<'_>) {
        if let Some(routing) = &self.executor.routing {
            routing
                .for_session(
                    &self.executor.plane,
                    &self.req.session,
                    self.req.scope.as_ref(),
                )
                .report_prepaid_wall(id, wall)
                .await;
        }
    }

    async fn ask_paid(
        &self,
        wall: &broca_session_loop::account_move::Wall<'_>,
        question: Question,
    ) -> broca_session_loop::account_move::Answer<Box<dyn broca_core::provider::Provider>> {
        if question.refuse_at_limit && !broca_session_loop::spend_refuse::ends_at_spend_limit() {
            return broca_session_loop::account_move::Answer::Ignored;
        }
        self.prepare_offer(wall, Some(question)).await
    }

    async fn ask(
        &self,
        wall: &broca_session_loop::account_move::Wall<'_>,
    ) -> broca_session_loop::account_move::Answer<Box<dyn broca_core::provider::Provider>> {
        self.prepare_offer(wall, None).await
    }

    fn adopted(&self, selection: &broca_core::AuthSelection) {
        let mut prepared = self.prepared.lock().unwrap();
        if let Some(position) = prepared
            .iter()
            .position(|moved| moved.selection == *selection)
        {
            let moved = prepared.swap_remove(position);
            if let Some(sent) = &self.sent {
                sent.lock()
                    .unwrap()
                    .prepared(Some(selection), moved.record_version);
            }
            *self.adopted.lock().unwrap() = Some(moved);
        }
        prepared.clear();
    }

    fn recheck_sign_in(&self) -> bool {
        self.recheck_sign_in
    }

    fn lowered_output_on_resume(&self) -> bool {
        self.lowered_output_on_resume
    }

    fn lowered_window_on_resume(&self) -> Option<u64> {
        self.lowered_window_on_resume
    }
    fn probe_only(&self) -> bool {
        self.probe_only
    }
    fn probe_goes_on(&self) -> bool {
        self.probe_goes_on
    }
    fn clock(&self) -> Option<&broca_core::Clock> {
        self.clock
    }
    fn spend_budget(&self) -> Option<&broca_session_loop::spend_limit::RunBudget> {
        self.spend_budget.as_deref()
    }

    fn return_budget(&self) -> Option<Arc<broca_session_loop::spend_limit::RunBudget>> {
        self.spend_budget.clone()
    }
    fn before_attempt(
        &self,
        sending: &broca_session_loop::account_move::Sending<'_>,
    ) -> Option<Arc<dyn broca_core::provider::BeforeAttempt>> {
        broca_module_serve::frozen_tier::before_attempt(sending)
    }
    fn spend_at_admission(&self) -> Option<&broca_session_store::record::SpendLimitPause> {
        self.spend_at_admission.as_deref()
    }
    fn spend_declined_at_admission(&self) -> Option<&broca_protocol::SpendDeclined> {
        self.spend_declined_at_admission.as_ref()
    }
    fn refused_admission(&self) -> Option<&broca_session_store::record::RoutingAdmission> {
        self.routing_admission.as_deref()
    }
    fn recheck_spend_limit(&self) -> bool {
        self.recheck_spend_limit
    }

    async fn missing_login(&self, selection: &broca_core::AuthSelection) -> Option<String> {
        let vault = self.executor.vault.as_ref()?;
        let id = selection.resolved_credential_id.as_deref().or_else(|| {
            selection
                .auth_method
                .as_ref()
                .map(|_| selection.credential_id.as_str())
        })?;
        vault_login_is_missing(vault, id)
            .await
            .then(|| id.to_owned())
    }
}
