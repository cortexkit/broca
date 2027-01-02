// Fork calls use no run loop: they read a frozen provider, make one step, and never dispatch tools.
impl LiveLoopExecutor {
    async fn call_fork(
        &self,
        job: broca_module::executor::ForkCallJob,
    ) -> broca_module::executor::ForkCallOutcome {
        use broca_core::provider::BeforeAttempt;
        use broca_module::executor::{ForkCallOutcome, ForkCallRefusal};
        use broca_module_serve::account_routing::{AccountForOutcome, ADMISSION_BUDGET};
        let list = self
            .catalog_trust
            .as_ref()
            .map(|reader| reader.fork_check(job.base.config.trust_id.as_deref()));
        if let Some(list) = &list {
            if let Err(error) = list.check().await {
                return ForkCallOutcome::Refused(fork_list_refusal(error));
            }
        }
        let routing = self
            .routing
            .as_ref()
            .filter(|_| fork_is_routed(&job.base.config));
        let mut admitted_account = None;
        let mut paid_credits = None;
        if let Some(routing) = routing {
            let selection = job
                .base
                .config
                .auth_selection
                .as_ref()
                .expect("routed selection");
            let account = selection
                .account_ref
                .as_deref()
                .unwrap_or(&selection.credential_id);
            // A router declaring `account_fork_of` places the fork on the head admission's own
            // account, and on the account the head moved to if it moved. One that doesn't is
            // asked for the frozen account by name, which it may not honour.
            let admission = routing.for_fork(&self.plane, &job.head, job.head_scope.as_ref());
            let fork_of = admission
                .capability(cortexkit_role_routing::capabilities::ACCOUNT_FORK_OF)
                .await
                == broca_module_serve::routing_capabilities::CapabilitySupport::Declared;
            let outcome = admission
                .account_for_pinned(
                    fork_account_params(&job, fork_of),
                    tokio::time::Instant::now() + ADMISSION_BUDGET,
                )
                .await;
            drop(admission);
            let refusal = match outcome {
                AccountForOutcome::Chosen {
                    account_id,
                    credential_id,
                    service_tier_chosen,
                    paid_credits: marked,
                    ..
                } => {
                    let matches = account_id == account
                        || (selection.account_ref.is_some()
                            && broca_records::account_identity::selection_uses_oauth(selection)
                            && broca_records::account_identity::same_account(&account_id, account));
                    let mismatch = if !matches {
                        Some("account")
                    } else if credential_id != selection.credential_id {
                        Some("credential")
                    } else if service_tier_chosen.as_deref().unwrap_or("standard")
                        != fork_service_tier(&job.base.config).unwrap_or("standard")
                    {
                        Some("service_tier")
                    } else {
                        None
                    };
                    admitted_account = Some((account_id, credential_id));
                    paid_credits =
                        (mismatch.is_none() && marked).then_some(broca_records::PaidCredits);
                    mismatch.map(|mismatch| ForkCallRefusal::AccountHeld {
                        routing_code: None,
                        mismatch: Some(mismatch.into()),
                        retry_after_s: None,
                    })
                }
                AccountForOutcome::Refused(refusal) => {
                    Some(if refusal.class == ErrorClass::Transient {
                        ForkCallRefusal::AccountHeld {
                            routing_code: Some(refusal.routing_code),
                            mismatch: None,
                            retry_after_s: refusal.retry_after_s,
                        }
                    } else {
                        ForkCallRefusal::AccountBlocked {
                            routing_code: refusal.routing_code,
                        }
                    })
                }
                AccountForOutcome::AuthRequired { .. } => Some(ForkCallRefusal::AccountBlocked {
                    routing_code: "auth_required".into(),
                }),
                AccountForOutcome::SelectionDisabled { .. } => {
                    Some(ForkCallRefusal::AccountBlocked {
                        routing_code: "account_selection_disabled".into(),
                    })
                }
                AccountForOutcome::TierRefused(refusal) => Some(ForkCallRefusal::AccountBlocked {
                    routing_code: refusal.code().into(),
                }),
                AccountForOutcome::CatalogWithdrawn => Some(ForkCallRefusal::CatalogWithdrawn(
                    broca_core::run::CatalogWithdrawn { cause: None },
                )),
                AccountForOutcome::ScopeEnded { .. } => {
                    // The routing route never opened, so routing admitted nothing to release.
                    Some(ForkCallRefusal::AccountHeld {
                        routing_code: None,
                        mismatch: None,
                        retry_after_s: None,
                    })
                }
                AccountForOutcome::Unreachable(_) | AccountForOutcome::NoDecisionWithinBudget => {
                    // Routing may have committed the admission before the reply was lost.
                    // The manager keeps it owed so it can release by admission id on reopen.
                    self.note_fork_release(
                        &job.admission_id,
                        Err("routing's admission decision is unknown".into()),
                    );
                    Some(ForkCallRefusal::AccountHeld {
                        routing_code: None,
                        mismatch: None,
                        retry_after_s: None,
                    })
                }
            };
            if let Some(refusal) = refusal {
                if let Some((account, credential)) = &admitted_account {
                    let released = routing
                        .finish_fork(&job.admission_id, &job.run_id, Some((account, credential)))
                        .await;
                    self.note_fork_release(&job.admission_id, released);
                }
                return ForkCallOutcome::Refused(refusal);
            }
        }

        // Keep all post-admission failures inside this boundary so even a render or vault
        // failure releases the fork's admission before returning to its manager.
        let mut retired = None;
        let outcome = self
            .send_fork(
                &job,
                list,
                &mut retired,
                admitted_account.is_some(),
                paid_credits,
            )
            .await;
        if let (Some(routing), Some((account, credential))) = (routing, &admitted_account) {
            // A provider's statement that the admitted model is retired is reported under the
            // fork's own admission, before that admission is released.
            let config = &job.base.config;
            if let Some(body) = retired.and_then(|attempt| {
                broca_module_serve::account_routing::fork_model_retired_body(
                    &job.admission_id,
                    &config.model,
                    config.account_route.as_ref(),
                    &attempt,
                )
            }) {
                routing.observe(body).await;
            }
            let released = routing
                .finish_fork(&job.admission_id, &job.run_id, Some((account, credential)))
                .await;
            self.note_fork_release(&job.admission_id, released);
        }
        outcome
    }

    /// Keeps a possibly granted admission owed until routing confirms its release.
    fn note_fork_release(&self, admission_id: &str, released: Result<(), String>) {
        if let Err(error) = released {
            tracing::warn!(target: "fork", admission_id, %error,
                "could not confirm a fork admission's release; release is retried when the fork next opens");
            self.unreleased_forks
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert(admission_id.to_owned());
        }
    }

    async fn release_fork(
        &self,
        job: broca_module::executor::ForkReleaseJob,
    ) -> Result<(), String> {
        if !fork_is_routed(&job.config) {
            return Ok(());
        }
        let routing = self
            .routing
            .as_ref()
            .ok_or_else(|| "routing is unavailable for the fork admission release".to_string())?;
        // Recovery knows the requested pin, not an unrecorded choice routing may have made.
        routing
            .finish_fork(&job.admission_id, &job.run_id, None)
            .await
    }

    /// Sends the fork's step. `retired` receives the first attempt the provider refused as a
    /// retired model, if any.
    async fn send_fork(
        &self,
        job: &broca_module::executor::ForkCallJob,
        list: Option<Arc<broca_module_serve::catalog_trust::ForkListCheck>>,
        retired: &mut Option<Box<broca_protocol::ModelAttempt>>,
        routed_admission: bool,
        paid_credits: Option<broca_records::PaidCredits>,
    ) -> broca_module::executor::ForkCallOutcome {
        use broca_module::executor::{ForkCallOutcome, ForkCallRefusal};
        let config = &job.base.config;
        let provider_id = config.model.provider_module_id.as_str();
        let mut frozen: broca_provider::wire::FrozenRenderConfig =
            match serde_json::from_value(config.frozen_render_config.clone()) {
                Ok(frozen) => frozen,
                Err(error) => {
                    return ForkCallOutcome::Refused(ForkCallRefusal::Unsupported(format!(
                        "unreadable frozen provider config: {error}"
                    )))
                }
            };
        if let Err(error) =
            broca_module_serve::frozen_tier::check_run(config, job.base.route.is_some())
        {
            return ForkCallOutcome::Refused(ForkCallRefusal::Unsupported(error));
        }
        if provider_id == "opencode-go" {
            frozen.opencode_go_session_id = Some(
                broca_module_serve::opencode_go_identity::for_session(&job.head),
            );
        }
        let selection = config.auth_selection.as_ref();
        let resolution = match self.auth_for_extra_request(config, None).await {
            Ok(resolution) => resolution,
            Err(error) => {
                return ForkCallOutcome::ModelFailed {
                    usage: Default::default(),
                    error: error.to_string(),
                }
            }
        };
        if let Some(pause) = resolution.pause {
            return ForkCallOutcome::ModelFailed {
                usage: Default::default(),
                error: pause.message,
            };
        }
        let client = self.provider_client.clone();
        let client = match &list {
            Some(check) => client.with_send_check(check.clone()),
            None => client,
        };
        let provider = match broca_catalog::live::provider_for_recorded_config_with_quota_observer(
            provider_id,
            &config.model.model_id,
            frozen,
            &resolution.mode,
            &resolution.credential_hosts,
            resolution.method,
            selection.and_then(|selection| selection.account_ref.as_deref()),
            resolution.account_id.as_deref(),
            client,
            &self.clock,
            broca_module_serve::usage_observe::observer(
                provider_id,
                resolution.method.map(|method| method.as_token()),
                selection,
            ),
        ) {
            Ok(provider) => provider,
            Err(error) => return ForkCallOutcome::Refused(ForkCallRefusal::Unsupported(error)),
        };
        provider.set_step_route(if job.base.route.is_some() {
            broca_core::refusal_fallback::StepRoute::Fallback
        } else {
            broca_core::refusal_fallback::StepRoute::Source
        });
        if let Some(media) = &job.media {
            media.install(provider.as_ref());
        }
        let rendered = match provider.try_render_request(&job.base.opts) {
            Ok(bytes) => bytes,
            Err(error) => {
                return ForkCallOutcome::Refused(ForkCallRefusal::BaseUnavailable(error.message))
            }
        };
        if broca_core::render::request_digest_hex(&rendered) != job.base.request_body_sha256 {
            return ForkCallOutcome::Refused(ForkCallRefusal::BaseUnavailable(
                "the frozen base no longer renders to its recorded digest".into(),
            ));
        }
        let credits = broca_session_loop::paid_extras::enabled() && paid_credits.is_some();
        // Local auth resolution can carry the head's saved decision. It can identify the
        // credential for the fork but says nothing about whether this question pays extra.
        let mut own_selection = resolution.selection;
        if !credits && broca_session_loop::paid_extras::enabled() {
            if let Some(choice) = own_selection
                .as_mut()
                .and_then(|selection| selection.account_decision.as_mut())
            {
                choice.paid_credits = None;
            }
        }
        let reservation = match (&self.spend_budget, &own_selection) {
            (Some(owner), Some(selection))
                if credits || (!routed_admission && owner.needs_check(selection)) =>
            {
                let Some(id) = selection.resolved_credential_id.as_deref() else {
                    return ForkCallOutcome::Refused(ForkCallRefusal::BaseUnavailable(
                        "no resolved account for this side question".into(),
                    ));
                };
                let input_tokens = match provider.spend_input_tokens(&job.request) {
                    Ok(tokens) => tokens,
                    Err(error) => {
                        return ForkCallOutcome::Refused(ForkCallRefusal::BaseUnavailable(
                            error.message,
                        ))
                    }
                };
                let credit_sign_in =
                    credits.then_some((selection.auth_method.as_deref(), self.clock.now_ms()));
                let estimate = fork_spend_estimate(
                    owner.as_ref(),
                    provider.as_ref(),
                    job,
                    input_tokens,
                    credit_sign_in,
                );
                match extra_spend::reserve(
                    owner,
                    &job.head,
                    job.head_scope.as_ref(),
                    job.run_id.clone(),
                    id,
                    (estimate, credits),
                    false,
                )
                .await
                {
                    Ok(reservation) => Some(reservation),
                    Err(extra_spend::Blocked::Limit) => {
                        return ForkCallOutcome::Refused(ForkCallRefusal::AccountHeld {
                            routing_code: Some(
                                broca_protocol::spend_budget::SPEND_LIMIT_REACHED.into(),
                            ),
                            mismatch: None,
                            retry_after_s: None,
                        })
                    }
                    Err(extra_spend::Blocked::Unavailable) => None,
                    Err(extra_spend::Blocked::Check(error)) => {
                        return ForkCallOutcome::Refused(ForkCallRefusal::SpendCheckUnavailable(
                            error,
                        ));
                    }
                }
            }
            (Some(_), None) if credits => {
                return ForkCallOutcome::Refused(ForkCallRefusal::BaseUnavailable(
                    "no resolved account for this side question".into(),
                ))
            }
            _ => None,
        };
        if let Some(reservation) = reservation {
            if job.reservation.set(reservation).is_err() {
                return ForkCallOutcome::Refused(ForkCallRefusal::BaseUnavailable(
                    "the side question already has a spending reservation".into(),
                ));
            }
        }
        fork_step_noting(
            provider.as_ref(),
            job,
            list.as_deref(),
            retired,
            paid_credits,
        )
        .await
    }
}

fn fork_spend_estimate(
    owner: &dyn broca_session_loop::spend_limit::BudgetOwner,
    provider: &dyn broca_core::Provider,
    job: &broca_module::executor::ForkCallJob,
    input: u64,
    credit_sign_in: Option<(Option<&str>, u64)>,
) -> Option<u64> {
    let config = &job.base.config;
    let catalog_provider = config.billed_provider();
    let (model, render) = match &job.base.route {
        Some(route) => (
            &route.model.model_id,
            config
                .frozen_render_config
                .get("refusal_fallback")?
                .get("frozen")?,
        ),
        None => (&config.model.model_id, &config.frozen_render_config),
    };
    let output = broca_session_loop::spend_limit::output_estimate(provider, &job.request);
    let usage = broca_protocol::Usage {
        input_tokens: Some(input),
        output_tokens: Some(output),
        ..Default::default()
    };
    if let Some((auth_method, at_ms)) = credit_sign_in {
        let request = broca_session_loop::paid_extras::CreditRequest::new(
            catalog_provider,
            model,
            auth_method,
            render,
            at_ms,
            usage,
        );
        return owner.credit_price(request.unseen(render, None));
    }
    let rates = if broca_session_loop::spend_limit::accelerated_tier(render).is_some() {
        owner.accelerated_rates(catalog_provider, model, render, input)?
    } else {
        owner.rates(catalog_provider, model)?
    };
    // A partial price isn't an estimate of the whole call. Check the same context band that the
    // estimator uses so a missing input or output rate is treated as unknown, not as free.
    let band = rates
        .tiers
        .iter()
        .rev()
        .find(|tier| input >= tier.min_context);
    let known = |rate: Option<f64>| rate.is_some_and(|rate| rate.is_finite() && rate >= 0.0);
    if (input > 0 && !known(band.map_or(rates.input, |tier| tier.input)))
        || (output > 0 && !known(band.map_or(rates.output, |tier| tier.output)))
    {
        return None;
    }
    let estimate = broca_session_loop::spend_limit::estimate(&rates, usage);
    // Unknown rates were handled above. A genuine zero needs no reservation, but a paid
    // cache write or separately priced reasoning must not become a zero-cost lookup.
    let other_charges = [
        band.map_or(rates.cache_read, |tier| tier.cache_read),
        band.map_or(rates.cache_write, |tier| tier.cache_write),
        rates.reasoning,
        rates.input_audio,
        rates.output_audio,
    ];
    (estimate > 0 || !other_charges.into_iter().flatten().any(|rate| rate != 0.0))
        .then_some(estimate)
}

fn fork_list_refusal(
    error: broca_protocol::error::ProviderError,
) -> broca_module::executor::ForkCallRefusal {
    use broca_module::executor::ForkCallRefusal;
    use cortexkit_role_llm_runner::errors::provider_codes::CATALOG_WITHDRAWN;
    if error.provider_code.as_deref() == Some(CATALOG_WITHDRAWN) {
        ForkCallRefusal::CatalogWithdrawn(broca_core::run::CatalogWithdrawn { cause: error.cause })
    } else {
        ForkCallRefusal::Transient(error.message)
    }
}

fn fork_is_routed(config: &broca_records::record::RunConfig) -> bool {
    config
        .auth_selection
        .as_ref()
        .and_then(|selection| selection.account_decision.as_ref())
        .is_some_and(|decision| decision.path == broca_records::record::ACCOUNT_DECISION_ROUTED)
}

fn fork_service_tier(config: &broca_records::record::RunConfig) -> Option<&str> {
    // A head that asked for no level still records that it was sent at Standard. Its fork asks for
    // no level either, so that routing sees the head's own request again.
    if broca_protocol::frozen_applied_service_tier(&config.frozen_render_config).is_some() {
        return frozen_abstract_routing_tier(config);
    }
    // Older runs recorded flex, default or priority directly; preserve their routing spelling.
    config
        .service_tier
        .map(|tier| tier.as_str())
        .or_else(|| frozen_abstract_routing_tier(config))
}

/// The fork's `route.account_for` admission. With `fork_of` (the router declares
/// `account_fork_of`) and the head's admission id recorded, it names that admission instead of
/// an account, so routing gives the fork the head's exact account and never another; the
/// contract refuses `requested_account` beside it.
fn fork_account_params(
    job: &broca_module::executor::ForkCallJob,
    fork_of: bool,
) -> serde_json::Value {
    use broca_module_serve::account_routing::{
        account_for_params, AccountForRequest, AccountHoldCap, Candidates,
    };
    let config = &job.base.config;
    let selection = config.auth_selection.as_ref().expect("routed selection");
    // No live credential listing or settings may change the head's frozen admission inputs.
    // This config format stores no pool or candidate-view snapshot.
    let candidates = Candidates {
        view_digest: String::new(),
        accounts: Vec::new(),
    };
    let mut params = account_for_params(&AccountForRequest {
        account_route: config.account_route.as_ref(),
        decision_id: None,
        service_tier: fork_service_tier(config),
        pool: None,
        credential_id: None,
        provider: &config.model.provider_module_id,
        model: &config.model.model_id,
        conversation_key: job.conversation_key.as_deref().unwrap_or_default(),
        admission_id: &job.admission_id,
        initial_input_bytes: 0,
        candidates: &candidates,
        hold_cap: AccountHoldCap {
            max_s: 0,
            evidence_unknown: false,
        },
        // A fork's question isn't the head's turn: the head's run is the turn.
        head_turn: false,
        warm_credential: None,
    });
    params.as_object_mut().unwrap().remove("candidates");
    let head_admission = selection
        .account_decision
        .as_ref()
        .and_then(|decision| decision.admission_id.as_deref())
        .filter(|_| fork_of);
    match head_admission {
        Some(admission_id) => {
            params["fork_of"] = serde_json::json!({ "admission_id": admission_id });
        }
        None => {
            params["requested_account"] = serde_json::json!({
                "account_id":selection.account_ref.as_deref().unwrap_or(&selection.credential_id),
                "credential_id":selection.credential_id,
            });
        }
    }
    params
}

#[cfg(test)]
async fn fork_step(
    provider: &dyn broca_core::Provider,
    job: &broca_module::executor::ForkCallJob,
) -> broca_module::executor::ForkCallOutcome {
    fork_step_noting(provider, job, None, &mut None, None).await
}

/// A provider credit statement survives only if every counted send reported the same value.
#[derive(Clone, Copy, Default)]
struct ForkCreditStatements {
    has_usage: bool,
    statement: Option<bool>,
}

impl ForkCreditStatements {
    fn add(&mut self, statement: Option<bool>) {
        if !self.has_usage {
            self.statement = statement;
        } else if self.statement != statement {
            self.statement = None;
        }
        self.has_usage = true;
    }

    fn including(
        mut self,
        usage: Option<broca_protocol::Usage>,
        statement: Option<bool>,
    ) -> Option<bool> {
        if usage.is_some_and(|usage| usage != broca_protocol::Usage::default()) {
            self.add(statement);
        }
        self.statement
    }
}

/// Runs the fork's one step. `retired` receives the first of its attempts that carries a
/// provider's retired-model statement; the outcome is the same either way.
async fn fork_step_noting(
    provider: &dyn broca_core::Provider,
    job: &broca_module::executor::ForkCallJob,
    list: Option<&broca_module_serve::catalog_trust::ForkListCheck>,
    retired: &mut Option<Box<broca_protocol::ModelAttempt>>,
    paid_credits: Option<broca_records::PaidCredits>,
) -> broca_module::executor::ForkCallOutcome {
    use broca_module::executor::ForkCallOutcome;
    use broca_protocol::{AttemptOutcome, FinishReason, NormalizedEvent, ProviderControl};
    use cortexkit_role_llm_runner::usage::RunUsage;
    if let Some(reservation) = job.reservation.get() {
        reservation.mark_model_sent();
    }
    let mut events = provider.step(job.base.step_id, &job.request).await;
    let mut message = None;
    let mut usage = RunUsage::default();
    let mut step_usage = None;
    let mut sent = false;
    let mut stopped_usage: Option<broca_protocol::Usage> = None;
    let mut stopped_tier = None;
    let mut step_tier: Option<String> = None;
    let mut raw_finish: Option<String> = None;
    let mut streamed = StreamedText::default();
    let mut stopped_statements = ForkCreditStatements::default();
    let mut completion_statement = None;
    let mut step_statement = None;
    let report_usage = |value: &broca_protocol::Usage,
                        service_tier_used: Option<&String>,
                        finish_reason: Option<FinishReason>,
                        provider_paid_credits: Option<bool>| {
        if let Some(report) = &job.on_step {
            report(broca_module::executor::ForkStepSpend {
                usage: *value,
                service_tier_used: service_tier_used.cloned(),
                finish_reason,
                paid_credits,
                provider_paid_credits,
            });
        }
        let model = job
            .base
            .route
            .as_ref()
            .map(|route| &route.model)
            .unwrap_or(&job.base.config.model);
        let mut usage = RunUsage::default();
        usage.record_step(
            &model.provider_module_id,
            &model.model_id,
            job.base.config.variant.as_deref(),
            broca_core::step_usage::reported_step_usage(value),
        );
        if let Some(report) = &job.on_usage {
            report(usage.clone());
        }
        usage
    };
    // What the whole question cost: attempts whose stream was cut, and the step's own usage.
    let spent = |stopped: &Option<broca_protocol::Usage>, step: Option<broca_protocol::Usage>| {
        stopped.unwrap_or_default() + step.unwrap_or_default()
    };
    while let Some(event) = events.recv().await {
        match event {
            NormalizedEvent::Display(display) => streamed.observe(&display),
            NormalizedEvent::Control(ProviderControl::AssistantMessage { message: reply }) => {
                message = Some(reply)
            }
            NormalizedEvent::Control(ProviderControl::StepFinished {
                usage: value,
                finish_reason,
                service_tier_used,
                raw_finish_reason,
                ..
            }) => {
                step_statement = completion_statement;
                usage = report_usage(
                    &spent(&stopped_usage, Some(value)),
                    service_tier_used.as_ref(),
                    Some(finish_reason),
                    stopped_statements.including(Some(value), step_statement),
                );
                step_tier = service_tier_used;
                step_usage = Some(value);
                raw_finish = raw_finish_reason;
            }
            NormalizedEvent::Control(ProviderControl::Finished {
                usage: value,
                finish_reason,
                ..
            }) => {
                if step_usage
                    .as_ref()
                    .is_none_or(|usage| *usage == broca_protocol::Usage::default())
                {
                    usage = report_usage(
                        &spent(&stopped_usage, Some(value)),
                        step_tier.as_ref(),
                        Some(finish_reason),
                        stopped_statements.including(Some(value), completion_statement),
                    );
                }
                let Some(message) = message else {
                    break;
                };
                return fork_reply(
                    &message,
                    finish_reason,
                    raw_finish.as_deref(),
                    &streamed,
                    usage,
                );
            }
            NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }) => {
                sent |= attempt.sent_at_ms.is_some();
                let statement = attempt
                    .tier_observation
                    .as_ref()
                    .and_then(|tier| tier.provider_paid_credits);
                // The transport queues AttemptFinished before its StepFinished and Finished.
                // Both completion controls describe the same send, not two contributors.
                completion_statement = match attempt.outcome {
                    AttemptOutcome::Complete | AttemptOutcome::ToolArgsTrailingGarbage => statement,
                    _ => None,
                };
                if let Some(stopped) = &attempt.stopped_usage {
                    // A cut stream can have reported usage without a step finish, whether a retry
                    // follows it or not. Keep the provider's counts, not Broca's estimates.
                    let mut reported = stopped.usage;
                    for field in &stopped.estimated {
                        match field.as_str() {
                            "output_tokens" => reported.output_tokens = None,
                            "reasoning_tokens" => reported.reasoning_tokens = None,
                            _ => {}
                        }
                    }
                    if reported != broca_protocol::Usage::default() {
                        *stopped_usage.get_or_insert_default() += reported;
                        stopped_statements.add(statement);
                        stopped_tier = attempt
                            .tier_observation
                            .as_ref()
                            .and_then(|tier| tier.service_tier_used.clone());
                    }
                }
                if retired.is_none() && attempt.account_observation.model_retired.is_some() {
                    *retired = Some(Box::new(attempt));
                }
            }
            NormalizedEvent::Control(ProviderControl::Error { error, .. }) => {
                let refused = list.is_some_and(|list| list.refused(&error));
                if refused && !sent && step_usage.is_none() {
                    return ForkCallOutcome::Refused(fork_list_refusal(error));
                }
                if stopped_usage.is_some() {
                    usage = report_usage(
                        &spent(&stopped_usage, step_usage),
                        step_tier.as_ref().or(stopped_tier.as_ref()),
                        None,
                        stopped_statements.including(step_usage, step_statement),
                    );
                }
                if refused {
                    return ForkCallOutcome::ModelBlockedAfterSend {
                        usage,
                        error: error.message,
                    };
                }
                return ForkCallOutcome::ModelFailed {
                    usage,
                    error: error.message,
                };
            }
            _ => {}
        }
    }
    ForkCallOutcome::ModelFailed {
        usage,
        error: "provider stream ended without an assistant message and Finished control".into(),
    }
}

/// The assistant text of a fork's reply as it streamed, split at its first tool call.
///
/// Some wire formats assemble a reply's text into one block ahead of its tool calls: OpenAI
/// Chat streams `content` and `tool_calls` side by side, so text the model wrote after a call
/// lands in the same block as text before it. The stream's display events keep the order the
/// model wrote in, which is what "the text before the tool call" means.
#[derive(Default)]
struct StreamedText {
    /// Text streamed before the first tool call's input.
    before_tool: String,
    /// Every text the reply streamed, in order.
    all: String,
    tool_started: bool,
    /// Display frames were dropped, so the order above may be incomplete.
    gap: bool,
}

impl StreamedText {
    fn observe(&mut self, event: &broca_protocol::display::DisplayEvent) {
        use broca_protocol::display::DisplayEvent;
        match event {
            DisplayEvent::TextDelta {
                delta,
                tool_call_id: None,
                ..
            } => {
                self.all.push_str(delta);
                if !self.tool_started {
                    self.before_tool.push_str(delta);
                }
            }
            DisplayEvent::ToolInputDelta { .. } => self.tool_started = true,
            DisplayEvent::DisplayGap { .. } => self.gap = true,
            _ => {}
        }
    }
}

/// A fork's answer to a reply that ended with `finish_reason` (and the provider's own token
/// `raw_finish`), as llm-runner `fork_answer` finishes it.
fn fork_reply(
    message: &broca_protocol::content::AssistantMessage,
    finish_reason: broca_protocol::FinishReason,
    raw_finish: Option<&str>,
    streamed: &StreamedText,
    usage: cortexkit_role_llm_runner::usage::RunUsage,
) -> broca_module::executor::ForkCallOutcome {
    use broca_module::executor::ForkCallOutcome;
    use broca_protocol::content::ContentBlock;
    let text = |blocks: &mut dyn Iterator<Item = &ContentBlock>| {
        blocks
            .filter_map(|block| match block {
                ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => {
                    Some(text.as_str())
                }
                _ => None,
            })
            .collect::<String>()
    };
    let tool = message
        .content
        .iter()
        .any(|block| matches!(block, ContentBlock::ToolCall(_)));
    if tool {
        // The per-call gate refuses the call; the answer is what the model wrote before it.
        // The streamed order is used when the stream carried every text of the reply in order;
        // otherwise the assembled message's text ahead of its first call.
        let assembled_before = text(
            &mut message
                .content
                .iter()
                .take_while(|block| !matches!(block, ContentBlock::ToolCall(_))),
        );
        let ordered = !streamed.gap
            && streamed.tool_started
            && streamed.all == text(&mut message.content.iter());
        return ForkCallOutcome::Answered {
            answer: if ordered {
                streamed.before_tool.clone()
            } else {
                assembled_before
            },
            finish: "tool_call_refused".into(),
            usage,
        };
    }
    match fork_finish(finish_reason, raw_finish) {
        Some(finish) => ForkCallOutcome::Answered {
            answer: text(&mut message.content.iter()),
            finish: finish.into(),
            usage,
        },
        None => ForkCallOutcome::ModelFailed {
            usage,
            error: format!(
                "provider ended the fork step with {finish_reason:?} ({})",
                raw_finish.unwrap_or("no reason given")
            ),
        },
    }
}

/// The `finish` of a fork answer that holds no tool call, or `None` when the reply is a failed
/// model call (`model_error`).
fn fork_finish(
    finish_reason: broca_protocol::FinishReason,
    raw: Option<&str>,
) -> Option<&'static str> {
    use broca_protocol::FinishReason;
    match finish_reason {
        reason if reason.is_natural_end(raw) => Some("end_turn"),
        FinishReason::Length => Some("max_tokens"),
        _ => None,
    }
}
