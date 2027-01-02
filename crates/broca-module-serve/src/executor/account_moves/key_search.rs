use super::*;
use broca_module_serve::account_routing::{
    self, AccountForOutcome, AccountForRequest, AccountHoldCap, Candidates, OtherKeyAnswer,
};
use broca_session_loop::account_move::{Answer, KeyRoute, Wall};
use broca_session_loop::key_search::Round;
use broca_session_loop::run::LoopError;
use broca_session_store::record::{AuthReplaced, KeySearchGrant, KeySearchLimit, RoutingAdmission};
use cortexkit_role_routing::account_continue::ContinueOffer;

pub(in crate::executor) async fn keeps_key_search_selection(writer: &ActorWriter) -> bool {
    if !broca_session_loop::key_search::searches_another_key_at_a_limit() {
        return false;
    }
    let Some(run) = &writer.operations().run else {
        return false;
    };
    if run.key_search().is_some() {
        return true;
    }
    run.refrozen_auth.is_some()
        && writer.key_search_rows(&run.run_id).await.is_ok_and(|rows| {
            rows.iter().any(|(_, row)| matches!(row, broca_session_store::record::Record::AuthRefrozen(row) if row.replaces.is_some()))
        })
}

impl AccountMoves<'_> {
    fn key_search_routing(&self) -> Option<std::borrow::Cow<'_, account_routing::RoutingClient>> {
        Some(self.executor.routing.as_ref()?.for_session(
            &self.executor.plane,
            &self.req.session,
            self.req.scope.as_ref(),
        ))
    }

    pub(super) fn key_search_capability(&self, selection: &broca_core::AuthSelection) -> bool {
        self.executor
            .routing
            .as_ref()
            .is_some_and(|routing| routing.serves_other_key())
            && self.metered_key(selection)
    }

    pub(super) fn metered_key(&self, selection: &broca_core::AuthSelection) -> bool {
        // A decision that forbids extra cost never supplies a metered key (AI Model Routing §5.7).
        selection.auth_method.as_deref() == Some("apikey")
            && self.executor.vault.as_ref().is_some_and(|vault| {
                vault.listing.charge_basis(&selection.credential_id)
                    == Some(broca_core::ChargeBasis::MeteredApi)
            })
    }

    pub(super) async fn key_search_question(
        &self,
        wall: &Wall<'_>,
        round: &Round<'_>,
        limited: &[KeySearchLimit],
    ) -> Result<RoutingAdmission, LoopError> {
        let Some(decision) = wall.selection.account_decision.as_ref() else {
            return Err(LoopError::Unsupported(
                "the present key has no routing decision",
            ));
        };
        let (Some(conversation), Some(source), Some(current)) = (
            decision.conversation_key.as_deref(),
            decision.conversation_key_source.as_ref(),
            decision.admission_id.as_deref(),
        ) else {
            return Err(LoopError::Unsupported(
                "the present key has no routed admission or conversation",
            ));
        };
        let Some(vault) = self.executor.vault.as_ref() else {
            return Err(LoopError::Unsupported(
                "searching for another key needs a vault listing",
            ));
        };
        let listing = latest_listing(Arc::clone(vault))
            .await
            .ok_or(LoopError::Unsupported("the vault listing is unavailable"))?;
        let provider = wall.run_config.model.provider_module_id.as_str();
        let catalog = broca_catalog::catalog().ok().filter(|list| {
            wall.run_config.trust_id.is_none()
                || wall.run_config.trust_id.as_deref() == list.trust_id()
        });
        let mut candidates = Candidates::api_keys(&listing, provider, &|id| {
            catalog
                .as_ref()
                .is_some_and(|list| list.serves_provider(id))
        });
        candidates.accounts.retain(|candidate| {
            listing.credentials.iter().any(|row| {
                row.id == candidate.credential_id
                    && row.vault_charge_basis() == Some(broca_core::ChargeBasis::MeteredApi)
            })
        });
        let id = round.admission_id();
        // Standard is implicit on a route that doesn't advertise tier selection.
        let tier = broca_protocol::frozen_applied_service_tier(wall.render_config)
            .filter(|tier| *tier != "standard");
        account_routing::other_key_question(
            &AccountForRequest {
                account_route: self.req.account_route.as_ref(),
                decision_id: self.req.route_decision_id.as_deref(),
                service_tier: tier,
                pool: None,
                credential_id: None,
                provider,
                model: &wall.run_config.model.model_id,
                conversation_key: conversation,
                admission_id: &id,
                initial_input_bytes: 0,
                candidates: &candidates,
                hold_cap: AccountHoldCap::default(),
                head_turn: false,
                warm_credential: None,
            },
            current,
            limited,
            source,
        )
        .map_err(|error| LoopError::Parts(error.to_string()))
    }

    pub(super) async fn key_search_admission(
        &self,
        wall: &Wall<'_>,
        question: &RoutingAdmission,
    ) -> KeyRoute {
        let Some(routing) = self.key_search_routing() else {
            return KeyRoute::Waiting;
        };
        let question_fields = match question.validated_key_search() {
            Ok(question) => question.params,
            Err(_) => return KeyRoute::End(search_error("invalid_request")),
        };
        match routing.ask_for_other_key(question).await {
            OtherKeyAnswer::Chosen(answer) => {
                let AccountForOutcome::Chosen {
                    account_id,
                    credential_id,
                    decision_id,
                    budget_hold,
                    paid_credits,
                    ..
                } = *answer
                else {
                    return KeyRoute::Waiting;
                };
                let Some(previous) = &wall.selection.account_decision else {
                    return KeyRoute::End(search_error("account_not_authorized"));
                };
                let decision = account_routing::routed_decision(
                    &broca_core::AccountDecision {
                        admission_id: Some(question_fields.admission_id.clone()),
                        decision_id: decision_id.or_else(|| previous.decision_id.clone()),
                        paid_credits: paid_credits.then_some(broca_records::PaidCredits),
                        ..previous.clone()
                    },
                    &account_id,
                    &credential_id,
                );
                let selection = serde_json::json!({
                    "credential_id": credential_id, "resolved_credential_id": credential_id,
                    "account_ref": account_id, "account_decision": decision, "auth_method": "apikey",
                });
                let (hold_id, issuer) =
                    budget_hold.map_or((None, None), |hold| (Some(hold.hold_id), hold.owner));
                KeyRoute::Grant(Box::new(KeySearchGrant {
                    auth_selection: selection.into(),
                    admission_id: question_fields.admission_id,
                    hold_id,
                    issuer,
                }))
            }
            OtherKeyAnswer::NoOtherKey { keys_exhausted } => {
                KeyRoute::NoOtherKey { keys_exhausted }
            }
            OtherKeyAnswer::WiderLimit(limit) => KeyRoute::Limit(limit),
            OtherKeyAnswer::Waiting => KeyRoute::Waiting,
            OtherKeyAnswer::Refused(answer) => {
                let code = match answer.as_ref() {
                    AccountForOutcome::Refused(refused) => &refused.routing_code,
                    _ => "account_unservable",
                };
                KeyRoute::End(search_error(code))
            }
        }
    }

    pub(super) async fn key_search_prepare(
        &self,
        wall: &Wall<'_>,
        grant: &KeySearchGrant,
    ) -> Answer<Box<dyn broca_core::provider::Provider>> {
        if let Some(error) = self.payer.fence().and_then(|fence| fence.check().err()) {
            return Answer::End(Box::new(error.provider_error()));
        }
        let selection = grant.auth_selection.parse();
        let (Some(key), Some(account)) = (
            selection["credential_id"].as_str(),
            selection["account_ref"].as_str(),
        ) else {
            return Answer::End(search_error("account_not_authorized"));
        };
        let mut offer = ContinueOffer::new(
            key,
            account,
            selection["account_decision"]["decision_id"]
                .as_str()
                .unwrap_or_default(),
            u64::MAX,
        );
        offer.paid_credits = selection["account_decision"]["paid_credits"] == true;
        self.prepare_chosen(wall, true, offer, Some(&grant.admission_id))
            .await
    }

    pub(super) async fn key_search_release(&self, admission: &str) -> bool {
        let Some(routing) = self.key_search_routing() else {
            return false;
        };
        tokio::time::timeout(
            account_routing::OBSERVE_BUDGET,
            routing.withdraw_ended_admission(admission),
        )
        .await
        .unwrap_or(false)
    }

    pub(super) async fn key_search_started(&self, admission: &str, run_id: &str) -> bool {
        let Some(routing) = self.key_search_routing() else {
            return false;
        };
        routing
            .confirm_key_search_observation(&account_routing::admission_started_body(
                &format!("{admission}:key-search-started"),
                admission,
                run_id,
            ))
            .await
    }

    pub(super) async fn key_search_finished(&self, replaced: &AuthReplaced) -> bool {
        if !replaced.used {
            return self.key_search_release(&replaced.admission_id).await;
        }
        let Some(routing) = self.key_search_routing() else {
            return false;
        };
        let admission = &replaced.admission_id;
        routing
            .confirm_key_search_observation(&account_routing::run_finished_body(
                &format!("{admission}:key-search-replaced"),
                admission,
                &self.req.run_id.0,
                broca_protocol::RunFinishReason::Completed,
                None,
            ))
            .await
    }
}

fn search_error(code: &str) -> Box<broca_protocol::ProviderError> {
    let mut error = broca_session_loop::spend_limit::CheckWait::unavailable();
    error.class = broca_protocol::ErrorClass::Permanent;
    error.provider_code = Some(code.to_owned());
    error.message = "Routing refused the search for another paid key.".into();
    Box::new(error)
}
