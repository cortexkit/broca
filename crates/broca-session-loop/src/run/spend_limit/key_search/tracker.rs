use super::*;
use crate::spend_limit::{ModelDispatch, RecheckGuard, SpendCheckReply};
use broca_protocol::spend_budget::Verdict;
use broca_session_store::codec::{Raw, Value as _};
use broca_session_store::record::StepSpendTerms;
use serde_json::{json, Value};

pub(super) struct Services<'a, P> {
    pub accounts: &'a dyn AccountContinue<P>,
    pub budget: &'a RunBudget,
    pub wall: Wall<'a>,
    pub first: &'a StepSpendQuestion,
    pub estimate: Option<u64>,
    pub cancel: &'a tokio_util::sync::CancellationToken,
    pub deadline: tokio::time::Instant,
}

pub(super) struct Allowed {
    pub(super) hold: Option<String>,
    pub(super) issuer: Option<String>,
    pub(super) expires_at_ms: Option<u64>,
}

#[async_trait::async_trait]
impl<P: Send + Sync> key_search::Services for Services<'_, P> {
    type Allowed = Allowed;

    async fn question(
        &self,
        round: &Round<'_>,
        limited: &[KeySearchLimit],
    ) -> Result<RoutingAdmission, LoopError> {
        self.accounts
            .other_key_question(&self.wall, round, limited)
            .await
    }

    async fn route(&self, round: &Round<'_>, question: &RoutingAdmission) -> Routed {
        match self.accounts.ask_other_key(&self.wall, question).await {
            KeyRoute::Grant(grant) => {
                let mut terms = json!({
                    "kind":"model", "card":"never",
                    "request_id": round.request_id(grant.hold_id.as_deref()),
                });
                stamp(&mut terms, self.first.terms());
                if let Some(hold) = &grant.hold_id {
                    terms["hold_id"] = json!(hold);
                }
                if let Some(estimate) = self.estimate {
                    terms["est_cost_nanos"] = json!(estimate);
                }
                if let Ok(terms) = StepSpendTerms::read(Raw::Len(terms.to_string().as_bytes())) {
                    Routed::Grant(grant, terms)
                } else {
                    give_back(self, &grant, None, None, true).await;
                    Routed::End(routing_error())
                }
            }
            KeyRoute::NoOtherKey { keys_exhausted } => Routed::NoOtherKey { keys_exhausted },
            KeyRoute::Limit(limit) => Routed::Limit(limit),
            KeyRoute::Waiting => Routed::Waiting,
            KeyRoute::End(error) => Routed::End(error),
        }
    }

    async fn check(
        &self,
        grant: &KeySearchGrant,
        terms: &StepSpendTerms,
    ) -> key_search::Checked<Self::Allowed> {
        use key_search::Checked;
        let Some(owner) = self
            .budget
            .exact_owner(self.deadline)
            .await
            .filter(|owner| owner.running)
        else {
            return Checked::Waiting;
        };
        if grant
            .issuer
            .as_deref()
            .is_some_and(|issuer| issuer != owner.issuer)
        {
            return Checked::End(Box::new(CheckWait::unavailable()));
        }
        let selection = grant.auth_selection.parse();
        let mut params = json!({
            "kind":"model", "card":"never",
            "request_id": terms.request_id().unwrap_or(&grant.admission_id),
            "credential_id": selection["credential_id"],
        });
        stamp(&mut params, terms);
        if let Some(hold) = terms.hold_id() {
            params["hold_id"] = json!(hold);
        }
        if let Some(estimate) = terms.est_cost_nanos() {
            params["est_cost_nanos"] = json!(estimate);
        }
        let reply = self
            .budget
            .exact_ask(
                &owner,
                params,
                RecheckGuard {
                    cancel: self.cancel,
                    known_hold: grant.hold_id.as_deref(),
                    confirm_removal: true,
                    dispatch: ModelDispatch::NothingSent,
                },
                self.deadline,
                None,
            )
            .await;
        let verdict = match reply {
            SpendCheckReply::RefusedLimit { raw, .. } => return Checked::Refuse(raw),
            reply => reply.into_verdict(),
        };
        match verdict {
            Some(Verdict::Allow {
                hold_id,
                hold_expires_at_ms,
            }) => Checked::Allow(Allowed {
                hold: hold_id.or_else(|| grant.hold_id.clone()),
                issuer: Some(owner.issuer),
                expires_at_ms: hold_expires_at_ms,
            }),
            Some(Verdict::Refuse { limit }) => match serde_json::to_value(limit) {
                Ok(limit) => Checked::Refuse(limit.into()),
                Err(_) => Checked::Waiting,
            },
            _ => Checked::Waiting,
        }
    }

    async fn return_grant(&self, grant: &KeySearchGrant) -> bool {
        give_back(self, grant, None, None, false).await
    }

    fn no_hold_needed(&self) -> Self::Allowed {
        Allowed {
            hold: None,
            issuer: None,
            expires_at_ms: None,
        }
    }

    async fn abandon(&self, search: &KeySearch) {
        abandon(self.accounts, self.budget, search).await;
    }

    fn cancelled(&self) -> &tokio_util::sync::CancellationToken {
        self.cancel
    }
}

pub(super) async fn abandon<P>(
    accounts: &dyn AccountContinue<P>,
    budget: &RunBudget,
    search: &KeySearch,
) {
    if let Some(grant) = &search.grant {
        return_provisional(
            accounts,
            budget,
            &search.run_id,
            &grant.admission_id,
            grant.hold_id.as_deref(),
            grant.issuer.as_deref(),
            true,
        )
        .await;
    } else if let Some(question) = search
        .question
        .as_ref()
        .and_then(|question| question.validated_key_search().ok())
    {
        return_provisional(
            accounts,
            budget,
            &search.run_id,
            &question.params.admission_id,
            None,
            None,
            true,
        )
        .await;
    }
}

fn stamp(params: &mut Value, terms: &StepSpendTerms) {
    for (field, value) in [
        ("agent_id", terms.agent_id()),
        ("project_id", terms.project_id()),
    ] {
        if let Some(value) = value {
            params[field] = json!(value);
        }
    }
}

pub(super) async fn return_on_exit<P>(
    services: &Services<'_, P>,
    grant: &KeySearchGrant,
    actual_hold: Option<&str>,
    actual_issuer: Option<&str>,
) {
    give_back(services, grant, actual_hold, actual_issuer, true).await;
}

async fn give_back<P>(
    services: &Services<'_, P>,
    grant: &KeySearchGrant,
    actual_hold: Option<&str>,
    actual_issuer: Option<&str>,
    terminal: bool,
) -> bool {
    let hold_id = actual_hold.or(grant.hold_id.as_deref());
    let issuer = actual_issuer.or(grant.issuer.as_deref());
    return_provisional(
        services.accounts,
        services.budget,
        services.wall.run_id,
        &grant.admission_id,
        hold_id,
        issuer,
        terminal,
    )
    .await
}

async fn return_provisional<P>(
    accounts: &dyn AccountContinue<P>,
    budget: &RunBudget,
    run_id: &str,
    admission_id: &str,
    hold_id: Option<&str>,
    issuer: Option<&str>,
    terminal: bool,
) -> bool {
    if budget.key_search_replacement_settled(admission_id) {
        return true;
    }
    let returned = budget
        .return_key_search_hold(run_id, hold_id, issuer, false)
        .await;
    // A terminal run returns the routing admission even if the hold's release isn't confirmed.
    let released = (returned || terminal) && accounts.give_back_other_key(admission_id).await;
    if returned && released {
        budget.settle_key_search_replacement(admission_id);
    }
    returned && released
}
