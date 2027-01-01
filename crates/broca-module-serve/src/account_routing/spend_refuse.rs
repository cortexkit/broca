use super::{AdmissionCardPolicy, AdmissionOptionsError, ContinueOutcome, RoutingClient};
use crate::routing_capabilities::{CapabilitySupport, ACCOUNT_CONTINUE_BILLING};
use cortexkit_role_routing::capabilities::{
    ACCOUNT_FOR_CARD, ACCOUNT_HEAD_TURN, ACCOUNT_WARM_CREDENTIAL,
};
use serde_json::{json, Value};
use tokio::time::{timeout_at, Instant};

#[cfg(test)]
mod tests;

pub(crate) fn direct_spending_refusal(
    error: &broca_module::serve::ServeError,
    refuse_at_limit: bool,
) -> Option<subc_protocol::ErrorBody> {
    let broca_module::serve::ServeError::AccountSelectionRefused(refused) = error else {
        return None;
    };
    if !refuse_at_limit || refused.routing_code != super::SPEND_LIMIT_REACHED {
        return None;
    }
    let detail = refused.routing_detail.as_deref()?;
    Some(
        subc_protocol::ErrorBody::new(
            super::SPEND_LIMIT_REACHED,
            "The spending limit was reached; the send was not accepted.",
        )
        .with_detail(detail.clone()),
    )
}

impl RoutingClient {
    /// For an opted-in run, `Some(true)` identifies a paid key and `Some(false)` a
    /// subscription. Only the latter may continue on a router known to be older.
    pub(super) async fn continuation_card(
        &self,
        refuse_spend_limit: Option<bool>,
        deadline: Instant,
    ) -> Result<bool, ContinueOutcome> {
        let Some(paid_key) = refuse_spend_limit else {
            return Ok(false);
        };
        for capability in [ACCOUNT_FOR_CARD, ACCOUNT_CONTINUE_BILLING] {
            match self.spending_declaration(capability, deadline).await {
                Ok(CapabilitySupport::Declared) => {}
                Ok(CapabilitySupport::NotDeclared) if paid_key => {
                    return Err(ContinueOutcome::NotDeclared);
                }
                Ok(CapabilitySupport::NotDeclared) => return Ok(false),
                Ok(CapabilitySupport::Unknown) | Err(_) => return Err(ContinueOutcome::NotAsked),
            }
        }
        Ok(true)
    }

    async fn spending_declaration(
        &self,
        capability: &str,
        deadline: Instant,
    ) -> Result<CapabilitySupport, tokio::time::error::Elapsed> {
        let support = timeout_at(deadline, self.capability(capability)).await?;
        if support == CapabilitySupport::Unknown && Instant::now() < deadline {
            // A missing description does not establish that the neighbour lacks the feature.
            return timeout_at(deadline, self.capability(capability)).await;
        }
        Ok(support)
    }

    /// An ordinary turn without routing hints has no options to negotiate here. The caller
    /// separately checks whether Routing accepts a requested service tier.
    pub(super) fn negotiate_admission_options<'a>(
        &'a self,
        params: &'a mut Value,
        card: AdmissionCardPolicy,
        deadline: Instant,
    ) -> Option<impl std::future::Future<Output = Result<(), AdmissionOptionsError>> + 'a> {
        let head = params.get("head_turn").is_some();
        let warm = params.get("warm_credential").is_some();
        if !head && !warm && card == AdmissionCardPolicy::Unchanged {
            return None;
        }
        Some(async move {
            // Undeclared hints would be refused. Without them the run loses only queue priority
            // or prompt cache affinity, so an unreadable description also drops the hints.
            for (present, field, capability) in [
                (head, "head_turn", ACCOUNT_HEAD_TURN),
                (warm, "warm_credential", ACCOUNT_WARM_CREDENTIAL),
            ] {
                if present {
                    let support = timeout_at(deadline, self.capability(capability))
                        .await
                        .map_err(|_| AdmissionOptionsError::Deadline)?;
                    if support != CapabilitySupport::Declared {
                        params
                            .as_object_mut()
                            .expect("account_for params are an object")
                            .remove(field);
                    }
                }
            }
            if card != AdmissionCardPolicy::Unchanged {
                let support = if card == AdmissionCardPolicy::NeverWhenDeclared {
                    self.spending_declaration(ACCOUNT_FOR_CARD, deadline).await
                } else {
                    timeout_at(deadline, self.capability(ACCOUNT_FOR_CARD)).await
                }
                .map_err(|_| AdmissionOptionsError::Deadline)?;
                if support == CapabilitySupport::Declared {
                    params["card"] = json!(cortexkit_role_routing::account::AccountCard::Never);
                } else if card == AdmissionCardPolicy::RequireNever
                    || (card == AdmissionCardPolicy::NeverWhenDeclared
                        && support == CapabilitySupport::Unknown)
                {
                    return Err(AdmissionOptionsError::CardSupportUnconfirmed(support));
                }
            }
            Ok(())
        })
    }
}
