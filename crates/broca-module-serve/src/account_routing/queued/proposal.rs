use std::sync::Arc;

use broca_core::AccountSelectionRefusal;
use broca_protocol::SessionScope;
use broca_session_store::record::{AccountQuestionInput, AdmissionParams};
use broca_subc::vault::ScopedList;
use tokio::time::Instant;

use super::super::{
    conversation_key, warm_credential, AdmissionCardPolicy, AdmissionOptionsError, ChoiceInputs,
    RoutingClient,
};
use crate::routing_capabilities::CapabilitySupport;

/// Local facts resolved by the caller before proposing a queued account question.
pub struct QueuedProposalOptions<'a> {
    /// The effective catalog provider for this model; not a credential or routing alias.
    pub catalog_provider: &'a str,
    /// The authorized scope after normalization, which can differ from the scope on the
    /// session's bind identity before authorization.
    pub scope: Option<&'a SessionScope>,
    /// The model ID the caller would send to the provider without its selected service mode.
    pub base_wire_model_id: Option<&'a str>,
    /// Set this whenever caller policy forbids a card. `false` adds no card member.
    pub requires_no_card: bool,
    /// The original absolute routing deadline, also used for the exchange.
    pub deadline: Instant,
}

#[derive(Debug)]
pub enum QueuedProposalError {
    /// The ordinary static API-key exception applies. No account was reserved, and this result
    /// does not authorize a start.
    StaticPinnedApiKey,
    /// The account and routing hints conflict, with the same refusal as an ordinary send.
    InvalidRequest(AccountSelectionRefusal),
    /// The local body cannot be represented as typed admission params.
    InvalidParams,
    /// No proposal was completed within the routing budget.
    DeadlineElapsed,
    /// A required `card: never` could not be confirmed; there is no proposal to send.
    CardSupportUnconfirmed(CapabilitySupport),
}

/// Build a fresh, owned proposal from resolved turn inputs and a scoped listing. The inputs'
/// static credential names the provider for account selection, and the inputs' model is the
/// catalog model. Supply the routing client for the current scope; it is used only to discover
/// optional body members, not service levels.
/// The caller must enforce its card policy via `requires_no_card`, not infer it from the bind.
///
/// This neither takes an account nor authorizes a start. The caller must validate the proposal
/// against the current submission and scope, and use the queued exchange to select, store, repeat
/// or rotate a question and ask routing. The exchange checks the selected question's service tier.
pub async fn propose_queued_account(
    client: &RoutingClient,
    inputs: ChoiceInputs<'_>,
    listing: Arc<ScopedList>,
    options: QueuedProposalOptions<'_>,
) -> Result<AccountQuestionInput, QueuedProposalError> {
    use QueuedProposalError as Error;

    let hinted = inputs.routing_hints().map_err(Error::InvalidRequest)?;
    if inputs.keeps_static_key(hinted) {
        return Err(Error::StaticPinnedApiKey);
    }
    if options.deadline <= Instant::now() {
        return Err(Error::DeadlineElapsed);
    }

    let derived = conversation_key(inputs.session);
    let (conversation, conversation_key_source) = inputs.conversation(&derived);
    let pinned = inputs.pins_credential(hinted);
    let candidates = inputs.candidates(&listing, pinned);
    let warm = warm_credential(&inputs, hinted, &candidates).unwrap_or(None);
    let mut params = inputs.request_params(conversation, inputs.run_id, &candidates, warm);
    let card = if options.requires_no_card {
        AdmissionCardPolicy::RequireNever
    } else {
        AdmissionCardPolicy::Unchanged
    };
    if options.deadline <= Instant::now() {
        return Err(Error::DeadlineElapsed);
    }
    if let Some(negotiate) = client.negotiate_admission_options(&mut params, card, options.deadline)
    {
        negotiate.await.map_err(|error| match error {
            AdmissionOptionsError::Deadline => Error::DeadlineElapsed,
            AdmissionOptionsError::CardSupportUnconfirmed(support) => {
                Error::CardSupportUnconfirmed(support)
            }
        })?;
    }
    let params =
        serde_json::from_value::<AdmissionParams>(params).map_err(|_| Error::InvalidParams)?;
    if options.deadline <= Instant::now() {
        return Err(Error::DeadlineElapsed);
    }

    Ok(AccountQuestionInput {
        params,
        auth_method: inputs.static_credential.method,
        conversation_key_source,
        pinned_credential_id: pinned.then(|| inputs.static_credential.to_id_string()),
        base_wire_model_id: options.base_wire_model_id.map(str::to_owned),
        provider: options.catalog_provider.to_owned(),
        model: inputs.model.to_owned(),
        scope: options.scope.cloned(),
    })
}

#[cfg(test)]
mod tests;
