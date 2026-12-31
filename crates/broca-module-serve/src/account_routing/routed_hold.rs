use broca_session_loop::spend_limit::FirstStepGrant;
use broca_session_store::record::AdmissionParams;
use cortexkit_role_routing::account::BudgetHold;

#[cfg(test)]
mod tests;

/// A routed hold and, when asked, the size of the first request priced by the hold.
#[derive(Clone, Debug, PartialEq)]
pub struct RoutedBudgetHold {
    hold: BudgetHold,
    quote: Option<(u64, bool)>,
}

impl RoutedBudgetHold {
    pub(super) fn new(hold: BudgetHold, quote: Option<(u64, bool)>) -> Self {
        Self { hold, quote }
    }

    pub(super) fn from_saved(hold: BudgetHold, params: &AdmissionParams) -> Self {
        Self::new(
            hold,
            params
                .request_input_tokens
                .map(|size| (size, params.expected_cache_read_tokens.is_some())),
        )
    }

    pub fn first_step_grant(&self, cache_credential: Option<&str>) -> Option<FirstStepGrant> {
        let (request_input_tokens, used_cache_hint) = self.quote?;
        Some(FirstStepGrant {
            hold_id: self.hold_id.clone(),
            issuer: self.owner().to_owned(),
            // Routing supplies this only when both rates are known and the owner checked that
            // an earlier hold is for the same sign-in and covers the repeated price.
            first_step_nanos: self.first_step_nanos?,
            request_input_tokens,
            // The grant is stamped with the actual applied level when the run records its sign-in.
            service_tier: String::new(),
            cache_credential: if used_cache_hint {
                Some(cache_credential?.to_owned())
            } else {
                None
            },
        })
    }
}

impl std::ops::Deref for RoutedBudgetHold {
    type Target = BudgetHold;

    fn deref(&self) -> &Self::Target {
        &self.hold
    }
}
