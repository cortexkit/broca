use cortexkit_role_routing::capabilities::ACCOUNT_FIRST_STEP;
use serde_json::Value;
use tokio::time::Instant;

use super::{Candidates, RoutingClient};
use crate::routing_capabilities::CapabilitySupport;

/// A provider-independent estimate of a new turn's first request, including its whole prefix.
pub struct FirstStepEstimate {
    pub input_tokens: u64,
    pub cached: Option<(String, u64)>,
    pub names_run: bool,
}

impl FirstStepEstimate {
    pub(super) fn terms(&self, candidates: &Candidates) -> (u64, bool) {
        (self.input_tokens, self.cache_hint(candidates).is_some())
    }

    fn cache_hint(&self, candidates: &Candidates) -> Option<u64> {
        let (credential, tokens) = self.cached.as_ref()?;
        candidates
            .accounts
            .iter()
            .any(|offer| offer.credential_id == *credential)
            .then_some(*tokens)
    }

    pub(super) fn add_to(&self, params: &mut Value, candidates: &Candidates, run_id: &str) {
        params["request_input_tokens"] = self.input_tokens.into();
        if let Some(tokens) = self.cache_hint(candidates) {
            params["expected_cache_read_tokens"] = tokens.into();
        }
        if self.names_run {
            params["run_id"] = run_id.into();
        }
    }
}

impl RoutingClient {
    pub async fn prices_first_step(&self, deadline: Instant) -> bool {
        matches!(
            tokio::time::timeout_at(deadline, self.capability(ACCOUNT_FIRST_STEP)).await,
            Ok(CapabilitySupport::Declared)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::account_routing::{AccountSelectionConfig, Candidate, RoutingTransport};
    use std::{sync::Arc, time::Duration};

    struct Description(CapabilitySupport);

    #[async_trait::async_trait]
    impl RoutingTransport for Description {
        async fn capability(&self, name: &str) -> CapabilitySupport {
            assert_eq!(name, "account_first_step");
            self.0
        }

        async fn request(&self, _: Vec<u8>) -> crate::account_routing::RoutingReply {
            panic!("a description does not ask for a placement")
        }
    }

    #[tokio::test]
    async fn first_step_pricing_requires_a_positive_routing_declaration() {
        for (support, priced) in [
            (CapabilitySupport::Declared, true),
            (CapabilitySupport::NotDeclared, false),
            (CapabilitySupport::Unknown, false),
        ] {
            let client = RoutingClient::new(
                Arc::new(Description(support)),
                AccountSelectionConfig::default(),
            );
            assert_eq!(
                client
                    .prices_first_step(Instant::now() + Duration::from_secs(1))
                    .await,
                priced
            );
        }
    }

    #[test]
    fn first_step_cache_hint_requires_offering_the_warm_credential() {
        let estimate = FirstStepEstimate {
            input_tokens: 810,
            cached: Some(("apikey:warm".into(), 800)),
            names_run: false,
        };
        let mut candidates = Candidates {
            view_digest: String::new(),
            accounts: vec![Candidate {
                account_id: "cold".into(),
                credential_id: "apikey:cold".into(),
            }],
        };
        let mut params = serde_json::json!({"mode": "admit"});
        estimate.add_to(&mut params, &candidates, "example-run");
        assert_eq!(
            params,
            serde_json::json!({"mode":"admit", "request_input_tokens":810})
        );
        candidates.accounts.push(Candidate {
            account_id: "warm".into(),
            credential_id: "apikey:warm".into(),
        });
        estimate.add_to(&mut params, &candidates, "example-run");
        assert_eq!(
            params,
            serde_json::json!({"mode":"admit", "request_input_tokens":810, "expected_cache_read_tokens":800})
        );
    }
}
