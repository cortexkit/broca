use super::*;
use crate::account_routing::{AccountSelectionConfig, RoutingReply, RoutingTransport};
use std::{sync::Arc, time::Duration};

struct Declarations(CapabilitySupport, CapabilitySupport);

#[async_trait::async_trait]
impl RoutingTransport for Declarations {
    async fn capability(&self, name: &str) -> CapabilitySupport {
        match name {
            ACCOUNT_FOR_CARD => self.0,
            ACCOUNT_CONTINUE_BILLING => self.1,
            _ => panic!("unexpected capability: {name}"),
        }
    }

    async fn request(&self, _: Vec<u8>) -> RoutingReply {
        panic!("negotiation does not ask for an account")
    }
}

#[tokio::test]
async fn spend_refusal_admission_distinguishes_older_from_uncertain_routing() {
    use CapabilitySupport::*;
    for (support, expected) in [
        (Declared, Some("never")),
        (NotDeclared, None),
        (Unknown, None),
    ] {
        let client = RoutingClient::new(
            Arc::new(Declarations(support, Unknown)),
            AccountSelectionConfig::default(),
        );
        let mut params = json!({});
        let result = client
            .negotiate_admission_options(
                &mut params,
                AdmissionCardPolicy::NeverWhenDeclared,
                Instant::now() + Duration::from_secs(3),
            )
            .unwrap()
            .await;
        if support == Unknown {
            assert!(matches!(
                result,
                Err(AdmissionOptionsError::CardSupportUnconfirmed(Unknown))
            ));
        } else {
            assert!(result.is_ok());
        }
        assert_eq!(params["card"].as_str(), expected);
    }
}

#[tokio::test]
async fn spend_refusal_continuation_checks_both_routing_declarations() {
    use CapabilitySupport::*;
    for cards in [Declared, NotDeclared, Unknown] {
        for billing in [Declared, NotDeclared, Unknown] {
            for paid in [true, false] {
                let client = RoutingClient::new(
                    Arc::new(Declarations(cards, billing)),
                    AccountSelectionConfig::default(),
                );
                let result = client
                    .continuation_card(Some(paid), Instant::now() + Duration::from_secs(3))
                    .await;
                match (cards, billing, paid) {
                    (Declared, Declared, _) => assert!(matches!(result, Ok(true))),
                    (Unknown, _, _) | (Declared, Unknown, _) => {
                        assert!(matches!(result, Err(ContinueOutcome::NotAsked)))
                    }
                    (_, _, true) => assert!(matches!(result, Err(ContinueOutcome::NotDeclared))),
                    _ => assert!(matches!(result, Ok(false))),
                }
            }
        }
    }
}

/// Describes itself only at the second question, as a module does that has just been restarted.
struct LateDescription(std::sync::Mutex<Vec<CapabilitySupport>>);

#[async_trait::async_trait]
impl RoutingTransport for LateDescription {
    async fn capability(&self, _: &str) -> CapabilitySupport {
        self.0.lock().unwrap().remove(0)
    }

    async fn request(&self, _: Vec<u8>) -> RoutingReply {
        panic!("negotiation does not ask for an account")
    }
}

#[tokio::test]
async fn spend_refusal_asks_a_silent_routing_a_second_time() {
    use CapabilitySupport::*;
    for (answers, expected) in [
        (vec![Unknown, Declared], Some("never")),
        (vec![Unknown, NotDeclared], None),
    ] {
        let client = RoutingClient::new(
            Arc::new(LateDescription(std::sync::Mutex::new(answers))),
            AccountSelectionConfig::default(),
        );
        let mut params = json!({});
        let asked = client.negotiate_admission_options(
            &mut params,
            AdmissionCardPolicy::NeverWhenDeclared,
            Instant::now() + Duration::from_secs(3),
        );
        assert!(asked.unwrap().await.is_ok());
        assert_eq!(params["card"].as_str(), expected);
    }
}

/// Only a send that asked for it hears of the limit at once. Any other one is answered as before,
/// since its sender waits for a turn that pauses.
#[test]
fn only_a_send_that_ends_at_the_limit_is_refused_directly() {
    let refused = |code: &str| {
        broca_module::serve::ServeError::AccountSelectionRefused(
            broca_core::AccountSelectionRefusal {
                routing_code: code.into(),
                retry_after_s: None,
                resets_at_ms: None,
                routing_detail: Some(Box::new(json!({"limit": {"reason": "limit_reached"}}))),
                decision_id: None,
                class: broca_protocol::ErrorClass::Permanent,
            },
        )
    };
    let limit = refused(crate::account_routing::SPEND_LIMIT_REACHED);
    let direct = direct_spending_refusal(&limit, true).unwrap();
    assert_eq!(direct.code, "spend_limit_reached");
    assert!(direct_spending_refusal(&limit, false).is_none());
    assert!(direct_spending_refusal(&refused("no_account"), true).is_none());
}
