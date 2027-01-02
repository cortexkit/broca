use super::*;
use broca_module_serve::{account_routing::RoutingClient, routing_capabilities::CapabilitySupport};
use cortexkit_role_routing::capabilities::{ACCOUNT_FIRST_STEP, ACCOUNT_FOR_CARD};
use tokio::time::Instant;

impl AccountMoves<'_> {
    pub(super) async fn model_routing_ready(&self, run_id: &str) -> bool {
        let Some(client) = self.executor.routing.as_ref() else {
            return false;
        };
        let routing = client.for_session(
            &self.executor.plane,
            &self.req.session,
            self.req.scope.as_ref(),
        );
        let result = if self.req.scope.is_some() && matches!(routing, Cow::Borrowed(_)) {
            Err(("scoped routing", CapabilitySupport::Unknown))
        } else {
            supports_change(&routing, Instant::now() + ADMISSION_BUDGET).await
        };
        if let Err((capability, support)) = result {
            self.model_routing_wait_logged.call_once(|| {
                tracing::info!(
                    run_id,
                    capability,
                    ?support,
                    "A waiting model choice needs a routing capability that was not confirmed."
                );
            });
        }
        result.is_ok()
    }
}

async fn supports_change(
    client: &RoutingClient,
    deadline: Instant,
) -> Result<(), (&'static str, CapabilitySupport)> {
    for capability in [ACCOUNT_FOR_CARD, ACCOUNT_FIRST_STEP] {
        let support = tokio::time::timeout_at(deadline, client.capability(capability))
            .await
            .unwrap_or(CapabilitySupport::Unknown);
        if support != CapabilitySupport::Declared {
            return Err((capability, support));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_module_serve::account_routing::{
        AccountSelectionConfig, RoutingReply, RoutingTransport,
    };

    struct Description {
        card: CapabilitySupport,
        first: CapabilitySupport,
    }

    #[async_trait]
    impl RoutingTransport for Description {
        async fn capability(&self, name: &str) -> CapabilitySupport {
            match name {
                ACCOUNT_FOR_CARD => self.card,
                ACCOUNT_FIRST_STEP => self.first,
                _ => panic!("unexpected capability {name}"),
            }
        }

        async fn request(&self, _: Vec<u8>) -> RoutingReply {
            panic!("a description check must not ask for a placement")
        }
    }

    #[tokio::test]
    async fn mid_run_model_requires_positive_card_and_pricing_declarations() {
        use CapabilitySupport::*;
        for (card, first, expected) in [
            (NotDeclared, Declared, Err((ACCOUNT_FOR_CARD, NotDeclared))),
            (
                Declared,
                NotDeclared,
                Err((ACCOUNT_FIRST_STEP, NotDeclared)),
            ),
            (Unknown, Declared, Err((ACCOUNT_FOR_CARD, Unknown))),
            (Declared, Unknown, Err((ACCOUNT_FIRST_STEP, Unknown))),
            (Declared, Declared, Ok(())),
        ] {
            let client = RoutingClient::new(
                Arc::new(Description { card, first }),
                AccountSelectionConfig::default(),
            );
            assert_eq!(
                supports_change(&client, Instant::now() + ADMISSION_BUDGET).await,
                expected
            );
        }
    }
}
