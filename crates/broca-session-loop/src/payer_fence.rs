//! A synced session lock can stop further work without withdrawing an in-flight call.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use broca_core::payer_observation::PayerFailure;
use broca_protocol::ProviderError;
use broca_provider::{HandoffCheck, HandoffClaim};

/// Shared by the session's actor and the provider clients built for its runs.
#[derive(Clone, Default)]
pub struct PayerFence(Arc<AtomicBool>);

impl PayerFence {
    /// Call only after the permanent lock survives a restart.
    pub fn publish(&self) {
        self.0.store(true, Ordering::Release);
    }

    pub fn check(&self) -> Result<(), PayerFailure> {
        if self.0.load(Ordering::Acquire) {
            Err(PayerFailure::Changed)
        } else {
            Ok(())
        }
    }

    /// Recheck synchronously at the physical boundary even if a remote payer check has just
    /// completed: an ordinary run cannot rely on its admission classification after a bind.
    pub fn handoff(&self, linked: Option<Arc<dyn HandoffCheck>>) -> Arc<dyn HandoffCheck> {
        Arc::new(FencedSend {
            fence: self.clone(),
            linked,
        })
    }
}

struct FencedSend {
    fence: PayerFence,
    linked: Option<Arc<dyn HandoffCheck>>,
}

#[async_trait]
impl HandoffCheck for FencedSend {
    async fn prepare(&self) -> Result<Box<dyn HandoffClaim>, ProviderError> {
        self.fence.check().map_err(PayerFailure::provider_error)?;
        let linked = match &self.linked {
            Some(check) => Some(check.prepare().await?),
            None => None,
        };
        Ok(Box::new(FencedClaim {
            fence: self.fence.clone(),
            linked,
        }))
    }
}

struct FencedClaim {
    fence: PayerFence,
    linked: Option<Box<dyn HandoffClaim>>,
}

impl HandoffClaim for FencedClaim {
    fn claim(self: Box<Self>) -> Result<(), ProviderError> {
        self.fence.check().map_err(PayerFailure::provider_error)?;
        match self.linked {
            Some(claim) => claim.claim(),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn payer_fence_refuses_a_prepared_ordinary_send_after_lock() {
        let fence = PayerFence::default();
        let client_check = fence.handoff(None);
        client_check.prepare().await.unwrap().claim().unwrap();
        let prepared = client_check.prepare().await.unwrap();
        fence.publish();
        let refused = prepared.claim().unwrap_err();
        assert_eq!(
            refused.provider_code.as_deref(),
            Some("billing_owner_changed")
        );
        let Err(refused) = client_check.prepare().await else {
            panic!("a new attempt in a locked session must be withheld");
        };
        assert_eq!(refused.class, broca_protocol::ErrorClass::Permanent);
    }
}
