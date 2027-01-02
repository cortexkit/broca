use crate::{
    account_move::{AccountContinue, Answer, Sending, Wall},
    model_change::Service,
    spend_limit::RunBudget,
};
use broca_records::record::AuthSelection;

/// A new placement has its own reservation. Account moves within that placement
/// still use the executor's ordinary continuation and payer checks.
pub(in crate::run) struct Accounts<'a, P> {
    base: &'a dyn AccountContinue<P>,
    budget: Option<&'a RunBudget>,
}

impl<'a, P> Accounts<'a, P> {
    pub(super) fn new(base: &'a dyn AccountContinue<P>, budget: Option<&'a RunBudget>) -> Self {
        Self { base, budget }
    }
}

#[async_trait::async_trait]
impl<P> AccountContinue<P> for Accounts<'_, P> {
    fn model_changes(&self) -> Option<&dyn Service<P>> {
        self.base.model_changes()
    }

    fn paid_key_enabled(&self) -> bool {
        self.base.paid_key_enabled()
    }

    fn initial_auth(&self) -> Option<Option<&broca_protocol::request::AuthRequest>> {
        self.base.initial_auth()
    }

    async fn report_prepaid(&self, event_id: &str, wall: &Wall<'_>) {
        self.base.report_prepaid(event_id, wall).await;
    }

    async fn ask_paid(
        &self,
        wall: &Wall<'_>,
        question: crate::account_move::paid::Question,
    ) -> Answer<P> {
        self.base.ask_paid(wall, question).await
    }

    async fn ask(&self, wall: &Wall<'_>) -> Answer<P> {
        self.base.ask(wall).await
    }

    fn adopted(&self, selection: &AuthSelection) {
        self.base.adopted(selection);
    }

    fn clock(&self) -> Option<&broca_core::Clock> {
        self.base.clock()
    }

    fn spend_budget(&self) -> Option<&RunBudget> {
        self.budget
    }

    fn payer_fence(&self) -> Option<&crate::payer_fence::PayerFence> {
        self.base.payer_fence()
    }

    fn before_attempt(
        &self,
        sending: &Sending<'_>,
    ) -> Option<std::sync::Arc<dyn broca_core::provider::BeforeAttempt>> {
        self.base.before_attempt(sending)
    }

    async fn missing_login(&self, selection: &AuthSelection) -> Option<String> {
        self.base.missing_login(selection).await
    }
}
