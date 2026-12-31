use super::*;
use crate::session_payer::tests::{a, create, scope};
use crate::spend_limit::{BudgetOwner, BudgetReply, Question};
use broca_core::payer_observation::{ObservedPayer, PayerObservation, PayerObservationKind};
use broca_protocol::{spend_budget::VerdictRequest, BindIdentity};
use broca_provider::spec::CostSchedule;
use broca_records::record::AuthSelection;
use broca_session_store::{backend::MemoryBackend, keys::Cipher};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Evidence(Mutex<Vec<Option<ObservedPayer>>>);

#[async_trait::async_trait]
impl BudgetOwner for Evidence {
    async fn observe_payer(
        &self,
        scope: &SessionScope,
        deadline: Instant,
    ) -> Option<PayerObservation> {
        self.0.lock().unwrap().remove(0).map(|payer| {
            PayerObservation::from_service(
                scope.clone(),
                deadline,
                PayerObservationKind::Live {
                    epoch: scope.scope_epoch,
                    payer,
                },
            )
        })
    }

    fn needs_check(&self, _: &AuthSelection) -> bool {
        panic!("a payer wait must not look at the account")
    }

    fn rates(&self, _: &str, _: &str) -> Option<CostSchedule> {
        None
    }

    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        _: VerdictRequest,
        _: Question,
        _: Instant,
    ) -> BudgetReply {
        panic!("a payer wait must not ask the Tracker")
    }

    async fn release(&self, _: &str, _: String) -> bool {
        panic!("a payer wait must not open a Tracker route")
    }
}

#[tokio::test(start_paused = true)]
async fn payer_wait_accepts_at_59999ms_and_counts_each_pending_streak_anew() {
    let memory = MemoryBackend::default();
    let mut writer = create(&memory, Cipher::None).await;
    let scope = scope(1);
    let evidence = Arc::new(Evidence(Mutex::new(vec![
        Some(ObservedPayer::ParentPending),
        Some(ObservedPayer::Linked(a())),
        None,
        Some(ObservedPayer::Linked(a())),
    ])));
    let source = BudgetPayerSource(evidence.clone());
    let mut wait = Wait::new(None, [None; 3]);
    for _ in 0..2 {
        let mut pending = Box::pin(wait.check(&mut writer, &scope, Some(&source), (true, false)));
        assert!(futures::poll!(&mut pending).is_pending());
        tokio::time::advance(Duration::from_millis(59_999)).await;
        assert!(matches!(pending.await.unwrap(), Outcome::Matched(_)));
    }
    assert!(evidence.0.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn payer_wait_ends_at_60000ms_without_issuing_another_observation() {
    let memory = MemoryBackend::default();
    let mut writer = create(&memory, Cipher::None).await;
    let scope = scope(1);
    let evidence = Arc::new(Evidence(Mutex::new(vec![Some(
        ObservedPayer::ParentPending,
    )])));
    let source = BudgetPayerSource(evidence);
    let mut wait = Wait::new(None, [None; 3]);
    let mut pending = Box::pin(wait.check(&mut writer, &scope, Some(&source), (true, false)));
    assert!(futures::poll!(&mut pending).is_pending());
    tokio::time::advance(Duration::from_secs(60)).await;
    assert!(matches!(
        pending.await.unwrap(),
        Outcome::Refused(PayerFailure::Pending)
    ));
}

#[tokio::test(start_paused = true)]
async fn payer_wait_yields_to_cancel_stop_and_drain() {
    let memory = MemoryBackend::default();
    let mut writer = create(&memory, Cipher::None).await;
    let scope = scope(1);
    for index in 0..3 {
        let source = BudgetPayerSource(Arc::new(Evidence(Mutex::new(vec![None]))));
        let stops = std::array::from_fn::<_, 3, _>(|_| CancellationToken::new());
        let mut wait = Wait::new(None, std::array::from_fn(|i| Some(&stops[i])));
        let mut pending = Box::pin(wait.check(&mut writer, &scope, Some(&source), (true, false)));
        assert!(futures::poll!(&mut pending).is_pending());
        stops[index].cancel();
        assert!(matches!(pending.await.unwrap(), Outcome::Interrupted));
    }
}
