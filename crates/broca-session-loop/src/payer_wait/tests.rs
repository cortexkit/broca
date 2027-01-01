use super::*;
use crate::session_payer::tests::{a, create, scope};
use crate::spend_limit::{BudgetOwner, BudgetReply, Question};
use broca_core::ended_scope_clock::OwnerReadiness;
use broca_core::payer_observation::{ObservedPayer, PayerObservation, PayerObservationKind};
use broca_protocol::{spend_budget::VerdictRequest, BindIdentity};
use broca_provider::spec::CostSchedule;
use broca_records::record::AuthSelection;
use broca_session_store::{backend::MemoryBackend, keys::Cipher};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Evidence(Mutex<Vec<Answer>>);

struct Answer {
    payer: Option<ObservedPayer>,
    readiness: Option<OwnerReadiness>,
    epoch_offset: u64,
}

impl Evidence {
    fn new(payers: Vec<Option<ObservedPayer>>) -> Self {
        Self(Mutex::new(
            payers
                .into_iter()
                .map(|payer| Answer {
                    payer,
                    readiness: None,
                    epoch_offset: 0,
                })
                .collect(),
        ))
    }
}

#[async_trait::async_trait]
impl BudgetOwner for Evidence {
    async fn observe_payer(
        &self,
        scope: &SessionScope,
        deadline: Instant,
    ) -> Option<PayerObservation> {
        let answer = self.0.lock().unwrap().remove(0);
        answer.payer.map(|payer| {
            PayerObservation::from_service(
                scope.clone(),
                deadline,
                PayerObservationKind::Live {
                    epoch: scope.scope_epoch + answer.epoch_offset,
                    payer,
                },
            )
            .with_owner_readiness(answer.readiness)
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

    async fn release(&self, _: crate::spend_limit::HoldRelease<'_>) -> bool {
        panic!("a payer wait must not open a Tracker route")
    }
}

#[tokio::test(start_paused = true)]
async fn payer_wait_accepts_at_59999ms_and_counts_each_pending_streak_anew() {
    let memory = MemoryBackend::default();
    let mut writer = create(&memory, Cipher::None).await;
    let scope = scope(1);
    let evidence = Arc::new(Evidence::new(vec![
        Some(ObservedPayer::ParentPending),
        Some(ObservedPayer::Linked(a())),
        None,
        Some(ObservedPayer::Linked(a())),
    ]));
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
    let evidence = Arc::new(Evidence::new(vec![Some(ObservedPayer::ParentPending)]));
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
        let source = BudgetPayerSource(Arc::new(Evidence::new(vec![None])));
        let stops = std::array::from_fn::<_, 3, _>(|_| CancellationToken::new());
        let mut wait = Wait::new(None, std::array::from_fn(|i| Some(&stops[i])));
        let mut pending = Box::pin(wait.check(&mut writer, &scope, Some(&source), (true, false)));
        assert!(futures::poll!(&mut pending).is_pending());
        stops[index].cancel();
        assert!(matches!(pending.await.unwrap(), Outcome::Interrupted));
    }
}

#[tokio::test(start_paused = true)]
async fn ended_parent_times_a_new_streak_after_pending_and_requires_fresh_readiness() {
    let memory = MemoryBackend::default();
    let mut writer = create(&memory, Cipher::None).await;
    let scope = scope(1);
    let ended = |synced| Answer {
        payer: Some(ObservedPayer::ParentEnded),
        readiness: Some(OwnerReadiness {
            synced,
            configured: true,
        }),
        epoch_offset: 0,
    };
    let pending = Answer {
        payer: Some(ObservedPayer::ParentPending),
        readiness: None,
        epoch_offset: 0,
    };
    let evidence = Arc::new(Evidence(Mutex::new(vec![
        pending,
        ended(true),
        ended(false),
        ended(true),
        ended(true),
        ended(true),
    ])));
    let source = BudgetPayerSource(evidence.clone());
    let mut wait = Wait::new(None, [None; 3]);
    let mut check = Box::pin(wait.check(&mut writer, &scope, Some(&source), (true, false)));
    assert!(futures::poll!(&mut check).is_pending());
    for advance in [59_999, 1_000, 2_000, 59_999] {
        tokio::time::advance(Duration::from_millis(advance)).await;
        assert!(
            futures::poll!(&mut check).is_pending(),
            "an ended parent did not have 60 authoritative seconds"
        );
    }
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(matches!(
        check.await.unwrap(),
        Outcome::Refused(PayerFailure::Ended)
    ));
    assert!(evidence.0.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn armed_payer_recheck_accepts_relinked_parent_in_either_epoch() {
    for epoch_offset in [0, 1] {
        let memory = MemoryBackend::default();
        let mut writer = create(&memory, Cipher::None).await;
        let scope = scope(1);
        let pending = || Answer {
            payer: Some(ObservedPayer::ParentPending),
            readiness: None,
            epoch_offset: 0,
        };
        let linked = Answer {
            payer: Some(ObservedPayer::Linked(a())),
            readiness: None,
            epoch_offset,
        };
        let evidence = Arc::new(Evidence(Mutex::new(vec![pending(), pending(), linked])));
        let source = BudgetPayerSource(evidence);
        let mut wait = Wait::new(None, [None; 3]);
        let mut check = Box::pin(wait.check(&mut writer, &scope, Some(&source), (true, false)));
        assert!(futures::poll!(&mut check).is_pending());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(futures::poll!(&mut check).is_pending());
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(matches!(check.await.unwrap(), Outcome::Matched(_)));
    }
}
