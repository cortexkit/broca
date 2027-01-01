use super::*;
use crate::spend_limit::{BudgetReply, HoldRelease, Question};
use broca_protocol::spend_budget::VerdictRequest;
use broca_protocol::SessionScope;
use std::sync::Mutex;
use tokio::time::Instant;

#[derive(Default)]
struct Tracker {
    releases: Mutex<Vec<(String, ModelDispatch)>>,
    issuers: Mutex<Vec<Option<String>>>,
    release_seen: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl BudgetOwner for Tracker {
    fn needs_check(&self, _: &broca_records::record::AuthSelection) -> bool {
        false
    }

    fn rates(&self, _: &str, _: &str) -> Option<broca_provider::spec::CostSchedule> {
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
        panic!("a known call hold needs no verdict")
    }

    async fn release(&self, release: HoldRelease<'_>) -> bool {
        self.releases
            .lock()
            .unwrap()
            .push((release.hold_id.into(), release.dispatch));
        let issuer = release.issuer.map(str::to_owned);
        self.issuers.lock().unwrap().push(issuer);
        self.release_seen.notify_one();
        true
    }
}

#[tokio::test]
async fn side_question_reservation_distinguishes_stop_from_a_failed_call() {
    let owner = Arc::new(Tracker::default());
    let who = BindIdentity::new("chat", "runner", "side-question");
    let stopped = Reservation::new(
        owner.clone(),
        who.clone(),
        "stop".into(),
        Some("unused".into()),
    );
    drop(stopped);
    broca_test_support::wait_for(
        "release an abandoned call's hold",
        owner.release_seen.notified(),
        || "no release was observed".into(),
    )
    .await;

    let failed = Reservation::new(owner.clone(), who, "fail".into(), Some("used".into()));
    failed.mark_model_sent();
    // Transport failure doesn't change what was known at handoff.
    failed.release().await;
    assert_eq!(
        *owner.releases.lock().unwrap(),
        [
            ("unused".into(), ModelDispatch::NothingSent),
            ("used".into(), ModelDispatch::Sent),
        ]
    );
}

/// Another service may have taken over since the answer, and it doesn't know the hold.
#[tokio::test]
async fn extra_spending_gives_a_hold_back_to_the_service_that_issued_it() {
    for issuer in [Some("spending-tracker"), None] {
        let owner = Arc::new(Tracker::default());
        Reservation::at(
            owner.clone(),
            BindIdentity::new("/project", "broca", "chat"),
            "question".into(),
            Some("hold".into()),
            issuer,
        )
        .release()
        .await;
        assert_eq!(*owner.issuers.lock().unwrap(), [issuer.map(str::to_owned)]);
    }
}
