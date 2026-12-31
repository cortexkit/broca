use super::Reservation;
use crate::spend_limit::{
    AuthSelection, BindIdentity, BudgetOwner, BudgetReply, CostSchedule, Question, SessionScope,
    VerdictRequest,
};
use std::sync::{Arc, Mutex};
use tokio::time::Instant;

#[derive(Default)]
struct Releases(Mutex<Vec<(String, String, Option<String>)>>);

#[async_trait::async_trait]
impl BudgetOwner for Releases {
    fn needs_check(&self, _: &AuthSelection) -> bool {
        true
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
        panic!("a known hold needs no lookup")
    }
    async fn release(&self, request: &str, hold: String) -> bool {
        self.0.lock().unwrap().push((request.into(), hold, None));
        true
    }
    async fn release_at(&self, request: &str, hold: String, issuer: &str) -> bool {
        let release = (request.into(), hold, Some(issuer.into()));
        self.0.lock().unwrap().push(release);
        true
    }
}

/// Another service may have taken over since the answer, and it doesn't know the hold.
#[tokio::test]
async fn extra_spending_gives_a_hold_back_to_the_service_that_issued_it() {
    for issuer in [Some("spending-tracker"), None] {
        let owner = Arc::<Releases>::default();
        Reservation::at(
            owner.clone(),
            BindIdentity::new("/project", "broca", "chat"),
            "question".into(),
            Some("hold".into()),
            issuer,
        )
        .release()
        .await;
        let expected = ("question".into(), "hold".into(), issuer.map(str::to_owned));
        assert_eq!(*owner.0.lock().unwrap(), [expected]);
    }
}
