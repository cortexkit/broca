use super::*;
use broca_protocol::spend_budget::{Period, Scope, SpendLimit};
use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

const RUN: &str = "example-run";
const HOLD: &str = "example-hold";

struct Owner {
    replies: Mutex<VecDeque<(Duration, BudgetReply)>>,
    requests: Mutex<Vec<VerdictRequest>>,
    reserved: Mutex<BTreeMap<String, u64>>,
}

impl Owner {
    fn new(replies: impl IntoIterator<Item = BudgetReply>) -> Arc<Self> {
        Self::delayed(replies.into_iter().map(|reply| (Duration::ZERO, reply)))
    }

    fn delayed(replies: impl IntoIterator<Item = (Duration, BudgetReply)>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into_iter().collect()),
            requests: Mutex::new(Vec::new()),
            reserved: Mutex::new(BTreeMap::new()),
        })
    }
}

#[async_trait::async_trait]
impl BudgetOwner for Owner {
    fn metered(&self, _: &str, _: &str) -> bool {
        true
    }
    fn rates(&self, _: &str, _: &str) -> Option<CostSchedule> {
        None
    }
    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        request: VerdictRequest,
        _: Question,
        _: Instant,
    ) -> BudgetReply {
        self.requests.lock().unwrap().push(request.clone());
        let (delay, reply) = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted budget reply");
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        if matches!(
            reply,
            BudgetReply::Answer(Verdict::Allow {
                hold_id: Some(_),
                ..
            })
        ) {
            self.reserved
                .lock()
                .unwrap()
                .entry(request.request_id)
                .or_insert(request.est_cost_nanos);
        }
        reply
    }
    async fn release(&self, _: &str, _: String) -> bool {
        true
    }
}

fn session() -> BindIdentity {
    BindIdentity::new("/example", "budget", "session")
}

fn selection() -> AuthSelection {
    serde_json::from_value(
        serde_json::json!({"credential_id": "example-key", "auth_method": "apikey"}),
    )
    .unwrap()
}

fn held() -> BudgetReply {
    BudgetReply::Answer(Verdict::allow_with_hold(HOLD, 60_000))
}
fn unlimited() -> BudgetReply {
    BudgetReply::Answer(Verdict::allow())
}
fn limit() -> SpendLimit {
    SpendLimit::new(Scope::Overall, Period::Day, 20, 20, 60_000)
}
fn refuse() -> BudgetReply {
    BudgetReply::Answer(Verdict::Refuse { limit: limit() })
}
fn pending() -> BudgetReply {
    BudgetReply::Answer(Verdict::Pending {
        limit: limit(),
        card_id: "example-card".into(),
    })
}

#[tokio::test]
async fn spend_limit_audit_lost_first_reply_cannot_authorize_step_two() {
    // The owner placed the hold, but its first reply never reached the runner.
    let owner = Owner::new([BudgetReply::Unavailable, held(), refuse()]);
    let run = RunBudget::new(owner.clone(), session());
    assert!(run
        .check(None, RUN, &selection(), 1, 21, None)
        .await
        .is_none());
    let pause = run
        .check(None, RUN, &selection(), 2, 34, None)
        .await
        .expect("step two must check its own estimate");
    assert_eq!(pause.request_id, "example-run:step-2");
    let requests = owner.requests.lock().unwrap();
    assert_eq!(requests[0].est_cost_nanos, 0);
    assert_eq!(requests[1].request_id, RUN);
    assert_eq!(requests[1].est_cost_nanos, 0);
    assert_eq!(requests[2].hold_id.as_deref(), Some(HOLD));
}

#[tokio::test]
async fn spend_limit_audit_hold_first_placed_on_step_two_reserves_once_after_a_cut() {
    let owner = Owner::new([unlimited(), held(), held(), held(), held()]);
    let run = RunBudget::new(owner.clone(), session());
    assert!(run
        .check(None, RUN, &selection(), 1, 21, None)
        .await
        .is_none());
    assert!(run
        .check(None, RUN, &selection(), 2, 34, None)
        .await
        .is_none());
    drop(run);
    let cold = RunBudget::new(owner.clone(), session());
    assert!(cold
        .check(None, RUN, &selection(), 2, 34, None)
        .await
        .is_none());
    assert_eq!(owner.reserved.lock().unwrap().values().sum::<u64>(), 34);
    let requests = owner.requests.lock().unwrap();
    assert_eq!(requests[2], requests[4]);
    assert_eq!(requests[2].request_id, "example-run:step-2");
    assert_eq!(requests[3].est_cost_nanos, 0);
}

#[tokio::test]
async fn spend_limit_audit_open_is_attempted_again_after_a_failed_cold_check() {
    let owner = Owner::new([BudgetReply::Unavailable, held(), pending()]);
    let cold = RunBudget::new(owner.clone(), session());
    assert!(cold
        .check(None, RUN, &selection(), 2, 21, None)
        .await
        .is_none());
    let pause = cold
        .check(None, RUN, &selection(), 3, 34, None)
        .await
        .expect("step three still extends a recovered hold");
    assert_eq!(pause.request_id, "example-run:step-3");
    assert_eq!(pause.detail.card_id.as_deref(), Some("example-card"));
    let requests = owner.requests.lock().unwrap();
    assert_eq!(requests[0], requests[1]);
    assert_eq!(requests[1].est_cost_nanos, 0);
}

#[tokio::test]
async fn spend_limit_audit_a_cold_open_refusal_is_the_pause_answer() {
    for (reply, card) in [(refuse(), None), (pending(), Some("example-card"))] {
        let owner = Owner::new([reply, unlimited()]);
        let cold = RunBudget::new(owner.clone(), session());
        let pause = cold
            .check(None, RUN, &selection(), 2, 34, None)
            .await
            .expect("a refusal on the open ask still parks the run");
        assert_eq!(pause.request_id, RUN);
        assert_eq!(pause.question, SpendLimitQuestion::BudgetOwner);
        assert_eq!(pause.detail.limit, limit());
        assert_eq!(pause.detail.card_id.as_deref(), card);
        assert_eq!(owner.requests.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn spend_limit_audit_cold_extension_wakes_when_open_finds_no_limit() {
    let owner = Owner::new([unlimited()]);
    let cold = RunBudget::new(owner.clone(), session());
    let held = Quote {
        request: request("example-run:step-2", &selection(), 34),
        reprice_usage: None,
    };
    assert!(matches!(
        cold.recheck(None, RUN, 2, held).await,
        Recheck::Ready
    ));
    assert_eq!(owner.requests.lock().unwrap().len(), 1);
    assert!(cold.is_checked(2));
}

#[tokio::test(start_paused = true)]
async fn spend_limit_audit_both_verdicts_share_one_dispatch_deadline() {
    let delay = Duration::from_millis(200);
    let owner = Owner::delayed([(delay, held()), (delay, held())]);
    let cold = RunBudget::new(owner.clone(), session());
    let selection = selection();
    let check = cold.check(None, RUN, &selection, 2, 34, None);
    tokio::pin!(check);
    assert!(futures::poll!(&mut check).is_pending());
    tokio::time::advance(delay).await;
    assert!(futures::poll!(&mut check).is_pending());
    assert_eq!(owner.requests.lock().unwrap().len(), 2);
    tokio::time::advance(Duration::from_millis(100)).await;
    assert!(matches!(
        futures::poll!(&mut check),
        std::task::Poll::Ready(None)
    ));
}

#[tokio::test(start_paused = true)]
async fn spend_limit_recheck_audit_timed_out_extension_does_not_spend_the_next_deadline_reopening()
{
    let owner = Owner::delayed([
        (Duration::ZERO, held()),
        (Duration::from_millis(301), held()),
        (Duration::from_millis(200), refuse()),
    ]);
    let budget = RunBudget::new(owner.clone(), session());
    assert!(budget
        .check(None, RUN, &selection(), 1, 21, None)
        .await
        .is_none());
    let pause = budget
        .check(None, RUN, &selection(), 2, 34, None)
        .await
        .expect("the next extension still gets a verdict");
    assert_eq!(pause.request_id, "example-run:step-2");
    let requests = owner.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[2].hold_id.as_deref(), Some(HOLD));
    assert_eq!(requests[2].est_cost_nanos, 34);
}

#[tokio::test]
async fn spend_limit_unknown_scope_refusal_pauses_and_round_trips() {
    use broca_session_store::record::{Pause, Record};

    let wire = br#"{"decision":"refuse","limit":{"scope":"workspace","id":"example-workspace","period":"day","limit_nanos":20,"spent_nanos":19,"resets_at_ms":60000}}"#;
    let refusal: Verdict =
        serde_json::from_slice(wire).expect("an unfamiliar scope is still a budget answer");
    let owner = Owner::new([held(), BudgetReply::Answer(refusal)]);
    let budget = RunBudget::new(owner, session());
    let evidence = budget
        .check(None, RUN, &selection(), 1, 21, None)
        .await
        .expect("the refused step must pause, not send");
    assert_eq!(evidence.detail.limit.scope.as_str(), "workspace");
    assert_eq!(evidence.request_id, "example-run:step-1");
    let bytes = Record::Pause(Pause {
        run_id: RUN.into(),
        reason: broca_protocol::PauseReason::SpendLimit,
        ts_ms: Some(1_000),
        error: None,
        account_limit: None,
        spend_limit: Some(evidence.clone()),
    })
    .encode_body();
    let decoded = Record::decode(77, &bytes).unwrap();
    let Record::Pause(pause) = &decoded else {
        panic!("expected a Pause")
    };
    assert_eq!(pause.spend_limit.as_deref(), Some(evidence.as_ref()));
    assert_eq!(decoded.encode_body(), bytes);
}
