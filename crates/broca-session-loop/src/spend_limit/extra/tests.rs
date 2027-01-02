use super::*;

use serde_json::json;

struct Tracker {
    since: Instant,
    ready_at: Duration,
    listing: watch::Sender<SpendCheckOwner>,
    wake: watch::Sender<()>,
    asks: Mutex<Vec<(Duration, SpendCheckOwner, Value)>>,
    late: Mutex<Option<LateCallHolds>>,
    must_wait: bool,
}

impl Tracker {
    fn new(ready_at: Duration) -> Self {
        Self {
            since: Instant::now(),
            ready_at,
            listing: watch::channel(SpendCheckOwner {
                issuer: "spending-tracker".into(),
                instance: Some("first".into()),
                running: true,
                accepts_unpriced: true,
                extends_unpriced: true,
                reports_limits: true,
                approves_runs: false,
                releases_unused: false,
                approves_at_placement: false,
            })
            .0,
            wake: watch::channel(()).0,
            asks: Mutex::default(),
            late: Mutex::default(),
            must_wait: true,
        }
    }

    fn times(&self) -> Vec<u64> {
        self.asks
            .lock()
            .unwrap()
            .iter()
            .map(|(at, _, _)| at.as_millis() as u64)
            .collect()
    }
}

#[async_trait::async_trait]
impl BudgetOwner for Tracker {
    fn must_wait_for_verdict(&self) -> bool {
        self.must_wait
    }

    fn spend_roster_changes(&self) -> Option<watch::Receiver<()>> {
        Some(self.wake.subscribe())
    }

    async fn spend_check_owner(&self) -> Option<SpendCheckOwner> {
        Some(self.listing.borrow().clone())
    }

    async fn exact_step_verdict(
        &self,
        found: &SpendCheckOwner,
        params: Value,
        guard: RecheckGuard<'_>,
        deadline: Instant,
        _payer: Option<crate::spend_limit::ExactPayer<'_>>,
    ) -> SpendCheckReply {
        self.asks
            .lock()
            .unwrap()
            .push((self.since.elapsed(), found.clone(), params));
        tokio::select! {
            biased;
            () = guard.cancel.cancelled() => SpendCheckReply::Unanswered,
            () = tokio::time::sleep_until(deadline) => SpendCheckReply::Unanswered,
            () = tokio::time::sleep_until(self.since + self.ready_at) => SpendCheckReply::Answer(Box::new(Verdict::allow())),
        }
    }

    async fn exact_call_verdict(
        &self,
        owner: &SpendCheckOwner,
        params: Value,
        _unpriced: bool,
        cancel: &CancellationToken,
        deadline: Instant,
        late: LateCallHolds,
    ) -> SpendCheckReply {
        *self.late.lock().unwrap() = Some(late);
        let guard = RecheckGuard {
            cancel,
            known_hold: None,
            confirm_removal: true,
            dispatch: ModelDispatch::NothingSent,
        };
        self.exact_step_verdict(owner, params, guard, deadline, None)
            .await
    }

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
        panic!("a waiting call must use the exact spending route")
    }
    async fn release(&self, _: crate::spend_limit::HoldRelease<'_>) -> bool {
        panic!("this Tracker opens no holds")
    }
}

fn question(id: &str) -> CallQuestion {
    let mut request = VerdictRequest::new(id, Kind::Model, 420)
        .with_card(CardPolicy::Never)
        .with_credential_id("vault-row");
    request.agent_id = Some("agent".into());
    request.project_id = Some("project".into());
    CallQuestion::Priced(request)
}

#[tokio::test(start_paused = true)]
async fn extra_spending_reuses_every_term_and_stops_at_sixty_seconds() {
    let tracker = Tracker::new(Duration::from_secs(60));
    let result = check_call(
        &tracker,
        None,
        question("recorded"),
        &CallSpendContext::default(),
        false,
    )
    .await;
    assert!(matches!(result, Err(error) if error.causes.is_none()));
    assert_eq!(tracker.since.elapsed(), Duration::from_secs(60));
    assert_eq!(
        tracker.times(),
        [0, 1000, 3000, 7000, 15_000, 30_000, 45_000]
    );
    for (_, _, ask) in tracker.asks.lock().unwrap().iter() {
        assert_eq!(
            ask,
            &json!({"request_id":"recorded", "kind":"model", "est_cost_nanos":420,
            "agent_id":"agent", "project_id":"project", "credential_id":"vault-row", "card":"never"})
        );
    }
}

#[tokio::test(start_paused = true)]
async fn extra_spending_uses_the_caller_deadline_even_during_an_attempt() {
    for (ready, allowed) in [(1099, true), (1101, false)] {
        let tracker = Tracker::new(Duration::from_millis(ready));
        let context = CallSpendContext {
            deadline: Some(tracker.since + Duration::from_millis(1100)),
            ..Default::default()
        };
        let result = check_call(&tracker, None, question("call"), &context, false).await;
        assert_eq!(matches!(result, Ok(Some(_))), allowed);
        assert_eq!(tracker.times(), [0, 1000]);
        assert_eq!(
            tracker.since.elapsed(),
            Duration::from_millis(ready.min(1100))
        );
    }
}

#[tokio::test(start_paused = true)]
async fn extra_spending_waits_sixty_seconds_at_most_when_the_caller_would_wait_longer() {
    let tracker = Tracker::new(Duration::from_secs(90));
    let context = CallSpendContext {
        deadline: Some(tracker.since + Duration::from_secs(600)),
        ..Default::default()
    };
    let result = check_call(&tracker, None, question("call"), &context, false).await;
    assert!(result.is_err());
    assert_eq!(tracker.since.elapsed(), Duration::from_secs(60));
}

#[tokio::test(start_paused = true)]
async fn extra_spending_wakes_for_a_changed_tracker_without_changing_the_question() {
    let tracker = Tracker::new(Duration::from_millis(550));
    let context = CallSpendContext::default();
    let changed = async {
        tokio::time::sleep(Duration::from_millis(400)).await;
        tracker.wake.send_replace(());
        tokio::time::sleep(Duration::from_millis(150)).await;
        tracker
            .listing
            .send_modify(|listed| listed.instance = Some("second".into()));
        tracker.wake.send_replace(());
    };
    let (result, ()) = tokio::join!(
        check_call(&tracker, None, question("call"), &context, false),
        changed
    );
    assert!(matches!(result, Ok(Some(_))));
    assert_eq!(tracker.times(), [0, 550]);
    let asks = tracker.asks.lock().unwrap();
    assert_ne!(asks[0].1.instance, asks[1].1.instance);
    assert_eq!(asks[0].2, asks[1].2);
}

#[tokio::test(start_paused = true)]
async fn extra_spending_accepts_an_answer_just_before_the_sixty_second_bound() {
    let tracker = Tracker::new(Duration::from_millis(59_999));
    let context = CallSpendContext::default();
    let back = async {
        tokio::time::sleep(Duration::from_millis(59_950)).await;
        tracker
            .listing
            .send_modify(|listed| listed.instance = Some("second".into()));
        tracker.wake.send_replace(());
    };
    let (result, ()) = tokio::join!(
        check_call(&tracker, None, question("call"), &context, false),
        back
    );
    assert!(matches!(result, Ok(Some(_))));
    assert_eq!(
        tracker.times(),
        [0, 1000, 3000, 7000, 15_000, 30_000, 45_000, 59_950]
    );
    assert_eq!(tracker.since.elapsed(), Duration::from_millis(59_999));
}

#[tokio::test]
async fn extra_spending_only_returns_each_unused_late_hold_once() {
    let (accepted, receiver) = watch::channel(Some(("owner".into(), "used".into())));
    let late = LateCallHolds {
        accepted: receiver,
        returned: Arc::default(),
        went_ahead: Arc::default(),
        waiting: None,
    };
    drop(accepted);
    let returning = |issuer: &str, hold: &str| late.clone().returning(issuer.into(), hold.into());
    let unused = Some(ModelDispatch::NothingSent);
    assert_eq!(returning("owner", "used").await, None);
    assert_eq!(returning("owner", "unused").await, unused);
    assert_eq!(returning("owner", "unused").await, None);
    assert_eq!(returning("another-owner", "used").await, unused);
}

#[tokio::test]
async fn waiting_repeat_late_reply_is_recoverable_until_stop_then_only_unknown_holds_return() {
    let stop = CancellationToken::new();
    let handled = Arc::default();
    let late = LateCallHolds::for_repeat(
        Some(("tracker".into(), "known".into())),
        stop.clone(),
        ModelDispatch::NothingSent,
        Arc::clone(&handled),
    );
    let returning = |hold: &str| late.clone().returning("tracker".into(), hold.into());
    assert_eq!(returning("could-replay").await, None);
    handled
        .lock()
        .unwrap()
        .insert(("tracker".into(), "accepted-after-timeout".into()));
    stop.cancel();
    assert_eq!(returning("known").await, None);
    assert_eq!(returning("accepted-after-timeout").await, None);
    assert_eq!(
        returning("could-replay").await,
        Some(ModelDispatch::NothingSent)
    );
    assert_eq!(returning("could-replay").await, None);
}

/// A hold that arrives after its question timed out is unused only when the call then ended
/// without a request.
#[tokio::test(start_paused = true)]
async fn extra_spending_calls_a_late_hold_unused_only_when_the_call_did_not_go_ahead() {
    for (must_wait, dispatch) in [
        (false, ModelDispatch::Unknown),
        (true, ModelDispatch::NothingSent),
    ] {
        let mut tracker = Tracker::new(Duration::from_secs(120));
        tracker.must_wait = must_wait;
        let context = CallSpendContext::default();
        let went_ahead = check_call(&tracker, None, question("call"), &context, false).await;
        assert_eq!(went_ahead.is_ok(), !must_wait);
        let late = tracker.late.lock().unwrap().take().expect("the call asked");
        assert_eq!(
            late.returning("spending-tracker".into(), "late".into())
                .await,
            Some(dispatch)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn extra_spending_cancelled_call_does_not_stop_a_concurrent_call() {
    let tracker = Tracker::new(Duration::from_secs(1));
    let stopped = CallSpendContext::default();
    let other = CallSpendContext::default();
    let stop = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        stopped.cancel.cancel();
    };
    let (stopped, live, ()) = tokio::join!(
        check_call(&tracker, None, question("stopped"), &stopped, false),
        check_call(&tracker, None, question("other"), &other, false),
        stop,
    );
    assert!(stopped.is_err());
    assert!(matches!(live, Ok(Some(_))));
    let asks = tracker.asks.lock().unwrap();
    let count = |id| {
        asks.iter()
            .filter(|(_, _, ask)| ask["request_id"] == id)
            .count()
    };
    assert_eq!((count("stopped"), count("other")), (1, 2));
}

#[tokio::test(start_paused = true)]
async fn extra_spending_known_none_bypasses_but_refresh_still_skips_an_outage() {
    let mut tracker = Tracker::new(Duration::from_secs(10));
    tracker.must_wait = false;
    let context = CallSpendContext::default();
    assert!(matches!(
        check_call(&tracker, None, question("call"), &context, false).await,
        Ok(None)
    ));
    assert!(
        check_call(&tracker, None, question("refresh"), &context, true)
            .await
            .is_err()
    );
    assert_eq!(tracker.times(), [0, 300]);
}
