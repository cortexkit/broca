use super::*;
use broca_test_support::wait_for;
use tokio::sync::Notify;

const RUN: &str = "example-run";
const KNOWN: &str = "initial-hold";
const NEW: &str = "new-hold";

#[derive(Debug, PartialEq, Eq)]
enum Asked {
    Priced(String, Option<String>),
    Unpriced(String, Option<String>),
}

#[derive(Default)]
struct Owner {
    cancel: CancellationToken,
    cancel_on_open: bool,
    late_unpriced_hold: Option<&'static str>,
    entered: Notify,
    answer: Notify,
    answered: Notify,
    released: Notify,
    asked: Mutex<Vec<Asked>>,
    holds: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl BudgetOwner for Owner {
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
        request: VerdictRequest,
        question: Question,
        _: Instant,
    ) -> BudgetReply {
        assert!(question == Question::Paused);
        self.asked
            .lock()
            .unwrap()
            .push(Asked::Priced(request.request_id, request.hold_id));
        if self.cancel_on_open {
            self.cancel.cancel();
        }
        BudgetReply::answer(Verdict::allow_with_hold(NEW, 60_000))
    }

    async fn unpriced_verdict(
        &self,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        request: UnpricedVerdictRequest,
        question: Question,
        _: Instant,
    ) -> Option<BudgetReply> {
        assert!(question == Question::Paused);
        self.asked
            .lock()
            .unwrap()
            .push(Asked::Unpriced(request.request_id, request.hold_id));
        if let Some(hold) = self.late_unpriced_hold {
            self.entered.notify_one();
            self.answer.notified().await;
            self.answered.notify_one();
            return Some(BudgetReply::answer(Verdict::allow_with_hold(hold, 60_000)));
        }
        // This form is unsupported, but cancellation has already arrived when the
        // caller would normally go on to ask the priced question instead.
        self.cancel.cancel();
        None
    }

    async fn release(&self, release: crate::spend_limit::HoldRelease<'_>) -> bool {
        let run_id = release.run_id;
        let hold = release.hold_id.to_owned();
        assert_eq!(run_id, RUN);
        self.holds.lock().unwrap().push(hold);
        self.released.notify_one();
        true
    }
}

fn budget(owner: &Arc<Owner>) -> RunBudget {
    RunBudget::new(
        owner.clone(),
        BindIdentity {
            project_root: "/example".into(),
            harness: "example".into(),
            session: "example".into(),
        },
    )
}

fn quote(unpriced: bool) -> Quote {
    Quote {
        request: VerdictRequest::new(RUN, Kind::Model, 10),
        unpriced,
        reprice_usage: None,
    }
}

fn unpriced() -> Asked {
    Asked::Unpriced(full_unpriced_step_id(RUN, 1), Some(KNOWN.into()))
}

#[tokio::test]
async fn pre_cancelled_recheck_starts_no_verdict() {
    for unpriced in [false, true] {
        let owner = Arc::new(Owner::default());
        let budget = budget(&owner);
        if unpriced {
            budget.learn_hold(KNOWN.into());
        }
        owner.cancel.cancel();
        assert!(matches!(
            budget
                .recheck(None, RUN, 1, quote(unpriced), &owner.cancel, false)
                .await,
            Recheck::Waiting
        ));
        assert!(owner.asked.lock().unwrap().is_empty());
        assert!(owner.holds.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn cancellation_before_extension_returns_open_hold_without_extending_it() {
    let owner = Arc::new(Owner {
        cancel_on_open: true,
        ..Default::default()
    });
    let budget = budget(&owner);
    assert!(matches!(
        budget
            .recheck(None, RUN, 1, quote(false), &owner.cancel, false)
            .await,
        Recheck::Waiting
    ));
    assert_eq!(
        *owner.asked.lock().unwrap(),
        [Asked::Priced(RUN.into(), None)]
    );
    budget.release_abandoned_hold(RUN);
    wait_for(
        "release of the opened hold",
        owner.released.notified(),
        || NEW.into(),
    )
    .await;
    assert_eq!(*owner.holds.lock().unwrap(), [NEW]);
}

#[tokio::test]
async fn cancellation_before_priced_fallback_asks_only_the_unpriced_form() {
    let owner = Arc::new(Owner::default());
    let budget = budget(&owner);
    budget.learn_hold(KNOWN.into());
    assert!(matches!(
        budget
            .recheck(None, RUN, 1, quote(true), &owner.cancel, false)
            .await,
        Recheck::Waiting
    ));
    assert_eq!(*owner.asked.lock().unwrap(), [unpriced()]);
}

#[tokio::test(start_paused = true)]
async fn cancelled_unpriced_reply_releases_only_a_new_hold() {
    for late_hold in [KNOWN, NEW] {
        let owner = Arc::new(Owner {
            late_unpriced_hold: Some(late_hold),
            ..Default::default()
        });
        let budget = Arc::new(budget(&owner));
        budget.learn_hold(KNOWN.into());
        let recheck = tokio::spawn({
            let budget = budget.clone();
            let cancel = owner.cancel.clone();
            async move {
                budget
                    .recheck(None, RUN, 1, quote(true), &cancel, false)
                    .await
            }
        });
        wait_for(
            "unpriced verdict to enter the owner",
            owner.entered.notified(),
            || late_hold.into(),
        )
        .await;
        owner.cancel.cancel();
        assert!(matches!(
            wait_for("cancelled recheck to stop waiting", recheck, || late_hold
                .into())
            .await
            .unwrap(),
            Recheck::Waiting
        ));
        budget.release_abandoned_hold(RUN);
        wait_for(
            "release of the known hold",
            owner.released.notified(),
            || late_hold.into(),
        )
        .await;
        assert_eq!(*owner.holds.lock().unwrap(), [KNOWN]);

        owner.answer.notify_one();
        wait_for(
            "the unpriced verdict to return",
            owner.answered.notified(),
            || late_hold.into(),
        )
        .await;
        if late_hold != KNOWN {
            wait_for(
                "release of the late new hold",
                owner.released.notified(),
                || late_hold.into(),
            )
            .await;
        }
        tokio::time::sleep(CHECK_BOUND).await;
        let expected = if late_hold == KNOWN {
            vec![KNOWN]
        } else {
            vec![KNOWN, NEW]
        };
        assert_eq!(*owner.holds.lock().unwrap(), expected);
        assert_eq!(*owner.asked.lock().unwrap(), [unpriced()]);
    }
}
