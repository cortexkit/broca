use super::*;
use broca_session_store::record::{HarnessFrozen, HarnessThawed};

#[tokio::test]
async fn harness_freeze_disarms_and_cannot_rearm_a_live_spend_timer() {
    let allowance =
        || BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000));
    let progress = |fixture: &Fixture| {
        (
            fixture.executor.budget.requests.lock().unwrap().len(),
            fixture.count_sends(),
            fixture.actor.session.next_seq(),
        )
    };
    for frozen in [false, true] {
        let mut fixture = Fixture::new(
            &format!("live-spend-timer-{frozen}"),
            Lane::Api,
            vec![
                allowance(),
                BudgetReply::answer(Verdict::Pending {
                    limit: limit(20),
                    card_id: "example-card".into(),
                }),
                BudgetReply::answer(Verdict::Refuse { limit: limit(23) }),
                allowance(),
            ],
        )
        .await;
        fixture.start().await;
        let due = START + 60_000;
        assert_eq!(fixture.actor.spend_deadline(), Some(due));
        fixture.set_time(due);
        assert_eq!((fixture.actor.now_ms)(), due);
        if frozen {
            fixture
                .actor
                .append_own(Record::HarnessFrozen(HarnessFrozen {
                    move_id: "move-one".into(),
                    request_key: "freeze-one".into(),
                }))
                .await
                .unwrap();
            assert_eq!(
                fixture.actor.spend_deadline(),
                Some(due),
                "the same actor still has its timer before the wake"
            );
        }
        let before = progress(&fixture);
        assert_eq!((before.0, before.1), (2, 0));

        fixture.wake().await;
        let woken = progress(&fixture);
        if frozen {
            assert!(fixture.actor.spend_limit_timer.is_none());
            assert_eq!(woken, before, "a frozen wake must not ask, send, or write");
        } else {
            assert_eq!(fixture.actor.spend_deadline(), Some(RESET));
            assert_eq!((woken.0, woken.1), (3, 0));
        }

        // A separate arm attempt still sees the durable pause. In the control it changes the
        // reset deadline to an immediate recheck; it cannot put the disarmed timer back frozen.
        fixture.actor.arm_spend_limit(true).await;
        assert_eq!(
            progress(&fixture),
            woken,
            "arming itself must not ask, send, or write"
        );
        if frozen {
            assert!(fixture.actor.spend_limit_timer.is_none());
        } else {
            assert_eq!(fixture.actor.spend_deadline(), Some(due));
        }

        fixture.tick(RESET).await;
        let run = fixture.actor.session.operations().run.as_ref().unwrap();
        assert!(fixture.actor.spend_limit_timer.is_none());
        if frozen {
            assert_eq!(progress(&fixture), before);
            assert_eq!(run.paused, Some(broca_protocol::PauseReason::SpendLimit));
            assert!(run.finished.is_none());
        } else {
            let approved = progress(&fixture);
            assert_eq!((approved.0, approved.1), (4, 1));
            assert!(approved.2 > woken.2);
            assert_eq!(
                run.finished,
                Some(broca_protocol::RunFinishReason::Completed)
            );
        }
    }
}

#[tokio::test]
async fn harness_freeze_parks_a_spend_limit_even_when_a_verdict_would_release_it() {
    for frozen in [false, true] {
        let allowance =
            || BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000));
        let mut fixture = Fixture::new(
            &format!("spend-thaw-{frozen}"),
            Lane::Continuation,
            vec![allowance(), allowance()],
        )
        .await;
        fixture.start().await;
        assert_eq!(fixture.count_sends(), 1);
        fixture
            .executor
            .budget
            .release_lookups
            .lock()
            .unwrap()
            .push_back(allowance());
        let before = fixture.executor.budget.requests.lock().unwrap().len();
        let mut fixture = fixture
            .reopen_with(frozen.then(|| {
                Record::HarnessFrozen(HarnessFrozen {
                    move_id: "move-one".into(),
                    request_key: "freeze-one".into(),
                })
            }))
            .await;
        if frozen {
            assert_eq!(fixture.actor.spend_deadline(), None);
            let position = fixture.actor.session.next_seq();
            fixture.tick(START).await;
            assert_eq!(fixture.actor.spend_deadline(), None);
            assert_eq!(fixture.actor.session.next_seq(), position);
            let run = fixture.actor.session.operations().run.as_ref().unwrap();
            assert_eq!(run.paused, Some(broca_protocol::PauseReason::SpendLimit));
            assert!(run.finished.is_none());
            assert_eq!(fixture.count_sends(), 1);
            assert_eq!(
                fixture.executor.budget.requests.lock().unwrap().len(),
                before
            );
            fixture = fixture
                .reopen_with(Some(Record::HarnessThawed(HarnessThawed {
                    move_id: "move-one".into(),
                    request_key: "abort-one".into(),
                })))
                .await;
        }
        assert_eq!(fixture.actor.spend_deadline(), Some(START));
        fixture.tick(START).await;
        assert_eq!(fixture.count_sends(), 2);
        assert_eq!(
            fixture.executor.budget.requests.lock().unwrap().len(),
            before + 1
        );
        let run = fixture.actor.session.operations().run.as_ref().unwrap();
        assert_eq!(run.run_id, RUN);
        assert_eq!(
            run.finished,
            Some(broca_protocol::RunFinishReason::Completed)
        );
        fixture.tick(START).await;
        assert_eq!(fixture.count_sends(), 2);
    }
}

/// The coordinator freezes a chat that waits for a spending limit and then gives the move up. The
/// limit's timer stops and comes back, and the run goes on as if nobody had asked.
#[tokio::test]
async fn harness_freeze_and_its_abort_give_a_spend_timer_back() {
    for frozen in [false, true] {
        let allowance =
            || BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000));
        let mut fixture = Fixture::new(
            &format!("spend-abort-{frozen}"),
            Lane::Continuation,
            vec![allowance(), allowance()],
        )
        .await;
        fixture.start().await;
        let deadline = fixture.actor.spend_deadline();
        assert!(deadline.is_some());
        if frozen {
            let request = cortexkit_role_llm_runner::sealed::FreezeRequest::new("m", "freeze");
            let answer = fixture.actor.freeze_for_move(request).await.unwrap();
            assert_eq!(answer.paused.as_deref(), Some("spend_limit"));
            assert_eq!(fixture.actor.spend_deadline(), None);
            let abort = crate::harness_move::AbortRequest {
                move_id: "m".into(),
                request_key: "abort".into(),
            };
            assert!(fixture.actor.thaw(abort).await.unwrap());
            fixture.actor.go_on_after_thaw().await;
            assert!(fixture.actor.spend_deadline().is_some());
        }
        fixture
            .executor
            .budget
            .release_lookups
            .lock()
            .unwrap()
            .push_back(allowance());
        fixture.tick(RESET).await;
        assert_eq!(fixture.count_sends(), 2);
        let run = fixture.actor.session.operations().run.as_ref().unwrap();
        assert_eq!(
            run.finished,
            Some(broca_protocol::RunFinishReason::Completed)
        );
    }
}
