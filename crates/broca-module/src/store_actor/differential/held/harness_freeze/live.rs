//! The real freeze and abort on a chat whose run waits on held calls or resumes from them.

use super::super::release;
use super::*;
use crate::store_actor::differential::held::intake::Intake;

/// Asks through the registry, as a route does: a frozen chat holds no actor open, so the one that
/// took the last request may have closed.
async fn ask(side: &Side, request: MoveRequest) -> MoveAnswer {
    let caller = MoveCaller {
        principal: Some(owner()),
        scope: broca_protocol::SendScope::Unstamped,
    };
    let answer = side.registry.route_harness_move(&side.key, caller, request);
    answer.await.unwrap()
}

async fn freeze_as(side: &Side, name: &str) -> FreezeAnswer {
    let request = FreezeRequest::new(format!("move-{name}"), format!("freeze-{name}"));
    match ask(side, MoveRequest::Freeze(request)).await {
        MoveAnswer::Freeze(answer) => answer,
        MoveAnswer::Aborted => panic!("a freeze is answered as one"),
    }
}

async fn abort_first(side: &Side) {
    let request = AbortRequest {
        move_id: "move-one".into(),
        request_key: "abort-one".into(),
    };
    let answer = ask(side, MoveRequest::Abort(request)).await;
    assert_eq!(answer, MoveAnswer::Aborted);
}

async fn view(side: &Side) -> Vec<Record> {
    let runtime = side.registry.store_runtime().unwrap();
    let view = runtime.current_view(&side.key).await.unwrap().unwrap();
    let records = view.records_from(0).await.unwrap();
    // An idle chat closes after a moment, and the next question opens it again. That leaves a
    // record of its own, which says nothing about the run.
    records
        .into_iter()
        .map(|(_, record)| record)
        .filter(|record| !matches!(record, Record::WriterOpened(_)))
        .collect()
}

async fn parked() -> Side {
    let steps = vec![
        crate::store_actor::tests::read_step("m1"),
        crate::store_actor::tests::text_step("m2", "done"),
    ];
    let side = Side::for_person(steps).await;
    side.send().await;
    side.idle().await;
    side
}

async fn until_frozen_idle(side: &Side) -> FreezeAnswer {
    broca_test_support::wait_until("the frozen chat is idle", || async {
        let answer = freeze_as(side, "one").await;
        if answer.idle {
            Ok(answer)
        } else {
            Err(format!("{answer:?}"))
        }
    })
    .await
}

fn completed(records: &[Record]) -> usize {
    let ends = |record: &&Record| {
        matches!(record, Record::RunEnd(end)
            if end.reason == broca_protocol::RunFinishReason::Completed)
    };
    records.iter().filter(ends).count()
}

/// A run that waits for a person's approval never ends by itself under a freeze, so the answer says
/// why it waits. The approved call's answer is kept, and after the abort the run takes it and ends.
#[tokio::test]
async fn a_freeze_reports_a_call_held_for_a_person_and_the_abort_lets_its_answer_through() {
    let side = parked().await;
    let answer = freeze_as(&side, "one").await;
    assert_eq!(answer.paused.as_deref(), Some("tool_held"));
    assert!(!answer.idle && answer.queued == 0 && answer.through.is_none());
    let rig = Intake::new(&side).await;
    rig.feed.entries.lock().unwrap().truncate(1);
    rig.tick().await;
    assert_eq!(
        freeze_as(&side, "one").await,
        answer,
        "a saved answer starts nothing"
    );
    assert_eq!(side.executor.provider.inner.calls().len(), 1);

    side.registry.enable_restart_resumes();
    abort_first(&side).await;
    side.idle().await;
    assert_eq!(completed(&view(&side).await), 1);
    assert_eq!(side.executor.provider.inner.calls().len(), 2);
    assert!(side.registry.stop_and_seal().await);
}

fn saved(records: &[Record]) -> usize {
    let is_saved = |record: &&Record| matches!(record, Record::HarnessHeldResult(_));
    records.iter().filter(is_saved).count()
}

/// A tool that works longer than its call answers with a late result. The run waits for nobody, so
/// the answer names no pause, the result takes the run to its end under the freeze, and the chat is
/// idle after it. A process killed while the run waits changes nothing.
#[tokio::test]
async fn a_tools_late_result_finishes_the_run_under_the_freeze() {
    for killed in [false, true] {
        let steps = || {
            vec![
                crate::store_actor::tests::read_step("m1"),
                crate::store_actor::tests::text_step("m2", "done"),
            ]
        };
        let first = Side::new(true, Cipher::None, steps()).await;
        first.send().await;
        first.idle().await;
        let answer = freeze_as(&first, "one").await;
        assert_eq!((answer.idle, answer.paused), (false, None));
        let side = if killed {
            first.restarted().await
        } else {
            first
        };
        assert_eq!(freeze_as(&side, "one").await.paused, None);

        let rig = Intake::new(&side).await;
        rig.feed.entries.lock().unwrap().truncate(1);
        rig.tick().await;
        let idle = until_frozen_idle(&side).await;
        assert_eq!((idle.queued, &idle.paused), (0, &None));
        let records = view(&side).await;
        assert_eq!((completed(&records), saved(&records)), (1, 0));
        assert_eq!(
            side.executor.tools.0.load(Ordering::SeqCst),
            1,
            "the call was sent once"
        );

        // The provider hands the same result over again. The chat stays idle and unchanged.
        let sent = side.executor.provider.inner.calls().len();
        rig.store.forget_cursor("tools").unwrap();
        rig.tick().await;
        assert_eq!(freeze_as(&side, "one").await, idle);
        assert_eq!(completed(&view(&side).await), 1);
        assert_eq!(side.executor.provider.inner.calls().len(), sent);
        assert!(side.registry.stop_and_seal().await);
    }
}

/// One call of a batch waits for a person and one for its tool. The run can't go on without the
/// person, so it is named and stays still, and both results are kept, whichever comes first. The
/// person's answer alone doesn't start it either, and a restart changes nothing. After the abort
/// the run takes both and ends.
#[tokio::test]
async fn a_batch_that_waits_for_a_person_and_a_tool_stays_until_the_abort() {
    for order in [["c1", "c2"], ["c2", "c1"]] {
        let steps = vec![
            release::two_reads("m1"),
            crate::store_actor::tests::text_step("m2", "done"),
        ];
        let first = Side::new(true, Cipher::None, steps).await;
        *first.executor.tools.6.lock().unwrap() = vec!["c2"];
        first.send().await;
        first.idle().await;
        let answer = freeze_as(&first, "one").await;
        assert_eq!(answer.paused.as_deref(), Some("tool_held"));
        for (at, call) in order.into_iter().enumerate() {
            let rig = Intake::for_key(&first, release::held_key(&first, call)).await;
            rig.feed.entries.lock().unwrap().truncate(1);
            rig.tick().await;
            assert_eq!(saved(&view(&first).await), at + 1);
            assert_eq!(freeze_as(&first, "one").await, answer);
        }
        assert_eq!(first.executor.provider.inner.calls().len(), 1);

        let side = first.restarted().await;
        side.registry.enable_restart_resumes();
        assert_eq!(freeze_as(&side, "one").await, answer);
        assert_eq!(completed(&view(&side).await), 0);
        abort_first(&side).await;
        broca_test_support::wait_until("the run takes both results", || async {
            match completed(&view(&side).await) {
                1 => Ok(()),
                other => Err(format!("{other} ends")),
            }
        })
        .await;
        side.idle().await;
        assert_eq!(side.executor.provider.inner.calls().len(), 1);
        assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 2);
        assert!(side.registry.stop_and_seal().await);
        assert!(first.registry.stop_and_seal().await);
    }
}

/// A freeze can land after a thawed run was started again and before it took its saved answer.
/// The run is a running turn by then: it takes the answer and goes to its end, and the freeze is
/// idle after it.
#[tokio::test]
async fn a_freeze_lets_a_run_that_is_resuming_finish() {
    let side = parked().await;
    freeze_as(&side, "one").await;
    let rig = Intake::new(&side).await;
    rig.feed.entries.lock().unwrap().truncate(1);
    rig.tick().await;

    let cut = RunCut::default();
    *side.executor.before_resume.lock().unwrap() = Some(cut.clone());
    side.registry.enable_restart_resumes();
    abort_first(&side).await;
    cut.wait("the run is resuming").await;
    let answer = freeze_as(&side, "two").await;
    assert!(!answer.idle);
    assert_eq!(answer.paused, None, "the run goes on");
    cut.proceed.notify_one();

    let idle = broca_test_support::wait_until("the resumed run ends", || async {
        let answer = freeze_as(&side, "two").await;
        if answer.idle || answer.paused.is_some() {
            Ok(answer)
        } else {
            Err(format!("{answer:?}"))
        }
    })
    .await;
    assert!(idle.idle, "{idle:?}");
    let records = view(&side).await;
    assert_eq!(completed(&records), 1);
    assert_eq!(
        side.executor.saved_resume_attempts.load(Ordering::SeqCst),
        1
    );
    assert_eq!(side.executor.provider.inner.calls().len(), 2);
    assert!(side.registry.stop_and_seal().await);
}

/// The answer names a pause only when the run needs a person: not one for a restart, and not one for
/// an account limit whose end isn't known to be far away. Asking again changes nothing. A cancelled
/// run ends whatever it waited for, and the chat is idle.
#[tokio::test]
async fn a_freeze_names_a_pause_that_needs_a_person_and_a_cancel_ends_any() {
    use broca_protocol::PauseReason;
    for reason in [
        PauseReason::AuthRequired,
        PauseReason::AccountLimit,
        PauseReason::SpendLimit,
        PauseReason::Restart,
    ] {
        let steps = vec![crate::store_actor::tests::auth_failure()];
        let side = Side::for_person(steps).await;
        *side.executor.pause_as.lock().unwrap() =
            (reason != PauseReason::AuthRequired).then_some(reason);
        side.send().await;
        side.idle().await;
        let answer = freeze_as(&side, "one").await;
        let person = matches!(reason, PauseReason::AuthRequired | PauseReason::SpendLimit);
        assert_eq!(answer.paused.as_deref(), person.then_some(reason.as_str()));
        assert!(!answer.idle);
        if person {
            side.registry.enable_restart_resumes();
        }
        let before = view(&side).await.len();
        assert_eq!(freeze_as(&side, "one").await, answer);
        assert_eq!(view(&side).await.len(), before, "{reason:?}");

        side.registry
            .route_cancel(&side.key, RunId("r1".into()))
            .await
            .unwrap();
        until_frozen_idle(&side).await;
        assert!(side.registry.stop_and_seal().await);
    }
}
