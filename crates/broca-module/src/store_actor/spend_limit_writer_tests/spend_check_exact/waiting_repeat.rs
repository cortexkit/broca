use super::super::declined::detail as decline_detail;
use super::*;
use crate::store_actor::spend_limit_pause::{repeat_answer, REPEAT_IN_TEST};
use broca_records::record::RunCancelAt;
use broca_session_loop::spend_limit::ModelDispatch;
use broca_session_store::record::{HarnessFrozen, HarnessThawed};
use broca_test_support::wait_for;

const FIRST_REPEAT: u64 = START + 2_000;
const LATE_RESET: u64 = START + 7_200_000;

fn card(id: &str) -> SpendCheckReply {
    SpendCheckReply::Answer(Box::new(Verdict::Pending {
        limit: SpendLimit::new(Scope::Overall, Period::Day, 20, 21, LATE_RESET),
        card_id: id.into(),
    }))
}

async fn waiting(name: &str, lane: Lane, replies: Vec<SpendCheckReply>) -> Fixture {
    let mut f = fixture(name, lane, Cipher::None, replies).await;
    REPEAT_IN_TEST.scope((), f.start()).await;
    f
}

async fn receive(f: &mut Fixture) {
    let answer = wait_for(
        "receive the spending question's answer",
        repeat_answer(&mut f.actor.spend_limit_timer),
        || "the repeat did not produce an event".into(),
    )
    .await;
    f.actor
        .take_repeat_answer(Some(answer.expect("the repeat returned normally")));
}

async fn repeat_at(f: &mut Fixture, at: u64) {
    f.set_time(at);
    assert_eq!(f.actor.spend_event_deadline(), Some(at));
    f.actor.spend_timer_due().await;
    assert!(f.actor.run.is_none(), "the repeat is not a turn");
    receive(f).await;
}

async fn finish_wake(f: &mut Fixture) {
    REPEAT_IN_TEST
        .scope((), async {
            f.actor.spend_timer_due().await;
            if f.actor.run.is_some() {
                f.actor.run_current_to_end().await;
            }
        })
        .await;
}

#[tokio::test]
async fn waiting_repeat_approval_takes_one_hold_and_sends_one_model_request() {
    let mut f = waiting(
        "repeat-yes",
        Lane::Api,
        vec![
            card("original"),
            allow(Some("first-hold")),
            allow(Some("first-hold")),
        ],
    )
    .await;
    let seq = f.actor.session.next_seq();
    repeat_at(&mut f, FIRST_REPEAT).await;
    assert_eq!(f.actor.session.next_seq(), seq);
    assert_eq!(f.count_sends(), 0);
    assert_eq!(f.actor.spend_event_deadline(), Some(FIRST_REPEAT));
    finish_wake(&mut f).await;
    assert_eq!(f.count_sends(), 1);
    let asks = asked(&f);
    assert_eq!(asks.len(), 3);
    assert_eq!(asks, vec![asks[0].clone(); 3]);
    assert_eq!(
        *f.executor.budget.released.lock().unwrap(),
        [(RUN.into(), "first-hold".into())]
    );
}

#[tokio::test]
async fn waiting_repeat_decline_uses_the_turns_own_terminal_reason() {
    let mut f = waiting(
        "repeat-no",
        Lane::Api,
        vec![card("original"), declined::refused("declined")],
    )
    .await;
    repeat_at(&mut f, FIRST_REPEAT).await;
    finish_wake(&mut f).await;
    declined::terminal(&f, false).await;
    assert_eq!(f.count_sends(), 0);
    let asks = asked(&f);
    assert_eq!(asks, vec![asks[0].clone(); 2]);
}

#[tokio::test]
async fn waiting_repeat_crash_before_decline_wake_reasks_and_closes_the_same_way() {
    let replies = || {
        vec![
            card("original"),
            declined::refused("declined"),
            declined::refused("declined"),
        ]
    };
    let mut f = waiting("repeat-no-crash", Lane::Api, replies()).await;
    repeat_at(&mut f, FIRST_REPEAT).await;
    let mut f = REPEAT_IN_TEST.scope((), f.reopen()).await;
    finish_wake(&mut f).await;
    declined::terminal(&f, false).await;
    let asks = asked(&f);
    assert_eq!(asks, vec![asks[0].clone(); 3]);
    assert_eq!(f.count_sends(), 0);
}

#[tokio::test]
async fn waiting_repeat_wake_ignores_a_decline_from_another_pause_or_different_terms() {
    use broca_session_loop::spend_limit::RepeatedDecline;
    use broca_session_store::record::{StepSpendQuestion, StepSpendQuestionInput};
    for (name, other_pause) in [("repeat-stale-seq", true), ("repeat-stale-terms", false)] {
        let mut f = waiting(name, Lane::Api, vec![card("original"), allow(None)]).await;
        let (seq, _) = f.actor.session.newest_pause(RUN).await.unwrap().unwrap();
        let run = f.actor.unfinished_run().unwrap();
        let saved = run.step_spend_question().unwrap();
        let question = if other_pause {
            saved.clone()
        } else {
            StepSpendQuestion::new(
                StepSpendQuestionInput {
                    run_id: saved.run_id().to_owned(),
                    step_id: saved.step_id(),
                    placement_id: saved.placement_id().to_owned(),
                    issuer: saved.issuer().to_owned(),
                    started_at_ms: saved.started_at_ms(),
                    credential_id: saved.credential_id().to_owned(),
                    phase: saved.phase(),
                },
                r#"{"est_cost_nanos":42,"kind":"model"}"#,
            )
            .unwrap()
        };
        assert_eq!(saved.wire_request_id(), question.wire_request_id());
        assert_eq!(&question == saved, other_pause);
        let budget = f
            .actor
            .budget_for(&RunId(RUN.into()), StoreRunMode::RecheckSpendLimit)
            .await
            .unwrap();
        budget.stage_repeated_decline(
            seq + u64::from(other_pause),
            RepeatedDecline::Tracker(
                Arc::new(question),
                broca_protocol::SpendDeclined::from_answer(&decline_detail()).unwrap(),
            ),
        );
        f.set_time(START + 60_000);
        f.actor.wake_spend_limit().await;
        f.actor.run_current_to_end().await;
        assert_eq!(asked(&f).len(), 2);
        assert_eq!(f.count_sends(), 1);
    }
}

#[tokio::test]
async fn waiting_repeat_taken_back_card_wakes_for_the_turn_to_handle_it() {
    let mut f = waiting(
        "repeat-taken-back",
        Lane::Api,
        vec![
            card("original"),
            declined::refused("card_withdrawn"),
            declined::refused("declined"),
        ],
    )
    .await;
    repeat_at(&mut f, FIRST_REPEAT).await;
    assert_eq!(f.actor.spend_event_deadline(), Some(FIRST_REPEAT));
    finish_wake(&mut f).await;
    declined::terminal(&f, false).await;
    assert_eq!(f.count_sends(), 0);
}

#[tokio::test]
async fn waiting_repeat_taken_back_card_uses_the_turns_new_cardless_baseline() {
    let full = || {
        SpendCheckReply::Answer(Box::new(Verdict::Refuse {
            limit: SpendLimit::new(Scope::Overall, Period::Day, 20, 21, LATE_RESET),
        }))
    };
    let mut f = waiting(
        "repeat-cardless-baseline",
        Lane::Api,
        vec![card("original"), full(), full(), full()],
    )
    .await;
    let pause = f.actor.session.newest_pause(RUN).await.unwrap();
    repeat_at(&mut f, FIRST_REPEAT).await;
    assert_eq!(f.actor.spend_event_deadline(), Some(FIRST_REPEAT));
    finish_wake(&mut f).await;
    assert_eq!(f.actor.session.newest_pause(RUN).await.unwrap(), pause);
    assert_eq!(f.actor.live_spend_limit().unwrap().card_id, None);
    let position = f.actor.session.next_seq();
    repeat_at(&mut f, FIRST_REPEAT + 10_000).await;
    assert_eq!(f.actor.spend_event_deadline(), Some(FIRST_REPEAT + 20_000));
    assert_eq!(f.actor.session.next_seq(), position);
    assert_eq!(f.executor.rechecks.load(Ordering::SeqCst), 1);
    assert_eq!(f.count_sends(), 0);
}

#[tokio::test]
async fn waiting_repeat_raised_limit_wakes_on_an_allow_without_a_hold() {
    let mut f = waiting(
        "repeat-raised",
        Lane::Api,
        vec![card("original"), allow(None), allow(None)],
    )
    .await;
    repeat_at(&mut f, FIRST_REPEAT).await;
    finish_wake(&mut f).await;
    assert_eq!(f.count_sends(), 1);
    assert!(f.executor.budget.released.lock().unwrap().is_empty());
}

#[tokio::test]
async fn waiting_repeat_another_card_is_written_only_by_the_woken_turn() {
    let mut f = waiting(
        "repeat-other-card",
        Lane::Api,
        vec![
            card("original"),
            card("replacement"),
            card("replacement"),
            card("replacement"),
        ],
    )
    .await;
    let before = f.actor.session.newest_pause(RUN).await.unwrap().unwrap();
    repeat_at(&mut f, FIRST_REPEAT).await;
    assert_eq!(
        f.actor.session.newest_pause(RUN).await.unwrap().unwrap(),
        before
    );
    finish_wake(&mut f).await;
    let after = f.actor.session.newest_pause(RUN).await.unwrap().unwrap();
    assert!(after.0 > before.0);
    assert_eq!(after.1.ts_ms, before.1.ts_ms);
    assert_eq!(
        after
            .1
            .spend_limit
            .as_deref()
            .unwrap()
            .detail
            .card_id
            .as_deref(),
        Some("replacement")
    );
    repeat_at(&mut f, FIRST_REPEAT + 2_000).await;
    assert_eq!(
        f.actor.session.newest_pause(RUN).await.unwrap().unwrap(),
        after
    );
    assert_eq!(f.count_sends(), 0);
}

#[tokio::test]
async fn waiting_repeat_tracker_away_keeps_the_minute_as_fallback() {
    let mut f = waiting(
        "repeat-unanswered",
        Lane::Api,
        vec![card("original"), SpendCheckReply::Unanswered],
    )
    .await;
    let seq = f.actor.session.next_seq();
    repeat_at(&mut f, FIRST_REPEAT).await;
    f.executor.budget.exact.lock().unwrap().owner = None;
    for secs in (4..60).step_by(2) {
        repeat_at(&mut f, START + secs * 1_000).await;
    }
    assert_eq!(f.actor.spend_deadline(), Some(START + 60_000));
    assert_eq!(f.actor.session.next_seq(), seq);
    assert_eq!(f.count_sends(), 0);
    // At the minute boundary a simultaneous repeat can answer first. Without an answer the
    // original fallback is due as soon as the task ends.
    repeat_at(&mut f, START + 60_000).await;
    let jobs = f.executor.dispatched_jobs.load(Ordering::SeqCst);
    finish_wake(&mut f).await;
    assert_eq!(f.executor.dispatched_jobs.load(Ordering::SeqCst), jobs + 1);
    assert_eq!(f.count_sends(), 0);
}

/// An unchanged answer moves the minute's check by a minute, never to the limit's reset: the
/// Tracker can go away right after it.
#[tokio::test]
async fn waiting_repeat_an_unchanged_answer_keeps_the_next_minute_as_fallback() {
    let mut f = waiting(
        "repeat-same-then-away",
        Lane::Api,
        vec![card("original"), card("original")],
    )
    .await;
    repeat_at(&mut f, FIRST_REPEAT).await;
    assert_eq!(f.actor.spend_deadline(), Some(FIRST_REPEAT + 60_000));
    f.executor.budget.exact.lock().unwrap().owner = None;
    repeat_at(&mut f, FIRST_REPEAT + 2_000).await;
    assert_eq!(f.actor.spend_deadline(), Some(FIRST_REPEAT + 60_000));
}

#[tokio::test]
async fn waiting_repeat_open_card_backs_off_without_writes_events_or_turns() {
    let mut f = waiting(
        "repeat-hour",
        Lane::Api,
        (0..601).map(|_| card("original")).collect(),
    )
    .await;
    let seq = f.actor.session.next_seq();
    let jobs = f.executor.dispatched_jobs.load(Ordering::SeqCst);
    let before = f.bus.0.lock().unwrap().len();
    for second in (2..=600).step_by(2) {
        repeat_at(&mut f, START + second * 1_000).await;
    }
    assert_eq!(asked(&f).len(), 301, "300 repeats in the first ten minutes");
    for second in (610..=3600).step_by(10) {
        repeat_at(&mut f, START + second * 1_000).await;
    }
    let asks = asked(&f);
    assert_eq!(asks, vec![asks[0].clone(); 601]);
    assert_eq!(f.actor.session.next_seq(), seq);
    assert_eq!(f.executor.dispatched_jobs.load(Ordering::SeqCst), jobs);
    assert_eq!(f.bus.0.lock().unwrap().len(), before);
    assert_eq!(f.count_sends(), 0);
}

async fn stop(f: &mut Fixture) {
    assert_eq!(
        f.actor.cancel(&RunId(RUN.into()), RunCancelAt::Now).await,
        CancelOutcome::Ack
    );
    f.actor.run_current_to_end().await;
    assert_eq!(f.count_sends(), 0);
    assert_eq!(f.actor.unfinished_run().map(|run| &run.run_id), None);
}

async fn assert_unused_release(budget: &Budget) {
    wait_for(
        "release the unused repeat hold",
        budget.release_answered.notified(),
        || "no hold release reached the Tracker".into(),
    )
    .await;
    assert_eq!(
        *budget.released.lock().unwrap(),
        [(RUN.into(), "late-hold".into())]
    );
    assert_eq!(
        *budget.release_dispatch.lock().unwrap(),
        [ModelDispatch::NothingSent]
    );
}

#[tokio::test]
async fn waiting_repeat_stop_after_accepting_a_hold_releases_it_through_the_end() {
    let mut f = waiting(
        "repeat-stop-after",
        Lane::Api,
        vec![card("original"), allow(Some("late-hold"))],
    )
    .await;
    repeat_at(&mut f, FIRST_REPEAT).await;
    stop(&mut f).await;
    assert_unused_release(&f.executor.budget).await;
    assert_eq!(asked(&f).len(), 2);
}

#[tokio::test]
async fn waiting_repeat_stop_while_the_owner_is_answering_releases_a_late_hold() {
    let f = waiting(
        "repeat-stop-during",
        Lane::Api,
        vec![card("original"), allow(Some("late-hold"))],
    )
    .await;
    let (arrived, entered) = oneshot::channel();
    let (reply, gate) = oneshot::channel();
    f.executor.budget.exact.lock().unwrap().reply_gate = Some((arrived, gate));
    let budget = f.executor.budget.clone();
    f.set_time(FIRST_REPEAT);
    let (commands, mailbox) = mpsc::unbounded_channel();
    let actor = tokio::spawn(REPEAT_IN_TEST.scope((), f.actor.serve(mailbox)));
    wait_for("the actor starts the repeat", entered, || {
        "no question reached the Tracker".into()
    })
    .await
    .unwrap();
    let (result, stopped) = oneshot::channel();
    commands
        .send(LineageCmd::Cancel {
            run_id: RunId(RUN.into()),
            at: RunCancelAt::Now,
            reply: result,
        })
        .unwrap();
    let outcome = wait_for("Stop answers while the repeat is blocked", stopped, || {
        "the actor is waiting on the Tracker".into()
    })
    .await
    .unwrap();
    assert_eq!(outcome, CancelOutcome::Ack);
    reply.send(()).unwrap();
    assert_unused_release(&budget).await;
    drop(commands);
    let session = wait_for("the stopped actor closes", actor, String::new)
        .await
        .unwrap();
    assert_eq!(
        session.operations().run.as_ref().unwrap().finished,
        Some(broca_protocol::RunFinishReason::Cancelled)
    );
    assert!(f.executor.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn waiting_repeat_stop_after_the_reply_is_queued_never_wakes_the_turn() {
    let mut f = waiting(
        "repeat-stop-queued",
        Lane::Api,
        vec![card("original"), allow(Some("late-hold"))],
    )
    .await;
    f.set_time(FIRST_REPEAT);
    f.actor.spend_timer_due().await;
    let queued = wait_for(
        "the repeat answer arrives at the actor",
        repeat_answer(&mut f.actor.spend_limit_timer),
        String::new,
    )
    .await;
    stop(&mut f).await;
    drop(queued);
    assert_unused_release(&f.executor.budget).await;
}

#[tokio::test]
async fn waiting_repeat_crash_before_wake_recovers_the_same_extension_and_hold() {
    let mut f = waiting(
        "repeat-crash",
        Lane::Tool,
        vec![
            allow(Some("extension-hold")),
            card("original"),
            allow(Some("extension-hold")),
            allow(Some("extension-hold")),
            allow(Some("extension-hold")),
        ],
    )
    .await;
    assert_eq!(f.count_sends(), 1);
    repeat_at(&mut f, FIRST_REPEAT).await;
    let pause = f.actor.session.newest_pause(RUN).await.unwrap();
    assert_eq!(asked(&f).len(), 3);
    let mut f = REPEAT_IN_TEST.scope((), f.reopen()).await;
    assert_eq!(f.actor.session.newest_pause(RUN).await.unwrap(), pause);
    assert!(f.executor.budget.released.lock().unwrap().is_empty());
    finish_wake(&mut f).await;
    let asks = asked(&f);
    assert_eq!(asks.len(), 5);
    assert_eq!(
        asks[3],
        json!({"request_id":RUN,"kind":"model","est_cost_nanos":0,"card":"never"})
    );
    assert_eq!(asks[1], asks[2]);
    assert_eq!(asks[1], asks[4]);
    assert_eq!(asks[4]["hold_id"], "extension-hold");
    assert_eq!(
        f.count_sends(),
        2,
        "exactly one new model request after recovery"
    );
    assert_eq!(
        *f.executor.budget.released.lock().unwrap(),
        [(RUN.into(), "extension-hold".into())]
    );
}

#[tokio::test]
async fn waiting_repeat_freeze_during_approval_holds_the_wake_until_thaw() {
    let mut f = waiting(
        "repeat-freeze",
        Lane::Api,
        vec![card("original"), allow(Some("hold")), allow(Some("hold"))],
    )
    .await;
    f.set_time(FIRST_REPEAT);
    f.actor.spend_timer_due().await;
    f.actor
        .append_own(Record::HarnessFrozen(HarnessFrozen {
            move_id: "m".into(),
            request_key: "freeze".into(),
        }))
        .await
        .unwrap();
    f.actor.arm_spend_limit(false).await;
    receive(&mut f).await;
    assert_eq!(f.actor.spend_event_deadline(), None);
    finish_wake(&mut f).await;
    assert_eq!(f.count_sends(), 0);
    assert_eq!(asked(&f).len(), 2);
    f.actor
        .append_own(Record::HarnessThawed(HarnessThawed {
            move_id: "m".into(),
            request_key: "thaw".into(),
        }))
        .await
        .unwrap();
    REPEAT_IN_TEST.scope((), f.actor.go_on_after_thaw()).await;
    finish_wake(&mut f).await;
    assert_eq!(f.count_sends(), 1);
    assert_eq!(asked(&f).len(), 3);
}

#[tokio::test]
async fn waiting_repeat_drain_after_send_leaves_the_hold_for_the_reopened_run() {
    let mut f = waiting(
        "repeat-drain",
        Lane::Api,
        vec![card("original"), allow(Some("hold")), allow(Some("hold"))],
    )
    .await;
    f.set_time(FIRST_REPEAT);
    f.actor.spend_timer_due().await;
    let registry =
        crate::store_actor::sign_in_probe_tests::registry_over("repeat-drain", f.executor.clone());
    registry.handle().enable_restart_resumes_for_test();
    registry.begin_accepting_drain(u64::MAX);
    f.actor.registry = Some(registry.handle());
    receive(&mut f).await;
    assert_eq!(f.actor.spend_event_deadline(), None);
    finish_wake(&mut f).await;
    assert_eq!(f.count_sends(), 0);
    assert!(f.executor.budget.released.lock().unwrap().is_empty());
    let mut f = REPEAT_IN_TEST.scope((), f.reopen()).await;
    finish_wake(&mut f).await;
    assert_eq!(f.count_sends(), 1);
    let asks = asked(&f);
    assert_eq!(asks, vec![asks[0].clone(); 3]);
}

#[tokio::test]
async fn waiting_repeat_linked_chat_keeps_the_minute_even_with_a_saved_debit() {
    if !crate::billing_owner::switch_tests::both_billing_modes_in_children(concat!(
        module_path!(),
        "::waiting_repeat_linked_chat_keeps_the_minute_even_with_a_saved_debit"
    )) {
        return;
    }
    let mut f = fixture(
        "repeat-linked",
        Lane::Api,
        Cipher::None,
        vec![card("original")],
    )
    .await;
    let binding = broca_session_store::record::BillingBinding::initial(
        true,
        Some("payer".into()),
        Some("project".into()),
        0,
    )
    .unwrap();
    f.actor
        .session
        .append(&[Record::BillingBinding(binding)], true)
        .await
        .unwrap();
    // The exact spending fixture saves a question without contacting a payer service.
    // Restore the actor's payer gate and discard its timer before testing wake scheduling.
    let fence = f.actor.payer_fence.take();
    assert_eq!(fence.is_some(), crate::billing_owner::bills_linked_chats());
    REPEAT_IN_TEST.scope((), f.start()).await;
    f.actor.payer_fence = fence;
    f.actor.spend_limit_timer = None;
    REPEAT_IN_TEST
        .scope((), f.actor.arm_spend_limit(false))
        .await;
    assert!(f
        .actor
        .unfinished_run()
        .unwrap()
        .step_spend_question()
        .is_some());
    assert_eq!(f.actor.spend_event_deadline(), Some(START + 60_000));
    assert_eq!(asked(&f).len(), 1);
    assert_eq!(f.count_sends(), 0);
}

#[tokio::test]
async fn waiting_repeat_volatile_no_card_debit_and_old_pause_keep_the_minute() {
    let mut volatile = waiting(
        "repeat-volatile",
        Lane::Api,
        vec![declined::refused("limit_reached")],
    )
    .await;
    let mut old = Fixture::new(
        "repeat-old",
        Lane::Api,
        vec![
            BudgetReply::answer(Verdict::allow_with_hold("old-hold", LATE_RESET)),
            BudgetReply::answer(Verdict::Pending {
                limit: limit(21),
                card_id: "old-card".into(),
            }),
        ],
    )
    .await;
    REPEAT_IN_TEST.scope((), old.start()).await;
    for f in [&mut volatile, &mut old] {
        let run = f.actor.unfinished_run().unwrap();
        assert_eq!(run.paused, Some(PauseReason::SpendLimit));
        assert!(run.step_spend_question().is_none());
        let seq = f.actor.session.next_seq();
        f.set_time(START + 10_000);
        f.actor.spend_timer_due().await;
        assert_eq!(f.actor.spend_event_deadline(), Some(START + 60_000));
        assert_eq!(f.actor.session.next_seq(), seq);
        assert_eq!(f.count_sends(), 0);
    }
}

/// Only the debit on the sign-in that the turn waits with is asked again between two wakes.
/// Everything else waits for the turn to ask.
#[tokio::test]
async fn waiting_repeat_asks_only_the_debit_of_the_waiting_sign_in() {
    use broca_session_store::record::{AuthRefrozen, StepSpendQuestion, StepSpendQuestionInput};
    for (name, phase, changes_key, repeats) in [
        ("repeat-debit", StepSpendPhase::Placement, false, true),
        ("repeat-lookup", StepSpendPhase::Lookup, false, false),
        ("repeat-changed-key", StepSpendPhase::Placement, true, false),
    ] {
        let mut f = Fixture::new(
            name,
            Lane::Api,
            vec![
                BudgetReply::answer(Verdict::allow_with_hold("old-hold", LATE_RESET)),
                BudgetReply::answer(Verdict::Pending {
                    limit: limit(21),
                    card_id: "old-card".into(),
                }),
            ],
        )
        .await;
        f.start().await;
        configure(&f, vec![]);
        let run = f.actor.unfinished_run().unwrap();
        assert!(run.step_spend_question().is_none());
        let mut auth: broca_records::record::AuthSelection =
            serde_json::from_value(run.start.as_ref().unwrap().auth_selection.clone().unwrap())
                .unwrap();
        let credential_id = auth
            .resolved_credential_id
            .clone()
            .unwrap_or_else(|| auth.credential_id.clone());
        let question = StepSpendQuestion::new(
            StepSpendQuestionInput {
                run_id: RUN.into(),
                step_id: 1,
                placement_id: RUN.into(),
                issuer: "tracker".into(),
                started_at_ms: START,
                credential_id: credential_id.clone(),
                phase,
            },
            r#"{"est_cost_nanos":42,"kind":"model"}"#,
        )
        .unwrap();
        let (_, pause) = f.actor.session.newest_pause(RUN).await.unwrap().unwrap();
        let mut pause = (*pause).clone();
        pause.spend_limit.as_mut().unwrap().request_id = question.wire_request_id().to_owned();
        let mut records = vec![
            Record::StepSpendQuestion(Box::new(question)),
            Record::Pause(pause),
        ];
        if changes_key {
            // A wake took another key and was cut before that key's own question was saved.
            auth.credential_id = format!("{credential_id}-other");
            auth.resolved_credential_id = None;
            records.push(Record::AuthRefrozen(AuthRefrozen {
                run_id: RUN.into(),
                ts_ms: Some(START),
                auth_selection: serde_json::to_value(&auth).unwrap(),
                replaces: None,
            }));
        }
        for record in records {
            f.actor.session.append(&[record], true).await.unwrap();
        }
        let run = f.actor.unfinished_run().unwrap();
        assert!(run.step_spend_question().is_some(), "{name}");
        REPEAT_IN_TEST
            .scope((), f.actor.arm_spend_limit(false))
            .await;
        let due = if repeats {
            FIRST_REPEAT
        } else {
            START + 60_000
        };
        assert_eq!(f.actor.spend_event_deadline(), Some(due), "{name}");
    }
}

#[tokio::test]
async fn waiting_repeat_a_damaged_tracker_answer_wakes_the_turn_to_decide() {
    let damaged = || {
        SpendCheckReply::Damaged(TrackerDamage {
            message: "Tracker store damaged".into(),
            causes: None,
        })
    };
    let mut f = waiting(
        "repeat-damaged",
        Lane::Api,
        vec![card("original"), damaged(), damaged()],
    )
    .await;
    repeat_at(&mut f, FIRST_REPEAT).await;
    assert_eq!(f.actor.spend_event_deadline(), Some(FIRST_REPEAT));
    finish_wake(&mut f).await;
    assert_eq!(f.executor.rechecks.load(Ordering::SeqCst), 1);
    assert_eq!(f.count_sends(), 0);
}

#[tokio::test]
async fn waiting_repeat_spending_reset_still_wakes_at_the_reset_time() {
    let pending = SpendCheckReply::Answer(Box::new(Verdict::Pending {
        limit: SpendLimit::new(Scope::Overall, Period::Day, 20, 21, START + 1_000),
        card_id: "original".into(),
    }));
    let mut f = waiting("repeat-reset", Lane::Api, vec![pending, allow(None)]).await;
    assert_eq!(f.actor.spend_event_deadline(), Some(START + 1_000));
    f.set_time(START + 1_000);
    finish_wake(&mut f).await;
    assert_eq!(f.count_sends(), 1);
    assert_eq!(asked(&f).len(), 2);
}

#[tokio::test]
async fn waiting_repeat_holds_no_questions_during_stop_all_or_freeze() {
    let mut f = waiting("repeat-guarded", Lane::Api, vec![card("original")]).await;
    let held = f.actor.stop_alls.hold_for_test();
    f.set_time(FIRST_REPEAT);
    assert_eq!(f.actor.spend_event_deadline(), None);
    f.actor.spend_timer_due().await;
    assert_eq!(asked(&f).len(), 1);
    f.actor.release_for_test(held).await;
    f.actor
        .append_own(Record::HarnessFrozen(HarnessFrozen {
            move_id: "m".into(),
            request_key: "freeze".into(),
        }))
        .await
        .unwrap();
    assert_eq!(f.actor.spend_event_deadline(), None);
    f.actor.spend_timer_due().await;
    assert_eq!(asked(&f).len(), 1);
    assert_eq!(f.count_sends(), 0);
}

async fn routing_pause(name: &str, card_id: Option<&str>) -> (Fixture, Value) {
    let mut f = Fixture::new(name, Lane::Admission, vec![]).await;
    f.executor.budget.plan_covered.store(true, Ordering::SeqCst);
    f.start().await;
    let (_, pause) = f.actor.session.newest_pause(RUN).await.unwrap().unwrap();
    let mut pause = (*pause).clone();
    let limit = pause.spend_limit.as_mut().unwrap();
    limit.detail.card_id = card_id.map(str::to_owned);
    limit.detail.limit.resets_at_ms = LATE_RESET;
    let params = json!({
        "provider": "p", "model": "m", "affinity_model": "m",
        "conversation_key": "saved-key", "caller": {"runner": "broca"},
        "admission_id": RUN, "mode": "admit", "initial_input_bytes": 42,
        "initial_input_estimated": true, "hold_wait_max_s": 0,
        "candidates": {"view_digest": "saved-digest", "accounts": [{
            "account_id": "example-account", "credential_id": "saved-credential"
        }]}
    });
    pause.routing_admission = Some(Box::new(
        RoutingAdmission::from_json(
            json!({
                "auth_method": "apikey", "conversation_key_source": "caller", "params": params
            }),
            RUN,
            false,
        )
        .unwrap(),
    ));
    f.actor.append_own(Record::Pause(pause)).await.unwrap();
    REPEAT_IN_TEST
        .scope((), f.actor.arm_spend_limit(false))
        .await;
    (f, params)
}

#[tokio::test]
async fn waiting_repeat_routing_grant_wakes_the_ordinary_account_selection() {
    use crate::executor::AdmissionRepeat;
    let (mut f, params) = routing_pause("repeat-routing-card", Some("original")).await;
    *f.executor.routing_repeats.lock().unwrap() =
        [AdmissionRepeat::SameLimit, AdmissionRepeat::Granted].into();
    let seq = f.actor.session.next_seq();
    repeat_at(&mut f, FIRST_REPEAT).await;
    assert_eq!(f.actor.session.next_seq(), seq);
    assert_eq!(f.executor.rechecks.load(Ordering::SeqCst), 0);
    repeat_at(&mut f, FIRST_REPEAT + 2_000).await;
    assert_eq!(f.actor.session.next_seq(), seq);
    finish_wake(&mut f).await;
    assert_eq!(f.count_sends(), 1);
    assert_eq!(f.executor.rechecks.load(Ordering::SeqCst), 1);
    assert_eq!(
        *f.executor.routing_questions.lock().unwrap(),
        vec![params; 2]
    );
    assert!(asked(&f).is_empty());
}

#[tokio::test]
async fn waiting_repeat_routing_decline_uses_the_same_admission_once() {
    use crate::executor::AdmissionRepeat;
    let (mut f, params) = routing_pause("repeat-routing-no", Some("original")).await;
    let mut detail = decline_detail();
    detail.card_id = Some("original".into());
    let reply =
        serde_json::to_vec(&json!({"code":"spend_limit_reached", "detail": detail})).unwrap();
    f.executor
        .routing_repeats
        .lock()
        .unwrap()
        .push_back(AdmissionRepeat::Declined(reply));
    repeat_at(&mut f, FIRST_REPEAT).await;
    finish_wake(&mut f).await;
    declined::terminal(&f, false).await;
    assert_eq!(f.count_sends(), 0);
    assert_eq!(*f.executor.routing_questions.lock().unwrap(), vec![params]);
    assert!(asked(&f).is_empty());
}

#[tokio::test]
async fn waiting_repeat_routing_without_a_card_uses_ten_seconds_then_one_minute() {
    use crate::executor::AdmissionRepeat;
    let (mut f, params) = routing_pause("repeat-routing-no-card", None).await;
    *f.executor.routing_repeats.lock().unwrap() =
        (0..62).map(|_| AdmissionRepeat::SameLimit).collect();
    let seq = f.actor.session.next_seq();
    for second in (10..=600).step_by(10).chain([660, 720]) {
        repeat_at(&mut f, START + second * 1_000).await;
    }
    assert_eq!(f.actor.session.next_seq(), seq);
    assert_eq!(f.executor.rechecks.load(Ordering::SeqCst), 0);
    assert_eq!(
        *f.executor.routing_questions.lock().unwrap(),
        vec![params; 62]
    );
}

#[tokio::test]
async fn waiting_repeat_routing_grant_is_withdrawn_if_stop_wins_before_the_wake() {
    use crate::executor::AdmissionRepeat;
    let (mut f, _) = routing_pause("repeat-routing-stop", Some("original")).await;
    f.executor
        .routing_repeats
        .lock()
        .unwrap()
        .push_back(AdmissionRepeat::Granted);
    repeat_at(&mut f, FIRST_REPEAT).await;
    stop(&mut f).await;
    wait_for(
        "the unused admission is withdrawn",
        f.executor.budget.withdrawal_seen.notified(),
        String::new,
    )
    .await;
    let withdrawn = f.executor.budget.withdrawals.lock().unwrap();
    assert_eq!(withdrawn.len(), 1);
    assert_eq!(withdrawn[0].request_id, RUN);
    assert_eq!(withdrawn[0].question, SpendLimitQuestion::RoutingAdmission);
    assert_eq!(f.executor.rechecks.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn waiting_repeat_two_chats_progress_independently_with_one_repeat_each() {
    let mut first = waiting("repeat-two-first", Lane::Api, vec![card("a"), card("a")]).await;
    let mut second = waiting(
        "repeat-two-second",
        Lane::Api,
        vec![card("b"), allow(None), allow(None)],
    )
    .await;
    let (arrived, entered) = oneshot::channel();
    let (reply, gate) = oneshot::channel();
    first.executor.budget.exact.lock().unwrap().reply_gate = Some((arrived, gate));
    first.set_time(FIRST_REPEAT);
    first.actor.spend_timer_due().await;
    wait_for("the first chat asks", entered, String::new)
        .await
        .unwrap();
    first.set_time(START + 4_000);
    first.actor.spend_timer_due().await;
    assert_eq!(first.actor.spend_event_deadline(), None);
    repeat_at(&mut second, FIRST_REPEAT).await;
    finish_wake(&mut second).await;
    assert_eq!(second.count_sends(), 1);
    assert_eq!(asked(&first).len(), 2);
    reply.send(()).unwrap();
    receive(&mut first).await;
    assert_eq!(first.actor.spend_event_deadline(), Some(START + 6_000));
    assert_eq!(first.count_sends(), 0);
}
