//! A run that waits for a sign-in stays paused while everything its session runs is being stopped,
//! and goes on by itself afterwards.

use super::*;
use crate::stop_all::Ended;
use crate::store_actor::stop_all_tests::{ask, release_recheck};
use futures::FutureExt;

impl Fixture {
    fn assert_paused(&self) {
        assert!(self.actor.run.is_none());
        let run = self.actor.session.operations().run.as_ref().unwrap();
        assert_eq!(run.finished, None);
        assert_eq!(run.paused, Some(broca_protocol::PauseReason::AuthRequired));
        assert_eq!(self.executor.asks.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn a_repeated_send_lets_the_run_go_on_after_the_stop() {
    let replies = vec![RoutingReply::Hold(Some(2_000)), RoutingReply::Move];
    let mut fixture = Fixture::new("stopped-repeat", replies).await;
    fixture.check().await;
    fixture.time(fixture.next());
    let held = fixture.actor.stop_alls.hold_for_test();
    let answer = fixture.begin().await.await.unwrap();
    assert!(
        matches!(&answer, SendOutcome::Paused { run_id, .. } if run_id.0 == "r1"),
        "{answer:?}"
    );
    fixture.assert_paused();
    fixture.actor.release_for_test(held).await;
    fixture.actor.run_current_to_end().await;
    fixture.assert_moved("repeated send");
}

#[tokio::test]
async fn a_time_that_comes_during_the_stop_counts_after_it() {
    let replies = vec![RoutingReply::Hold(Some(2_000)), RoutingReply::Move];
    let mut fixture = Fixture::new("stopped-timer", replies).await;
    fixture.check().await;
    let due = fixture.next();
    fixture.time(due);
    let held = fixture.actor.stop_alls.hold_for_test();
    let timer = fixture.actor.account_limit_timer.clone().unwrap();
    fixture.actor.wake_account_limit(timer).await.unwrap();
    fixture.assert_paused();
    assert_eq!(fixture.next(), due);
    fixture.actor.release_for_test(held).await;
    fixture.wake().await;
    fixture.assert_moved("timer");
}

/// A change of the sign-ins is looked at once. The time for that look can pass during the stop.
#[tokio::test]
async fn a_changed_sign_in_is_looked_at_after_the_stop() {
    let replies = vec![RoutingReply::Refuse, RoutingReply::Move];
    let mut fixture = Fixture::new("stopped-look", replies).await;
    fixture.check().await;
    let held = fixture.actor.stop_alls.hold_for_test();
    fixture.actor.owe_sign_in_look();
    fixture.actor.sign_in_open_deadline = Some(tokio::time::Instant::now());
    fixture.actor.probe_sign_in().await;
    fixture.assert_paused();
    fixture.actor.release_for_test(held).await;
    fixture.actor.probe_sign_in().await;
    fixture.actor.run_current_to_end().await;
    fixture.assert_moved("look");
}

/// The start itself refuses, whoever asks for it, and the pause is taken up again afterwards.
#[tokio::test]
async fn no_other_way_starts_the_run_during_the_stop() {
    let replies = vec![RoutingReply::Hold(Some(2_000)), RoutingReply::Move];
    let mut fixture = Fixture::new("stopped-start", replies).await;
    fixture.check().await;
    fixture.time(fixture.next());
    let held = fixture.actor.stop_alls.hold_for_test();
    let run = fixture.actor.session.operations().run.as_ref().unwrap();
    let start = fixture.actor.recovery_start(run).unwrap();
    fixture
        .actor
        .start_run(start, None, None, StoreRunMode::Resume)
        .await;
    fixture.assert_paused();
    fixture.actor.release_for_test(held).await;
    fixture.actor.run_current_to_end().await;
    fixture.assert_moved("start");
}

/// The run can be cancelled meanwhile. What asked for it to go on before is forgotten then.
#[tokio::test]
async fn a_cancel_during_the_stop_ends_the_run_for_good() {
    let replies = vec![RoutingReply::Hold(Some(2_000))];
    let mut fixture = Fixture::new("stopped-cancel", replies).await;
    fixture.check().await;
    fixture.time(fixture.next());
    let held = fixture.actor.stop_alls.hold_for_test();
    fixture.begin().await.await.unwrap();
    fixture.assert_paused();
    let now = broca_records::record::RunCancelAt::Now;
    let outcome = fixture.actor.cancel(&RunId("r1".into()), now).await;
    assert_eq!(outcome, CancelOutcome::Ack);
    fixture.actor.run_current_to_end().await;
    let cancelled = Some(broca_protocol::RunFinishReason::Cancelled);
    let finished = |fixture: &Fixture| {
        let run = fixture.actor.session.operations().run.as_ref().unwrap();
        run.finished
    };
    assert_eq!(finished(&fixture), cancelled);
    fixture.actor.release_for_test(held).await;
    assert!(fixture.actor.run.is_none());
    assert_eq!(finished(&fixture), cancelled);
    assert_eq!(fixture.executor.asks.load(Ordering::SeqCst), 1);
}

/// A completed turn followed by a sign-in pause whose new routing question is still out.
async fn probing_after_an_older_turn(label: &str, pause_at_provider: bool) -> Fixture {
    let mut fixture = Fixture::new(label, vec![RoutingReply::Refuse, RoutingReply::Move]).await;
    let (reply, answer) = oneshot::channel();
    fixture
        .actor
        .handle(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("older".into())),
                request: Box::new(request("older turn")),
                kind: RunKind::FreshOrResume,
                key: SendKey::RunId,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
            reply,
        })
        .await;
    fixture.actor.run_current_to_end().await;
    assert!(matches!(answer.await.unwrap(), SendOutcome::Active { .. }));
    fixture.check().await;
    fixture.assert_paused();
    fixture
        .executor
        .fail_after_move
        .store(pause_at_provider, Ordering::SeqCst);
    fixture.executor.gate_asks.store(true, Ordering::SeqCst);
    fixture.actor.owe_sign_in_look();
    fixture.actor.probe_sign_in().await;
    broca_test_support::wait_for(
        "the sign-in probe asks routing",
        fixture.actor.while_serving_run(
            fixture.executor.ask_entered.notified(),
            None,
            &mut Default::default(),
        ),
        || "no routing question from the paused run".into(),
    )
    .await;
    fixture
}

async fn stop_older(fixture: &mut Fixture, id: &str) -> oneshot::Sender<()> {
    let (ask, held, answer) = ask(id, "older");
    fixture.actor.stop_all(ask).await;
    assert!(matches!(answer.await.unwrap(), Ended::Stopped(_)));
    held
}

#[tokio::test]
async fn an_in_flight_sign_in_probe_waits_beside_an_input_hook_for_every_stop() {
    use crate::session_cmd::LineageStatus;

    let mut fixture = probing_after_an_older_turn("probe-held-beside-hook", true).await;
    let first = stop_older(&mut fixture, "first").await;
    let last = stop_older(&mut fixture, "last").await;
    release_recheck(
        &mut fixture.actor.run.as_mut().unwrap().link,
        &fixture.executor.ask_release,
    )
    .await;

    let (commands, rx) = mpsc::unbounded_channel();
    let mut mailbox = rx.into();
    let hook_done = Notify::new();
    let alongside = async {
        assert_eq!(tests::status(&commands).await, LineageStatus::Probing);
        drop(first);
        // The first hold's receiver is ready, but the other module is still answering.
        assert_eq!(tests::status(&commands).await, LineageStatus::Probing);
        assert!(fixture
            .executor
            .reached_model
            .notified()
            .now_or_never()
            .is_none());
        drop(last);
        fixture.executor.reached_model.notified().await;
        hook_done.notify_one();
    };
    let mut phases = Default::default();
    let serving =
        fixture
            .actor
            .while_serving_run(hook_done.notified(), Some(&mut mailbox), &mut phases);
    broca_test_support::wait_for(
        "the input hook serves the resumed writer after the last stop",
        async {
            tokio::join!(serving, alongside);
        },
        || "the read, writer or hook did not finish".into(),
    )
    .await;
    fixture.executor.release_failure.notify_one();
    broca_test_support::wait_for(
        "the resumed probe finishes after its provider gate is released",
        fixture.actor.run_current_to_end(),
        || "the resumed task did not leave its provider gate".into(),
    )
    .await;
    let records = fixture.actor.session.open_log_records().await.unwrap();
    assert_eq!(
        records
            .iter()
            .filter(
                |(_, record)| matches!(record, Record::Resumed(resumed) if resumed.run_id == "r1")
            )
            .count(),
        1
    );
    assert_eq!(
        records
            .iter()
            .filter(|(_, record)| matches!(record, Record::StepStart(step) if step.run_id == "r1"))
            .count(),
        1
    );
    assert_eq!(fixture.executor.asks.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_second_stop_or_plain_cancel_can_end_an_in_flight_paused_probe() {
    use broca_protocol::RunFinishReason;

    for (label, stop_all) in [("stop-paused-probe", true), ("cancel-paused-probe", false)] {
        let mut fixture = probing_after_an_older_turn(label, false).await;
        let held = stop_older(&mut fixture, "first").await;
        let (commands, rx) = mpsc::unbounded_channel();
        let session = if stop_all {
            let (ask, second, answer) = ask("second", "r1");
            commands.send(LineageCmd::StopAll(Box::new(ask))).unwrap();
            let mut mailbox = rx.into();
            // The input hook doesn't return until the second stop has its answer.
            let ended = broca_test_support::wait_for(
                "the second stop is answered beside the hook",
                fixture.actor.while_serving_run(
                    answer,
                    Some(&mut mailbox),
                    &mut Default::default(),
                ),
                || "the hook is still awaiting the stopped run's durable end".into(),
            )
            .await;
            assert!(matches!(ended.unwrap(), Ended::Stopped(_)));
            assert!(
                fixture.actor.run.is_some(),
                "the hook didn't finish the run task"
            );
            drop(second);
            fixture.actor.run_current_to_end().await;
            fixture.actor.into_session()
        } else {
            let task = tokio::spawn(fixture.actor.serve(rx));
            broca_test_support::wait_for(
                "ordinary cancellation ends the run during the older turn's stop",
                async {
                    let (reply, answer) = oneshot::channel();
                    commands
                        .send(LineageCmd::Cancel {
                            run_id: RunId("r1".into()),
                            at: broca_records::record::RunCancelAt::Now,
                            reply,
                        })
                        .unwrap();
                    assert_eq!(answer.await.unwrap(), CancelOutcome::Ack);
                    idle(&commands).await;
                },
                || "the paused run did not close while the older stop was still held".into(),
            )
            .await;
            drop(commands);
            task.await.unwrap()
        };
        drop(held);
        let records = session.open_log_records().await.unwrap();
        assert!(
            records.iter().any(|(_, record)| matches!(record,
            Record::RunEnd(end) if end.run_id == "r1" && end.reason == RunFinishReason::Cancelled))
        );
        assert!(!records.iter().any(|(_, record)| matches!(record,
            Record::Resumed(resumed) if resumed.run_id == "r1")));
    }
}
