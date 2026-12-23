use super::*;
use broca_session_store::record::HarnessFrozen;

#[tokio::test]
async fn harness_freeze_suppresses_the_routed_sign_in_probe_on_cold_open() {
    for frozen in [false, true] {
        let mut fixture = Fixture::new(
            &format!("cold-sign-in-{frozen}"),
            vec![RoutingReply::Refuse, RoutingReply::Move],
        )
        .await;
        fixture.check().await;
        assert_eq!(fixture.executor.asks.load(Ordering::SeqCst), 1);
        let before = fixture.actor.session.next_seq();
        let (executor, commands, task) = reopened_with(
            fixture,
            frozen.then(|| {
                Record::HarnessFrozen(HarnessFrozen {
                    move_id: "move-one".into(),
                    request_key: "freeze-one".into(),
                })
            }),
        )
        .await;
        idle(&commands).await;
        if frozen {
            let (reply, answer) = oneshot::channel();
            commands
                .send(LineageCmd::Cancel {
                    run_id: RunId("r1".into()),
                    at: broca_records::record::RunCancelAt::Now,
                    reply,
                })
                .unwrap();
            let cancelled = broca_test_support::wait_for("cancel frozen sign-in", answer, || {
                format!("routing attempts: {}", executor.asks.load(Ordering::SeqCst))
            })
            .await
            .unwrap();
            assert_eq!(cancelled, crate::actor::CancelOutcome::Ack);
            idle(&commands).await;
        }
        drop(commands);
        let session = task.await.unwrap();
        let run = session.operations().run.as_ref().unwrap();
        assert_eq!(run.run_id, "r1");
        let after = session.records_from(before).await.unwrap();
        let resumed = after
            .iter()
            .filter(|(_, record)| matches!(record, Record::Resumed(_)))
            .count();
        let steps = after
            .iter()
            .filter(|(_, record)| matches!(record, Record::StepStart(_)))
            .count();
        if frozen {
            assert_eq!(executor.asks.load(Ordering::SeqCst), 1);
            assert_eq!(resumed, 0);
            assert_eq!(steps, 0);
            assert_eq!(
                run.finished,
                Some(broca_protocol::RunFinishReason::Cancelled)
            );
            assert!(after
                .iter()
                .all(|(_, record)| !matches!(record, Record::Pause(_))));
        } else {
            assert_eq!(executor.asks.load(Ordering::SeqCst), 2);
            assert_eq!(resumed, 1);
            assert_eq!(steps, 1);
            assert_eq!(
                run.finished,
                Some(broca_protocol::RunFinishReason::Completed)
            );
        }
    }
}

/// A sign-in is waited for 14 days, and the next look at the run then ends it. A freeze puts that
/// off, however old the pause is: only a cancel or the thaw moves a paused run.
#[tokio::test]
async fn harness_freeze_keeps_a_sign_in_pause_past_its_limit() {
    for frozen in [false, true] {
        let mut fixture = Fixture::new(
            &format!("old-sign-in-{frozen}"),
            vec![RoutingReply::Hold(Some(2_000))],
        )
        .await;
        fixture.check().await;
        assert!(fixture.actor.idle_holds().contains(&"account_limit_pause"));
        if frozen {
            fixture
                .actor
                .append_own(Record::HarnessFrozen(HarnessFrozen {
                    move_id: "move-one".into(),
                    request_key: "freeze-one".into(),
                }))
                .await
                .unwrap();
            assert!(
                fixture.actor.idle_holds().is_empty(),
                "a timer that resumes nothing doesn't keep the chat open"
            );
        }
        fixture.time(1_000 + broca_session_loop::run::SIGN_IN_WAIT_LIMIT_MS + 1);
        let before = fixture.actor.session.next_seq();
        fixture.wake().await;
        let run = fixture.actor.session.operations().run.as_ref().unwrap();
        if frozen {
            assert_eq!(run.paused, Some(broca_protocol::PauseReason::AuthRequired));
            assert_eq!(run.finished, None);
            assert_eq!(fixture.actor.session.next_seq(), before);
        } else {
            assert_eq!(
                run.finished,
                Some(broca_protocol::RunFinishReason::Interrupted)
            );
        }
        assert_eq!(fixture.executor.asks.load(Ordering::SeqCst), 1);
    }
}

/// A running turn can pause for a sign-in just after an interrupt was accepted. The interrupt
/// then ends the pause and runs. When a freeze came first, the pause stands: the interrupt stays
/// queued, neither lost nor run, until the freeze is lifted or the paused run is cancelled.
#[tokio::test]
async fn harness_freeze_keeps_a_new_pause_from_an_interrupt_that_waits() {
    use broca_session_loop::queue::{queued_send, Queued, Receipt};
    for frozen in [false, true] {
        let mut fixture = Fixture::new(
            &format!("interrupted-sign-in-{frozen}"),
            vec![RoutingReply::Refuse],
        )
        .await;
        let _answer = fixture.begin().await;
        let mut interrupt = request("stop and do this");
        interrupt.tools = None;
        let queued = queued_send(
            "sub-i1",
            None,
            &interrupt,
            &Receipt::default(),
            Queued {
                written_at_ms: Some(1),
                delivery: Some(broca_protocol::Delivery::Interrupt),
                ..Default::default()
            },
            None,
            &mut fixture.parts,
        )
        .unwrap();
        fixture
            .actor
            .append_own(Record::QueuedSend(queued))
            .await
            .unwrap();
        if frozen {
            fixture
                .actor
                .append_own(Record::HarnessFrozen(HarnessFrozen {
                    move_id: "move-one".into(),
                    request_key: "freeze-one".into(),
                }))
                .await
                .unwrap();
        }
        fixture.actor.run_to_end().await;
        let operations = fixture.actor.session.operations();
        let run = operations.run.as_ref().unwrap();
        let waiting: Vec<_> = operations
            .queue
            .iter()
            .map(|send| send.submission_id.as_str())
            .collect();
        if frozen {
            assert_eq!(run.run_id, "r1");
            assert_eq!(run.paused, Some(broca_protocol::PauseReason::AuthRequired));
            assert_eq!(run.finished, None);
            assert_eq!(waiting, ["sub-i1"]);
        } else {
            assert_ne!(run.run_id, "r1", "the interrupt ran after the pause ended");
            assert!(run.finished.is_some());
            assert!(waiting.is_empty(), "{waiting:?}");
        }
    }
}

/// A turn that was running when the freeze came may still pause. No timer is started for that
/// pause, because it could resume nothing.
#[tokio::test]
async fn harness_freeze_arms_no_timer_for_a_pause() {
    for frozen in [false, true] {
        let mut fixture = Fixture::new(
            &format!("unarmed-{frozen}"),
            vec![RoutingReply::Hold(Some(2_000))],
        )
        .await;
        fixture.check().await;
        if frozen {
            fixture
                .actor
                .append_own(Record::HarnessFrozen(HarnessFrozen {
                    move_id: "move-one".into(),
                    request_key: "freeze-one".into(),
                }))
                .await
                .unwrap();
        }
        fixture.actor.arm_account_limit().await;
        assert_eq!(fixture.actor.account_limit_timer.is_some(), !frozen);
    }
}

/// The coordinator freezes a chat that waits for a sign-in and then gives the move up. The next
/// check of the sign-in is dropped by the freeze and comes back with the abort, at its old time.
#[tokio::test]
async fn harness_freeze_and_its_abort_give_a_sign_in_check_back() {
    let mut fixture = Fixture::new("sign-in-abort", vec![RoutingReply::Hold(Some(2_000))]).await;
    fixture.check().await;
    let due = |fixture: &Fixture| {
        let timer = fixture.actor.account_limit_timer.as_ref();
        timer.map(|pause| pause.resume_not_before_ms)
    };
    let before = due(&fixture);
    assert!(before.is_some());
    let request = cortexkit_role_llm_runner::sealed::FreezeRequest::new("m", "freeze");
    let answer = fixture.actor.freeze_for_move(request).await.unwrap();
    assert_eq!(answer.paused.as_deref(), Some("auth_required"));
    assert_eq!(due(&fixture), None);
    let abort = crate::harness_move::AbortRequest {
        move_id: "m".into(),
        request_key: "abort".into(),
    };
    assert!(fixture.actor.thaw(abort).await.unwrap());
    fixture.actor.go_on_after_thaw().await;
    assert_eq!(due(&fixture), before);
    assert_eq!(fixture.executor.asks.load(Ordering::SeqCst), 1);
}
