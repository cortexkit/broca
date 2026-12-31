use super::{commands::promote, mixed::selected, *};
use crate::promote::PromoteError;
use crate::serve::ServeError;
use broca_records::record::RunCancelAt;
use broca_test_support::EVENT_HANG_GUARD;

const FRONT: &str = "sub-front";
const NEXT: &str = "sub-next";

#[tokio::test]
async fn mixed_guard_promotion_records_selected_turn_before_considering_mode() {
    for mode in [false, true] {
        let (rig, mut actor) = Rig::new(Cipher::None).await;
        let records = selected(&mut actor, FRONT, mode, "earlier");
        append(&mut actor, &records).await;
        let mut actor = rig.reopen(actor).await;
        let before = actor.session.next_seq();
        let answer = promote(&mut actor, "front", "promotion").await.unwrap();
        assert_eq!(
            serde_json::to_value(&answer).unwrap(),
            json!({"outcome":"not_promoted", "reason":"selected_turn"})
        );
        assert_eq!(actor.session.next_seq(), before + 1);
        assert_eq!(
            promote(&mut actor, "front", "promotion").await.unwrap(),
            answer
        );
        assert_eq!(actor.session.next_seq(), before + 1);
        let records = actor.session.open_log_records().await.unwrap();
        assert!(records.iter().any(|(seq, record)| *seq == before
            && matches!(record,
                Record::SendPromoted(record) if record.request_id == "promotion"
                    && record.submission_id.as_deref() == Some(FRONT)
                    && record.outcome == PromoteOutcome::NotPromoted
                    && record.reason.as_deref() == Some("selected_turn")
            )));
        assert_eq!(queue_ids(&actor), [FRONT]);
        assert_eq!(rig.calls(), 0);
        actor.session.close().await.unwrap();
    }
}

#[tokio::test]
async fn mixed_guard_promotion_refuses_mode_only_in_the_current_original() {
    for stored_only in [false, true] {
        let (rig, mut actor) = Rig::new(Cipher::None).await;
        let mut records = selected(&mut actor, NEXT, false, "earlier");
        records.extend(queued(&mut actor, FRONT, true, None));
        append(&mut actor, &records).await;
        if stored_only {
            hide_folded_mode(&mut actor, FRONT).await;
        }
        let mut actor = rig.reopen(actor).await;
        assert!(actor.reads_refusal_mode() && actor.reads_selected_turns());
        assert_eq!(
            actor.session.operations.marked_send_count,
            usize::from(!stored_only)
        );
        let before = actor.session.position();
        let answer = promote(&mut actor, "front", "promotion").await;
        assert!(
            matches!(answer, Err(PromoteError::Serve(ServeError::Transient(_)))),
            "{answer:?}"
        );
        assert_eq!(actor.session.position(), before);
        assert_eq!(queue_ids(&actor), [NEXT, FRONT]);
        assert_eq!(rig.calls(), 0);
        actor.session.close().await.unwrap();
    }
}

pub(super) async fn hide_folded_mode(actor: &mut Actor, id: &str) {
    // Keep the durable original while simulating a checkpoint with an unmarked pending entry.
    let ops = &mut actor.session.operations;
    let pending = ops
        .queue
        .iter_mut()
        .find(|send| send.submission_id == id)
        .unwrap();
    assert_eq!(pending.refuse_spend_limit.take(), Some(true));
    ops.marked_send_count -= 1;
    actor.session.seal(None, 1).await.unwrap();
}

#[tokio::test]
async fn mixed_guard_interrupt_starts_ahead_of_either_held_plain_starter() {
    for selected_front in [false, true] {
        let (rig, mut actor) = Rig::new(Cipher::None).await;
        let mut records = if selected_front {
            selected(&mut actor, FRONT, false, "earlier")
        } else {
            queued(&mut actor, FRONT, true, None)
        };
        records.push(interrupts::interrupt(&mut actor, "ordinary", false));
        append(&mut actor, &records).await;
        let mut actor = rig.reopen(actor).await;
        assert_eq!(queue_ids(&actor), ["sub-ordinary", FRONT]);
        actor.recover().await;
        tokio::time::timeout(EVENT_HANG_GUARD, actor.run_to_end())
            .await
            .unwrap();
        assert_eq!(
            actor.session.operations.run.as_ref().unwrap().run_id,
            "ordinary"
        );
        assert_eq!(rig.calls(), 1);
        assert_eq!(queue_ids(&actor), [FRONT]);
        assert_no_automatic_end(&actor.session.open_log_records().await.unwrap(), FRONT);
        actor.session.close().await.unwrap();
    }
}

#[derive(Clone, Copy, Debug)]
enum Removal {
    RetractSelected,
    SupersedeMode,
    CancelMarkedRun,
}

#[tokio::test]
async fn mixed_guard_allowed_removal_only_releases_an_ordinary_follower() {
    for removal in [
        Removal::RetractSelected,
        Removal::SupersedeMode,
        Removal::CancelMarkedRun,
    ] {
        for held_follower in [false, true] {
            let (rig, mut actor, start) = marked_start(Cipher::None).await;
            let mut records = match removal {
                Removal::RetractSelected => selected(&mut actor, FRONT, false, "earlier"),
                Removal::SupersedeMode => queued(
                    &mut actor,
                    FRONT,
                    true,
                    Some(json!({"modes":["idle_start"],"dedupe_key":"replace-me"})),
                ),
                Removal::CancelMarkedRun => vec![
                    Record::RunStart(start),
                    interrupts::cold::pause(PauseReason::AuthRequired),
                ],
            };
            records.extend(match (removal, held_follower) {
                (_, false) => queued(&mut actor, NEXT, false, None),
                (Removal::RetractSelected, true) => queued(&mut actor, NEXT, true, None),
                (_, true) => selected(&mut actor, NEXT, false, "earlier"),
            });
            append(&mut actor, &records).await;
            let mut actor = rig.reopen(actor).await;
            actor.recover().await;
            assert!(actor.run.is_none());

            match removal {
                Removal::RetractSelected => assert_eq!(
                    actor.retract(SubmissionId(FRONT.into())).await,
                    RetractOutcome::Retracted
                ),
                Removal::SupersedeMode => assert_pending(
                    live(
                        &mut actor,
                        "replacement",
                        Delivery::Queue,
                        Some(json!({"modes":["tool_result"],"dedupe_key":"replace-me"})),
                    )
                    .await,
                    "replacement",
                ),
                Removal::CancelMarkedRun => {
                    let (reply, answer) = oneshot::channel();
                    assert!(
                        !actor
                            .handle(LineageCmd::Cancel {
                                run_id: RunId("original".into()),
                                at: RunCancelAt::Now,
                                reply,
                            })
                            .await
                    );
                    assert!(matches!(answer.await.unwrap(), CancelOutcome::Ack));
                }
            }
            tokio::time::timeout(EVENT_HANG_GUARD, actor.run_to_end())
                .await
                .unwrap();
            let records = actor.session.open_log_records().await.unwrap();
            match removal {
                Removal::RetractSelected => assert!(records.iter().any(|(_, r)| matches!(r, Record::Retraction(end) if end.submission_id == FRONT))),
                Removal::SupersedeMode => assert!(records.iter().any(|(_, r)| matches!(r,
                    Record::SendEnded(end) if end.submission_id == FRONT
                        && end.reason == Some(json!({"kind":"superseded", "by":"sub-replacement"}))
                ))),
                Removal::CancelMarkedRun => assert!(records.iter().any(|(_, r)| matches!(r,
                    Record::RunEnd(end) if end.run_id == "original" && end.reason == RunFinishReason::Cancelled
                ))),
            }
            assert_eq!(rig.calls(), usize::from(!held_follower), "{removal:?}");
            assert!(actor.queued_send_deadline().is_none());
            assert_eq!(queue_ids(&actor).contains(&NEXT), held_follower);
            assert!(!queue_ids(&actor).contains(&FRONT));
            if held_follower {
                assert_no_automatic_end(&records, NEXT);
            } else {
                assert!(records.iter().any(|(_, record)| matches!(record,
                    Record::RunStart(start) if start.submission_id.as_deref() == Some(NEXT)
                )));
            }
            actor.session.close().await.unwrap();
        }
    }
}
