use super::{commands::promote, mixed::selected, *};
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
async fn mixed_guard_promotion_treats_the_current_refusal_mode_original_as_promotable() {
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
        let before = actor.session.next_seq();
        let answer = promote(&mut actor, "front", "promotion").await.unwrap();
        assert_eq!(
            serde_json::to_value(answer).unwrap(),
            json!({"outcome":"not_promoted", "reason":"no_active_run"})
        );
        assert_eq!(actor.session.next_seq(), before + 1);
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
async fn mixed_guard_interrupt_starts_before_a_plain_refusal_mode_starter() {
    for checkpoint in [false, true] {
        let (rig, mut actor) = Rig::new(Cipher::None).await;
        let mut records = queued(&mut actor, FRONT, true, None);
        records.push(interrupts::interrupt(&mut actor, "ordinary", false));
        append(&mut actor, &records).await;
        if checkpoint {
            actor.session.seal(None, 1).await.unwrap();
        }
        let mut actor = rig.reopen(actor).await;
        assert_eq!(queue_ids(&actor), ["sub-ordinary", FRONT]);
        actor.recover().await;
        tokio::time::timeout(EVENT_HANG_GUARD, actor.run_to_end())
            .await
            .unwrap();
        let records = actor.session.open_log_records().await.unwrap();
        let starts: Vec<_> = records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::RunStart(start) => Some((start.run_id.as_str(), start.refuse_spend_limit)),
                _ => None,
            })
            .collect();
        assert_eq!(starts, [("ordinary", None), ("front", Some(true))]);
        assert_eq!(rig.calls(), 2);
        assert!(queue_ids(&actor).is_empty());
        actor.session.close().await.unwrap();
    }
}

#[tokio::test]
async fn mixed_guard_cancelling_a_paid_hold_releases_only_a_readable_follower() {
    for held_follower in [false, true] {
        let (rig, mut actor, mut start) = ordinary_start(Cipher::None).await;
        endings::paid_start(&mut start);
        let mut records = vec![
            Record::RunStart(start),
            endings::step_start(),
            endings::refusal(),
            interrupts::cold::pause(PauseReason::Restart),
        ];
        records.extend(if held_follower {
            selected(&mut actor, NEXT, false, "earlier")
        } else {
            queued(&mut actor, NEXT, false, None)
        });
        append(&mut actor, &records).await;
        if held_follower {
            mixed::hide_folded_selection(&mut actor, NEXT).await;
        }
        let mut actor = rig.reopen(actor).await;
        actor.recover().await;
        assert!(actor.run.is_none());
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
        let records = interrupts::finish(&mut actor, "original", RunFinishReason::Cancelled).await;
        assert_eq!(rig.calls(), usize::from(!held_follower));
        assert!(actor.queued_send_deadline().is_none());
        assert_eq!(queue_ids(&actor).contains(&NEXT), held_follower);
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
