use super::*;
use crate::promote::{Ask, PromoteError};
use cortexkit_role_llm_runner::promote::{PromoteReply, PromoteRequest};

fn pause(reason: PauseReason) -> Record {
    Record::Pause(Pause {
        run_id: "original".into(),
        reason,
        ts_ms: Some(1),
        error: None,
        account_limit: None,
        spend_limit: None,
        routing_admission: None,
    })
}

#[tokio::test]
async fn marked_commands_refuse_explicit_resume_and_own_sign_in_retry() {
    for cipher in CIPHERS {
        for routed in [false, true] {
            let (rig, mut actor, mut start) = marked_start(cipher).await;
            start.ts_ms = Some(1);
            start.auth_selection = routed.then(|| {
                json!({
                    "credential_id": "key", "auth_method": "apikey",
                    "account_decision": {"path": "routed", "admission_id": "admission",
                        "decision_id": "decision", "conversation_key": "conversation"}
                })
            });
            append(
                &mut actor,
                &[Record::RunStart(start), pause(PauseReason::AuthRequired)],
            )
            .await;
            let mut actor = rig.reopen(actor).await;
            actor.recover().await;
            let before = actor.session.next_seq();
            let expected = unserved("resuming this stored run");
            let (reply, result) = oneshot::channel();
            actor.handle(LineageCmd::ResumeHeld { reply }).await;
            assert_eq!(result.await.unwrap(), Err(expected.clone()));
            let answer = live(&mut actor, "original", Delivery::Queue, None).await;
            assert!(matches!(answer, SendOutcome::Error(msg) if msg == expected));
            assert_eq!(actor.session.next_seq(), before);
            assert_eq!(
                actor.unfinished_run().unwrap().paused,
                Some(PauseReason::AuthRequired)
            );
            assert!(actor.run.is_none());
            assert_eq!(rig.calls(), 0);
        }
    }
}

pub(super) async fn promote(
    actor: &mut Actor,
    send_id: &str,
    request_id: &str,
) -> Result<PromoteReply, PromoteError> {
    let (reply, answer) = oneshot::channel();
    let ask = Ask {
        principal: None,
        scope: Default::default(),
        request: PromoteRequest::new(send_id, request_id),
    };
    actor
        .handle(LineageCmd::Promote {
            ask: Box::new(ask),
            reply,
        })
        .await;
    answer.await.unwrap()
}

#[tokio::test]
async fn marked_commands_refuse_new_promotion_but_replay_its_recorded_answer() {
    for (marked_run, marked_send) in [(true, false), (false, true)] {
        for cipher in CIPHERS {
            let (rig, mut actor, mut start) = ordinary_start(cipher).await;
            start.refuse_spend_limit = marked_run.then_some(true);
            let entry = queued(&mut actor, MARKED, marked_send, None);
            append(
                &mut actor,
                &[Record::RunStart(start), pause(PauseReason::Restart)],
            )
            .await;
            append(&mut actor, &entry).await;
            let Record::SendPromoted(mut recorded) = promotion(MARKED) else {
                unreachable!();
            };
            recorded.caller = "unattested".into();
            recorded.run_id = Some("original".into());
            append(&mut actor, &[Record::SendPromoted(recorded)]).await;
            let mut actor = rig.reopen(actor).await;
            let before = actor.session.next_seq();
            let old = promote(&mut actor, "marked", "promote-sub-marked").await;
            assert_eq!(old.unwrap(), PromoteReply::Promoted);
            let new = promote(&mut actor, "marked", "new-promotion").await;
            assert!(
                matches!(
                    new,
                    Err(PromoteError::Serve(crate::serve::ServeError::Transient(_)))
                ),
                "{new:?}"
            );
            assert_eq!(actor.session.next_seq(), before);
            assert_eq!(queue_ids(&actor), [MARKED]);
            assert_eq!(rig.calls(), 0);
        }
    }
}
