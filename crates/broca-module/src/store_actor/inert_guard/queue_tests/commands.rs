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
        unsettled: None,
        routing_admission: None,
    })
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
    for cipher in CIPHERS {
        let (rig, mut actor, mut start) = ordinary_start(cipher).await;
        endings::paid_start(&mut start);
        let entry = queued(&mut actor, MARKED, false, None);
        append(
            &mut actor,
            &[
                Record::RunStart(start),
                endings::step_start(),
                endings::refusal(),
                pause(PauseReason::Restart),
            ],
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
