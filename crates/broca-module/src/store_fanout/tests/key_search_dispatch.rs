use super::*;
use broca_protocol::{ContentBlock, Message, Role};
use broca_session_store::record::{Steer, SteerPlace};
use cortexkit_role_llm_runner::live::LiveEvent;

#[tokio::test]
async fn key_search_dispatch_start_replays_the_same_message_and_leaves_the_steer_waiting() {
    let (before, start) = before_step_two().await;
    let Record::StepStart(mut repeated) = start.clone() else {
        unreachable!()
    };
    let mid = repeated
        .mid
        .clone()
        .expect("the first start announced a message");
    let mut session = session().await;
    session.append(&before, true).await.unwrap();
    let initial = session.append(&[start], true).await.unwrap();
    let steer = session
        .append(
            &[Record::Steer(Steer {
                input: vec![Message::new(
                    Role::User,
                    vec![ContentBlock::Text {
                        text: "Wait for the next step.".into(),
                    }],
                )],
                written_at_ms: None,
                tags_v1: None,
                receipt: None,
                media: vec![],
                message_marks: None,
                named_speaker: None,
                kept_notice: None,
            })],
            true,
        )
        .await
        .unwrap();
    repeated.steers = vec![SteerPlace {
        seq: steer,
        mid: None,
    }];
    let prompt = session.conversation.held_messages().unwrap();
    let announced_again = session
        .append(&[Record::StepStart(repeated)], true)
        .await
        .unwrap();
    let current = session.operations.run.as_ref().unwrap();
    assert_eq!(
        (current.completed_steps, current.pending_messages()),
        (1, 1)
    );
    assert_eq!(current.step_mid.as_deref(), Some(mid.as_str()));
    assert_eq!(session.conversation.held_messages().unwrap(), prompt);

    for seal in [false, true] {
        if seal {
            session.seal(None, 0).await.unwrap();
        }
        let run = session.operations.run.as_ref().unwrap();
        assert_eq!((run.completed_steps, run.pending_messages()), (1, 1));
        let mut fanout = fanout(&mut session);
        let (sink, mut receiver) = mpsc::channel(128);
        fanout.attach_ordered(&session, AttachFrom::Cursor(FromCursor::Start), sink, true);
        let visible = before_reset(&mut receiver).await;
        let starts: Vec<_> = visible
            .iter()
            .filter_map(|unit| match (&unit.1, &unit.2) {
                (
                    Some(ControlUnit::StepStarted { step_id }),
                    Some(LiveEvent::MessageStarted(start)),
                ) if step_id.0 == 2 => Some((unit.0, start.mid.as_str())),
                _ => None,
            })
            .collect();
        assert_eq!(
            starts,
            [
                (Cursor::new(initial, 0), mid.as_str()),
                (Cursor::new(announced_again, 0), mid.as_str())
            ]
        );
    }
}
