use super::*;
use crate::actor::{LineageCmd, SessionFlushPrefixOutcome};
use broca_session_store::record::HarnessFrozen;

/// The compaction provider may still hand a frozen chat its next view, and the plan's owner may
/// flush the plan that waits for one. Both are written for the next run to apply, and neither
/// starts a run.
#[tokio::test]
async fn harness_freeze_takes_a_view_and_a_flush_without_starting_a_run() {
    let (module, _) = seeded_session().await;
    let mut session = module.load().await;
    let view = later_drop(&session).await;
    store_pending(&module, &mut session).await;
    session
        .append(
            &[Record::HarnessFrozen(HarnessFrozen {
                move_id: "move-one".into(),
                request_key: "freeze-one".into(),
            })],
            true,
        )
        .await
        .unwrap();
    let before = session.next_seq();
    let run = session.operations.run.as_ref().unwrap().run_id.clone();

    let executor = Arc::new(claude(vec![confirmed(text_step("a9", "never sent"))]));
    let actor = with_executor(&module, session, executor.clone());
    let (commands, receiver) = mpsc::channel(1);
    let serving = tokio::spawn(actor.serve_with_idle(receiver, None));
    accept_view(&commands, &view).await;
    let (reply, answer) = oneshot::channel();
    let flush = LineageCmd::SessionFlushPrefix {
        send_id: "flush-while-frozen".into(),
        reply,
    };
    assert!(commands.send(flush).await.is_ok());
    let flushed = guarded(answer).await.unwrap();
    assert!(
        matches!(
            flushed,
            SessionFlushPrefixOutcome::Flushed {
                pending_generation: Some(1)
            }
        ),
        "{flushed:?}"
    );
    until_idle(&commands).await;
    drop(commands);
    let session = guarded(serving).await.unwrap();

    assert!(executor.provider.inner.calls().is_empty());
    let written = session.records_from(before).await.unwrap();
    assert!(written
        .iter()
        .any(|(_, record)| matches!(record, Record::View(_))));
    assert!(written.iter().all(|(_, record)| !matches!(
        record,
        Record::RunStart(_) | Record::StepStart(_) | Record::RefreshApplied(_)
    )));
    let operations = &session.operations;
    assert_eq!(operations.run.as_ref().unwrap().run_id, run);
    assert!(operations.plan.as_ref().unwrap().pending.is_some());
}
