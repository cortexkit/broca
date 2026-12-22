//! A view whose check must read a long sealed history waits for it beside the actor, which goes on
//! serving the session.

use super::long_chat::{chat, reopen};
use super::*;
use broca_core::compaction_v2::received::ReceivedView;
use broca_session_loop::compaction::{restore_live, view_record};
use broca_session_store::synthetic::Long;

fn send_view(commands: &Commands, view: View) -> oneshot::Receiver<StoreOutcome> {
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Store {
            command: StoreCommand::ApplyView(Box::new(ApplyViewCommand {
                view: to_raw_value(&view).unwrap(),
                caller: Some("ck-mc".into()),
            })),
            reply,
        })
        .unwrap();
    answer
}

fn accepted(outcome: &StoreOutcome) -> bool {
    matches!(outcome, StoreOutcome::ViewApplied(answer) if answer == r#"{"answer":"accepted"}"#)
}

#[tokio::test]
async fn a_send_goes_ahead_of_views_waiting_for_sealed_history() {
    let long = Long {
        window: 100,
        ..Long::new(1_500)
    };
    let (backend, parts, session) = chat(&long, Some("ck-mc")).await;
    let edits = next_edits_in(&session, 20).await;
    session.close().await.unwrap();
    let session = reopen(backend).await;
    let mut previous = restore_live(&session, &bind())
        .await
        .unwrap()
        .latest_received()
        .cloned();
    let next_seq = session.next_seq();
    let gate = Arc::new(Notify::new());
    let actor = actor(session, parts, None, None)
        .with_readers(Arc::new(move || backend))
        .with_summary_build_gate(Arc::clone(&gate));
    let (commands, served) = serve(actor, backend);

    crate::store_entries::PROJECTED.with(|count| count.set(0));
    let mut first = send_view(&commands, View::seal(2, edits.clone()));
    let mut second = send_view(&commands, View::seal(3, edits.clone()));
    let sent = send_planned(&commands, "live", untooled("continue"), "plan-1", None).await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    completed(&commands, "live").await;
    assert!(
        first.try_recv().is_err() && second.try_recv().is_err(),
        "the run ended while the views waited"
    );
    assert_eq!(
        crate::store_entries::PROJECTED.with(|count| count.get()),
        0,
        "the actor read none of the history the views wait for"
    );

    gate.notify_one();
    for answer in [first, second] {
        let outcome = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, answer)
            .await
            .unwrap()
            .unwrap();
        assert!(accepted(&outcome), "in the order they came: {outcome:?}");
    }
    drop(commands);
    let session = served.await.unwrap();
    let mut expected = Vec::new();
    for version in [2, 3] {
        let view = ReceivedView::from(View::seal(version, edits.clone()));
        let record = view_record(previous.as_ref(), &view, Some("ck-mc")).unwrap();
        expected.push((record.kind(), record.encode_body()));
        previous = Some(view);
    }
    let written: Vec<_> = session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter(|(seq, record)| *seq >= next_seq && matches!(record, Record::View(_)))
        .map(|(_, record)| (record.kind(), record.encode_body()))
        .collect();
    assert!(written == expected, "the views are written as before");
}

/// The provider's next view, the cut moved `by`
/// messages into it.
async fn next_edits_in(session: &Session<&'static MemoryBackend>, by: u64) -> Vec<Edit> {
    let start = session.conversation.window_start();
    vec![Edit::new(
        2,
        EditOp::Cut {
            through: super::long_chat::mid(session, start + by - 1).await,
        },
    )]
}
