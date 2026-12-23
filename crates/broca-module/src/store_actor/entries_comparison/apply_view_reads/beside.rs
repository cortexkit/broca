//! A view whose check must read a long sealed history waits for it beside the actor, which goes on
//! serving the session.

use super::long_chat::{chat, reopen};
use super::*;
use crate::store_actor::tests::idle;
use broca_core::compaction_v2::received::ReceivedView;
use broca_session_loop::compaction::{restore_live, view_record};
use broca_session_store::synthetic::Long;

/// Holds the builds of the sealed summary until it is opened, or dropped: a test that fails while
/// a build is held would otherwise never end, since its runtime waits for the build's thread.
#[derive(Default)]
pub(super) struct BuildGate(Arc<Notify>);

impl BuildGate {
    pub(super) fn held(&self) -> Arc<Notify> {
        Arc::clone(&self.0)
    }

    pub(super) fn open(&self) {
        self.0.notify_one();
    }

    /// How many hold the gate: the test, whoever opens chats with it, their actors and each
    /// build waiting for it.
    pub(super) fn holders(&self) -> usize {
        Arc::strong_count(&self.0)
    }
}

impl Drop for BuildGate {
    fn drop(&mut self) {
        self.open();
    }
}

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
    let gate = BuildGate::default();
    let actor = actor(session, parts, None, None).with_summary_build_gate(gate.held());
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

    gate.open();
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

/// The provider's next view: the cut moved `by` messages into the window.
async fn next_edits_in<B: SessionBackend>(session: &Session<B>, by: u64) -> Vec<Edit> {
    let start = session.conversation.window_start();
    vec![Edit::new(
        2,
        EditOp::Cut {
            through: super::long_chat::mid(session, start + by - 1).await,
        },
    )]
}

/// The records `views` are written as, in this order, each as a change against the one before it.
fn written_as(mut previous: Option<ReceivedView>, views: &[View]) -> Vec<(u32, Vec<u8>)> {
    let mut written = Vec::new();
    for view in views {
        let view = ReceivedView::from(view.clone());
        let record = view_record(previous.as_ref(), &view, Some("ck-mc")).unwrap();
        written.push((record.kind(), record.encode_body()));
        previous = Some(view);
    }
    written
}

/// The view records of `session`'s open log from seq `from` on.
async fn views_from<B: SessionBackend>(session: &Session<B>, from: u64) -> Vec<(u32, Vec<u8>)> {
    let records = session.open_log_records().await.unwrap();
    records
        .into_iter()
        .filter(|(seq, record)| *seq >= from && matches!(record, Record::View(_)))
        .map(|(_, record)| (record.kind(), record.encode_body()))
        .collect()
}

/// A view without a cut needs nothing of sealed history, so on its own it is answered at once.
/// Behind a view that waits for its summary it waits too: while the summary is built, and also
/// after, when a run still holds the compaction state and then lets it go without the actor
/// hearing of it. Each view is checked against the one accepted before it, and a provider's
/// older view is refused once a newer one is accepted.
#[tokio::test]
async fn a_view_that_needs_no_sealed_history_never_overtakes_one_that_waits_for_it() {
    let long = Long {
        window: 100,
        ..Long::new(1_500)
    };
    for alone in [true, false] {
        let (backend, parts, session) = chat(&long, Some("ck-mc")).await;
        let cut = View::seal(2, next_edits_in(&session, 20).await);
        let start = session.conversation.window_start();
        let dropped = super::long_chat::mid(&session, start + 41).await;
        // The drop is new in version 3, which the check compares with the view accepted before.
        let uncut = |version| {
            let mid = dropped.clone();
            View::seal(
                version,
                vec![Edit::new(3, EditOp::Drop { mid, part: None })],
            )
        };
        session.close().await.unwrap();
        let session = reopen(backend).await;
        let state = restore_live(&session, &bind()).await.unwrap();
        let previous = state.latest_received().cloned();
        let (next_seq, address) = (session.next_seq(), session.address().clone());
        let gate = BuildGate::default();
        let actor = actor(session, parts, None, None).with_summary_build_gate(gate.held());
        let compaction = Arc::clone(&actor.compaction_session);
        let summaries = Arc::clone(&actor.sealed_view_summaries);
        compaction.restore(state).await;
        let (commands, served) = serve(actor, backend);
        if alone {
            // Nobody releases the build: the answer needs none.
            assert!(accepted(&apply(&commands, uncut(3)).await));
            drop(commands);
            served.await.unwrap();
            continue;
        }

        let mut first = send_view(&commands, cut.clone());
        let mut second = send_view(&commands, uncut(3));
        idle(&commands).await;
        assert!(
            first.try_recv().is_err() && second.try_recv().is_err(),
            "both wait while the summary is built"
        );

        // What a run does while it writes its own view.
        let held = compaction.state.lock().await;
        gate.open();
        broca_test_support::wait_until("the actor to take the summary", || async {
            match summaries.contains(&address) {
                true => Ok(()),
                false => Err("no summary yet".into()),
            }
        })
        .await;
        idle(&commands).await;
        assert!(
            first.try_recv().is_err() && second.try_recv().is_err(),
            "both wait while the compaction state is held"
        );
        drop(held);
        let third = send_view(&commands, uncut(4));
        for (answer, name) in [(first, "first"), (second, "second"), (third, "third")] {
            let outcome = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, answer)
                .await
                .unwrap()
                .unwrap();
            assert!(accepted(&outcome), "the {name}: {outcome:?}");
        }
        drop(commands);
        let session = served.await.unwrap();
        assert!(
            views_from(&session, next_seq).await
                == written_as(previous, &[cut, uncut(3), uncut(4)]),
            "each is written as a change against the one sent before it"
        );
    }
}

/// A freeze that comes while a view's check still reads the sealed history waits for that view: the
/// chat isn't idle before the provider has its answer and the view applies.
#[tokio::test]
async fn harness_freeze_waits_for_a_view_whose_check_still_reads() {
    use cortexkit_role_llm_runner::harness_move::Model;
    use cortexkit_role_llm_runner::sealed::{
        FreezeAnswer, FreezeDestination, FreezeRequest, FreezeSealedRequest,
    };
    let long = Long {
        window: 100,
        ..Long::new(1_500)
    };
    let (backend, parts, session) = chat(&long, Some("ck-mc")).await;
    let edits = next_edits_in(&session, 20).await;
    session.close().await.unwrap();
    let gate = BuildGate::default();
    let mut actor =
        actor(reopen(backend).await, parts, None, None).with_summary_build_gate(gate.held());
    let (reply, answer) = oneshot::channel();
    let command = ApplyViewCommand {
        view: to_raw_value(&View::seal(2, edits)).unwrap(),
        caller: Some("ck-mc".into()),
    };
    actor.apply_view_or_wait(command, reply).await;

    let mut request = FreezeRequest::new("move-one", "freeze-one");
    let model = Model::new("openai".into(), "gpt".into());
    let to = FreezeDestination::new("opencode2", model);
    request.sealed = Some(FreezeSealedRequest::new(to, None));
    let waits = actor.freeze_for_move(request.clone()).await.unwrap();
    assert_eq!(waits, FreezeAnswer::new(false, 0));

    gate.open();
    let build = crate::store_actor::apply_view::summary_built(&mut actor.summary_build);
    let built = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, build)
        .await
        .unwrap();
    actor.take_summary(built);
    let (_, mailbox) = mpsc::unbounded_channel();
    actor.retry_views(&mailbox.into()).await;
    let outcome = answer.await.unwrap();
    assert!(accepted(&outcome), "{outcome:?}");
    assert!(actor.freeze_for_move(request).await.unwrap().idle);
    let applied = actor.session.operations.view_applied.as_ref().unwrap();
    assert_eq!(applied.view.version, 2);
}
