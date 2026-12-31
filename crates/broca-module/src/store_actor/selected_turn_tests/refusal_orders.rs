use super::*;

mod failed_reads;

const OLD: &str = "old input";
const CURRENT: &str = "current input";

fn send(parts: &mut SharedParts, id: &str, text: &str, marked: bool) -> Record {
    let Record::QueuedSend(mut send) = send_record(parts, id, text, false) else {
        unreachable!()
    };
    send.refuse_spend_limit = marked.then_some(true);
    send.receipt = Some(json!({"title": text}).into());
    Record::QueuedSend(send)
}

async fn name_readers(
    session: &mut Session<impl SessionBackend>,
    parts: &mut SharedParts,
    selected: bool,
) {
    if selected {
        select_reader(session, parts).await;
    }
    let id = "sub-name-mode";
    session
        .append(
            &[send(parts, id, "floor fixture", true), retract_record(id)],
            true,
        )
        .await
        .unwrap();
}

async fn reopen_checkpoint(mut session: Stored, backend: &'static MemoryBackend) -> Stored {
    session.seal(None, 1).await.unwrap();
    session.close().await.unwrap();
    Session::load(backend, addr(), &triple(), &deployment())
        .await
        .unwrap()
}

async fn check_starter(mut session: Stored, parts: SharedParts, held: bool, title: &str) {
    let tools = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut runner = executor(vec![text_step("a1", "answer")], None);
    runner.tool_dispatches = Some(tools.clone());
    let runner = Arc::new(runner);
    let expected = session.operations().queue.clone();
    let before = session.next_seq();
    assert_eq!(expected.len(), 1);
    assert_eq!(expected[0].submission_id, FRONT);
    assert_eq!(expected[0].send_id.as_deref(), Some("key-sub-front"));
    assert_eq!(expected[0].refuse_spend_limit, None);
    assert_eq!(session.operations().marked_send_count, 0);
    let mut actor = StoreActor::new(bind(), session, runner.clone(), Box::new(parts));
    let receipt = actor.queued(FRONT).await.unwrap().unwrap();
    assert_eq!(queue::receipt_field(&receipt, "title"), Some(json!(title)));
    assert_eq!(receipt.refuse_spend_limit, held.then_some(true));
    assert!(actor.reads_refusal_mode());
    actor.drain().await;
    assert_eq!(actor.run.is_some(), !held);
    actor.run_to_end().await;
    session = actor.into_session();
    let calls = runner.provider.inner.calls();
    assert!(tools.lock().unwrap().is_empty());
    if held {
        assert_eq!(session.next_seq(), before);
        assert_eq!(session.operations().queue, expected);
        assert!(calls.is_empty());
        assert!(runner.rebuild_points.lock().unwrap().is_empty());
    } else {
        assert!(session.operations().queue.is_empty());
        let run = session.operations().run.as_ref().unwrap();
        assert_eq!(
            run.start.as_ref().unwrap().submission_id.as_deref(),
            Some(FRONT)
        );
        assert_eq!(calls.len(), 1);
        let input = serde_json::to_string(&calls[0].prompt).unwrap();
        assert!(input.contains(CURRENT));
        assert!(!input.contains(OLD));
    }
    session.close().await.unwrap();
}

#[tokio::test]
async fn refusal_order_starter_checks_the_original_of_the_current_occurrence() {
    for selected in [false, true] {
        for held in [false, true] {
            let (mut session, backend, mut parts) = fresh().await;
            name_readers(&mut session, &mut parts, selected).await;
            let first = send(&mut parts, FRONT, OLD, true);
            session.append(&[first], true).await.unwrap();
            if held {
                session.operations.queue[0].refuse_spend_limit = None;
                session.operations.marked_send_count = 0;
            } else {
                let current = send(&mut parts, FRONT, CURRENT, false);
                session
                    .append(&[retract_record(FRONT), current], true)
                    .await
                    .unwrap();
            }
            let session = reopen_checkpoint(session, backend).await;
            assert_eq!(
                session
                    .head()
                    .features
                    .iter()
                    .any(|feature| feature == broca_records::floor::SELECTED_TURN_FEATURE),
                selected
            );
            check_starter(session, parts, held, if held { OLD } else { CURRENT }).await;
        }
    }
}

#[tokio::test]
async fn refusal_order_duplicate_originals_hold_in_either_order() {
    for selected in [false, true] {
        for marked_first in [false, true] {
            let (mut session, backend, mut parts) = fresh().await;
            name_readers(&mut session, &mut parts, selected).await;
            let first = send(&mut parts, FRONT, "first original", marked_first);
            let second = send(&mut parts, FRONT, "second original", !marked_first);
            session.append(&[first], true).await.unwrap();
            let position = session.position();
            let rejected = session
                .append(std::slice::from_ref(&second), true)
                .await
                .unwrap_err();
            assert!(
                matches!(rejected, SessionError::Fold(ref detail) if detail.contains("RefuseSpendLimitMismatch")),
                "{rejected:?}"
            );
            assert_eq!(session.position(), position);

            // Write the second original with the first absent from the in-memory queue, then
            // verify that a checkpoint containing both entries is refused as well.
            let first_pending = session.operations.queue.pop().unwrap();
            session.operations.marked_send_count = 0;
            session.append(&[second], true).await.unwrap();
            let second_pending = session.operations.queue[0].clone();
            session.operations.queue.push(first_pending.clone());
            session.operations.marked_send_count = 1;
            let position = session.position();
            let rejected = session.seal(None, 1).await.unwrap_err();
            assert!(
                matches!(rejected, SessionError::Checkpoint(_)),
                "{rejected:?}"
            );
            assert_eq!(session.position(), position);

            // The kept checkpoint has only the unmarked entry; both originals are separately
            // discoverable in the backend's ledger, where their relative order is significant.
            session.operations.queue = vec![if marked_first {
                second_pending
            } else {
                first_pending
            }];
            session.operations.marked_send_count = 0;
            let session = reopen_checkpoint(session, backend).await;
            let originals = session.find_id(IdKind::SubmissionId, FRONT).await.unwrap();
            let modes: Vec<_> = originals
                .iter()
                .filter_map(|(_, r)| match r {
                    Record::QueuedSend(send) => Some(send.refuse_spend_limit),
                    _ => None,
                })
                .collect();
            assert_eq!(
                modes,
                [
                    marked_first.then_some(true),
                    (!marked_first).then_some(true)
                ]
            );
            let title = if marked_first {
                "first original"
            } else {
                "second original"
            };
            check_starter(session, parts, true, title).await;
        }
    }
}
