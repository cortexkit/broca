//! Compare the actual requests with what a restarted reader can establish. The
//! designated tool in this fixture is `read`, independent of any product name.

use super::*;
use broca_protocol::content::Role;
use broca_session_store::record::CallOutcome;
use broca_test_support::wait_for;

#[tokio::test]
async fn sealed_rides_keep_the_person_and_notice_distinct_even_with_identical_text() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for notice_first in [true, false] {
            let (planes, reached, release) = tool_gated();
            let pair = Pair::with_planes(reading(), false, planes, cipher).await;
            let first = pair
                .send("r1", from(core(), "open"), None, Some(person_plan()), None)
                .await;
            assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
            wait_for("carrying call", reached.notified(), String::new).await;
            for (id, notice) in [("q1", notice_first), ("q2", !notice_first)] {
                let mut input = from(module("gateway"), "same words");
                if notice {
                    input = marked(input, json!({"notice":true}));
                }
                let reply = pair
                    .send(
                        id,
                        input,
                        Some(json!({"modes":["tool_result"]})),
                        None,
                        Some(id),
                    )
                    .await;
                assert!(matches!(reply, SendOutcome::Pending { .. }), "{reply:?}");
            }
            release.notify_one();
            pair.idle().await;
            let calls = pair.store.provider.inner.calls();
            assert_eq!(calls.len(), 2);
            let count = |prompt: &[broca_protocol::Message]| {
                serde_json::to_string(prompt)
                    .unwrap()
                    .matches("same words")
                    .count()
            };
            assert_eq!(count(&calls[0].prompt), 0);
            assert_eq!(count(&calls[1].prompt), 2);
            drop(pair.commands);
            let mut session = pair.served.await.unwrap();
            let last = session.conversation.placed;
            assert!(session
                .seal_at_entry(last, &Default::default(), 1_000)
                .await
                .unwrap()
                .is_some());
            drop(session);
            let reopened = Session::load(
                pair.backend,
                SessionAddr(store::ADDR.into()),
                &store::triple(),
                &store::deployment(),
            )
            .await
            .unwrap();
            let entries = reopened.entries(1, 100).await.unwrap();
            let ledger = reopened.ledger_records_from(1).await.unwrap();
            let deliveries = ledger
                .iter()
                .filter_map(|(_, row)| match row {
                    Record::Delivery(d) if d.run_id == "r1" && d.mode == "tool_result" => Some(d),
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(deliveries.len(), 2);
            let mut notices = Vec::new();
            for d in deliveries {
                let send = ledger
                    .iter()
                    .find_map(|(_, row)| match row {
                        Record::QueuedSend(send) if send.submission_id == d.submission_id => {
                            Some(send)
                        }
                        _ => None,
                    })
                    .expect("original queued send, even after seal");
                let key = d
                    .message
                    .as_ref()
                    .and_then(|m| m.call_key.as_deref())
                    .expect("receipt has carrying call key");
                let rides = entries
                    .iter()
                    .flat_map(|e| e.state.delivered.iter())
                    .filter(|row| {
                        row.send_id == send.send_id
                            && row
                                .ride
                                .as_ref()
                                .is_some_and(|r| r.call_key == key && r.sender == "gateway")
                    })
                    .count();
                assert_eq!(rides, 1);
                notices.push(
                    send.message_marks
                        .as_ref()
                        .is_some_and(|m| m["notice"] == true),
                );
            }
            assert_eq!(notices, [notice_first, !notice_first]);
        }
    }
}

#[tokio::test]
async fn the_completion_of_an_earlier_call_does_not_answer_a_new_message() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for another_call in [false, true] {
            let (planes, reached, release) = tool_gated();
            let mut steps = reading();
            if another_call {
                // Both replies name the call "c1". The step that requested it
                // tells us whether the model had already seen the new message.
                steps.insert(1, store::read_step("another"));
            }
            let pair = Pair::with_planes(steps, false, planes, cipher).await;
            let first = pair
                .send("r1", from(core(), "open"), None, Some(person_plan()), None)
                .await;
            assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
            wait_for("earlier call", reached.notified(), String::new).await;
            let steer = pair
                .send(
                    "joined",
                    from(module("gateway"), "fresh"),
                    Some(json!({"modes":["steer"]})),
                    None,
                    Some("again"),
                )
                .await;
            assert!(matches!(steer, SendOutcome::Pending { .. }), "{steer:?}");
            release.notify_one();
            if another_call {
                wait_for("later call", reached.notified(), String::new).await;
                release.notify_one();
            }
            pair.idle().await;
            let calls = pair.store.provider.inner.calls();
            assert_eq!(calls.len(), 2 + usize::from(another_call));
            let visible = calls
                .iter()
                .map(|call| {
                    let person = call.prompt.iter().find(|row| {
                        row.role == Role::User && row.content.iter().any(|block| {
                        matches!(block, ContentBlock::Text { text } if text == "fresh")
                    })
                    });
                    person.map(|row| row.ordinal.expect("stored position") + 1)
                })
                .collect::<Vec<_>>();
            assert_eq!(visible[0], None);
            let ordinal = visible[1].unwrap();
            assert!(visible[1..].iter().all(|seen| *seen == Some(ordinal)));
            drop(pair.commands);
            let mut session = pair.served.await.unwrap();
            let last = session.conversation.placed;
            assert!(session
                .seal_at_entry(last, &Default::default(), 1_000)
                .await
                .unwrap()
                .is_some());
            drop(session);
            let reopened = Session::load(
                pair.backend,
                SessionAddr(store::ADDR.into()),
                &store::triple(),
                &store::deployment(),
            )
            .await
            .unwrap();
            let entries = reopened.entries(1, 100).await.unwrap();
            assert_eq!(entries.len() as u64, last);
            let person = entries
                .iter()
                .find(|entry| entry.ordinal == ordinal)
                .unwrap();
            let facts = person.state.facts.as_ref().unwrap();
            assert_eq!(facts.sender.as_deref(), Some("gateway"));
            assert_eq!(facts.run_id.as_deref(), Some("r1"));
            assert!(facts.marks.is_none());
            let records = reopened.ledger_records_from(1).await.unwrap();
            let mut placed = None;
            let mut has_message = false;
            for (_, record) in &records {
                match record {
                    Record::Delivery(delivery)
                        if delivery.run_id == "r1"
                            && delivery
                                .message
                                .as_ref()
                                .and_then(|message| message.mid.as_ref())
                                == Some(&facts.mid) =>
                    {
                        assert_eq!(delivery.mode, "steer");
                        has_message = true;
                    }
                    Record::StepStart(start) if start.run_id == "r1" && has_message => {
                        placed = Some(start.step_id);
                        break;
                    }
                    _ => {}
                }
            }
            assert_eq!(placed, Some(2));
            let mut success = Vec::new();
            for (_, record) in &records {
                let Record::BatchStart(batch) = record else {
                    continue;
                };
                let answered = records.iter().any(|(_, record)| {
                    matches!(record, Record::ToolOutcome(out)
                        if out.batch_id == batch.batch_id
                            && out.outcome == CallOutcome::Completed
                            && !out.is_error)
                });
                assert!(answered);
                success.push(batch.step_id);
            }
            assert_eq!(success, if another_call { vec![1, 2] } else { vec![1] });
            assert_eq!(
                success
                    .iter()
                    .any(|&step| visible[step as usize - 1].is_some()),
                another_call
            );
        }
    }
}
