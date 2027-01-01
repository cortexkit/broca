use super::*;

fn marked(id: &str, key: &str, text: &str) -> Record {
    let Record::QueuedSend(mut send) = send(id, key, text, 2) else {
        unreachable!()
    };
    send.refuse_spend_limit = Some(true);
    Record::QueuedSend(send)
}

async fn name_readers(session: &mut Session<MemoryBackend>, selected: bool) {
    if selected {
        name_selected_turn(session).await;
    }
    session
        .append(
            &[
                marked("sub-names-mode", "names-mode", "floor fixture"),
                retract("sub-names-mode"),
            ],
            true,
        )
        .await
        .unwrap();
    assert!(session.names_refusal_mode());
    assert_eq!(session.names_selected_turn(), selected);
}

#[tokio::test]
async fn refusal_order_signal_skips_an_outer_send_records_error_and_keeps_scanning() {
    use crate::run::ordered_sends::{signal_ordered_sends, OrderedSendsRead};

    let mut session = session().await;
    name_readers(&mut session, false).await;
    session
        .append(
            &[
                order(FRONT, &["steer"], None),
                queued(FRONT),
                order(FOLLOWER, &["steer"], None),
                queued(FOLLOWER),
            ],
            true,
        )
        .await
        .unwrap();
    let before = session.position();
    let (writer, mut link) = ActorWriter::new(&session, None);
    let collect = async move {
        let mut writer = writer;
        let mut read = OrderedSendsRead {
            tier: "default".into(),
            entries: Default::default(),
            queue_occurrences: 0,
        };
        signal_ordered_sends(&mut writer, &mut read).await
    };
    let serve = async {
        let mut attempted = Vec::new();
        while let Some(request) = link.next().await {
            if let Request::SendRecords { submission_id, .. } = &request {
                attempted.push(submission_id.clone());
                if submission_id == FRONT {
                    let Request::SendRecords { reply, .. } = request else {
                        unreachable!()
                    };
                    // Fail the writer request, not the indexed read inside a successful reply.
                    reply.send(Err(SessionError::OwnerGone)).unwrap();
                    continue;
                }
            }
            link.serve(&mut session, request).await;
        }
        attempted
    };
    let (answer, attempted) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        tokio::join!(collect, serve)
    })
    .await
    .unwrap();
    let answer = answer.unwrap();
    assert_eq!(attempted, [FRONT, FOLLOWER]);
    assert!(!answer.sends.contains_key(FRONT));
    assert!(answer.sends.contains_key(FOLLOWER));
    assert_eq!(session.position(), before);
}

#[tokio::test]
async fn refusal_order_boundaries_deliver_or_expire_a_mode_found_in_the_checkpoint_original() {
    for selected in [false, true] {
        for expiry in [None, Some(NOW - 1)] {
            let mut session = session().await;
            name_readers(&mut session, selected).await;
            session
                .append(
                    &[
                        order(FRONT, &["tool_result", "steer"], expiry),
                        marked(FRONT, "guard-key", "private queued input"),
                    ],
                    true,
                )
                .await
                .unwrap();
            session.operations.queue[0].refuse_spend_limit = None;
            session.operations.marked_send_count = 0;
            session.seal(None, 1).await.unwrap();
            assert_eq!(session.operations.queue[0].waits_for_run, Some(true));

            let observed = run_boundaries(session, 1, Change::None).await;
            assert!(observed.pending.is_empty());
            assert!(observed.previews.len() >= 2);
            assert!(observed
                .records
                .iter()
                .any(|r| matches!(r, Record::StepStart(_))));
            assert!(observed
                .records
                .iter()
                .any(|r| matches!(r, Record::BatchEnd(_))));
            let prompt_uses: usize = observed
                .prompts
                .iter()
                .map(|prompt| prompt.matches("private queued input").count())
                .sum();
            let ends = observed.ends(FRONT);
            let deliveries = observed.deliveries(FRONT);
            if expiry.is_some() {
                assert!(deliveries.is_empty());
                assert_eq!(prompt_uses, 0);
                assert_eq!(ends.len(), 1);
                let Record::SendEnded(end) = &observed.records[ends[0]] else {
                    panic!("expected a durable expiry");
                };
                assert_eq!(end.reason, Some(json!({"kind": "expired"})));
            } else {
                assert_eq!(deliveries.len(), 1);
                assert!(prompt_uses > 0);
                assert!(ends.is_empty());
            }
        }
    }
}

#[tokio::test]
async fn refusal_order_boundaries_deliver_an_ordinary_join_after_a_marked_removal() {
    for selected in [false, true] {
        for mode in ["steer", "tool_result"] {
            let mut session = session().await;
            name_readers(&mut session, selected).await;
            session
                .append(
                    &[
                        order(FRONT, &["tool_result"], None),
                        marked(FRONT, "old-key", "withdrawn input"),
                        retract(FRONT),
                        order(FRONT, &[mode], None),
                        send(FRONT, "current-key", "current input", 7),
                    ],
                    true,
                )
                .await
                .unwrap();
            session.seal(None, 1).await.unwrap();
            assert_eq!(session.operations.queue[0].submission_id, FRONT);
            let records = session.send_records(FRONT).await.unwrap().records.unwrap();
            let decoded = ordered_send(FRONT, false, false, &records, "default")
                .unwrap()
                .ok()
                .unwrap();
            assert_eq!(decoded.send_id, "current-key");

            let observed = run_boundaries(session, 1, Change::None).await;
            let deliveries = observed.deliveries(FRONT);
            assert_eq!(deliveries.len(), 1);
            let (step, delivery) = deliveries[0];
            assert_eq!(delivery.mode, mode);
            assert_eq!(delivery.written_at_ms, Some(7));
            assert_eq!(observed.prompts[step].matches("current input").count(), 1);
            assert!(observed
                .prompts
                .iter()
                .all(|p| !p.contains("withdrawn input")));
            assert!(observed.pending.is_empty());
            assert!(observed.ends(FRONT).is_empty());
        }
    }
}

#[tokio::test]
async fn refusal_order_boundaries_do_not_join_from_a_readable_old_request() {
    let mut session = session().await;
    name_readers(&mut session, false).await;
    session
        .append(
            &[
                order(FRONT, &["steer"], None),
                send(FRONT, "old-key", "old input", 2),
            ],
            true,
        )
        .await
        .unwrap();
    let pending = session.operations.queue[0].clone();
    let Record::SendPromoted(mut refusal) = promote(FRONT, "old-key") else {
        unreachable!()
    };
    refusal.outcome = PromoteOutcome::NotPromoted;
    refusal.reason = Some("not_pending".into());
    refusal.run_id = None;
    session
        .append(&[retract(FRONT), Record::SendPromoted(refusal)], true)
        .await
        .unwrap();
    session.operations.queue.push(pending.clone());
    session.seal(None, 1).await.unwrap();

    let observed = run_boundaries(session, 1, Change::None).await;
    observed.assert_held(FRONT);
    assert_eq!(observed.pending, [pending]);
    assert!(observed.prompts.iter().all(|p| !p.contains("old input")));
}
