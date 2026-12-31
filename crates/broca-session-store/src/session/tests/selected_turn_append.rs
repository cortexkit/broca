use super::restore_boundary::{log_bytes, queued, run_end, run_start};
use super::session_hold::{assert_named, hold, raw_append, Root};
use super::{addr, block_on, deployment, event, state, triple, Cipher, Record, Session};
use crate::backend::{BackendError, LocalBackend, MemoryBackend, SessionBackend, Version};
use crate::checkpoint::Checkpoint;
use crate::codec::Message as _;
use crate::head;
use crate::idindex::IdKind;
use crate::log::{ChainBase, LogEncoder};
use crate::record::{
    Delivery, DeliveryOrdered, PromoteOutcome, Retraction, SendEnded, SendPromoted,
};
use crate::session::{log_bind, Carry, NewInputMedia, SessionError};
use broca_records::floor::{FEATURE_FLOOR_FILENAME, SELECTED_TURN_FEATURE};
use serde_json::json;

const ID: &str = "selected-submission";

cipher_tests!(
    selected_turn_refuses_conflicts_before_append_and_carry_mutate,
    selected_turn_removals_reopen_and_allow_id_reuse,
    selected_turn_checkpoint_rejects_duplicate_ids_and_ordering,
    selected_turn_append_and_carry_raise_root_then_head,
    selected_turn_seal_fences_pending_and_ledger_independently,
    selected_turn_preparation_and_floor_failure_write_no_payload,
    selected_turn_log_failure_keeps_requirement_without_payload,
    selected_turn_current_original_checks_only_relevant_occurrences,
    selected_turn_nonempty_current_suffix_cannot_supply_a_missing_original,
);

pub(in crate::session) fn selected(id: &str) -> Record {
    let Record::QueuedSend(mut send) = queued(id) else {
        unreachable!()
    };
    send.send_id = Some("selected-send".into());
    send.delivery = Some("selected_turn".into());
    send.replaces_send_id = Some("previous-send".into());
    send.request = Some(
        json!({
            "model": {"provider_module_id": "synthetic", "model_id": "fixture"},
            "service_tier_level": null,
        })
        .into(),
    );
    Record::QueuedSend(send)
}

fn order(id: &str) -> Record {
    Record::DeliveryOrdered(DeliveryOrdered {
        submission_id: id.into(),
        order: json!({"modes": ["steer"]}),
        sent_by: None,
    })
}

pub(super) fn deliver(id: &str) -> Record {
    Record::Delivery(Delivery {
        submission_id: id.into(),
        run_id: "run".into(),
        mode: "steer".into(),
        input: Vec::new(),
        tool_call_id: None,
        appended_text: None,
        written_at_ms: None,
        tags_v1: None,
        input_listed: None,
        message: None,
    })
}

fn promote(id: &str, outcome: PromoteOutcome) -> Record {
    Record::SendPromoted(SendPromoted {
        request_id: "request".into(),
        caller: "direct".into(),
        send_id: "selected-send".into(),
        submission_id: Some(id.into()),
        outcome,
        reason: (outcome == PromoteOutcome::NotPromoted).then(|| "selected_turn".into()),
        run_id: (outcome == PromoteOutcome::Promoted).then(|| "run".into()),
        at_ms: 10,
    })
}

pub(in crate::session) fn retract(id: &str, failure: bool) -> Record {
    Record::Retraction(Retraction {
        submission_id: id.into(),
        failure: failure.then(|| json!({"class": "refused"})),
        ended: None,
    })
}

fn ended() -> Record {
    Record::SendEnded(SendEnded {
        submission_id: ID.into(),
        reason: None,
    })
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    head: (Vec<u8>, Version),
    folds: (Vec<u8>, Vec<u8>),
    log: Vec<u8>,
    next_seq: u64,
}

impl Snapshot {
    async fn read<B: SessionBackend>(session: &Session<B>) -> Self {
        Self {
            head: session.backend.read_head(&addr()).await.unwrap().unwrap(),
            folds: state(session),
            log: log_bytes(session).await,
            next_seq: session.next_seq(),
        }
    }
}

async fn publish<B: SessionBackend>(
    session: &mut Session<B>,
    records: &[Record],
    carried: bool,
) -> Result<(), SessionError> {
    if carried {
        session
            .seal_carrying(
                None,
                &Carry {
                    records,
                    ..Carry::default()
                },
                12,
            )
            .await?;
    } else {
        session.append(records, true).await?;
    }
    Ok(())
}

fn assert_queue_refusal(result: Result<(), SessionError>, detail: &str) {
    assert!(
        matches!(result, Err(SessionError::Fold(ref error)) if error.contains(detail)),
        "{result:?}"
    );
}

fn selected_turn_refuses_conflicts_before_append_and_carry_mutate(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let before = Snapshot::read(&session).await;
        let guard = selected(ID);
        let mut invalid = guard.clone();
        let Record::QueuedSend(send) = &mut invalid else {
            unreachable!()
        };
        send.request = None;
        let batches = [
            (vec![order(ID), guard.clone()], "delivery order"),
            (vec![guard.clone(), order(ID)], "cannot order"),
            (vec![guard.clone(), deliver(ID)], "cannot deliver"),
            (
                vec![guard.clone(), promote(ID, PromoteOutcome::Promoted)],
                "cannot promote",
            ),
            (vec![guard.clone(), guard.clone()], "cannot share"),
            (vec![guard.clone(), queued(ID)], "cannot share"),
            (vec![queued(ID), guard.clone()], "cannot share"),
            (
                vec![
                    guard.clone(),
                    retract(ID, false),
                    guard.clone(),
                    deliver(ID),
                ],
                "cannot deliver",
            ),
            (vec![invalid], "QueuedSend.request"),
        ];
        for (mut batch, detail) in batches {
            // A refused batch must not raise the state root or head requirements for an earlier record.
            batch.insert(0, hold(true, 1, None, 10));
            for carried in [false, true] {
                assert_queue_refusal(publish(&mut session, &batch, carried).await, detail);
                assert_eq!(Snapshot::read(&session).await, before);
                assert!(root.features().is_empty());
                assert!(root.format().is_none());
                assert!(!session.poisoned());
            }
        }

        session.append(&[order(ID)], true).await.unwrap();
        let before = Snapshot::read(&session).await;
        assert_queue_refusal(
            publish(&mut session, std::slice::from_ref(&guard), true).await,
            "delivery order",
        );
        assert_eq!(Snapshot::read(&session).await, before);
        session.append(&[queued("other")], true).await.unwrap();
        publish(&mut session, &[guard], true).await.unwrap();
        let carried = Snapshot::read(&session).await;
        assert_queue_refusal(
            publish(&mut session, &[queued(ID)], false).await,
            "cannot share",
        );
        assert_eq!(Snapshot::read(&session).await, carried);
        session.seal(None, 13).await.unwrap();
        let checkpoint = Snapshot::read(&session).await;
        assert_queue_refusal(
            publish(&mut session, &[deliver(ID)], true).await,
            "cannot deliver",
        );
        assert_eq!(Snapshot::read(&session).await, checkpoint);
        assert_eq!(root.features(), [SELECTED_TURN_FEATURE]);
        assert!(!session.poisoned());
    });
}

fn selected_turn_removals_reopen_and_allow_id_reuse(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        let Record::RunStart(mut start) = run_start("run") else {
            unreachable!()
        };
        start.submission_id = Some(ID.into());
        start.send_id = Some("selected-send".into());
        let cases = [
            vec![Record::RunStart(start), run_end("run")],
            vec![retract(ID, false)],
            vec![retract(ID, true)],
            vec![ended()],
        ];
        for removal in &cases {
            let store = MemoryBackend::default();
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session.append(&[selected(ID)], true).await.unwrap();
            let before = session.operations.queue.clone();
            session
                .append(&[promote(ID, PromoteOutcome::NotPromoted)], true)
                .await
                .unwrap();
            assert_eq!(session.operations.queue, before);
            session.seal(None, 12).await.unwrap();
            session.append(removal, true).await.unwrap();
            assert!(session.operations.queue.is_empty());
            session.close().await.unwrap();

            let mut session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert!(session.operations.queue.is_empty());
            assert!(session.head().names(SELECTED_TURN_FEATURE));
            session
                .append(
                    &[selected(ID), retract(ID, false), queued(ID), queued(ID)],
                    true,
                )
                .await
                .unwrap();
            session.close().await.unwrap();
            let session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(session.operations.queue.len(), 2);
            assert!(session
                .operations
                .queue
                .iter()
                .all(|entry| entry.submission_id == ID && entry.selected_turn.is_none()));
        }
    });
}

async fn install_checkpoint(
    session: &Session<&MemoryBackend>,
    store: &MemoryBackend,
    checkpoint: &Checkpoint,
) {
    let (log, _) = session.open_log();
    let encoder = LogEncoder::new(
        session.key.frame_key(),
        log_bind(&session.head.session_id, &log),
        checkpoint.next_seq,
        ChainBase {
            transcript: checkpoint.transcript_base,
            ledger: checkpoint.ledger_base,
        },
    );
    let bytes = encoder.checkpoint(&checkpoint.encode()).unwrap().bytes;
    let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
    let mut head = session.head().clone();
    head.open_log.as_mut().unwrap().synced_len = bytes.len() as u64;
    store.set_log(&addr(), &log, bytes);
    store
        .write_head(
            &addr(),
            &head::seal(&head, &session.key),
            Some(version),
            version + 1,
        )
        .await
        .unwrap();
}

fn selected_turn_checkpoint_rejects_duplicate_ids_and_ordering(cipher: Cipher) {
    block_on(async {
        let store = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.append(&[selected(ID)], true).await.unwrap();
        session.seal(None, 12).await.unwrap();
        let (_, _, checkpoint) = session.read_open_log().await.unwrap();
        assert_eq!(checkpoint.operational.queue[0].selected_turn, Some(true));

        for marker in [Some(true), None] {
            let mut bad = checkpoint.clone();
            let mut duplicate = bad.operational.queue[0].clone();
            duplicate.selected_turn = marker;
            bad.operational.queue.insert(0, duplicate);
            install_checkpoint(&session, &store, &bad).await;
            let result = Session::view(&store, addr(), &triple(), &key).await;
            assert!(
                matches!(result, Err(SessionError::Log(crate::log::LogError::Checkpoint(detail))) if detail.contains("cannot share a pending submission id"))
            );
        }
        let mut bad = checkpoint;
        bad.operational.ordered_next = Some(ID.into());
        install_checkpoint(&session, &store, &bad).await;
        let result = Session::view(&store, addr(), &triple(), &key).await;
        assert!(
            matches!(result, Err(SessionError::Log(crate::log::LogError::Checkpoint(detail))) if detail.contains("cannot order a pending selected turn"))
        );
    });
}

fn assert_root_raised(root: &Root) {
    assert_eq!(root.features(), [SELECTED_TURN_FEATURE]);
    assert_eq!(root.format().unwrap(), b"{\"floors\":{\"sessions\":37}}\n");
}

#[test]
fn spend_mode_and_selected_turn_validate_and_survive_independently() {
    use broca_records::floor::PREPAID_REFUSAL_FEATURE;

    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(Cipher::None);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        let mut both = match selected("both") {
            Record::QueuedSend(send) => send,
            _ => unreachable!(),
        };
        both.send_id = Some("both-send".into());
        both.refuse_spend_limit = Some(true);
        both.replaces_send_id = Some("not-in-queue".into());
        for (invalid, field) in [
            (
                crate::record::QueuedSend {
                    refuse_spend_limit: Some(false),
                    ..both.clone()
                },
                "QueuedSend.refuse_spend_limit",
            ),
            (
                crate::record::QueuedSend {
                    replaces_send_id: Some(String::new()),
                    ..both.clone()
                },
                "QueuedSend.replaces_send_id",
            ),
            (
                crate::record::QueuedSend {
                    wait_for_account: Some(false),
                    ..both.clone()
                },
                "QueuedSend.wait_for_account",
            ),
        ] {
            let record = Record::QueuedSend(invalid);
            assert_eq!(
                Record::decode(record.kind(), &record.encode_body())
                    .unwrap_err()
                    .at,
                field
            );
            assert!(session.append(&[record], true).await.is_err());
        }
        assert!(session.operations.queue.is_empty());
        assert!(!session.head().names(PREPAID_REFUSAL_FEATURE));
        assert!(!session.head().names(SELECTED_TURN_FEATURE));

        let Record::QueuedSend(mut previous) = queued("previous-submission") else {
            unreachable!();
        };
        previous.send_id = Some("previous-send".into());
        previous.refuse_spend_limit = Some(true);
        session
            .append(
                &[
                    Record::QueuedSend(previous),
                    selected(ID),
                    Record::QueuedSend(both),
                ],
                true,
            )
            .await
            .unwrap();
        let expected = [
            ("previous-submission", Some(true), None),
            (ID, None, Some(true)),
            ("both", Some(true), Some(true)),
        ];
        let markers = |operations: &crate::fold::operations::Operations| {
            operations
                .queue
                .iter()
                .map(|pending| {
                    (
                        pending.submission_id.clone(),
                        pending.refuse_spend_limit,
                        pending.selected_turn,
                    )
                })
                .collect::<Vec<_>>()
        };
        let expected = expected.map(|(id, mode, selected)| (id.to_owned(), mode, selected));
        assert_eq!(markers(&session.operations), expected);
        session.seal(None, 42).await.unwrap();
        session.close().await.unwrap();
        let loaded = Session::load(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(loaded.head().names(PREPAID_REFUSAL_FEATURE));
        assert!(loaded.head().names(SELECTED_TURN_FEATURE));
        assert_eq!(markers(&loaded.operations), expected);
        let records = loaded.find_id(IdKind::SubmissionId, "both").await.unwrap();
        assert!(records.iter().any(|(_, record)| matches!(record, Record::QueuedSend(send)
            if send.refuse_spend_limit == Some(true) && send.replaces_send_id.as_deref() == Some("not-in-queue"))));
    });
}

fn selected_turn_append_and_carry_raise_root_then_head(cipher: Cipher) {
    block_on(async {
        for carried in [false, true] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session.append(&[queued("ordinary")], true).await.unwrap();
            let before = Snapshot::read(&session).await;

            let blocked = root.0.join("heads").join(addr().0).join("head.tmp");
            std::fs::create_dir(&blocked).unwrap();
            let guard = [selected(ID)];
            let result = publish(&mut session, &guard, carried).await;
            assert!(
                matches!(result, Err(SessionError::Backend(BackendError::Io(_)))),
                "{result:?}"
            );
            assert_root_raised(&root);
            assert_eq!(Snapshot::read(&session).await, before);
            assert_named(&session, cipher, &[]).await;

            std::fs::remove_dir(&blocked).unwrap();
            publish(&mut session, &guard, carried).await.unwrap();
            assert_named(&session, cipher, &[SELECTED_TURN_FEATURE]).await;
            assert_eq!(session.operations.queue[1].selected_turn, Some(true));
            assert_eq!(
                session.operations.queue[1].send_id.as_deref(),
                Some("selected-send")
            );
            session.close().await.unwrap();

            let second_addr = crate::backend::SessionAddr("abcdef0123456789".into());
            let second_triple = crate::head::SessionTriple {
                session: "second".into(),
                ..triple()
            };
            let mut ordinary = Session::create(
                &store,
                second_addr.clone(),
                second_triple.clone(),
                &key,
                false,
            )
            .await
            .unwrap();
            ordinary.append(&[queued("ordinary")], true).await.unwrap();
            ordinary.seal(None, 12).await.unwrap();
            ordinary.close().await.unwrap();
            let ordinary = Session::load(&store, second_addr, &second_triple, &key)
                .await
                .unwrap();
            assert!(ordinary.head().features.is_empty());
            assert_root_raised(&root);
            ordinary.close().await.unwrap();
        }
    });
}

fn selected_turn_seal_fences_pending_and_ledger_independently(cipher: Cipher) {
    block_on(async {
        for pending_only in [false, true] {
            let source = Root::new();
            let store = LocalBackend::new(&source.0);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session.append(&[selected(ID)], true).await.unwrap();
            if pending_only {
                session.seal(None, 12).await.unwrap();
            } else {
                session.append(&[ended()], true).await.unwrap();
            }
            session.close().await.unwrap();

            // A fresh state root and an unlabelled head make the seal discover the prerequisite
            // from either its checkpoint or its retained ledger, with no contribution from the other.
            let (bytes, version) = store.read_head(&addr()).await.unwrap().unwrap();
            let (mut head, data_key) = head::open(&bytes, &key).unwrap();
            assert_eq!(head.features, [SELECTED_TURN_FEATURE]);
            head.features.clear();
            store
                .write_head(
                    &addr(),
                    &head::seal(&head, &data_key),
                    Some(version),
                    version + 1,
                )
                .await
                .unwrap();
            let root = Root::new();
            let store = LocalBackend::for_state_root(&source.0, &root.0);
            let mut session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert!(root.features().is_empty());
            assert!(root.format().is_none());
            assert_named(&session, cipher, &[]).await;
            let (records, _, checkpoint) = session.read_open_log().await.unwrap();
            assert_eq!(
                checkpoint.operational.queue.len(),
                usize::from(pending_only)
            );
            assert_eq!(records.iter().any(|(_, record)| matches!(record, Record::QueuedSend(send) if send.is_selected_turn())), !pending_only);
            assert_eq!(session.operations.queue.len(), usize::from(pending_only));

            session.seal(None, 13).await.unwrap();
            assert_named(&session, cipher, &[SELECTED_TURN_FEATURE]).await;
            assert_root_raised(&root);
            assert!(session
                .find_id(IdKind::SubmissionId, ID)
                .await
                .unwrap()
                .iter()
                .any(|(_, record)| record == &selected(ID)));
            session.close().await.unwrap();
            let reopened = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(reopened.operations.queue.len(), usize::from(pending_only));
            assert_named(&reopened, cipher, &[SELECTED_TURN_FEATURE]).await;
            reopened.close().await.unwrap();
        }
    });
}

fn selected_turn_preparation_and_floor_failure_write_no_payload(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.append(&[queued("ordinary")], true).await.unwrap();
        let before = Snapshot::read(&session).await;
        let guard = [selected(ID)];
        let bogus_media = NewInputMedia {
            record: 0,
            message: 0,
            block: 1,
            part: None,
            bytes: vec![1],
        };
        let result = session
            .append_input_media(&guard, vec![bogus_media], true)
            .await;
        assert!(matches!(result, Err(SessionError::Media(_))), "{result:?}");
        assert_eq!(Snapshot::read(&session).await, before);
        assert!(root.features().is_empty());
        assert!(root.format().is_none());

        let floor = root.0.join(FEATURE_FLOOR_FILENAME);
        std::fs::create_dir(&floor).unwrap();
        for carried in [false, true] {
            let failed = publish(&mut session, &guard, carried).await;
            assert!(
                matches!(failed, Err(SessionError::Backend(BackendError::Io(_)))),
                "{failed:?}"
            );
            assert_eq!(Snapshot::read(&session).await, before);
            assert!(root.format().is_none());
            assert!(!session.poisoned());
        }
        std::fs::remove_dir(&floor).unwrap();
        assert!(root.features().is_empty());
        session.close().await.unwrap();
        let reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_named(&reopened, cipher, &[]).await;
        assert_eq!(reopened.operations.queue.len(), 1);
        assert_eq!(reopened.operations.queue[0].submission_id, "ordinary");
        reopened.close().await.unwrap();
    });
}

fn selected_turn_log_failure_keeps_requirement_without_payload(cipher: Cipher) {
    block_on(async {
        for carried in [false, true] {
            let store = MemoryBackend::default();
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session.append(&[queued("ordinary")], true).await.unwrap();
            let before = log_bytes(&session).await;
            // The first mutation writes the required feature into the head; the next would
            // append the queue record or, for a seal, its intent.
            store.fail_once(1);
            let result = publish(&mut session, &[selected(ID)], carried).await;
            assert!(
                matches!(result, Err(SessionError::Backend(BackendError::Io(_)))),
                "{result:?}"
            );
            assert_named(&session, cipher, &[SELECTED_TURN_FEATURE]).await;
            assert_eq!(log_bytes(&session).await, before);
            drop(session);

            let session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_named(&session, cipher, &[SELECTED_TURN_FEATURE]).await;
            assert_eq!(session.operations.queue.len(), 1);
            assert_eq!(session.operations.queue[0].submission_id, "ordinary");
            assert!(session
                .find_id(IdKind::SubmissionId, ID)
                .await
                .unwrap()
                .is_empty());
        }
    });
}

fn selected_turn_current_original_checks_only_relevant_occurrences(cipher: Cipher) {
    block_on(async {
        let store = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.append(&[selected(ID)], true).await.unwrap();
        session.seal(None, 12).await.unwrap();
        let (_, _, mut checkpoint) = session.read_open_log().await.unwrap();
        checkpoint.operational.queue[0].selected_turn = None;
        install_checkpoint(&session, &store, &checkpoint).await;
        let index = session.head().id_index.clone().unwrap();
        drop(session);

        store.trace_object_reads();
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(session.operations.queue[0].selected_turn, None);
        session
            .append(&[event("unrelated"), queued("other")], true)
            .await
            .unwrap();
        assert!(store
            .take_object_read_trace()
            .iter()
            .all(|read| read.name != index));

        let before = Snapshot::read(&session).await;
        store.trace_object_reads();
        assert_queue_refusal(
            publish(&mut session, &[queued(ID)], false).await,
            "cannot share",
        );
        assert_queue_refusal(
            publish(&mut session, &[deliver(ID)], true).await,
            "cannot deliver",
        );
        assert_eq!(Snapshot::read(&session).await, before);
        assert!(store
            .take_object_read_trace()
            .iter()
            .any(|read| read.name == index));

        let (log, _) = session.open_log();
        for invalid in [
            queued(ID),
            deliver(ID),
            promote(ID, PromoteOutcome::Promoted),
            order(ID),
        ] {
            raw_append(&session, &[event("first in batch"), invalid]).await;
            let bad_log = log_bytes(&session).await;
            store.trace_object_reads();
            let failed = Session::load(&store, addr(), &triple(), &key).await;
            assert!(
                matches!(failed, Err(SessionError::Fold(ref detail)) if detail.contains("selected turn"))
            );
            assert!(store
                .take_object_read_trace()
                .iter()
                .any(|read| read.name == index));
            assert_eq!(
                store.read_head(&addr()).await.unwrap().unwrap(),
                before.head
            );
            assert_eq!(log_bytes(&session).await, bad_log);
            store.set_log(&addr(), &log, before.log.clone());
        }

        // The same live tail can explicitly remove the entry and reuse its ID. Neither the
        // writer nor replay needs the sealed selected-turn send once the removal has been folded.
        store.trace_object_reads();
        session
            .append(&[retract(ID, false), queued(ID), queued(ID)], true)
            .await
            .unwrap();
        drop(session);
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(store
            .take_object_read_trace()
            .iter()
            .all(|read| read.name != index));
        assert_eq!(
            session
                .operations
                .queue
                .iter()
                .filter(|entry| entry.submission_id == ID)
                .count(),
            2
        );
        // An indexed write check now sees the ordinary queued sends, not the sealed selected turn.
        session.append(&[deliver(ID)], true).await.unwrap();
        assert_eq!(session.operations.queue.len(), 1);
        assert_eq!(session.operations.queue[0].submission_id, "other");
    });
}

fn selected_turn_nonempty_current_suffix_cannot_supply_a_missing_original(cipher: Cipher) {
    block_on(async {
        let store = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .require_record_feature(SELECTED_TURN_FEATURE)
            .await
            .unwrap();
        session
            .append(
                &[
                    queued(ID),
                    ended(),
                    promote(ID, PromoteOutcome::NotPromoted),
                    queued("spare"),
                ],
                true,
            )
            .await
            .unwrap();
        session.seal(None, 12).await.unwrap();
        let (_, _, mut checkpoint) = session.read_open_log().await.unwrap();
        checkpoint.operational.queue[0].submission_id = ID.into();
        install_checkpoint(&session, &store, &checkpoint).await;
        drop(session);

        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        let records = session.find_id(IdKind::SubmissionId, ID).await.unwrap();
        assert!(matches!(
            Record::current_queued_records(&records, ID),
            [(_, Record::SendPromoted(_))]
        ));
        let before = Snapshot::read(&session).await;
        assert_queue_refusal(
            publish(&mut session, &[deliver(ID)], false).await,
            "no current queued original",
        );
        assert_eq!(Snapshot::read(&session).await, before);
        session
            .append(&[retract(ID, false), queued(ID)], true)
            .await
            .unwrap();
        session.close().await.unwrap();
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        session.append(&[deliver(ID)], true).await.unwrap();
        assert!(session.operations.queue.is_empty());
    });
}

#[test]
fn selected_turn_uses_any_guarded_original_in_the_current_suffix() {
    let delivery = deliver(ID);
    for records in [
        [(1, queued(ID)), (2, selected(ID))],
        [(1, selected(ID)), (2, queued(ID))],
    ] {
        assert_queue_refusal(
            super::super::selected_turn::check_ordinary_original(&records, ID, &delivery),
            "cannot deliver",
        );
    }
    let records = [
        (1, selected(ID)),
        (2, ended()),
        (3, queued(ID)),
        (4, queued(ID)),
    ];
    super::super::selected_turn::check_ordinary_original(&records, ID, &delivery).unwrap();
}

#[test]
fn selected_turn_session_futures_keep_indexed_checks_off_the_parent_stack() {
    let store = MemoryBackend::default();
    let key = deployment(Cipher::None);
    let triple = triple();
    let read = std::mem::size_of_val(&Session::view(&store, addr(), &triple, &key));
    let mut session = block_on(Session::create(&store, addr(), triple, &key, false)).unwrap();
    let append = std::mem::size_of_val(&session.append(&[selected(ID)], true));
    eprintln!("view future: {read} bytes; append future: {append} bytes");
    assert!(read < 4 * 1024, "view future uses {read} bytes");
    assert!(append < 12 * 1024, "append future uses {append} bytes");
}
