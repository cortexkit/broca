use super::{
    addr, assert_refused, deployment, end, hex, input, load, log_bytes, move_to, repair, run_start,
    triple, unchecked, Cipher, LocalBackend, MemoryBackend, Record, Recovery, Root, Session,
    SessionError, NOW, PREPAID_REFUSAL_FEATURE, SEND,
};
use crate::backend::SessionBackend as _;
use crate::codec::{Message as _, Raw, Value as _};
use crate::head::{self, Residence};
use crate::log::LogError;
use crate::record::{AccountQuestion, QueuedSend, QueuedSpendRetry, Retraction, Stream};
use crate::session::tests::selected_turn_append::selected;
use broca_protocol::caller::RunFinishReason;
use futures::executor::block_on;

cipher_tests!(
    mode_conflict_after_lost_retraction_keeps_only_the_later_queue_entry,
    mode_conflict_after_lost_retraction_has_the_usual_run_start_effect,
    mode_conflict_after_ledger_loss_still_refuses_a_bound_spending_retry,
    mode_conflict_repair_refuses_without_an_earlier_ledger_gap,
    mode_conflict_repair_never_drops_an_authenticated_invalid_mode,
    mode_conflict_in_an_intact_log_is_refused_only_by_normal_load,
    selected_conflict_with_spending_mode_only_relaxes_after_ledger_loss,
);

const MODES: [Option<bool>; 2] = [None, Some(true)];

fn spending_retry(id: &str) -> Record {
    let question: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../record/account_question/account_question.golden.json"
    ))
    .unwrap();
    let question = AccountQuestion::read(Raw::Len(question.to_string().as_bytes())).unwrap();
    Record::QueuedSpendRetry(
        QueuedSpendRetry::new(id.into(), question, "choice".into(), 40_000, 70_000, 41_000)
            .unwrap(),
    )
}

fn send(id: &str, mode: Option<bool>, send_id: &str) -> Record {
    let mut send = QueuedSend::decode(b"\x12\x01s").unwrap();
    send.submission_id = id.into();
    send.refuse_spend_limit = mode;
    send.send_id = Some(send_id.into());
    Record::QueuedSend(send)
}

fn retract(id: &str) -> Record {
    Record::Retraction(Retraction {
        submission_id: id.into(),
        failure: None,
        ended: None,
    })
}

fn submitted_start(mode: Option<bool>) -> Record {
    let Record::RunStart(mut start) = run_start("later", false) else {
        unreachable!()
    };
    start.submission_id = Some(SEND.into());
    start.refuse_spend_limit = mode;
    Record::RunStart(start)
}

async fn assert_kept<B: crate::backend::SessionBackend>(
    session: &Session<B>,
    kept: &[(u64, Record)],
) {
    assert!(session.head().names(PREPAID_REFUSAL_FEATURE));
    for (seq, record) in kept {
        assert_eq!(
            session
                .ledger_record(*seq)
                .await
                .unwrap()
                .unwrap()
                .encode_body(),
            record.encode_body(),
        );
    }
}

fn mode_conflict_after_lost_retraction_keeps_only_the_later_queue_entry(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        for (index, earlier) in MODES.into_iter().enumerate() {
            let later = MODES[1 - index];
            let (source, cut, moved) = (Root::new(), Root::new(), Root::new());
            let store = LocalBackend::new(&source.0);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            let first = send(SEND, earlier, "first");
            let duplicate = send(SEND, earlier, "duplicate");
            let first_seq = session
                .append(&[first.clone(), duplicate.clone()], true)
                .await
                .unwrap();
            session
                .append(&[run_start("active", false)], true)
                .await
                .unwrap();
            session.seal(None, 20).await.unwrap();
            let (log, gap) = session.open_log();
            session.append(&[retract(SEND)], false).await.unwrap();
            let end_gap = session.open_log().1;
            let last = send(SEND, later, "replacement");
            let last_seq = session
                .append(std::slice::from_ref(&last), false)
                .await
                .unwrap();
            let mut bytes = log_bytes(&session).await;
            drop(session);
            drop(store);
            // In one direction the later send begins exactly where the lost frame did.
            if earlier.is_none() {
                bytes.drain(gap as usize..end_gap as usize);
            } else {
                bytes[gap as usize + 60] ^= 0x40;
            }
            std::fs::write(
                source.0.join("logs").join(addr().0).join(hex(&log.0)),
                bytes,
            )
            .unwrap();

            let store = LocalBackend::new(&source.0);
            let Recovery::Recovered(result) =
                repair(&store, &key, earlier.is_none()).await.unwrap()
            else {
                panic!("expected a repaired ledger gap");
            };
            assert!(result.loss_aware);
            assert_eq!(result.ended_sends, [SEND]);
            assert_eq!(result.interrupted_runs, ["active"]);
            let mut session = load(&store, &key).await;
            let (closing, _, checkpoint) = session.read_open_log().await.unwrap();
            let closing: Vec<_> = closing
                .iter()
                .filter_map(|(_, record)| {
                    // Repair and reopen each record their writer generation.
                    (record.stream() == Stream::Ledger
                        && !matches!(record, Record::WriterOpened(_)))
                    .then_some(record)
                })
                .collect();
            assert!(checkpoint.covers_through >= last_seq);
            let queue = &checkpoint.operational.queue;
            assert_eq!(queue.len(), 1);
            assert_eq!(queue[0].submission_id, SEND);
            assert_eq!(queue[0].send_id.as_deref(), Some("replacement"));
            assert_eq!(queue[0].refuse_spend_limit, later);
            assert!(checkpoint.operational.run_going);
            assert!(checkpoint
                .operational
                .run
                .as_ref()
                .unwrap()
                .finished
                .is_none());
            assert_eq!(closing.len(), 2);
            assert!(matches!(closing[0], Record::SendEnded(end)
                if end.submission_id == SEND && end.by_repair()));
            assert!(matches!(closing[1], Record::RunEnd(end)
                if end.run_id == "active" && end.reason == RunFinishReason::Interrupted));
            let kept = [
                (first_seq, first),
                (first_seq + 1, duplicate),
                (last_seq, last),
            ];
            assert_kept(&session, &kept).await;

            let cut_at = session
                .append(&[input("after repair")], true)
                .await
                .unwrap();
            session.close().await.unwrap();
            assert!(!cut.names_evidence());
            let cutting = LocalBackend::for_state_root(&source.0, &cut.0);
            let mut session = load(&cutting, &key).await;
            session.seal(Some(cut_at), NOW + 100).await.unwrap();
            session.close().await.unwrap();
            assert!(cut.names_evidence());
            assert_kept(&load(&cutting, &key).await, &kept).await;

            let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
            let target = LocalBackend::for_state_root(moved.0.join("session-store"), &moved.0);
            move_to(&store, version, &key, &target, &moved).await;
            let mut session = load(&target, &key).await;
            assert_kept(&session, &kept).await;
            assert!(session.operations.queue.is_empty());
            assert!(!session.operations.run_going);
            let queued = send(SEND, later, "tail");
            let conflict = send(SEND, earlier, "bad tail");
            session.append(&[queued], true).await.unwrap();
            let before = log_bytes(&session).await;
            assert!(
                matches!(session.append(std::slice::from_ref(&conflict), true).await,
                Err(SessionError::Fold(why)) if why.contains("QueuedSend differs from pending submission"))
            );
            assert_eq!(log_bytes(&session).await, before);
            assert!(!session.poisoned());
            unchecked(&mut session, conflict).await;
            drop(session);
            assert!(
                matches!(Session::load(&target, addr(), &triple(), &key).await,
                Err(SessionError::Fold(why)) if why.contains("QueuedSend differs from pending submission"))
            );
        }
    });
}

fn mode_conflict_after_lost_retraction_has_the_usual_run_start_effect(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        for (index, earlier) in MODES.into_iter().enumerate() {
            let later = MODES[1 - index];
            let store = MemoryBackend::default();
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session
                .append(
                    &[
                        run_start("later", false),
                        end("later"),
                        run_start("active", false),
                        send(SEND, earlier, "pending"),
                    ],
                    true,
                )
                .await
                .unwrap();
            let (log, gap) = session.open_log();
            session.append(&[retract(SEND)], false).await.unwrap();
            let start = submitted_start(later);
            let seq = session
                .append(std::slice::from_ref(&start), false)
                .await
                .unwrap();
            let mut bytes = log_bytes(&session).await;
            drop(session);
            bytes[gap as usize + 60] ^= 0x40;
            store.set_log(&addr(), &log, bytes);

            let Recovery::Recovered(result) =
                repair(&store, &key, earlier.is_some()).await.unwrap()
            else {
                panic!("expected a repaired ledger gap");
            };
            assert!(result.loss_aware);
            assert!(result.ended_sends.is_empty(), "RunStart consumes its send");
            assert_eq!(result.interrupted_runs, ["later", "active"]);
            let session = load(&store, &key).await;
            assert_kept(&session, &[(seq, start)]).await;
            let (_, _, checkpoint) = session.read_open_log().await.unwrap();
            assert!(checkpoint.operational.queue.is_empty());
            assert!(checkpoint.operational.run_going);
            let run = checkpoint.operational.run.unwrap();
            assert_eq!(run.run_id, "later");
            assert!(run.finished.is_none());
            assert_eq!(run.start.unwrap().refuse_spend_limit, later);
            assert_eq!(
                session.operations.run.as_ref().unwrap().finished,
                Some(RunFinishReason::Interrupted),
            );
        }
    });
}

fn mode_conflict_after_ledger_loss_still_refuses_a_bound_spending_retry(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        let id = "sub-fixture-run";
        let retry = spending_retry(id);
        for display in [false, true] {
            let store = MemoryBackend::default();
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session
                .append(&[send(id, None, "bound"), retry.clone()], true)
                .await
                .unwrap();
            let (log, gap) = session.open_log();
            session.append(&[retract(id)], false).await.unwrap();
            session
                .append(&[send(id, Some(true), "replacement")], false)
                .await
                .unwrap();
            let mut bytes = log_bytes(&session).await;
            drop(session);
            // Damage hides the retraction of the send with the queued spending retry.
            bytes[gap as usize + 60] ^= 0x40;
            store.set_log(&addr(), &log, bytes.clone());
            assert_refused(&store, &key, display, log, &bytes, |error| {
                matches!(
                    error,
                    SessionError::QueuedSpendRetryFold(
                        "submission already has a queued spending retry"
                    )
                )
            })
            .await;
        }
    });
}

fn selected_conflict_with_spending_mode_only_relaxes_after_ledger_loss(cipher: Cipher) {
    #[derive(Debug, Clone, Copy)]
    enum Cut {
        Intact,
        StrayByte,
        Transcript,
        LaterLedger,
        RetractDamaged,
        RetractDeleted,
    }

    block_on(async {
        let id = "sub-fixture-run";
        let key = deployment(cipher);
        for bound in [false, true] {
            for cut in [
                Cut::Intact,
                Cut::StrayByte,
                Cut::Transcript,
                Cut::LaterLedger,
                Cut::RetractDamaged,
                Cut::RetractDeleted,
            ] {
                let store = MemoryBackend::default();
                let mut session = Session::create(&store, addr(), triple(), &key, false)
                    .await
                    .unwrap();
                // Name both features on the head and keep the pending send in a checkpoint.
                session
                    .append(
                        &[selected("unrelated"), send(id, Some(true), "original")],
                        true,
                    )
                    .await
                    .unwrap();
                if bound {
                    session.append(&[spending_retry(id)], true).await.unwrap();
                }
                session.seal(None, 20).await.unwrap();
                let (log, before) = session.open_log();
                let loses_retraction = matches!(cut, Cut::RetractDamaged | Cut::RetractDeleted);
                if loses_retraction {
                    session.append(&[retract(id)], false).await.unwrap();
                } else if matches!(cut, Cut::Transcript) {
                    unchecked(&mut session, input("lost transcript")).await;
                }
                let at_conflict = session.open_log().1;
                let conflict = selected(id);
                let seq = session.next_seq();
                if loses_retraction {
                    session
                        .append(std::slice::from_ref(&conflict), false)
                        .await
                        .unwrap();
                } else {
                    unchecked(&mut session, conflict.clone()).await;
                }
                let after_conflict = session.open_log().1;
                if matches!(cut, Cut::LaterLedger) {
                    unchecked(&mut session, retract("another")).await;
                }
                unchecked(&mut session, send("later", None, "later")).await;
                unchecked(&mut session, input("kept transcript")).await;
                let mut bytes = log_bytes(&session).await;
                drop(session);
                match cut {
                    Cut::Intact => {}
                    Cut::StrayByte => bytes.insert(before as usize, 0x40),
                    Cut::Transcript | Cut::RetractDamaged => bytes[before as usize + 60] ^= 0x40,
                    Cut::LaterLedger => bytes[after_conflict as usize + 60] ^= 0x40,
                    Cut::RetractDeleted => {
                        bytes.drain(before as usize..at_conflict as usize);
                    }
                }
                store.set_log(&addr(), &log, bytes.clone());

                if matches!(cut, Cut::Intact) {
                    assert_eq!(
                        repair(&store, &key, false).await.unwrap(),
                        Recovery::NotNeeded
                    );
                    assert!(
                        matches!(Session::load(&store, addr(), &triple(), &key).await,
                        Err(SessionError::Fold(why)) if why.contains("selected turn"))
                    );
                } else if bound || !loses_retraction {
                    let head = store.read_head(&addr()).await.unwrap();
                    assert_refused(&store, &key, false, log, &bytes, |error| {
                        if bound {
                            matches!(error, SessionError::QueuedSpendRetryFold(
                                "submission already has a queued spending retry"))
                        } else {
                            matches!(error, SessionError::Fold(why) if why.contains("selected turn"))
                        }
                    }).await;
                    assert_eq!(store.read_head(&addr()).await.unwrap(), head);
                } else {
                    let Recovery::Recovered(result) = repair(&store, &key, false)
                        .await
                        .unwrap_or_else(|error| panic!("repair after {cut:?} failed: {error:?}"))
                    else {
                        panic!("expected repair after {cut:?}");
                    };
                    assert!(result.loss_aware);
                    let session = load(&store, &key).await;
                    assert_kept(&session, &[(seq, conflict)]).await;
                    let (_, _, checkpoint) = session.read_open_log().await.unwrap();
                    let original = checkpoint
                        .operational
                        .queue
                        .iter()
                        .find(|entry| entry.submission_id == id)
                        .unwrap();
                    assert_eq!(original.send_id.as_deref(), Some("original"));
                    assert_eq!(original.selected_turn, None);
                    assert_eq!(original.refuse_spend_limit, Some(true));
                    assert!(session.operations.queue.is_empty());
                }
            }
        }
    });
}

fn mode_conflict_repair_refuses_without_an_earlier_ledger_gap(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        for display in [false, true] {
            for (gap_after, transcript_only) in [(true, false), (false, true), (false, false)] {
                for (conflict, expected) in [
                    (
                        send(SEND, None, "conflict"),
                        "QueuedSend differs from pending submission",
                    ),
                    (
                        submitted_start(None),
                        "RunStart differs from pending submission",
                    ),
                ] {
                    let store = MemoryBackend::default();
                    let mut session = Session::create(&store, addr(), triple(), &key, false)
                        .await
                        .unwrap();
                    session
                        .append(&[send(SEND, Some(true), "pending")], true)
                        .await
                        .unwrap();
                    if gap_after {
                        unchecked(&mut session, conflict.clone()).await;
                    }
                    let (log, gap) = session.open_log();
                    let version = session.head_version();
                    if gap_after {
                        unchecked(&mut session, retract("unrelated")).await;
                    } else {
                        if transcript_only {
                            unchecked(&mut session, input("lost transcript")).await;
                        }
                        unchecked(&mut session, conflict).await;
                    }
                    unchecked(&mut session, send("unrelated", None, "kept")).await;
                    unchecked(&mut session, input("kept transcript")).await;
                    let mut bytes = log_bytes(&session).await;
                    drop(session);
                    if gap_after || transcript_only {
                        bytes[gap as usize + 60] ^= 0x40;
                    } else {
                        // Extra bytes break the log without breaking either stream's chain.
                        bytes.insert(gap as usize, 0x40);
                    }
                    store.set_log(&addr(), &log, bytes.clone());
                    assert_refused(
                        &store,
                        &key,
                        display,
                        log,
                        &bytes,
                        |error| matches!(error, SessionError::Fold(why) if why.contains(expected)),
                    )
                    .await;
                    let (stored, after) = store.read_head(&addr()).await.unwrap().unwrap();
                    let (head, _) = head::open(&stored, &key).unwrap();
                    if display {
                        assert_eq!(version, after);
                        assert_eq!(head.residence, Residence::Local(()));
                    } else {
                        assert!(after > version);
                        assert!(matches!(head.residence, Residence::Recovering(_)));
                    }
                }
            }
        }
    });
}

fn mode_conflict_repair_never_drops_an_authenticated_invalid_mode(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        for display in [false, true] {
            for (bad_record, field) in [
                (
                    send(SEND, Some(false), "invalid"),
                    "QueuedSend.refuse_spend_limit",
                ),
                (submitted_start(Some(false)), "RunStart.refuse_spend_limit"),
            ] {
                let store = MemoryBackend::default();
                let mut session = Session::create(&store, addr(), triple(), &key, false)
                    .await
                    .unwrap();
                session
                    .append(&[send(SEND, Some(true), "pending")], true)
                    .await
                    .unwrap();
                let (log, gap) = session.open_log();
                unchecked(&mut session, retract("unrelated")).await;
                unchecked(&mut session, bad_record).await;
                unchecked(&mut session, input("survives damage")).await;
                let mut bytes = log_bytes(&session).await;
                drop(session);
                bytes[gap as usize + 60] ^= 0x40;
                store.set_log(&addr(), &log, bytes.clone());
                assert_refused(&store, &key, display, log, &bytes, |error| {
                    matches!(error, SessionError::Log(LogError::Undecodable { error, .. })
                        if error.at == field)
                })
                .await;
            }
        }
    });
}

fn mode_conflict_in_an_intact_log_is_refused_only_by_normal_load(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        for (conflict, expected) in [
            (
                send(SEND, None, "conflict"),
                "QueuedSend differs from pending submission",
            ),
            (
                submitted_start(None),
                "RunStart differs from pending submission",
            ),
        ] {
            let store = MemoryBackend::default();
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session
                .append(&[send(SEND, Some(true), "pending")], true)
                .await
                .unwrap();
            unchecked(&mut session, conflict).await;
            let bytes = log_bytes(&session).await;
            let (log, end) = session.open_log();
            drop(session);
            let head = store.read_head(&addr()).await.unwrap();
            for display in [false, true] {
                assert!(matches!(
                    repair(&store, &key, display).await.unwrap(),
                    Recovery::NotNeeded
                ));
                assert_eq!(store.read_head(&addr()).await.unwrap(), head);
                assert_eq!(store.read_log(&addr(), &log, 0..end).await.unwrap(), bytes);
                assert!(
                    matches!(Session::load(&store, addr(), &triple(), &key).await,
                    Err(SessionError::Fold(why)) if why.contains(expected))
                );
            }
        }
    });
}
