use super::super::{
    marked_attempt, move_to, start, step_start, LocalBackend, Root, PREPAID_REFUSAL_FEATURE,
};
use super::*;
use crate::backend::SessionBackend;
use crate::fold::operations::Operations;
use crate::keys::DeploymentKey;
use crate::record::{AuthRefrozen, DeliveryOrdered, Pause, QueuedSend, RunEnd};
use crate::session::SessionError;
use broca_protocol::caller::{PauseReason, RunFinishReason};
use serde_json::json;

mod mode_conflicts;

const NOW: u64 = 1_000;
const SEND: &str = "repair-queued";

cipher_tests!(
    loss_free_repair_keeps_the_refused_attempt_sequence,
    repair_keeps_run_records_after_ledger_loss_and_closes_open_work,
    repair_does_not_apply_a_foreign_pause_to_ordered_send_ids,
    repair_refuses_contradictions_unexplained_by_ledger_loss,
    repair_never_drops_an_authenticated_undecodable_attempt,
    repair_checkpoint_carries_both_refusals_through_seal_cut_and_move,
);

#[derive(Clone, Copy, Debug)]
enum LostRecord {
    MatchingMove,
    StepStart,
    Refreeze,
    EndBeforeStart,
    EndBeforeSameIdStart,
    EndBeforeForeignEnd,
    EndBeforeForeignPause,
}

impl LostRecord {
    const ALL: [Self; 7] = [
        Self::MatchingMove,
        Self::StepStart,
        Self::Refreeze,
        Self::EndBeforeStart,
        Self::EndBeforeSameIdStart,
        Self::EndBeforeForeignEnd,
        Self::EndBeforeForeignPause,
    ];

    fn history(self) -> (Vec<Record>, Record, Record) {
        let mut active = vec![start(), step_start()];
        match self {
            Self::MatchingMove => {
                active.push(marked_attempt());
                let mut next = marked_attempt();
                let Record::Attempt(attempt) = &mut next else {
                    unreachable!()
                };
                let refusal = attempt.prepaid_refusal.as_mut().unwrap();
                refusal.credential_id = "key-B".into();
                refusal.routed_account = "key-B".into();
                attempt.request_body_len = 222;
                (active, refreeze("key-B", "decision-B"), next)
            }
            Self::StepStart => (vec![start()], step_start(), marked_attempt()),
            Self::Refreeze => (
                vec![run_start("r", false), step_start()],
                refreeze("key-A", "decision-A"),
                marked_attempt(),
            ),
            Self::EndBeforeStart => {
                active.push(marked_attempt());
                (active, end("r"), run_start("later", true))
            }
            Self::EndBeforeSameIdStart => {
                let mut prefix = vec![run_start("r", false), end("r")];
                prefix.extend(active);
                prefix.push(marked_attempt());
                (prefix, end("r"), run_start("r", true))
            }
            Self::EndBeforeForeignEnd => {
                let mut prefix = vec![
                    run_start("owed", false),
                    end("owed"),
                    run_start("other", false),
                ];
                prefix.extend(active);
                prefix.push(marked_attempt());
                (prefix, end("r"), end("other"))
            }
            Self::EndBeforeForeignPause => {
                active.push(marked_attempt());
                let pause = Record::Pause(Pause {
                    run_id: "other".into(),
                    reason: PauseReason::Restart,
                    ts_ms: None,
                    error: None,
                    account_limit: None,
                    spend_limit: None,
                    unsettled: None,
                    routing_admission: None,
                });
                (active, end("r"), pause)
            }
        }
    }

    fn error(self) -> &'static str {
        match self {
            Self::MatchingMove => "already has pending prepaid refusal evidence",
            Self::StepStart => "does not name the current provider step",
            Self::Refreeze => "has no frozen auth selection",
            Self::EndBeforeStart | Self::EndBeforeSameIdStart => {
                "RunStart would replace the current marked run"
            }
            Self::EndBeforeForeignEnd => "RunEnd does not name the current marked run",
            Self::EndBeforeForeignPause => "Pause does not name the current marked run",
        }
    }
}

fn run_start(id: &str, marked: bool) -> Record {
    let mut start = super::super::RunStart::decode(super::super::START).unwrap();
    start.run_id = id.into();
    start.refuse_spend_limit = marked.then_some(true);
    Record::RunStart(Box::new(start))
}

fn refreeze(key: &str, decision: &str) -> Record {
    let Record::RunStart(start) = start() else {
        unreachable!()
    };
    let mut selection = start.auth_selection.unwrap();
    selection["credential_id"] = json!(key);
    selection["resolved_credential_id"] = json!(key);
    selection["account_decision"]["decision_id"] = json!(decision);
    Record::AuthRefrozen(AuthRefrozen {
        replaces: None,
        run_id: "r".into(),
        ts_ms: None,
        auth_selection: selection,
    })
}

fn end(id: &str) -> Record {
    Record::RunEnd(RunEnd {
        run_id: id.into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

fn ordered_send() -> [Record; 2] {
    [
        Record::DeliveryOrdered(DeliveryOrdered {
            submission_id: SEND.into(),
            order: json!({"modes": ["idle_start"]}),
            sent_by: None,
        }),
        // Only the submission id is present; the fold decides whether it becomes the send id.
        Record::QueuedSend(QueuedSend::decode(b"\x12\x0drepair-queued").unwrap()),
    ]
}

async fn repair<B: SessionBackend>(
    store: B,
    key: &DeploymentKey,
    display: bool,
) -> Result<Recovery, SessionError> {
    if display {
        Session::recover_with_display_facts(store, addr(), &triple(), key, NOW).await
    } else {
        Session::recover(store, addr(), &triple(), key, NOW).await
    }
}

async fn load<B: SessionBackend>(store: B, key: &DeploymentKey) -> Session<B> {
    Session::load(store, addr(), &triple(), key).await.unwrap()
}

async fn unchecked<B: SessionBackend>(session: &mut Session<B>, record: Record) {
    let (log, offset) = session.open_log();
    let batch = session.encoder.batch(&[record]).unwrap();
    let bytes = batch.into_written(&mut session.encoder);
    session
        .backend
        .append_log(&addr(), &log, &bytes, offset, session.head_version(), false)
        .await
        .unwrap();
}

fn loss_free_repair_keeps_the_refused_attempt_sequence(cipher: Cipher) {
    block_on(async {
        for display in [false, true] {
            let store = MemoryBackend::default();
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session
                .append(&[start(), step_start()], true)
                .await
                .unwrap();
            let (log, offset) = session.open_log();
            let seq = session
                .append(&[marked_attempt(), input("after debris")], false)
                .await
                .unwrap();
            let mut bytes = log_bytes(&session).await;
            drop(session);
            bytes.insert(offset as usize, 0x40);
            store.set_log(&addr(), &log, bytes);

            let Recovery::Recovered(recovered) = repair(&store, &key, display).await.unwrap()
            else {
                panic!("expected loss-free repair");
            };
            assert!(!recovered.loss_aware);
            assert!(recovered.interrupted_runs.is_empty());
            let session = load(&store, &key).await;
            let (_, _, checkpoint) = session.read_open_log().await.unwrap();
            for state in [&*session.operations, &checkpoint.operational] {
                let run = state.run.as_ref().unwrap();
                assert!(run.finished.is_none());
                let pending = run.pending_prepaid_refusal.as_ref().unwrap();
                assert_eq!(pending.attempt_seq, seq);
                assert_eq!(pending.refused_admission_id, "admission-A");
                assert_eq!(pending.refused_decision_id, "decision-A");
            }
            assert_eq!(
                session
                    .ledger_record(seq)
                    .await
                    .unwrap()
                    .unwrap()
                    .encode_body(),
                super::super::ATTEMPT_V30
            );
        }
    });
}

async fn assert_closed<B: SessionBackend>(session: &Session<B>, ends: &[&str]) -> Operations {
    assert!(session.operations.queue.is_empty());
    assert!(!session.operations.run_going);
    let run = session.operations.run.as_ref().unwrap();
    assert_eq!(run.finished, Some(RunFinishReason::Interrupted));
    assert!(run.pending_prepaid_refusal.is_none());
    let (closing, _, checkpoint) = session.read_open_log().await.unwrap();
    let closures: Vec<_> = closing
        .iter()
        .filter_map(|(_, record)| match record {
            Record::RunEnd(end) => {
                assert_eq!(end.reason, RunFinishReason::Interrupted);
                Some(end.run_id.as_str())
            }
            _ => None,
        })
        .collect();
    assert_eq!(closures, ends);
    assert!(closing.iter().any(|(_, record)| matches!(record,
        Record::SendEnded(end) if end.submission_id == SEND && end.by_repair())));
    assert!(!closing.iter().any(|(_, record)| matches!(
        record,
        Record::RunStart(_) | Record::Delivery(_) | Record::Attempt(_) | Record::AuthRefrozen(_)
    )));
    checkpoint.operational
}

fn repair_keeps_run_records_after_ledger_loss_and_closes_open_work(cipher: Cipher) {
    block_on(async {
        for case in LostRecord::ALL {
            for display in [false, true] {
                let store = MemoryBackend::default();
                let key = deployment(cipher);
                let mut session = Session::create(&store, addr(), triple(), &key, false)
                    .await
                    .unwrap();
                let (prefix, missing, kept) = case.history();
                let first = session.append(&prefix, true).await.unwrap();
                let last_prefix_seq = first + prefix.len() as u64 - 1;
                if display {
                    session.seal(None, 20).await.unwrap();
                }
                let (log, gap) = session.open_log();
                session.append(&[missing], false).await.unwrap();
                let missing_end = session.open_log().1;
                let kept_seq = session
                    .append(std::slice::from_ref(&kept), false)
                    .await
                    .unwrap();
                session.append(&ordered_send(), false).await.unwrap();
                session.append(&[input("after loss")], false).await.unwrap();
                let mut bytes = log_bytes(&session).await;
                drop(session);
                if matches!(case, LostRecord::MatchingMove) && display {
                    // A clean gap with no damaged bytes still hides the lost move.
                    bytes.drain(gap as usize..missing_end as usize);
                } else {
                    bytes[gap as usize + 60] ^= 0x40;
                }
                store.set_log(&addr(), &log, bytes);
                let Recovery::Recovered(recovered) = repair(&store, &key, display)
                    .await
                    .unwrap_or_else(|error| panic!("{case:?}, display={display}: {error:?}"))
                else {
                    panic!("{case:?}: expected loss-aware repair");
                };
                let expected_ends: &[&str] = if matches!(case, LostRecord::EndBeforeStart) {
                    &["later", "r"]
                } else {
                    &["r"]
                };
                assert!(recovered.loss_aware, "{case:?}");
                assert_eq!(recovered.interrupted_runs, expected_ends, "{case:?}");
                assert_eq!(recovered.ended_sends, [SEND], "{case:?}");
                assert!(recovered.unknown_calls.is_empty(), "{case:?}");
                let session = load(&store, &key).await;
                assert_eq!(
                    session
                        .ledger_record(kept_seq)
                        .await
                        .unwrap()
                        .unwrap()
                        .encode_body(),
                    kept.encode_body(),
                    "original {case:?} record is still in the ledger",
                );
                let state = assert_closed(&session, expected_ends).await;
                assert!(state.run_going, "{case:?}");
                assert_eq!(state.queue[0].submission_id, SEND);
                let run = state.run.as_ref().unwrap();
                assert!(run.finished.is_none());
                assert!(run.paused.is_none());
                match case {
                    LostRecord::MatchingMove
                    | LostRecord::EndBeforeForeignEnd
                    | LostRecord::EndBeforeForeignPause => {
                        let evidence = run.pending_prepaid_refusal.as_ref().unwrap();
                        assert_eq!(evidence.attempt_seq, last_prefix_seq);
                        assert_eq!(evidence.refusal.credential_id, "key-A");
                        assert_eq!(evidence.refused_decision_id, "decision-A");
                        assert_eq!(evidence.refused_admission_id, "admission-A");
                        if matches!(case, LostRecord::MatchingMove) {
                            assert_eq!(state.output_attempt_bytes, Some(222));
                            assert!(run.refrozen_auth.is_none());
                        }
                        if matches!(case, LostRecord::EndBeforeForeignEnd) {
                            assert_eq!(state.billing_owed, ["owed"]);
                            assert_eq!(session.operations.billing_owed, ["owed", "r"]);
                        }
                    }
                    LostRecord::StepStart | LostRecord::Refreeze => {
                        assert!(run.pending_prepaid_refusal.is_none());
                        let Record::Attempt(attempt) = &kept else {
                            unreachable!()
                        };
                        assert_eq!(state.output_attempt_bytes, Some(attempt.request_body_len));
                    }
                    LostRecord::EndBeforeStart | LostRecord::EndBeforeSameIdStart => {
                        assert_eq!(run.run_id, expected_ends[0]);
                        assert_eq!(run.start.as_ref().unwrap().refuse_spend_limit, Some(true));
                        assert!(run.pending_prepaid_refusal.is_none());
                    }
                }
            }
        }
    });
}

fn repair_does_not_apply_a_foreign_pause_to_ordered_send_ids(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        let mut ids = Vec::new();
        for keep_pause in [false, true] {
            let store = MemoryBackend::default();
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            let (prefix, missing, pause) = LostRecord::EndBeforeForeignPause.history();
            session.append(&prefix, true).await.unwrap();
            let (log, gap) = session.open_log();
            session.append(&[missing], false).await.unwrap();
            if keep_pause {
                session.append(&[pause], false).await.unwrap();
            }
            session.append(&ordered_send(), false).await.unwrap();
            let mut bytes = log_bytes(&session).await;
            drop(session);
            bytes[gap as usize + 60] ^= 0x40;
            store.set_log(&addr(), &log, bytes);
            assert!(matches!(
                repair(&store, &key, true).await.unwrap(),
                Recovery::Recovered(_)
            ));
            let session = load(&store, &key).await;
            let state = assert_closed(&session, &["r"]).await;
            assert!(state.run_going);
            assert!(state.run.as_ref().unwrap().paused.is_none());
            ids.push(state.queue[0].send_id.clone());
        }
        assert_eq!(ids, [Some(SEND.into()), Some(SEND.into())]);
    });
}

async fn assert_refused(
    store: &MemoryBackend,
    key: &DeploymentKey,
    display: bool,
    log: crate::codec::Id128,
    bytes: &[u8],
    error: impl Fn(&SessionError) -> bool,
) {
    let before = store.read_head(&addr()).await.unwrap();
    let log_names = || {
        let mut names = store.log_names(&addr());
        names.sort_by_key(|name| name.0);
        names
    };
    let logs = log_names();
    assert!(logs.contains(&log));
    let mut objects = store.object_names(&addr());
    objects.sort();
    let mut prior = None;
    for _ in 0..2 {
        let result = repair(store, key, display).await.unwrap_err();
        assert!(error(&result), "{result:?}");
        let describe = format!("{result:?}");
        if let Some(prior) = &prior {
            assert_eq!(prior, &describe);
        }
        prior = Some(describe);
        assert_eq!(log_names(), logs);
        let mut now = store.object_names(&addr());
        now.sort();
        assert_eq!(now, objects);
        assert_eq!(
            store
                .read_log(&addr(), &log, 0..bytes.len() as u64)
                .await
                .unwrap(),
            bytes
        );
        assert_eq!(
            store.log_end(&addr(), &log).await.unwrap(),
            bytes.len() as u64
        );
        if display {
            assert_eq!(store.read_head(&addr()).await.unwrap(), before);
        }
    }
}

fn repair_refuses_contradictions_unexplained_by_ledger_loss(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        for case in LostRecord::ALL {
            for display in [false, true] {
                for (error_before_ledger_loss, transcript_loss) in
                    [(true, false), (false, true), (false, false)]
                {
                    let store = MemoryBackend::default();
                    let mut session = Session::create(&store, addr(), triple(), &key, false)
                        .await
                        .unwrap();
                    let (prefix, _, contradiction) = case.history();
                    session.append(&prefix, true).await.unwrap();
                    if error_before_ledger_loss {
                        unchecked(&mut session, contradiction.clone()).await;
                    }
                    let (log, gap) = session.open_log();
                    if error_before_ledger_loss {
                        // This ledger loss cannot account for an earlier contradictory record.
                        unchecked(&mut session, end("unrelated")).await;
                    }
                    if transcript_loss {
                        unchecked(&mut session, input("lost transcript")).await;
                    }
                    if !error_before_ledger_loss {
                        unchecked(&mut session, contradiction).await;
                    }
                    unchecked(&mut session, ordered_send()[0].clone()).await;
                    unchecked(&mut session, input("kept transcript")).await;
                    let mut bytes = log_bytes(&session).await;
                    drop(session);
                    if error_before_ledger_loss || transcript_loss {
                        bytes[gap as usize + 60] ^= 0x40;
                    } else {
                        bytes.insert(gap as usize, 0x40);
                    }
                    store.set_log(&addr(), &log, bytes.clone());
                    assert_refused(&store, &key, display, log, &bytes, |error| {
                        matches!(error, SessionError::Fold(why) if why.contains(case.error()))
                    })
                    .await;
                }
            }
        }
    });
}

fn repair_never_drops_an_authenticated_undecodable_attempt(cipher: Cipher) {
    block_on(async {
        for display in [false, true] {
            let store = MemoryBackend::default();
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session
                .append(&[start(), step_start()], true)
                .await
                .unwrap();
            let (log, gap) = session.open_log();
            unchecked(&mut session, refreeze("key-A", "decision-A")).await;
            let mut invalid = marked_attempt();
            let Record::Attempt(attempt) = &mut invalid else {
                unreachable!()
            };
            attempt.http_status = Some(500);
            unchecked(&mut session, invalid).await;
            unchecked(&mut session, input("after damage")).await;
            let mut bytes = log_bytes(&session).await;
            drop(session);
            bytes[gap as usize + 60] ^= 0x40;
            store.set_log(&addr(), &log, bytes.clone());
            assert_refused(&store, &key, display, log, &bytes, |error| {
                matches!(
                    error,
                    SessionError::Log(crate::log::LogError::Undecodable { .. })
                )
            })
            .await;
        }
    });
}

fn repair_checkpoint_carries_both_refusals_through_seal_cut_and_move(cipher: Cipher) {
    block_on(async {
        let (source, sealed, cut, moved) = (Root::new(), Root::new(), Root::new(), Root::new());
        let key = deployment(cipher);
        let store = LocalBackend::new(&source.0);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let (prefix, missing, second) = LostRecord::MatchingMove.history();
        let first = session.append(&prefix, true).await.unwrap() + 2;
        let (log, gap) = session.open_log();
        session.append(&[missing], false).await.unwrap();
        let later = session
            .append(std::slice::from_ref(&second), false)
            .await
            .unwrap();
        session.append(&ordered_send(), false).await.unwrap();
        let mut bytes = log_bytes(&session).await;
        drop(session);
        drop(store);
        bytes[gap as usize + 60] ^= 0x40;
        std::fs::write(
            source.0.join("logs").join(addr().0).join(hex(&log.0)),
            bytes,
        )
        .unwrap();

        let store = LocalBackend::new(&source.0);
        let Recovery::Recovered(recovered) = repair(&store, &key, false).await.unwrap() else {
            panic!("expected repair with two refusals");
        };
        assert_eq!(recovered.interrupted_runs, ["r"]);
        let mut session = load(&store, &key).await;
        let checkpoint = assert_closed(&session, &["r"]).await;
        assert_eq!(
            checkpoint
                .run
                .unwrap()
                .pending_prepaid_refusal
                .unwrap()
                .attempt_seq,
            first,
        );
        let cut_at = session
            .append(&[input("after repair")], true)
            .await
            .unwrap();
        session.close().await.unwrap();

        let kept = [(first, marked_attempt()), (later, second)];
        for (root, cut_at) in [(&sealed, None), (&cut, Some(cut_at))] {
            assert!(!root.names_evidence());
            let target = LocalBackend::for_state_root(&source.0, &root.0);
            let mut session = load(&target, &key).await;
            session.seal(cut_at, NOW + 100).await.unwrap();
            session.close().await.unwrap();
            assert!(root.names_evidence());
            assert_carries_refusals(&mut load(&target, &key).await, &kept).await;
        }

        let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
        let target = LocalBackend::for_state_root(moved.0.join("session-store"), &moved.0);
        move_to(&store, version, &key, &target, &moved).await;
        assert!(moved.names_evidence());
        assert_carries_refusals(&mut load(&target, &key).await, &kept).await;
    });
}

async fn assert_carries_refusals<B: SessionBackend>(
    session: &mut Session<B>,
    kept: &[(u64, Record)],
) {
    assert!(session.head().names(PREPAID_REFUSAL_FEATURE));
    assert!(session.operations.queue.is_empty());
    assert!(!session.operations.run_going);
    let run = session.operations.run.as_ref().unwrap();
    assert_eq!(run.finished, Some(RunFinishReason::Interrupted));
    assert!(run.pending_prepaid_refusal.is_none());
    for (seq, record) in kept {
        assert_eq!(
            session
                .ledger_record(*seq)
                .await
                .unwrap()
                .unwrap()
                .encode_body(),
            record.encode_body()
        );
    }
    let before = log_bytes(session).await;
    assert!(matches!(
        session.append(&[marked_attempt()], true).await,
        Err(SessionError::Fold(why)) if why.contains("current unfinished run")
    ));
    assert_eq!(log_bytes(session).await, before);
    assert!(!session.poisoned());
}
