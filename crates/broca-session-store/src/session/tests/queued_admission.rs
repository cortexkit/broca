use super::restore_boundary::{log_bytes, queued, run_start};
use super::session_hold::{assert_named, hold, raw_append, Root};
use super::{addr, deployment, event, state, triple, Session, SessionError};
use crate::backend::{LocalBackend, MemoryBackend, SessionBackend, Version};
use crate::codec::{Fields, Message as _, Raw, Value};
use crate::fold::operations::{Operations, Pending};
use crate::idindex::IdKind;
use crate::keys::Cipher;
use crate::record::{
    AccountQuestion, AccountWait, AccountWaitReason, Delivery, QueuedAdmission, Record, Retraction,
    SendEnded,
};
use crate::session::Carry;
use broca_records::floor::{
    ACCOUNT_WAIT_FEATURE, FEATURE_FLOOR_FILENAME, QUEUED_ADMISSION_FEATURE,
};
use futures::executor::block_on;
use serde_json::{json, Value as JsonValue};

mod fences;
mod starts;
mod transitions;

const RUN: &str = "fixture-run";
const SUBMISSION: &str = "sub-fixture-run";
const SECOND: &str = "fixture-run:0123456789abcdef";
const NEXT: &str = "fixture-run:0000000000000002";
const GOLDEN: &str = include_str!("../../record/account_question/account_question.golden.json");

cipher_tests!(
    queued_admission_fences_replays_and_survives_seal,
    queued_admission_refuses_without_side_effects,
    queued_admission_checkpoint_carry_publishes_missing_feature,
    queued_admission_authenticated_invalid_checkpoint_refuses_recovery,
    queued_admission_bad_history_reports_decode_or_fold_error,
    queued_admission_repair_only_excuses_misfits_after_a_ledger_gap,
);

fn opted_in() -> Record {
    opted_in_for(SUBMISSION)
}

fn opted_in_for(submission: &str) -> Record {
    let Record::QueuedSend(mut send) = queued(submission) else {
        unreachable!()
    };
    send.send_id = Some("send-fixture".into());
    send.wait_for_account = Some(true);
    send.ts_ms = Some(45);
    Record::QueuedSend(send)
}

fn question_json(id: &str) -> JsonValue {
    let mut value: JsonValue = serde_json::from_str(GOLDEN).unwrap();
    value["admission"]["params"]["admission_id"] = json!(id);
    value
}

fn with_question(value: JsonValue, previous_id: Option<&str>) -> Record {
    with_question_for(SUBMISSION, value, previous_id)
}

fn with_question_for(submission: &str, value: JsonValue, previous_id: Option<&str>) -> Record {
    Record::QueuedAdmission(QueuedAdmission {
        submission_id: submission.into(),
        previous_id: previous_id.map(str::to_owned),
        question: Box::new(AccountQuestion::read(Raw::Len(value.to_string().as_bytes())).unwrap()),
    })
}

fn install(id: &str, previous_id: Option<&str>) -> Record {
    with_question(question_json(id), previous_id)
}

fn pending() -> Pending {
    let mut state = Operations::default();
    state.apply(&opted_in()).unwrap();
    state.queue.remove(0)
}

fn carried(records: &[Record]) -> Carry<'_> {
    Carry {
        records,
        ..Carry::default()
    }
}

#[test]
fn spend_mode_preflight_checks_past_the_last_admission() {
    block_on(async {
        for already_pending in [false, true] {
            let backend = MemoryBackend::default();
            let key = deployment(Cipher::None);
            let mut session = Session::create(&backend, addr(), triple(), &key, false)
                .await
                .unwrap();
            let Record::QueuedSend(mut marked) = opted_in() else {
                unreachable!();
            };
            marked.refuse_spend_limit = Some(true);
            let mut batch = Vec::new();
            if already_pending {
                session
                    .append(&[Record::QueuedSend(marked)], true)
                    .await
                    .unwrap();
            } else {
                batch.push(Record::QueuedSend(marked));
            }
            batch.extend([install(RUN, None), opted_in()]);
            let before = log_bytes(&session).await;
            let head = backend.read_head(&addr()).await.unwrap();
            let error = session.append(&batch, true).await.unwrap_err();
            assert!(
                matches!(&error, SessionError::Fold(why) if why.contains("RefuseSpendLimitMismatch")),
                "{error:?}"
            );
            assert_eq!(log_bytes(&session).await, before);
            assert_eq!(backend.read_head(&addr()).await.unwrap(), head);
        }
    });
}

#[derive(Debug, PartialEq, Eq)]
struct AppendSnapshot {
    head: (Vec<u8>, Version),
    feature_floor: Option<Vec<u8>>,
    format_floor: Option<Vec<u8>>,
    state: (Vec<u8>, Vec<u8>),
    log: Vec<u8>,
}

impl AppendSnapshot {
    async fn read(session: &Session<&LocalBackend>, root: &Root) -> Self {
        Self {
            head: session.backend.read_head(&addr()).await.unwrap().unwrap(),
            feature_floor: std::fs::read(root.0.join(FEATURE_FLOOR_FILENAME)).ok(),
            format_floor: root.format(),
            state: state(session),
            log: log_bytes(session).await,
        }
    }
}

async fn assert_append_refused(
    session: &mut Session<&LocalBackend>,
    root: &Root,
    batch: &[Record],
    why: &str,
) {
    let before = AppendSnapshot::read(session, root).await;
    let error = session.append(batch, true).await.unwrap_err();
    assert!(
        matches!(error, SessionError::QueuedAdmissionRefused(actual) if actual == why),
        "expected refusal {why:?}, got {error:?}"
    );
    assert_eq!(AppendSnapshot::read(session, root).await, before, "{why}");
    assert!(!session.poisoned());
}

#[test]
fn queued_admission_uses_the_same_private_golden_value_in_both_positions() {
    let record = install(SECOND, Some(RUN));
    let Record::QueuedAdmission(admission) = &record else {
        unreachable!()
    };
    let mut pending = pending();
    pending.account_question = Some(admission.question.clone());
    let ledger = record.encode_body();
    let checkpoint = pending.encode();
    for (body, number, must) in [(&ledger, 3, false), (&checkpoint, 18, true)] {
        let field = Fields::new(body, "test")
            .map(Result::unwrap)
            .find(|field| field.number == number)
            .unwrap();
        let Raw::Len(bytes) = field.raw else {
            panic!("expected a length-delimited value")
        };
        assert_eq!(field.must, must);
        assert_eq!(bytes, GOLDEN.trim_end().as_bytes());
    }
    assert_eq!(record.kind(), 120);
    assert_eq!(Record::decode(120, &ledger).unwrap(), record);
    assert_eq!(Pending::decode(&checkpoint).unwrap(), pending);
    assert_eq!(
        serde_json::to_value(&record).unwrap(),
        json!({
            "kind": "QueuedAdmission", "submission_id": SUBMISSION
        })
    );
    assert_eq!(
        format!("{record:?}"),
        format!("QueuedAdmission(QueuedAdmission {{ submission_id: {SUBMISSION:?} }})")
    );
    let debug = format!("{pending:?}");
    assert!(debug.contains(SUBMISSION));
    assert!(!debug.contains("account_question"));
    assert!(!debug.contains("catalog-provider"));
    pending.wait_for_account = None;
    assert_eq!(
        Pending::decode(&pending.encode()).unwrap_err().at,
        "Pending.account_question"
    );
    pending.wait_for_account = Some(true);
    pending.submission_id = "sub-foreign".into();
    assert_eq!(
        Pending::decode(&pending.encode()).unwrap_err().at,
        "Pending.account_question"
    );

    let mut unknown = ledger;
    crate::codec::put_one(&mut unknown, 4, false, &"not a declared member".to_owned());
    assert!(Record::decode(120, &unknown).is_err());
}

fn queued_admission_fences_replays_and_survives_seal(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(&[queued("sub-ordinary")], true)
            .await
            .unwrap();
        assert_named(&session, cipher, &[]).await;
        assert!(root.features().is_empty());
        session.append(&[opted_in()], true).await.unwrap();
        assert_named(&session, cipher, &[ACCOUNT_WAIT_FEATURE]).await;
        assert_eq!(root.format().unwrap(), b"{\"floors\":{\"sessions\":31}}\n");

        let watermark = session.operations.activity_watermark_ms;
        let before_activity = session.open_log_activity_ms();
        let mut first_question = question_json(SECOND);
        first_question["scope"]["owner"] =
            json!({"kind": "reserved", "module_id": "prefrontal-core"});
        let mut next = question_json(NEXT);
        next["scope"]["owner"] = json!({"kind": "reserved", "module_id": "prefrontal"});
        next["scope"]["scope_epoch"] = json!(7);
        let replacement = with_question(next, Some(SECOND));
        let first = session
            .append(
                &[with_question(first_question, None), replacement.clone()],
                true,
            )
            .await
            .unwrap();
        assert_eq!(session.open_log_activity_ms(), before_activity);
        assert_eq!(session.operations.activity_watermark_ms, watermark);
        let names = [ACCOUNT_WAIT_FEATURE, QUEUED_ADMISSION_FEATURE];
        assert_named(&session, cipher, &names).await;
        assert_eq!(root.features(), names);
        assert_eq!(root.format().unwrap(), b"{\"floors\":{\"sessions\":32}}\n");

        // A synced install and replacement are live after reopening, then survive in the checkpoint.
        let expected = session.operations.queue.clone();
        session.close().await.unwrap();
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(session.operations.queue, expected);
        assert!(session.operations.queue[1].account_wait.is_none());
        assert!(session.operations.queue[1]
            .account_question
            .as_ref()
            .unwrap()
            .validated(SUBMISSION, false)
            .is_err());
        let checked = session.operations.queue[1]
            .account_question
            .as_ref()
            .unwrap()
            .validated(SUBMISSION, true)
            .unwrap();
        assert_eq!(checked.admission.params.admission_id, NEXT);
        assert_eq!(checked.scope.unwrap().scope_epoch, 7);
        session.seal(None, 90).await.unwrap();
        session.close().await.unwrap();
        let session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(session.operations.queue, expected);
        let found = session
            .find_id(IdKind::SubmissionId, SUBMISSION)
            .await
            .unwrap();
        assert!(found.contains(&(first + 1, replacement)));
        session.close().await.unwrap();
    });
}

fn queued_admission_refuses_without_side_effects(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let fresh = AppendSnapshot::read(&session, &root).await;
        assert!(fresh.feature_floor.is_none());
        assert!(fresh.format_floor.is_none());
        let initial = install(RUN, None);
        let wait = Record::AccountWait(AccountWait {
            submission_id: SUBMISSION.into(),
            since_ms: 50,
            cause_since_ms: 50,
            reason: AccountWaitReason::AuthRequired,
            next_ms: None,
            pool_reset: None,
        });
        let Record::RunStart(mut start) = run_start(RUN) else {
            unreachable!()
        };
        start.submission_id = Some(SUBMISSION.into());
        let removals = [
            Record::RunStart(start),
            Record::SendEnded(SendEnded {
                submission_id: SUBMISSION.into(),
                reason: Some(json!({"code":"expired"})),
            }),
            Record::Retraction(Retraction {
                submission_id: SUBMISSION.into(),
                failure: None,
                ended: None,
            }),
            Record::Delivery(Delivery {
                submission_id: SUBMISSION.into(),
                run_id: RUN.into(),
                mode: "steer".into(),
                input: vec![],
                tool_call_id: None,
                appended_text: None,
                written_at_ms: None,
                tags_v1: None,
                input_listed: None,
                message: None,
            }),
        ];
        let ineligible = "no eligible pending send";
        let invalid_id = "invalid account question or predecessor";
        let missing_predecessor = "predecessor does not fit pending send";
        let not_second = "replacement requires another second admission id";
        let mut rejected = vec![
            (vec![initial.clone()], ineligible),
            (vec![queued(SUBMISSION), initial.clone()], ineligible),
            (
                vec![opted_in(), opted_in(), initial.clone()],
                "ambiguous pending send",
            ),
            (vec![opted_in(), install("other-run", None)], invalid_id),
            (
                vec![opted_in(), install("fixture-run:0123456789ABCDEF", None)],
                invalid_id,
            ),
            (
                vec![opted_in(), initial.clone(), initial.clone()],
                missing_predecessor,
            ),
            (
                vec![opted_in(), initial.clone(), install(SECOND, Some(NEXT))],
                "predecessor is not current",
            ),
            (
                vec![opted_in(), initial.clone(), install(RUN, Some(RUN))],
                not_second,
            ),
            (
                vec![
                    opted_in(),
                    install(SECOND, None),
                    install(RUN, Some(SECOND)),
                ],
                not_second,
            ),
            // A missing predecessor must reject the batch before recording account-wait support.
            (
                vec![opted_in(), wait.clone(), install(SECOND, Some(NEXT))],
                missing_predecessor,
            ),
            // A question with no pending send must reject the batch before recording hold support.
            (vec![hold(true, 1, None, 100), initial.clone()], ineligible),
        ];
        rejected.extend(removals.into_iter().map(|removal| {
            (
                vec![
                    opted_in(),
                    initial.clone(),
                    removal,
                    install(SECOND, Some(RUN)),
                ],
                ineligible,
            )
        }));
        for (batch, why) in rejected {
            assert_append_refused(&mut session, &root, &batch, why).await;
            let before = AppendSnapshot::read(&session, &root).await;
            let error = session
                .seal_carrying(None, &carried(&batch), 12)
                .await
                .unwrap_err();
            assert!(
                matches!(error, SessionError::QueuedAdmissionRefused(actual) if actual == why),
                "expected carry refusal {why:?}, got {error:?}"
            );
            assert_eq!(AppendSnapshot::read(&session, &root).await, before);
            assert!(!session.poisoned());
            session
                .append(&[event("writer still usable")], true)
                .await
                .unwrap();
        }
        let records = [opted_in(), wait, initial, install(SECOND, Some(RUN))];
        session
            .seal_carrying(None, &carried(&records), 13)
            .await
            .unwrap();
        assert_named(
            &session,
            cipher,
            &[ACCOUNT_WAIT_FEATURE, QUEUED_ADMISSION_FEATURE],
        )
        .await;
        let checked = session.operations.queue[0]
            .account_question
            .as_ref()
            .unwrap()
            .validated(SUBMISSION, true)
            .unwrap();
        assert_eq!(checked.admission.params.admission_id, SECOND);

        // A later duplicate doesn't damage the already installed question, but later writes
        // still can't choose between the entries.
        session.append(&[opted_in()], true).await.unwrap();
        session.seal(None, 14).await.unwrap();
        session.close().await.unwrap();
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(session.operations.queue.len(), 2);
        assert!(session.operations.queue[0].account_question.is_some());
        assert!(session.operations.queue[1].account_question.is_none());
        let replacement = [install(NEXT, Some(SECOND))];
        assert_append_refused(&mut session, &root, &replacement, "ambiguous pending send").await;
        session
            .append(
                &[Record::SendEnded(SendEnded {
                    submission_id: SUBMISSION.into(),
                    reason: Some(json!({"code":"expired"})),
                })],
                true,
            )
            .await
            .unwrap();
        assert!(session.operations.queue.is_empty());
        assert_append_refused(&mut session, &root, &replacement, ineligible).await;
        session
            .append(&[event("after ending the send")], true)
            .await
            .unwrap();
        session.close().await.unwrap();
    });
}

fn queued_admission_checkpoint_carry_publishes_missing_feature(cipher: Cipher) {
    block_on(async {
        use crate::session::moves::{freeze, release, Export};

        let source_root = Root::new();
        let new_floor = Root::new();
        let original = LocalBackend::new(&source_root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&original, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(&[opted_in(), install(SECOND, None)], true)
            .await
            .unwrap();
        let expected = session.operations.queue.clone();
        session.seal(None, 11).await.unwrap();
        session.close().await.unwrap();

        let (bytes, version) = original.read_head(&addr()).await.unwrap().unwrap();
        let (mut head, data_key) = crate::head::open(&bytes, &key).unwrap();
        head.features
            .retain(|name| name != QUEUED_ADMISSION_FEATURE);
        original
            .write_head(
                &addr(),
                &crate::head::seal(&head, &data_key),
                Some(version),
                version + 1,
            )
            .await
            .unwrap();
        let store = LocalBackend::for_state_root(&source_root.0, &new_floor.0);
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(new_floor.features().is_empty());
        assert!(new_floor.format().is_none());
        assert_named(&session, cipher, &[ACCOUNT_WAIT_FEATURE]).await;
        assert_eq!(session.operations.queue, expected);
        let (records, _, checkpoint) = session.read_open_log().await.unwrap();
        assert!(records
            .iter()
            .all(|(_, record)| !matches!(record, Record::QueuedAdmission(_))));
        assert_eq!(checkpoint.operational.queue, expected);

        let names = [ACCOUNT_WAIT_FEATURE, QUEUED_ADMISSION_FEATURE];
        #[cfg(feature = "fs-override")]
        {
            // The first object would hold the sealed checkpoint copy. Even when that write
            // fails, both names must already be published without switching the open log.
            let log = session.open_log().0;
            crate::backend::fill_disk_for_next_object_for_test();
            let result = session.seal(None, 12).await;
            assert!(
                matches!(result, Err(SessionError::Backend(crate::backend::BackendError::Io(ref error)))
                if error.kind() == std::io::ErrorKind::StorageFull),
                "{result:?}"
            );
            assert_eq!(session.open_log().0, log);
            assert!(!session.poisoned());
            assert_eq!(new_floor.features(), names);
            assert_eq!(
                new_floor.format().unwrap(),
                b"{\"floors\":{\"sessions\":32}}\n"
            );
            assert_named(&session, cipher, &names).await;
        }

        session.seal(None, 12).await.unwrap();
        assert_named(&session, cipher, &names).await;
        assert_eq!(
            new_floor.format().unwrap(),
            b"{\"floors\":{\"sessions\":32}}\n"
        );
        session.close().await.unwrap();

        let staging = Root::new();
        let destination = Root::new();
        let (_, version) = store.read_stored_head(&addr()).unwrap().unwrap();
        let cut = Export::pinned(&store, &addr(), version, "durable", &key)
            .await
            .unwrap();
        freeze(&store, &addr(), version, "account-question-cut", &key)
            .await
            .unwrap();
        cut.stage(&staging.0, &addr(), &key).await.unwrap();
        cut.activate(&staging.0, &destination.0, &addr(), &key, &destination.0)
            .unwrap();
        release(
            &store,
            &addr(),
            "account-question-cut",
            "receiver",
            None,
            &key,
        )
        .await
        .unwrap();
        let receiver = LocalBackend::new(&destination.0);
        let session = Session::load(&receiver, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_named(&session, cipher, &names).await;
        let destination_features = destination.features();
        for name in names {
            assert!(destination_features.iter().any(|feature| feature == name));
        }
        assert_eq!(
            destination.format().unwrap(),
            b"{\"floors\":{\"sessions\":32}}\n"
        );
        let (records, _, checkpoint) = session.read_open_log().await.unwrap();
        assert!(records
            .iter()
            .all(|(_, record)| !matches!(record, Record::QueuedAdmission(_))));
        assert_eq!(checkpoint.operational.queue, expected);
        assert_eq!(session.operations.queue, expected);
        session.close().await.unwrap();
    });
}

fn queued_admission_bad_history_reports_decode_or_fold_error(cipher: Cipher) {
    block_on(async {
        for malformed in [false, true] {
            let store = MemoryBackend::default();
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session
                .append(&[opted_in(), install(RUN, None)], true)
                .await
                .unwrap();
            let bad = if malformed {
                install("foreign", Some(RUN))
            } else {
                install(SECOND, Some(NEXT))
            };
            raw_append(&session, &[bad]).await;
            drop(session);
            let error = Session::load(&store, addr(), &triple(), &key)
                .await
                .err()
                .unwrap();
            if malformed {
                assert!(
                    matches!(
                        error,
                        SessionError::Log(crate::log::LogError::Undecodable { .. })
                    ),
                    "{error:?}"
                );
                assert!(matches!(
                    Session::recover(&store, addr(), &triple(), &key, 100).await,
                    Err(SessionError::Log(crate::log::LogError::Undecodable { .. }))
                ));
            } else {
                assert!(matches!(error, SessionError::Fold(_)), "{error:?}");
            }
            assert!(!format!("{error:?}").contains("foreign"));
            assert!(!format!("{error:?}").contains(NEXT));
        }
    });
}

fn queued_admission_authenticated_invalid_checkpoint_refuses_recovery(cipher: Cipher) {
    use crate::log::{ChainBase, LogEncoder, LogError};
    use crate::session::log_bind;

    block_on(async {
        let store = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(&[opted_in(), install(RUN, None)], true)
            .await
            .unwrap();
        // The sealed copy is valid. Invalid evidence in an intact frame is not a reason to use it.
        session.seal(None, 11).await.unwrap();
        let (_, _, mut checkpoint) = session.read_open_log().await.unwrap();
        checkpoint.operational.queue[0].submission_id = "sub-foreign-run".into();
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
        store.set_log(
            &addr(),
            &log,
            encoder.checkpoint(&checkpoint.encode()).unwrap().bytes,
        );
        drop(session);

        let error = Session::load(&store, addr(), &triple(), &key)
            .await
            .err()
            .unwrap();
        assert!(
            matches!(
                error,
                SessionError::Checkpoint(_) | SessionError::Log(LogError::Checkpoint(_))
            ),
            "{error:?}"
        );
        let recovery = Session::recover(&store, addr(), &triple(), &key, 51).await;
        assert!(
            matches!(
                recovery,
                Err(SessionError::Checkpoint(_) | SessionError::Log(LogError::Checkpoint(_)))
            ),
            "{recovery:?}"
        );
    });
}

/// Bypass the append path to write intact frames the current writer would refuse.
async fn unchecked_unsynced(session: &mut Session<&MemoryBackend>, record: Record) {
    let (log, offset) = session.open_log();
    let encoded = session.encoder.batch(&[record]).unwrap();
    let bytes = encoded.into_written(&mut session.encoder);
    session
        .backend
        .append_log(&addr(), &log, &bytes, offset, session.head_version(), false)
        .await
        .unwrap();
}

fn queued_admission_repair_only_excuses_misfits_after_a_ledger_gap(cipher: Cipher) {
    block_on(async {
        for (mistake_before_gap, transcript_only, malformed) in [
            (false, false, false),
            (true, false, false),
            (false, true, false),
            (false, false, true),
        ] {
            let store = MemoryBackend::default();
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session
                .append(&[opted_in(), install(RUN, None)], true)
                .await
                .unwrap();
            let kept = install(NEXT, Some(SECOND));
            if mistake_before_gap {
                unchecked_unsynced(&mut session, kept.clone()).await;
            }
            let (log, gap) = session.open_log();
            let lost = if transcript_only {
                super::input("lost")
            } else {
                install(SECOND, Some(RUN))
            };
            unchecked_unsynced(&mut session, lost).await;
            let kept_seq = session.next_seq();
            let later = if malformed {
                install("foreign", Some(SECOND))
            } else {
                kept.clone()
            };
            unchecked_unsynced(&mut session, later).await;
            let mut bytes = log_bytes(&session).await;
            bytes[gap as usize + 60] ^= 0x40;
            store.set_log(&addr(), &log, bytes);
            drop(session);

            let result = Session::recover(&store, addr(), &triple(), &key, 101).await;
            if malformed {
                assert!(
                    matches!(
                        result,
                        Err(SessionError::Log(crate::log::LogError::Undecodable { .. }))
                    ),
                    "{result:?}"
                );
            } else if mistake_before_gap || transcript_only {
                assert!(matches!(result, Err(SessionError::Fold(_))), "{result:?}");
            } else {
                let crate::session::Recovery::Recovered(recovered) = result.unwrap() else {
                    panic!("expected repair")
                };
                assert_eq!(recovered.ended_sends, [SUBMISSION]);
                let session = Session::load(&store, addr(), &triple(), &key)
                    .await
                    .unwrap();
                assert!(session.operations.queue.is_empty());
                let indexed = session
                    .find_id(IdKind::SubmissionId, SUBMISSION)
                    .await
                    .unwrap();
                assert!(
                    indexed.contains(&(kept_seq, kept)),
                    "kept question must remain in ledger"
                );
                assert!(indexed.iter().any(
                    |(_, record)| matches!(record, Record::SendEnded(end) if end.by_repair())
                ));
                session.close().await.unwrap();
            }
        }
    });
}
