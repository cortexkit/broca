use super::restore_boundary::{log_bytes, queued, run_end, run_start};
use super::{addr, deployment, event, state, triple, Session, SessionError};
use crate::backend::{LocalBackend, MemoryBackend, SessionBackend};
use crate::checkpoint::Checkpoint;
use crate::codec::{DecodeError, DecodeErrorKind, Fields, Message as _};
use crate::keys::Cipher;
use crate::log::{ChainBase, LogEnd, LogError, LogReader};
use crate::record::{Record, RestoreBoundary, Retention, RetentionEvent, SessionHold};
use crate::session::{log_bind, Carry, SessionHoldRefusal};
use broca_records::floor::{
    read_floor, FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME, SESSION_HOLD_FEATURE,
};
use futures::executor::block_on;
use std::path::PathBuf;

cipher_tests!(
    session_hold_append_fences_and_preserves_chat_activity,
    session_hold_refusals_do_not_change_any_part_of_the_batch,
    session_hold_revisions_replay_across_release_and_checkpoints,
    session_hold_carry_checks_and_fences_before_the_intent,
    session_hold_old_checkpoint_raises_only_if_the_hold_state_remains,
    session_hold_previous_reader_refuses_each_new_shape,
    session_hold_interrupted_append_keeps_only_complete_batches,
    session_hold_is_not_inherited_by_a_fork,
);

pub(in crate::session) struct Root(pub(in crate::session) PathBuf);

impl Root {
    pub(in crate::session) fn new() -> Self {
        let path = broca_test_support::scratch_root().join(format!(
            "session-hold-{}",
            crate::codec::hex(&crate::keys::random_id().0)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    pub(in crate::session) fn features(&self) -> Vec<String> {
        read_floor(&self.0.join(FEATURE_FLOOR_FILENAME))
            .unwrap()
            .into_iter()
            .collect()
    }

    pub(super) fn format(&self) -> Option<Vec<u8>> {
        std::fs::read(self.0.join(FORMAT_FLOOR_FILENAME)).ok()
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.0);
    }
}

pub(super) fn hold(on: bool, rev: u64, reason: Option<&str>, at_ms: u64) -> Record {
    Record::SessionHold(SessionHold {
        on,
        rev,
        reason: reason.map(str::to_owned),
        at_ms,
    })
}

fn released(at_ms: u64) -> Record {
    Record::Retention(Retention {
        event: RetentionEvent::Released,
        at_ms,
        policy: None,
    })
}

pub(super) async fn assert_named<B: SessionBackend>(
    session: &Session<B>,
    cipher: Cipher,
    names: &[&str],
) {
    let (bytes, _) = session.backend.read_head(&addr()).await.unwrap().unwrap();
    let (stored, _) = crate::head::open(&bytes, &deployment(cipher)).unwrap();
    assert_eq!(stored.features, names);
    assert_eq!(session.head().features, names);
}

fn session_hold_append_fences_and_preserves_chat_activity(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.close().await.unwrap();
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        session.append(&[event("a")], true).await.unwrap();
        assert!(root.features().is_empty());
        assert!(root.format().is_none());
        assert_named(&session, cipher, &[]).await;
        assert_eq!(session.open_log_activity_ms(), None);
        let watermark = session.operations.activity_watermark_ms;

        session
            .append(&[hold(true, 1, None, 1000)], true)
            .await
            .unwrap();
        assert_eq!(root.features(), [SESSION_HOLD_FEATURE]);
        assert_eq!(root.format().unwrap(), b"{\"floors\":{\"sessions\":30}}\n");
        assert_named(&session, cipher, &[SESSION_HOLD_FEATURE]).await;
        assert_eq!(session.open_log_activity_ms(), None);
        assert_eq!(session.operations.activity_watermark_ms, watermark);

        let Record::QueuedSend(mut send) = queued("message") else {
            unreachable!()
        };
        send.ts_ms = Some(20);
        session
            .append(
                &[Record::QueuedSend(send), hold(false, 2, None, 2000)],
                true,
            )
            .await
            .unwrap();
        assert_eq!(session.open_log_activity_ms(), Some(20));
        assert_eq!(session.operations.activity_watermark_ms, watermark);
        session.close().await.unwrap();
    });
}

fn session_hold_refusals_do_not_change_any_part_of_the_batch(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let expect_stale = |current| SessionHoldRefusal::StaleRevision { current };
        let no_reason = |on, rev| hold(on, rev, None, 10);
        let no_floor = [
            (vec![no_reason(true, 0)], expect_stale(0)),
            (vec![no_reason(false, 0)], expect_stale(0)),
            (
                vec![no_reason(true, 3), no_reason(false, 2)],
                expect_stale(3),
            ),
            (
                vec![released(2), no_reason(true, 3)],
                SessionHoldRefusal::Released,
            ),
        ];
        for (invalid, expected) in no_floor {
            assert_refusal(&mut session, &root, invalid, Some(expected)).await;
        }
        for bad in [
            "".to_owned(),
            "Upper".into(),
            "a-b".into(),
            "é".into(),
            "a".repeat(65),
        ] {
            assert_refusal(
                &mut session,
                &root,
                vec![hold(true, 1, Some(&bad), 10)],
                None,
            )
            .await;
        }
        assert!(root.features().is_empty());
        session
            .append(&[no_reason(true, 4), no_reason(false, 6)], true)
            .await
            .unwrap();
        for invalid in [
            hold(true, 6, Some("different"), 20),
            no_reason(false, 5),
            no_reason(true, 4),
        ] {
            assert_refusal(&mut session, &root, vec![invalid], Some(expect_stale(6))).await;
        }
        session.append(&[released(30)], true).await.unwrap();
        assert_refusal(
            &mut session,
            &root,
            vec![no_reason(true, u64::MAX)],
            Some(SessionHoldRefusal::Released),
        )
        .await;
        session.close().await.unwrap();
    });
}

async fn assert_refusal(
    session: &mut Session<&LocalBackend>,
    root: &Root,
    invalid: Vec<Record>,
    expected: Option<SessionHoldRefusal>,
) {
    use crate::record::{SendWaitReason, SendWaiting};
    // This would require its own format if the hold check did not run before the fences.
    let mut batch = vec![
        super::input("not appended"),
        Record::SendWaiting(SendWaiting {
            submission_id: "none".into(),
            reason: SendWaitReason::CredentialVaultUnavailable,
            first_refused_ms: 1,
            waiting: true,
            at_ms: 1,
        }),
    ];
    batch.extend(invalid);
    let before = state(session);
    let bytes = log_bytes(session).await;
    let head = session.backend.read_head(&addr()).await.unwrap();
    let format = root.format();
    let features = root.features();
    let Err(SessionError::SessionHoldRefused(error)) = session.append(&batch, true).await else {
        panic!("a malformed or ineligible hold must refuse the whole batch");
    };
    if let Some(expected) = expected {
        assert_eq!(error, expected);
    } else {
        assert!(matches!(
            error,
            SessionHoldRefusal::Invalid(DecodeError {
                at: "SessionHold.reason",
                ..
            })
        ));
    }
    assert_eq!(state(session), before);
    assert_eq!(log_bytes(session).await, bytes);
    assert_eq!(session.backend.read_head(&addr()).await.unwrap(), head);
    assert_eq!(root.format(), format);
    assert_eq!(root.features(), features);
    assert!(!session.poisoned());
}

fn session_hold_revisions_replay_across_release_and_checkpoints(cipher: Cipher) {
    block_on(async {
        let store = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        assert!(session.operations.session_hold().is_none());
        for (on, rev, reason, changed, since) in [
            (false, 1, None, 10, None),
            (true, 2, Some("a"), 20, Some(20)),
            (true, 3, None, 15, Some(20)),
            (false, 4, Some("b"), 30, None),
            (false, 5, None, 40, None),
            (true, u64::MAX, Some("c"), 50, Some(50)),
        ] {
            session
                .append(&[hold(on, rev, reason, changed)], true)
                .await
                .unwrap();
            let folded = session.operations.session_hold().unwrap();
            assert_eq!(
                (
                    folded.on,
                    folded.rev,
                    folded.reason.as_deref(),
                    folded.changed_at_ms,
                    folded.since_ms
                ),
                (on, rev, reason, changed, since),
            );
            let expected = state(&session);
            session.close().await.unwrap();
            session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(state(&session), expected);
            session.seal(None, 60).await.unwrap();
            session.close().await.unwrap();
            session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(state(&session), expected);
        }
        assert!(matches!(
            session
                .append(&[hold(false, u64::MAX, None, 70)], true)
                .await,
            Err(SessionError::SessionHoldRefused(
                SessionHoldRefusal::StaleRevision { current: u64::MAX }
            ))
        ));
        session
            .append(
                &[
                    run_start("r"),
                    run_end("r"),
                    Record::RestoreBoundary(RestoreBoundary { at_ms: 80 }),
                ],
                true,
            )
            .await
            .unwrap();
        assert_eq!(session.operations.session_hold().unwrap().rev, u64::MAX);

        let stale = [
            hold(false, u64::MAX, None, 81),
            hold(true, 5, Some("old"), 82),
        ];
        let expected = state(&session);
        raw_append(&session, &stale).await;
        drop(session);
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(state(&session), expected);
        session.append(&[released(90)], true).await.unwrap();
        assert!(session.operations.session_hold().is_none());
        assert!(matches!(
            session
                .append(&[hold(true, u64::MAX, None, 100)], true)
                .await,
            Err(SessionError::SessionHoldRefused(
                SessionHoldRefusal::Released
            ))
        ));
        raw_append(&session, &[hold(true, u64::MAX, None, 110)]).await;
        drop(session);
        let session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(session.operations.released_at_ms, Some(90));
        assert!(session.operations.session_hold().is_none());
        session.close().await.unwrap();
    });
}

fn session_hold_carry_checks_and_fences_before_the_intent(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let before = log_bytes(&session).await;
        let head_before = store.read_head(&addr()).await.unwrap();
        let carry = |records| Carry {
            records,
            ..Carry::default()
        };
        let invalid = [
            hold(true, 1, None, 9),
            released(10),
            hold(true, 2, None, 11),
        ];
        assert!(matches!(
            session.seal_carrying(None, &carry(&invalid), 12).await,
            Err(SessionError::SessionHoldRefused(
                SessionHoldRefusal::Released
            ))
        ));
        assert_eq!(log_bytes(&session).await, before);
        assert_eq!(store.read_head(&addr()).await.unwrap(), head_before);
        assert!(root.features().is_empty());

        let records = [hold(true, 1, None, 13)];
        let format = root.0.join(FORMAT_FLOOR_FILENAME);
        std::fs::create_dir(&format).unwrap();
        assert!(session
            .seal_carrying(None, &carry(&records), 14)
            .await
            .is_err());
        assert!(session.append(&records, true).await.is_err());
        assert_eq!(log_bytes(&session).await, before);
        assert_eq!(store.read_head(&addr()).await.unwrap(), head_before);
        assert!(session.operations.session_hold().is_none());
        std::fs::remove_dir(format).unwrap();

        session
            .seal_carrying(None, &carry(&records), 15)
            .await
            .unwrap();
        assert_named(&session, cipher, &[SESSION_HOLD_FEATURE]).await;
        assert_eq!(root.features(), [SESSION_HOLD_FEATURE]);
        let expected = state(&session);
        session.close().await.unwrap();
        let session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(state(&session), expected);
        assert!(session
            .open_log_records()
            .await
            .unwrap()
            .iter()
            .any(|(_, r)| *r == records[0]));
        session.close().await.unwrap();
    });
}

fn session_hold_old_checkpoint_raises_only_if_the_hold_state_remains(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        for clear in [false, true] {
            let source = Root::new();
            let root = Root::new();
            let original = LocalBackend::new(&source.0);
            let mut session = Session::create(&original, addr(), triple(), &key, false)
                .await
                .unwrap();
            session
                .append(&[hold(true, 1, None, 10)], true)
                .await
                .unwrap();
            session.seal(None, 11).await.unwrap();
            session.close().await.unwrap();

            // Model a checkpoint whose authenticated head did not name the hold format.
            let (bytes, version) = original.read_head(&addr()).await.unwrap().unwrap();
            let (mut head, data_key) = crate::head::open(&bytes, &key).unwrap();
            head.features.clear();
            original
                .write_head(
                    &addr(),
                    &crate::head::seal(&head, &data_key),
                    Some(version),
                    version + 1,
                )
                .await
                .unwrap();
            let store = LocalBackend::for_state_root(&source.0, &root.0);
            let mut session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(session.operations.session_hold().unwrap().rev, 1);
            assert!(root.features().is_empty());
            assert!(session
                .features_after_move()
                .iter()
                .any(|name| name == SESSION_HOLD_FEATURE));
            assert_named(&session, cipher, &[]).await;

            if clear {
                session.append(&[released(12)], true).await.unwrap();
                assert!(session.operations.session_hold().is_none());
                assert!(!session
                    .features_after_move()
                    .iter()
                    .any(|name| name == SESSION_HOLD_FEATURE));
            } else {
                let format = root.0.join(FORMAT_FLOOR_FILENAME);
                std::fs::create_dir(&format).unwrap();
                let log = session.open_log().0;
                assert!(session.seal(None, 13).await.is_err());
                assert_eq!(session.open_log().0, log, "no new log was committed");
                assert_named(&session, cipher, &[]).await;
                std::fs::remove_dir(format).unwrap();
            }
            session.seal(None, 14).await.unwrap();
            let names: &[&str] = if clear { &[] } else { &[SESSION_HOLD_FEATURE] };
            assert_named(&session, cipher, names).await;
            assert_eq!(root.features(), names);
            session.close().await.unwrap();
        }
    });
}

fn previous_base(bytes: &[u8]) -> Result<ChainBase, String> {
    // Field 4 of a checkpoint is Operations. The previous reader only knew fields 1–39
    // there, and refused unknown must-understand fields before it could use the checkpoint.
    let check = || -> Result<_, DecodeError> {
        for field in Fields::new(bytes, "Checkpoint") {
            let field = field?;
            if field.number == 4 {
                let operations = crate::codec::len_payload(field.raw, "Checkpoint.operational")?;
                for field in Fields::new(operations, "PreviousOperations") {
                    let field = field?;
                    if field.number > 39 {
                        crate::codec::skip_unknown(field, "PreviousOperations")?;
                    }
                }
            }
        }
        Checkpoint::decode(bytes)
    };
    let checkpoint = check().map_err(|error| error.to_string())?;
    Ok(ChainBase {
        transcript: checkpoint.transcript_base,
        ledger: checkpoint.ledger_base,
    })
}

fn previous_record(kind: u32, body: &[u8]) -> Result<Record, DecodeError> {
    match kind {
        1..=10 | 64..=117 => Record::decode(kind, body),
        _ => Err(DecodeError::new(
            "Record",
            DecodeErrorKind::UnknownVariant(kind.into()),
        )),
    }
}

fn previous_replay<B: SessionBackend>(session: &Session<B>, bytes: &[u8]) -> Result<(), LogError> {
    let key = session.key.frame_key();
    let bind = log_bind(&session.head().session_id, &session.open_log().0);
    let mut reader = LogReader::new(bytes, &key, &bind, 0, previous_base);
    while reader.next_batch_decoding(previous_record)?.is_some() {}
    assert_eq!(reader.finish().end, LogEnd::Clean);
    Ok(())
}

fn session_hold_previous_reader_refuses_each_new_shape(cipher: Cipher) {
    block_on(async {
        let store = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.append(&[event("legacy")], true).await.unwrap();
        previous_replay(&session, &log_bytes(&session).await).unwrap();
        session
            .append(&[hold(true, 1, None, 10)], true)
            .await
            .unwrap();
        assert!(matches!(
            previous_replay(&session, &log_bytes(&session).await),
            Err(LogError::Undecodable {
                error: DecodeError {
                    kind: DecodeErrorKind::UnknownVariant(118),
                    ..
                },
                ..
            })
        ));
        session.seal(None, 11).await.unwrap();
        assert!(session
            .open_log_records()
            .await
            .unwrap()
            .iter()
            .all(|(_, record)| record.kind() != 118));
        assert!(
            matches!(previous_replay(&session, &log_bytes(&session).await),
            Err(LogError::Checkpoint(error)) if error.starts_with("PreviousOperations: unknown field 40"))
        );
        session.append(&[released(12)], true).await.unwrap();
        session.seal(None, 13).await.unwrap();
        previous_replay(&session, &log_bytes(&session).await).unwrap();
        session.close().await.unwrap();
    });
}

pub(super) async fn raw_append<B: SessionBackend>(session: &Session<B>, records: &[Record]) {
    let batch = session.encoder.batch(records).unwrap();
    let (log, offset) = session.open_log();
    session
        .backend
        .append_log(
            &addr(),
            &log,
            &batch.bytes,
            offset,
            session.head_version(),
            true,
        )
        .await
        .unwrap();
}

fn session_hold_interrupted_append_keeps_only_complete_batches(cipher: Cipher) {
    block_on(async {
        let store = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let stable = [hold(true, 1, Some("stable"), 10), event("stable")];
        session.append(&stable, true).await.unwrap();
        let expected = state(&session);
        let (log, end) = session.open_log();
        let interrupted = [hold(false, 2, None, 20), super::input("unsynced")];
        session.append(&interrupted, false).await.unwrap();
        let mut bytes = log_bytes(&session).await;
        drop(session);
        bytes.pop().unwrap(); // Keep every byte but the end of the last batch.
        assert!(bytes.len() as u64 > end);
        store.set_log(&addr(), &log, bytes);

        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(state(&session), expected);
        let records = session.open_log_records().await.unwrap();
        assert!(stable
            .iter()
            .all(|wanted| records.iter().any(|(_, record)| record == wanted)));
        assert!(interrupted
            .iter()
            .all(|wanted| records.iter().all(|(_, record)| record != wanted)));
        assert_named(&session, cipher, &[SESSION_HOLD_FEATURE]).await;
        session
            .append(&[hold(false, 2, None, 30)], true)
            .await
            .unwrap();
        session.close().await.unwrap();
    });
}

fn session_hold_is_not_inherited_by_a_fork(cipher: Cipher) {
    use crate::backend::SessionAddr;
    use crate::record::{Fork, ForkEvent};
    block_on(async {
        let store = MemoryBackend::default();
        let key = deployment(cipher);
        let mut source = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        source
            .append(&[hold(true, 1, None, 10)], true)
            .await
            .unwrap();
        let mut fork_triple = triple();
        fork_triple.session = "fork".into();
        let mut fork = Session::create(
            &store,
            SessionAddr("0000000000000001".into()),
            fork_triple,
            &key,
            false,
        )
        .await
        .unwrap();
        fork.append(
            &[Record::Fork(Fork {
                fork_id: "fork".into(),
                event: ForkEvent::Prepared,
                at_ms: 11,
                ask_id: None,
                attempt: None,
                question: None,
                answer: None,
                finish: None,
                usage: None,
                principal: Some("owner".into()),
                base: Some(serde_json::json!({"session": triple().session})),
                admission_id: None,
                idle_ms: Some(1_000),
                retain_ms: Some(2_000),
                detail: None,
                effort: None,
                effort_applied: None,
            })],
            true,
        )
        .await
        .unwrap();
        assert!(fork.operations.session_hold().is_none());
        assert!(!fork.head().names(SESSION_HOLD_FEATURE));
        assert!(source.operations.session_hold().unwrap().on);
        fork.close().await.unwrap();
        source.close().await.unwrap();
    });
}
