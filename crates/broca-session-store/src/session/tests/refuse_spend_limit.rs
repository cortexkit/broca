use super::restore_boundary::log_bytes;
use super::{addr, deployment, state, triple};
use crate::backend::{LocalBackend, MemoryBackend, SessionAddr, SessionBackend as _};
use crate::checkpoint::Checkpoint;
use crate::codec::{put_one, DecodeErrorKind, Message as _, Wire};
use crate::fold::operations::{FoldError, Operations, Pending};
use crate::keys::Cipher;
use crate::record::{Delivery, QueuedSend, Record, Retraction, RunStart};
use crate::session::moves::{Error, Export};
use crate::session::{Carry, Session, SessionError};
use broca_protocol::ModelHandle;
use broca_records::floor::{
    read_floor, FEATURE_FLOOR_FILENAME, KNOWN_FEATURES, PREPAID_REFUSAL_FEATURE,
};
use futures::executor::block_on;
use std::path::PathBuf;

const ID: &str = "s";
// Small legacy messages with only their required fields written, plus RunStart's submission.
const QUEUED: &[u8] = b"\x12\x01s";
const START: &[u8] = b"\x12\x01r\x22\x06\x12\x01p\x22\x01m\x40\x01\x52\x01s";
const PENDING: &[u8] = b"\x12\x01s";

fn queued(mode: Option<bool>) -> Record {
    let mut send = QueuedSend::decode(QUEUED).unwrap();
    send.refuse_spend_limit = mode;
    Record::QueuedSend(send)
}

fn start(mode: Option<bool>) -> Record {
    let mut start = RunStart::decode(START).unwrap();
    start.refuse_spend_limit = mode;
    Record::RunStart(Box::new(start))
}

fn retract() -> Record {
    Record::Retraction(Retraction {
        submission_id: ID.into(),
        failure: None,
        ended: None,
    })
}

crate::message! {
    #[derive(Debug)]
    struct LegacyQueuedSend {
        1 req submission_id: String,
    }
}

crate::message! {
    #[derive(Debug)]
    struct LegacyPending {
        1 req submission_id: String,
    }
}

crate::message! {
    #[derive(Debug)]
    struct LegacyRunStart {
        1 req run_id: String,
        2 req model: ModelHandle,
        4 req renderer_version: u32,
        5 opt submission_id: String,
    }
}

#[test]
fn spend_mode_wire_fields_require_understanding_and_true() {
    fn check<
        N: crate::codec::Message + std::fmt::Debug,
        O: crate::codec::Message + std::fmt::Debug,
    >(
        legacy: &[u8],
        field: u32,
        yes: &[u8],
        name: &'static str,
    ) {
        assert_eq!(N::decode(legacy).unwrap().encode(), legacy);
        assert_eq!(O::decode(legacy).unwrap().encode(), legacy);
        let body = [legacy, yes].concat();
        assert_eq!(N::decode(&body).unwrap().encode(), body);
        assert_eq!(
            O::decode(&body).unwrap_err().kind,
            DecodeErrorKind::MustUnderstand { field }
        );

        let mut false_body = legacy.to_vec();
        put_one(&mut false_body, field, true, &false);
        let error = N::decode(&false_body).unwrap_err();
        assert_eq!(error.at, name);
        assert_eq!(
            error.kind,
            DecodeErrorKind::BadValue("must be true or absent")
        );

        let mut null_body = legacy.to_vec();
        put_one(&mut null_body, field, true, &serde_json::Value::Null);
        assert_eq!(
            N::decode(&null_body).unwrap_err().kind,
            DecodeErrorKind::WrongWire {
                expected: Wire::Varint,
                found: Wire::Len,
            }
        );
    }
    check::<QueuedSend, LegacyQueuedSend>(
        QUEUED,
        16,
        b"\x88\x02\x01",
        "QueuedSend.refuse_spend_limit",
    );
    check::<Pending, LegacyPending>(PENDING, 23, b"\xf8\x02\x01", "Pending.refuse_spend_limit");
    check::<RunStart, LegacyRunStart>(START, 34, b"\xa8\x04\x01", "RunStart.refuse_spend_limit");
}

fn checkpoint(state: Operations) -> Result<Checkpoint, crate::codec::DecodeError> {
    let point = Checkpoint {
        operational: state,
        covers_through: 1,
        next_seq: 2,
        conversation: crate::fold::conversation::Conversation::new(false),
        transcript_base: None,
        ledger_base: None,
        activity_ms: None,
        media: None,
    };
    let bytes = point.encode();
    let restored = Checkpoint::decode(&bytes)?;
    assert_eq!(restored.encode(), bytes);
    Ok(restored)
}

#[test]
fn spend_mode_survives_queue_and_run_checkpoints() {
    for mode in [None, Some(true)] {
        let mut state = Operations::default();
        state.apply(&queued(mode)).unwrap();
        assert_eq!(state.queue_occurrences, 1);
        let mut state = checkpoint(state).unwrap().operational;
        assert_eq!(state.queue_occurrences, 0);
        assert_eq!(state.queue[0].refuse_spend_limit, mode);
        state.apply(&start(mode)).unwrap();
        let state = checkpoint(state).unwrap().operational;
        assert!(state.queue.is_empty());
        assert_eq!(state.run.unwrap().start.unwrap().refuse_spend_limit, mode);
        Operations::default().apply(&start(mode)).unwrap();
    }
}

#[test]
fn spend_mode_mismatches_refuse_before_mutating_a_pending_submission() {
    for (before, after) in [(None, Some(true)), (Some(true), None)] {
        let mut state = Operations::default();
        state.apply(&queued(before)).unwrap();
        for mut state in [state.clone(), checkpoint(state).unwrap().operational] {
            let saved = state.encode();
            for record in [queued(after), start(after)] {
                assert!(matches!(
                    state.apply(&record),
                    Err(FoldError::RefuseSpendLimitMismatch(_))
                ));
                assert_eq!(state.encode(), saved);
            }
            state.apply(&queued(before)).unwrap();
            assert_eq!(state.queue.len(), 2);
            assert_eq!(
                checkpoint(state.clone()).unwrap().operational.queue.len(),
                2
            );
            let mut conflicting = state.clone();
            conflicting.queue[1].refuse_spend_limit = after;
            let error = checkpoint(conflicting).unwrap_err();
            assert_eq!(error.at, "Operations.queue");
            state.apply(&retract()).unwrap();
            state.apply(&queued(after)).unwrap();
            assert_eq!(state.queue[0].refuse_spend_limit, after);
        }
    }
}

#[test]
fn recorded_delivery_does_not_change_the_other_runs_spend_mode() {
    let mut state = Operations::default();
    state.apply(&start(None)).unwrap();
    state.apply(&queued(Some(true))).unwrap();
    state
        .apply(&Record::Delivery(Delivery {
            submission_id: ID.into(),
            run_id: "r".into(),
            mode: "steer".into(),
            input: Vec::new(),
            tool_call_id: None,
            appended_text: None,
            written_at_ms: None,
            tags_v1: None,
            input_listed: None,
            message: None,
        }))
        .unwrap();
    assert!(state.queue.is_empty());
    state.apply(&queued(None)).unwrap();
    assert_eq!(state.queue[0].refuse_spend_limit, None);
    assert_eq!(state.run.unwrap().start.unwrap().refuse_spend_limit, None);
}

cipher_tests!(
    spend_mode_append_checks_the_batch_before_raising_the_floor,
    spend_mode_append_checks_pending_at_the_checkpoint,
    spend_mode_invalid_checkpoint_is_refused_before_sealing,
    spend_mode_failed_head_write_keeps_the_raised_name,
    spend_mode_history_and_head_only_fences_survive_seal_cut_and_move,
    spend_mode_crash_after_publication_leaves_no_payload,
);

struct Root(PathBuf);

impl Root {
    fn new() -> Self {
        let path = broca_test_support::scratch_root().join(format!(
            "spend-mode-{}",
            crate::codec::hex(&crate::keys::random_id().0)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn names_mode(&self) -> bool {
        read_floor(&self.0.join(FEATURE_FLOOR_FILENAME))
            .unwrap()
            .contains(PREPAID_REFUSAL_FEATURE)
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.0);
    }
}

fn spend_mode_append_checks_the_batch_before_raising_the_floor(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let before_state = state(&session);
        let before_head = store.read_head(&addr()).await.unwrap();
        let before_log = log_bytes(&session).await;
        let first = session.next_seq();
        for batch in [
            vec![queued(None), queued(Some(true))],
            vec![queued(Some(true)), queued(None)],
            vec![queued(None), start(Some(true))],
            vec![queued(Some(true)), start(None)],
            vec![queued(None), queued(Some(false))],
            vec![queued(None), start(Some(false))],
        ] {
            let error = session.append(&batch, true).await.unwrap_err();
            assert!(matches!(error, SessionError::Fold(why) if why.contains("RefuseSpendLimit")));
            assert_eq!(store.read_head(&addr()).await.unwrap(), before_head);
            assert_eq!(log_bytes(&session).await, before_log);
            assert_eq!(state(&session), before_state);
            assert!(!root.names_mode());
            assert!(!session.poisoned());
        }
        let result = session
            .seal_carrying(
                None,
                &Carry {
                    records: &[queued(None), start(Some(true))],
                    ..Carry::default()
                },
                42,
            )
            .await;
        assert!(
            matches!(result, Err(SessionError::Fold(why)) if why.contains("RefuseSpendLimitMismatch"))
        );
        assert_eq!(store.read_head(&addr()).await.unwrap(), before_head);
        assert_eq!(log_bytes(&session).await, before_log);

        let result = session
            .prepare_import_without_receipt(&[start(Some(false))], Vec::new(), Vec::new())
            .await;
        assert!(
            matches!(result, Err(SessionError::Fold(why)) if why.contains("InvalidRefuseSpendLimit"))
        );
        assert_eq!(store.read_head(&addr()).await.unwrap(), before_head);
        assert_eq!(log_bytes(&session).await, before_log);
        assert!(!root.names_mode());

        let floor = root.0.join(FEATURE_FLOOR_FILENAME);
        std::fs::create_dir(&floor).unwrap();
        assert!(matches!(
            session.append(&[queued(Some(true))], true).await,
            Err(SessionError::Backend(_))
        ));
        assert_eq!(store.read_head(&addr()).await.unwrap(), before_head);
        assert_eq!(log_bytes(&session).await, before_log);
        assert_eq!(state(&session), before_state);
        assert!(!session.poisoned());
        std::fs::remove_dir(&floor).unwrap();

        assert_eq!(
            session.append(&[queued(Some(true))], true).await.unwrap(),
            first
        );
        assert!(session.head().names(PREPAID_REFUSAL_FEATURE));
        assert!(root.names_mode());
        let mut ordinary = Session::create(
            &store,
            SessionAddr("1234567890abcdef".into()),
            triple(),
            &key,
            false,
        )
        .await
        .unwrap();
        ordinary
            .append(&[queued(None), start(None)], true)
            .await
            .unwrap();
        assert!(!ordinary.head().names(PREPAID_REFUSAL_FEATURE));
    });
}

fn spend_mode_append_checks_pending_at_the_checkpoint(cipher: Cipher) {
    block_on(async {
        for (before, after) in [(None, Some(true)), (Some(true), None)] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session.append(&[queued(before)], true).await.unwrap();
            session.seal(None, 42).await.unwrap();
            session.close().await.unwrap();
            let mut session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(session.operations.queue[0].refuse_spend_limit, before);

            let saved = state(&session);
            let head = store.read_head(&addr()).await.unwrap();
            let log = log_bytes(&session).await;
            let floor = read_floor(&root.0.join(FEATURE_FLOOR_FILENAME)).unwrap();
            let first = session.next_seq();
            for record in [queued(after), start(after)] {
                let error = session
                    .append(&[queued(before), record], true)
                    .await
                    .unwrap_err();
                assert!(
                    matches!(error, SessionError::Fold(why) if why.contains("RefuseSpendLimitMismatch"))
                );
                assert_eq!(store.read_head(&addr()).await.unwrap(), head);
                assert_eq!(log_bytes(&session).await, log);
                assert_eq!(
                    read_floor(&root.0.join(FEATURE_FLOOR_FILENAME)).unwrap(),
                    floor
                );
                assert_eq!(state(&session), saved);
                assert!(!session.poisoned());
            }
            assert_eq!(
                session
                    .append(&[retract(), queued(after), start(after)], true)
                    .await
                    .unwrap(),
                first
            );
            assert!(session.operations.queue.is_empty());
            assert_eq!(
                session
                    .operations
                    .run
                    .as_ref()
                    .unwrap()
                    .start
                    .as_ref()
                    .unwrap()
                    .refuse_spend_limit,
                after
            );
        }
    });
}

fn spend_mode_invalid_checkpoint_is_refused_before_sealing(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(&[start(None), queued(None), queued(None)], true)
            .await
            .unwrap();
        let valid = session.operations.clone();
        let head = store.read_head(&addr()).await.unwrap();
        let log = log_bytes(&session).await;
        let next = session.next_seq();
        type Edit = fn(&mut Operations);
        let cases: [(&str, Edit); 5] = [
            ("Operations.queue", |state| {
                state.queue[0].refuse_spend_limit = Some(true)
            }),
            ("Operations.queue", |state| {
                state.queue[1].refuse_spend_limit = Some(true)
            }),
            ("Pending.refuse_spend_limit", |state| {
                state.queue[0].refuse_spend_limit = Some(false)
            }),
            ("RunStart.refuse_spend_limit", |state| {
                state
                    .run
                    .as_mut()
                    .unwrap()
                    .start
                    .as_mut()
                    .unwrap()
                    .refuse_spend_limit = Some(false)
            }),
            ("RunStart.refuse_spend_limit", |state| {
                state.owner.first_start.as_mut().unwrap().refuse_spend_limit = Some(false)
            }),
        ];
        for (at, edit) in cases {
            session.operations.clone_from(&valid);
            edit(&mut session.operations);
            assert!(
                matches!(session.seal(None, 42).await, Err(SessionError::Checkpoint(error)) if error.at == at)
            );
            assert_eq!(store.read_head(&addr()).await.unwrap(), head);
            assert_eq!(log_bytes(&session).await, log);
            assert_eq!(session.next_seq(), next);
            assert!(!root.names_mode());
            assert!(!session.poisoned());
        }
        session.operations = valid;
        session.seal(None, 42).await.unwrap();
        session.close().await.unwrap();
        let opened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(opened.operations.queue.len(), 2);
        assert!(!root.names_mode());
    });
}

fn spend_mode_failed_head_write_keeps_the_raised_name(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut stale = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let (head, version) = store.read_head(&addr()).await.unwrap().unwrap();
        let log = log_bytes(&stale).await;
        assert!(!root.names_mode());
        // The writer loses the head fence, but can still publish the root's required name.
        store
            .write_head(&addr(), &head, Some(version), version + 1)
            .await
            .unwrap();
        assert!(matches!(
            stale.append(&[queued(Some(true))], true).await,
            Err(SessionError::Backend(crate::backend::BackendError::Fenced))
        ));
        assert!(root.names_mode());
        assert_eq!(
            store.read_head(&addr()).await.unwrap().unwrap(),
            (head, version + 1)
        );
        assert_eq!(log_bytes(&stale).await, log);
        assert!(stale.operations.queue.is_empty());
        assert!(!stale.poisoned());
    });
}

fn spend_mode_crash_after_publication_leaves_no_payload(cipher: Cipher) {
    block_on(async {
        let store = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let before = log_bytes(&session).await;
        // The head write lands; the next mutation, appending to the log, doesn't.
        store.crash_after(Some(1));
        assert!(session.append(&[queued(Some(true))], true).await.is_err());
        assert_eq!(log_bytes(&session).await, before);
        assert!(session.head().names(PREPAID_REFUSAL_FEATURE));
        assert!(session.poisoned());
        assert!(matches!(
            session.append(&[queued(None)], true).await,
            Err(SessionError::Poisoned)
        ));
        drop(session);
        store.crash_after(None);
        let opened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(opened.head().names(PREPAID_REFUSAL_FEATURE));
        assert!(opened.operations.queue.is_empty());
    });
}

fn spend_mode_history_and_head_only_fences_survive_seal_cut_and_move(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        let older: Vec<_> = KNOWN_FEATURES
            .iter()
            .copied()
            .filter(|feature| *feature != PREPAID_REFUSAL_FEATURE)
            .collect();
        for with_history in [true, false] {
            let (source, sealed_root, cut, moved) =
                (Root::new(), Root::new(), Root::new(), Root::new());
            let store = LocalBackend::new(&source.0);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            let marked = if with_history {
                let record = queued(Some(true));
                let seq = session
                    .append(std::slice::from_ref(&record), true)
                    .await
                    .unwrap();
                session.append(&[retract()], true).await.unwrap();
                Some((seq, record))
            } else {
                // This is the durable state after publishing the name but before a payload lands.
                session
                    .require_record_feature(PREPAID_REFUSAL_FEATURE)
                    .await
                    .unwrap();
                None
            };
            session.close().await.unwrap();

            let store = LocalBackend::for_state_root(&source.0, &sealed_root.0);
            let mut session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert!(!sealed_root.names_mode());
            session.seal(None, 42).await.unwrap();
            assert!(sealed_root.names_mode());
            assert!(session.head().names(PREPAID_REFUSAL_FEATURE));
            assert!(session.operations.queue.is_empty());
            if let Some((seq, record)) = &marked {
                assert_eq!(
                    session.ledger_record(*seq).await.unwrap().as_ref(),
                    Some(record)
                );
            }
            let version = session.head_version();
            session.close().await.unwrap();

            let export = Export::pinned(&store, &addr(), version, "ordinary", &key)
                .await
                .unwrap();
            let mut export = Export::decode(&export.encode(), &addr(), &key).unwrap();
            for destination in [&cut, &moved] {
                let staging = Root::new();
                let class = destination.0.join("session-store");
                export.stage(&staging.0, &addr(), &key).await.unwrap();
                let refused = export.activate_with_features(
                    &staging.0,
                    &class,
                    &addr(),
                    &key,
                    &destination.0,
                    &older,
                );
                assert!(
                    matches!(refused, Err(Error::Invalid(why)) if why.contains(PREPAID_REFUSAL_FEATURE))
                );
                assert!(!class.exists());
                assert!(!destination.names_mode());
                export
                    .activate(&staging.0, &class, &addr(), &key, &destination.0)
                    .unwrap();
                assert!(destination.names_mode());
                let store = LocalBackend::for_state_root(&class, &destination.0);
                let loaded = Session::load(&store, addr(), &triple(), &key)
                    .await
                    .unwrap();
                assert!(loaded.head().names(PREPAID_REFUSAL_FEATURE));
                assert!(loaded.operations.queue.is_empty());
                if let Some((seq, record)) = &marked {
                    assert_eq!(
                        loaded.ledger_record(*seq).await.unwrap().as_ref(),
                        Some(record)
                    );
                }
                let version = loaded.head_version();
                loaded.close().await.unwrap();
                export = Export::pinned(&store, &addr(), version, "ordinary", &key)
                    .await
                    .unwrap();
            }
        }
    });
}

#[test]
fn spend_mode_export_refuses_an_unfenced_kept_record() {
    block_on(async {
        let root = Root::new();
        let key = deployment(Cipher::None);
        let store = LocalBackend::new(&root.0);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(&[queued(Some(true)), retract()], true)
            .await
            .unwrap();
        session.seal(None, 42).await.unwrap();
        let mut head = session.head().clone();
        head.features.retain(|name| name != PREPAID_REFUSAL_FEATURE);
        let bytes = crate::head::seal(&head, &session.key);
        let before = session.head_version();
        store
            .write_head(&addr(), &bytes, Some(before), before + 1)
            .await
            .unwrap();
        drop(session);

        let result = Export::pinned(&store, &addr(), before + 1, "ordinary", &key).await;
        assert!(
            matches!(result, Err(Error::Invalid(why)) if why.contains("spending refusal mode"))
        );
    });
}
