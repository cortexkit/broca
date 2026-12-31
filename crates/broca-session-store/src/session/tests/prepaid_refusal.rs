use super::restore_boundary::log_bytes;
use super::{addr, deployment, input, triple};
use crate::backend::{LocalBackend, SessionAddr, SessionBackend as _};
use crate::checkpoint::Checkpoint;
use crate::codec::{
    put_one, skip_unknown, ByteBuf, DecodeError, DecodeErrorKind, Fields, Message as _, Raw,
};
use crate::fold::operations::PendingPrepaidRefusal;
use crate::keys::Cipher;
use crate::record::{PrepaidRefusal, Record, RunEnd, RunStart, StepStart};
use crate::session::moves::{Error, Export};
use crate::session::{Session, SessionError};
use broca_protocol::caller::RunFinishReason;
use broca_records::floor::{
    read_floor, FEATURE_FLOOR_FILENAME, KNOWN_FEATURES, PREPAID_REFUSAL_FEATURE,
};
use futures::executor::block_on;
use serde_json::json;
use std::path::PathBuf;

mod fold_validation;
mod repair;
mod validation;

const START: &[u8] = b"\x12\x01r\x22\x06\x12\x01p\x22\x01m\x40\x01";
const ATTEMPT_V28: &[u8] = b"\x12\x01r\x20\x01\x52\x0ahttp_error\x60\x92\x03\
    \x82\x01\x20aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\xa2\x01\x20bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const ATTEMPT_V30: &[u8] = b"\x12\x01r\x20\x01\x52\x0ahttp_error\x60\x92\x03\
    \x82\x01\x20aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\xa2\x01\x20bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\
    \xca\x03\x99\x01\x12\x05key-A\x22\x15hidden-routed-account\x30\x95\xea\x84\xba\xbd\x31\
    \x42\x72{\"class\":\"permanent\",\"message\":\"synthetic-private-provider-text\",\
    \"provider_code\":\"billing_exhausted\",\"status\":402}";
const CHECKPOINT_V28: &[u8] = b"\x10\x03\x20\x04\x32\x00\x42\x36\x12\x1b\
    \x12\x01r\x72\x00\x82\x02\x00\xa0\x02\x01\xe2\x02\x0d\x12\x01r\x22\x06\x12\x01p\x22\x01m\x40\x01\
    \xb2\x02\x13\x10\x01\x30\x01\x62\x0d\x12\x01r\x22\x06\x12\x01p\x22\x01m\x40\x01\xc0\x03\x01";
const CHECKPOINT_V30: &[u8] = b"\x10\x03\x20\x04\x32\x00\x42\xf4\x01\x12\xd8\x01\
    \x12\x01r\x72\x00\x82\x02\x00\xa0\x02\x01\xe2\x02\x0d\x12\x01r\x22\x06\x12\x01p\x22\x01m\x40\x01\
    \xda\x04\xb9\x01\x10\x01\x20\x03\x32\x99\x01\x12\x05key-A\x22\x15hidden-routed-account\
    \x30\x95\xea\x84\xba\xbd\x31\x42\x72{\"class\":\"permanent\",\"message\":\"synthetic-private-provider-text\",\
    \"provider_code\":\"billing_exhausted\",\"status\":402}\x42\x0badmission-A\x52\x0adecision-A\
    \xb2\x02\x13\x10\x01\x30\x01\x62\x0d\x12\x01r\x22\x06\x12\x01p\x22\x01m\x40\x01\xc0\x03\x01";

fn assert_refusal(refusal: &PrepaidRefusal) {
    assert_eq!(refusal.credential_id, "key-A");
    assert_eq!(refusal.routed_account, "hidden-routed-account");
    assert_eq!(refusal.observed_at_ms, 1_700_123_456_789);
    assert_eq!(
        refusal.error.parse(),
        json!({
            "class": "permanent",
            "message": "synthetic-private-provider-text",
            "provider_code": "billing_exhausted",
            "status": 402,
        })
    );
}

fn nested(bytes: &[u8], tag: u32) -> &[u8] {
    let field = Fields::new(bytes, "fixture")
        .map(Result::unwrap)
        .find(|f| f.number == tag)
        .unwrap();
    let Raw::Len(body) = field.raw else {
        panic!("expected a nested field")
    };
    body
}

fn checkpoint_run(checkpoint: &[u8]) -> &[u8] {
    nested(nested(checkpoint, 4), 1)
}

// The v28 declarations knew Attempt tags 1–27 and Run tags 1–36. Everything beyond those
// declarations goes to the codec's unknown-field handler, including inside the checkpoint.
fn old_reader(bytes: &[u8], last_known: u32, at: &'static str) -> Result<(), DecodeError> {
    for field in Fields::new(bytes, at) {
        let field = field?;
        if field.number > last_known {
            skip_unknown(field, at)?;
        }
    }
    Ok(())
}

#[test]
fn fixed_bodies_keep_legacy_bytes_and_require_new_fields_to_be_understood() {
    let record = Record::decode(68, ATTEMPT_V30).unwrap();
    assert_eq!(record.encode_body(), ATTEMPT_V30);
    let Record::Attempt(mut attempt) = record else {
        panic!("expected an attempt")
    };
    assert_eq!(attempt.served_account_ref, None);
    assert_refusal(&attempt.prepaid_refusal.take().unwrap());
    assert_eq!(attempt.encode(), ATTEMPT_V28);
    assert_eq!(
        Record::decode(68, ATTEMPT_V28).unwrap().encode_body(),
        ATTEMPT_V28
    );

    let mut checkpoint = Checkpoint::decode(CHECKPOINT_V30).unwrap();
    assert_eq!(checkpoint.encode(), CHECKPOINT_V30);
    let run = checkpoint.operational.run.as_mut().unwrap();
    let pending = run.pending_prepaid_refusal.take().unwrap();
    assert_eq!(pending.step_id, 1);
    assert_eq!(pending.attempt_seq, 3);
    assert_eq!(pending.refused_admission_id, "admission-A");
    assert_eq!(pending.refused_decision_id, "decision-A");
    assert_refusal(&pending.refusal);
    assert_eq!(checkpoint.encode(), CHECKPOINT_V28);
    assert_eq!(
        Checkpoint::decode(CHECKPOINT_V28).unwrap().encode(),
        CHECKPOINT_V28
    );

    for (old, new, last_known, at) in [
        (ATTEMPT_V28, ATTEMPT_V30, 27, "Attempt"),
        (
            checkpoint_run(CHECKPOINT_V28),
            checkpoint_run(CHECKPOINT_V30),
            36,
            "Run",
        ),
    ] {
        old_reader(old, last_known, at).unwrap();
        assert_eq!(
            old_reader(new, last_known, at).unwrap_err(),
            DecodeError::new(
                at,
                DecodeErrorKind::MustUnderstand {
                    field: last_known + 1
                }
            ),
        );
    }
}

fn omit(bytes: &[u8], tag: u32) -> Vec<u8> {
    replace_len(bytes, tag, None)
}

fn replace_len(bytes: &[u8], tag: u32, replacement: Option<Vec<u8>>) -> Vec<u8> {
    let mut out = Vec::new();
    for field in Fields::new(bytes, "fixture").map(Result::unwrap) {
        if field.number == tag {
            if let Some(bytes) = &replacement {
                assert!(matches!(field.raw, Raw::Len(_)));
                put_one(&mut out, tag, field.must, &ByteBuf(bytes.clone()));
            }
            continue;
        }
        match field.raw {
            Raw::Varint(n) => put_one(&mut out, field.number, field.must, &n),
            Raw::Len(bytes) => {
                put_one(&mut out, field.number, field.must, &ByteBuf(bytes.to_vec()))
            }
            Raw::Fixed64(_) => panic!("fixture has only length and varint fields"),
        }
    }
    out
}

#[test]
fn every_nested_evidence_tag_is_required_even_for_defaultable_types() {
    let refusal = nested(ATTEMPT_V30, 28);
    for (index, name) in [
        "PrepaidRefusal.credential_id",
        "PrepaidRefusal.routed_account",
        "PrepaidRefusal.observed_at_ms",
        "PrepaidRefusal.error",
    ]
    .into_iter()
    .enumerate()
    {
        let result = PrepaidRefusal::decode(&omit(refusal, index as u32 + 1));
        assert_eq!(
            result.err(),
            Some(DecodeError::new(name, DecodeErrorKind::Missing))
        );
    }
    let pending = nested(checkpoint_run(CHECKPOINT_V30), 37);
    for (index, name) in [
        "PendingPrepaidRefusal.step_id",
        "PendingPrepaidRefusal.attempt_seq",
        "PendingPrepaidRefusal.refusal",
        "PendingPrepaidRefusal.refused_admission_id",
        "PendingPrepaidRefusal.refused_decision_id",
    ]
    .into_iter()
    .enumerate()
    {
        let result = PendingPrepaidRefusal::decode(&omit(pending, index as u32 + 1));
        assert_eq!(
            result.err(),
            Some(DecodeError::new(name, DecodeErrorKind::Missing))
        );
    }
    let mut refusal = PrepaidRefusal::decode(refusal).unwrap();
    refusal.observed_at_ms = 0;
    assert_eq!(
        PrepaidRefusal::decode(&refusal.encode())
            .unwrap()
            .observed_at_ms,
        0
    );
}

#[test]
fn billing_evidence_is_not_reported_but_existing_account_fields_still_are() {
    let Record::Attempt(attempt) = Record::decode(68, ATTEMPT_V30).unwrap() else {
        unreachable!()
    };
    let mut checkpoint = Checkpoint::decode(CHECKPOINT_V30).unwrap();
    for named_vendor in [false, true] {
        let mut attempt = attempt.clone();
        if named_vendor {
            attempt.served_account_ref = Some("hidden-routed-account".into());
        }
        let mut with = checkpoint.operational.clone();
        with.run
            .as_mut()
            .unwrap()
            .start
            .as_mut()
            .unwrap()
            .auth_selection = Some(if named_vendor {
            json!({"credential_id": "key-A", "account_ref": "hidden-routed-account"})
        } else {
            json!({"credential_id": "key-A"})
        });
        let mut without = with.clone();
        without.run.as_mut().unwrap().pending_prepaid_refusal = None;
        let marked = Record::Attempt(attempt.clone());
        attempt.prepaid_refusal = None;
        let unmarked = Record::Attempt(attempt);
        let serialized = serde_json::to_string(&marked).unwrap();
        assert_eq!(serialized, serde_json::to_string(&unmarked).unwrap());
        assert_eq!(format!("{marked:?}"), format!("{unmarked:?}"));
        assert_eq!(format!("{:?}", with.run), format!("{:?}", without.run));
        let debug = format!("{with:?}");
        assert_eq!(debug, format!("{without:?}"));
        assert!(debug.contains("key-A"));
        for output in [serialized, format!("{marked:?}"), debug] {
            assert!(!output.contains("synthetic-private-provider-text"));
            assert!(!output.contains("1700123456789"));
            assert_eq!(output.contains("hidden-routed-account"), named_vendor);
        }
    }
    // The test changes only older diagnostic fields on clones, never the evidence in storage.
    assert_refusal(
        &checkpoint
            .operational
            .run
            .take()
            .unwrap()
            .pending_prepaid_refusal
            .unwrap()
            .refusal,
    );
}

cipher_tests!(
    attempt_names_the_floor_before_appending,
    billing_history_survives_seal_cut_and_move,
    billing_checkpoint_alone_names_the_floor_and_survives_move,
);

struct Root(PathBuf);

impl Root {
    fn new() -> Self {
        let path = broca_test_support::scratch_root().join(format!(
            "prepaid-refusal-{}",
            crate::codec::hex(&crate::keys::random_id().0)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn names_evidence(&self) -> bool {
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

fn start() -> Record {
    let mut start = RunStart::decode(START).unwrap();
    start.auth_selection = Some(json!({
        "credential_id": "key-A", "resolved_credential_id": "key-A", "auth_method": "apikey",
        "account_decision": {
            "path": "routed", "admission_id": "admission-A", "decision_id": "decision-A",
            "conversation_key": "conversation-A", "routed_ref": "routed-ref-A",
        },
    }));
    Record::RunStart(Box::new(start))
}

fn step_start() -> Record {
    Record::StepStart(StepStart::decode(b"\x12\x01r\x20\x01").unwrap())
}

fn marked_attempt() -> Record {
    Record::decode(68, ATTEMPT_V30).unwrap()
}

fn attempt_names_the_floor_before_appending(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let head = store.read_head(&addr()).await.unwrap();
        let log = log_bytes(&session).await;
        let floor = root.0.join(FEATURE_FLOOR_FILENAME);
        assert!(!root.names_evidence());
        std::fs::create_dir(&floor).unwrap();
        let batch = [start(), step_start(), marked_attempt()];
        assert!(matches!(
            session.append(&batch, true).await,
            Err(SessionError::Backend(_))
        ));
        assert_eq!(store.read_head(&addr()).await.unwrap(), head);
        assert_eq!(log_bytes(&session).await, log);
        assert!(!session.poisoned());
        std::fs::remove_dir(&floor).unwrap();

        let start_seq = session.append(&batch, true).await.unwrap();
        assert!(root.names_evidence());
        assert!(session.head().names(PREPAID_REFUSAL_FEATURE));
        let stored = session.ledger_record(start_seq + 2).await.unwrap().unwrap();
        assert_eq!(stored.encode_body(), ATTEMPT_V30);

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
            .append(
                &[
                    start(),
                    step_start(),
                    Record::decode(68, ATTEMPT_V28).unwrap(),
                ],
                true,
            )
            .await
            .unwrap();
        ordinary.seal(None, 42).await.unwrap();
        assert!(!ordinary.head().names(PREPAID_REFUSAL_FEATURE));
    });
}

async fn move_to(
    store: &LocalBackend,
    version: u64,
    key: &crate::keys::DeploymentKey,
    target: &LocalBackend,
    state_root: &Root,
) {
    let older: Vec<_> = KNOWN_FEATURES
        .iter()
        .copied()
        .filter(|name| *name != PREPAID_REFUSAL_FEATURE)
        .collect();
    let export = Export::pinned(store, &addr(), version, "ordinary", key)
        .await
        .unwrap();
    let export = Export::decode(&export.encode(), &addr(), key).unwrap();
    let staged = Root::new();
    export.stage(&staged.0, &addr(), key).await.unwrap();
    let class = state_root.0.join("session-store");
    let unsupported =
        export.activate_with_features(&staged.0, &class, &addr(), key, &state_root.0, &older);
    assert!(
        matches!(unsupported, Err(Error::Invalid(why)) if why.contains(PREPAID_REFUSAL_FEATURE))
    );
    assert!(!class.exists());
    assert!(!state_root.names_evidence());
    export
        .activate(&staged.0, &class, &addr(), key, &state_root.0)
        .unwrap();
    assert!(state_root.names_evidence());
    assert!(target.read_head(&addr()).await.unwrap().is_some());
}

fn billing_history_survives_seal_cut_and_move(cipher: Cipher) {
    fn assert_retired(session: &Session<&LocalBackend>) {
        let run = session.operations.run.as_ref().unwrap();
        assert_eq!(run.finished, Some(RunFinishReason::Error));
        assert!(run.pending_prepaid_refusal.is_none());
    }

    block_on(async {
        let (source, sealed, cut, moved) = (Root::new(), Root::new(), Root::new(), Root::new());
        let key = deployment(cipher);
        let store = LocalBackend::new(&source.0);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(&[start(), input("before"), step_start()], true)
            .await
            .unwrap();
        let at = session.append(&[marked_attempt()], true).await.unwrap();
        session
            .append(
                &[Record::RunEnd(RunEnd {
                    run_id: "r".into(),
                    reason: RunFinishReason::Error,
                    usage: None,
                    ts_ms: None,
                    retries_used: 0,
                    interrupt_reason: None,
                    error: None,
                })],
                true,
            )
            .await
            .unwrap();
        let cut_at = session.append(&[input("after")], true).await.unwrap();
        assert_retired(&session);
        session.close().await.unwrap();

        for (root, cut_at) in [(&sealed, None), (&cut, Some(cut_at))] {
            let store = LocalBackend::for_state_root(&source.0, &root.0);
            let mut session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert!(!root.names_evidence());
            session.seal(cut_at, 42).await.unwrap();
            assert!(root.names_evidence());
            assert!(session.head().names(PREPAID_REFUSAL_FEATURE));
            assert_retired(&session);
            assert_eq!(
                session
                    .ledger_record(at)
                    .await
                    .unwrap()
                    .unwrap()
                    .encode_body(),
                ATTEMPT_V30
            );
            session.close().await.unwrap();
        }

        let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
        let target = LocalBackend::for_state_root(moved.0.join("session-store"), &moved.0);
        move_to(&store, version, &key, &target, &moved).await;
        let reopened = Session::load(&target, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(reopened.head().names(PREPAID_REFUSAL_FEATURE));
        assert_retired(&reopened);
        assert_eq!(
            reopened
                .ledger_record(at)
                .await
                .unwrap()
                .unwrap()
                .encode_body(),
            ATTEMPT_V30
        );
    });
}

fn billing_checkpoint_alone_names_the_floor_and_survives_move(cipher: Cipher) {
    block_on(async {
        let (source, moved) = (Root::new(), Root::new());
        let key = deployment(cipher);
        let store = LocalBackend::new(&source.0);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(&[start(), step_start()], true)
            .await
            .unwrap();
        let attempt_seq = session.next_seq() - 1;
        // Only the checkpoint carries the evidence, so sealing must publish the required reader
        // feature even though no ledger record needs it.
        let mut pending =
            PendingPrepaidRefusal::decode(nested(checkpoint_run(CHECKPOINT_V30), 37)).unwrap();
        pending.attempt_seq = attempt_seq;
        let expected = pending.encode();
        session
            .operations
            .run
            .as_mut()
            .unwrap()
            .pending_prepaid_refusal = Some(Box::new(pending));
        assert!(!source.names_evidence());
        assert!(!session.head().names(PREPAID_REFUSAL_FEATURE));
        session.seal(None, 42).await.unwrap();
        assert!(source.names_evidence());
        assert!(session.head().names(PREPAID_REFUSAL_FEATURE));
        session.close().await.unwrap();

        let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
        let target = LocalBackend::for_state_root(moved.0.join("session-store"), &moved.0);
        move_to(&store, version, &key, &target, &moved).await;
        let reopened = Session::load(&target, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(reopened.head().names(PREPAID_REFUSAL_FEATURE));
        assert!(matches!(
            reopened.ledger_record(attempt_seq).await.unwrap(),
            Some(Record::StepStart(_))
        ));
        let pending = reopened
            .operations
            .run
            .unwrap()
            .pending_prepaid_refusal
            .unwrap();
        assert_eq!(pending.encode(), expected);
    });
}
