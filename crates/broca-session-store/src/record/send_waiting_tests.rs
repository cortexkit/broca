//! A queued send that waits for a restarting credential vault: its record, what the fold keeps of
//! it, and the format name that keeps older builds away from it.

use super::{
    PromoteOutcome, QueuedSend, Record, Retraction, SendPromoted, SendWaitReason, SendWaiting,
};
use crate::backend::{MemoryBackend, SessionAddr, SessionBackend};
use crate::codec::{DecodeErrorKind, Message};
use crate::fold::operations::{Operations, Pending};
use crate::head::SessionTriple;
use crate::idindex::{record_ids, IdKind};
use crate::keys::{Cipher, DeploymentKey};
use crate::session::Session;
use broca_records::floor::SEND_WAITING_FEATURE;

fn queued(id: &str) -> Record {
    Record::QueuedSend(QueuedSend {
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
        media: Vec::new(),
        named_speaker: None,
        kept_notice: None,
        message_marks: None,
        submission_id: id.into(),
        send_id: Some(format!("send-{id}")),
        input: Vec::new(),
        setup: Vec::new(),
        written_at_ms: None,
        ts_ms: None,
        request: None,
        receipt: None,
        delivery: None,
    })
}

fn waits(id: &str, first_refused_ms: u64, waiting: bool) -> Record {
    Record::SendWaiting(SendWaiting {
        submission_id: id.into(),
        reason: SendWaitReason::CredentialVaultUnavailable,
        first_refused_ms,
        waiting,
        at_ms: first_refused_ms,
    })
}

fn folded(records: &[Record]) -> Operations {
    let mut operations = Operations::default();
    for record in records {
        operations.apply(record).unwrap();
    }
    operations
}

/// The time of the first refusal and whether the send waits now, for each queued send.
fn kept(operations: &Operations) -> Vec<(Option<u64>, Option<u64>)> {
    let queue = operations.queue.iter();
    queue
        .map(|send| (send.first_refused_ms, send.vault_wait()))
        .collect()
}

/// The first refusal's time stays, whatever a later record says and whether or not the send waits
/// for the vault at the moment. Another send's record changes nothing.
#[test]
fn a_send_keeps_its_first_refusal_and_whether_it_waits() {
    let mut records = vec![queued("sub-1"), queued("sub-2")];
    assert_eq!(kept(&folded(&records)), [(None, None), (None, None)]);
    for (record, now) in [
        (waits("sub-1", 5, true), Some(5)),
        (waits("sub-1", 5, false), None),
        (waits("sub-1", 9, true), Some(5)),
        (waits("sub-9", 1, true), Some(5)),
    ] {
        records.push(record);
        assert_eq!(kept(&folded(&records)), [(Some(5), now), (None, None)]);
    }
}

/// The entry goes with its send, and a record written after that brings nothing back.
#[test]
fn a_send_that_left_the_queue_waits_no_more() {
    let gone = folded(&[
        queued("sub-1"),
        waits("sub-1", 5, true),
        Record::Retraction(Retraction {
            submission_id: "sub-1".into(),
            failure: None,
            ended: None,
        }),
        waits("sub-1", 5, true),
    ]);
    assert!(gone.queue.is_empty());
}

/// A send that is moved into a running turn no longer waits for the vault, because that turn has
/// its sign-in. If it starts a turn of its own after all, its first refusal still counts.
#[test]
fn a_promoted_send_stops_waiting_for_the_vault() {
    let promoted = folded(&[
        queued("sub-1"),
        waits("sub-1", 5, true),
        Record::SendPromoted(SendPromoted {
            request_id: "ask-1".into(),
            caller: "reserved:chat".into(),
            send_id: "send-sub-1".into(),
            submission_id: Some("sub-1".into()),
            outcome: PromoteOutcome::Promoted,
            reason: None,
            run_id: Some("r1".into()),
            at_ms: 7,
        }),
    ]);
    assert_eq!(kept(&promoted), [(Some(5), None)]);
}

#[test]
fn a_wait_is_filed_under_its_send() {
    let record = waits("sub-1", 5, true);
    assert_eq!(
        Record::decode(record.kind(), &record.encode_body()).unwrap(),
        record
    );
    assert_eq!(record.kind(), 116);
    assert_eq!(
        record_ids(&record),
        [(IdKind::SubmissionId, "sub-1".to_owned())]
    );
}

/// A build from before this wait refuses a checkpoint that carries one, rather than give the send
/// five more minutes. An ordinary entry keeps its bytes.
#[test]
fn an_older_reader_refuses_an_entry_with_a_wait() {
    crate::message! {
        @fixture
        #[derive(Debug)]
        struct PreviousPending {
            1 req submission_id: String,
            2 req interrupt: bool,
            3 req ordered: bool,
            8 opt send_id: String,
        }
    }
    let entry = |records: &[Record]| -> Pending { folded(records).queue.remove(0) };
    assert!(PreviousPending::decode(&entry(&[queued("sub-1")]).encode()).is_ok());
    for waiting in [true, false] {
        let waited = entry(&[queued("sub-1"), waits("sub-1", 5, waiting)]).encode();
        assert_eq!(
            PreviousPending::decode(&waited).unwrap_err().kind,
            DecodeErrorKind::MustUnderstand { field: 13 }
        );
    }
}

/// The head names the format before the first such record, so that an older build refuses the
/// session. After a seal the checkpoint still knows the wait.
#[test]
fn a_wait_names_its_format_and_outlives_a_seal() {
    for waiting in [true, false] {
        futures::executor::block_on(async {
            let backend = MemoryBackend::default();
            let deployment = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
            let addr = SessionAddr("5e55105e55105e55".into());
            let triple = SessionTriple {
                project_root: "/synthetic".into(),
                harness: "floor".into(),
                session: "s1".into(),
            };
            let mut session =
                Session::create(&backend, addr.clone(), triple.clone(), &deployment, false)
                    .await
                    .unwrap();
            let named = |session: &Session<&MemoryBackend>| {
                let features = &session.head().features;
                features.iter().any(|name| name == SEND_WAITING_FEATURE)
            };
            session.append(&[queued("sub-1")], true).await.unwrap();
            session.seal(None, 100).await.unwrap();
            assert!(!named(&session), "a queued send alone needs no new format");
            session
                .append(&[waits("sub-1", 5, waiting)], true)
                .await
                .unwrap();
            assert!(named(&session));
            session.seal(None, 100).await.unwrap();
            session.close().await.unwrap();

            let session = Session::load(&backend, addr, &triple, &deployment)
                .await
                .unwrap();
            assert!(named(&session));
            assert_eq!(kept(&session.operations), [(Some(5), waiting.then_some(5))]);
        });
    }
}

struct StateRoot(std::path::PathBuf);

impl StateRoot {
    fn new() -> Self {
        Self(broca_test_support::scratch_root().join(format!(
            "send-wait-floor-{}",
            crate::codec::hex(&crate::keys::random_id().0)
        )))
    }

    fn store(&self) -> crate::backend::LocalBackend {
        crate::backend::LocalBackend::for_state_root(self.0.join("session-store-ordinary"), &self.0)
    }

    fn floor_path(&self) -> std::path::PathBuf {
        self.0.join(broca_records::floor::FEATURE_FLOOR_FILENAME)
    }
}

impl Drop for StateRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn create_addr() -> SessionAddr {
    SessionAddr("5e55105e55105e55".into())
}

fn create_triple() -> SessionTriple {
    SessionTriple {
        project_root: "/synthetic".into(),
        harness: "floor".into(),
        session: "s1".into(),
    }
}

/// Placement and `ck upgrade --undo` read the state root's floor files, not a session's log.
/// Those files must name `record-fields/v21` before the first `SendWaiting` record lands in the
/// log, and a root that cannot take the name must refuse the record.
#[test]
fn the_state_root_floor_names_v21_before_the_first_wait_record() {
    futures::executor::block_on(async {
        use broca_records::floor::{
            placement_features, read_floor, FEATURE_FLOOR_FILENAME, FORMAT_FEATURES,
            FORMAT_FLOOR_FILENAME, KNOWN_FEATURES,
        };

        assert!(KNOWN_FEATURES.contains(&SEND_WAITING_FEATURE));
        assert!(placement_features().any(|name| name == SEND_WAITING_FEATURE));

        let root = StateRoot::new();
        let store = root.store();
        let deployment = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
        let mut session =
            Session::create(&store, create_addr(), create_triple(), &deployment, false)
                .await
                .unwrap();
        session.append(&[queued("sub-1")], true).await.unwrap();
        assert!(!read_floor(&root.floor_path())
            .unwrap()
            .contains(SEND_WAITING_FEATURE));

        let records_before = session.records_from(0).await.unwrap();
        let head_before = store.read_head(&create_addr()).await.unwrap();
        let floor_path = root.floor_path();
        std::fs::create_dir_all(floor_path.parent().unwrap()).unwrap();
        std::fs::create_dir(&floor_path).unwrap();

        let refused = session.append(&[waits("sub-1", 5, true)], true).await;
        assert!(
            refused.is_err(),
            "the record can't be written without its floor"
        );
        assert!(!session.poisoned(), "the raise failed before the append");
        assert_eq!(session.records_from(0).await.unwrap(), records_before);
        assert_eq!(store.read_head(&create_addr()).await.unwrap(), head_before);
        assert!(!session
            .head()
            .features
            .iter()
            .any(|name| name == SEND_WAITING_FEATURE));

        std::fs::remove_dir(&floor_path).unwrap();
        session
            .append(&[waits("sub-1", 5, true)], true)
            .await
            .unwrap();
        assert!(read_floor(&floor_path)
            .unwrap()
            .contains(SEND_WAITING_FEATURE));
        assert!(session
            .head()
            .features
            .iter()
            .any(|name| name == SEND_WAITING_FEATURE));

        let number = FORMAT_FEATURES
            .iter()
            .position(|name| *name == SEND_WAITING_FEATURE)
            .map(|index| index as u64 + 1)
            .unwrap();
        assert_eq!(number, 26, "record-fields/v21's place in FORMAT_FEATURES");
        let format_floor: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(root.0.join(FORMAT_FLOOR_FILENAME)).unwrap(),
        )
        .unwrap();
        assert_eq!(format_floor["floors"]["sessions"], number);

        let log_has_wait = |records: Vec<(u64, Record)>| {
            records
                .iter()
                .any(|(_, record)| matches!(record, Record::SendWaiting(_)))
        };
        assert!(log_has_wait(session.open_log_records().await.unwrap()));
        drop(session);

        let reopened = Session::load(&store, create_addr(), &create_triple(), &deployment)
            .await
            .unwrap();
        assert!(log_has_wait(reopened.open_log_records().await.unwrap()));
        assert!(read_floor(&root.0.join(FEATURE_FLOOR_FILENAME))
            .unwrap()
            .contains(SEND_WAITING_FEATURE));
    });
}

/// A checkpoint keeps `first_refused_ms` on a waiting send. If its head lost the feature name
/// (an older backup restored beside newer logs), sealing it into a state root that lacks the name
/// must still raise the name in that state root and in the head before the checkpoint is written.
#[test]
fn a_checkpoint_of_a_wait_raises_the_v21_floor_in_a_fresh_state_root() {
    futures::executor::block_on(async {
        use broca_records::floor::{read_floor, FEATURE_FLOOR_FILENAME};

        let source = StateRoot::new();
        let fresh = StateRoot::new();
        std::fs::create_dir_all(&fresh.0).unwrap();
        let deployment = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
        let store = source.store();
        let mut session =
            Session::create(&store, create_addr(), create_triple(), &deployment, false)
                .await
                .unwrap();
        session.append(&[queued("sub-1")], true).await.unwrap();
        let before = session.head_version();
        session
            .append(&[waits("sub-1", 5, true)], true)
            .await
            .unwrap();
        drop(session);

        let old = store
            .read_head_version(&create_addr(), before)
            .unwrap()
            .unwrap();
        let (_, current) = store.read_head(&create_addr()).await.unwrap().unwrap();
        store
            .write_head(&create_addr(), &old, Some(current), current + 1)
            .await
            .unwrap();

        // The session's files stay where they were; only the state root that vouches for its
        // formats is new.
        let store = crate::backend::LocalBackend::for_state_root(
            source.0.join("session-store-ordinary"),
            &fresh.0,
        );
        let mut session = Session::load(&store, create_addr(), &create_triple(), &deployment)
            .await
            .unwrap();
        assert!(session.head().features.is_empty(), "the older head");
        assert!(!read_floor(&fresh.0.join(FEATURE_FLOOR_FILENAME))
            .unwrap()
            .contains(SEND_WAITING_FEATURE));
        session.seal(None, 100).await.unwrap();

        let floor = read_floor(&fresh.0.join(FEATURE_FLOOR_FILENAME)).unwrap();
        assert!(floor.contains(SEND_WAITING_FEATURE));
        assert!(session
            .head()
            .features
            .iter()
            .any(|name| name == SEND_WAITING_FEATURE));
        assert_eq!(session.operations.queue[0].vault_wait(), Some(5));
    });
}
