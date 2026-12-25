//! A queued send that waits for a restarting credential vault: its record, what the fold keeps of
//! it, and the format name that keeps older builds away from it.

use super::{
    PromoteOutcome, QueuedSend, Record, Retraction, SendPromoted, SendWaitReason, SendWaiting,
};
use crate::backend::{MemoryBackend, SessionAddr};
use crate::codec::{DecodeErrorKind, Message};
use crate::fold::operations::{Operations, Pending};
use crate::head::SessionTriple;
use crate::idindex::{record_ids, IdKind};
use crate::keys::{Cipher, DeploymentKey};
use crate::session::Session;
use broca_records::floor::SEND_WAITING_FEATURE;

fn queued(id: &str) -> Record {
    Record::QueuedSend(QueuedSend {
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
