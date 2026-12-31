//! A queued send that was moved into the running turn: its record, what the fold keeps of it, and
//! the format name that keeps older builds away from it.

use super::{
    DeliveryOrdered, PromoteOutcome, QueuedSend, Record, Retraction, SendEnded, SendPromoted,
};
use crate::backend::{MemoryBackend, SessionAddr};
use crate::codec::{DecodeErrorKind, Message};
use crate::fold::operations::{Operations, Pending};
use crate::head::SessionTriple;
use crate::idindex::{promote_request_key, record_ids, IdKind};
use crate::keys::{Cipher, DeploymentKey};
use crate::session::Session;
use broca_records::floor::SEND_PROMOTED_FEATURE;
use serde_json::json;

fn queued(id: &str, delivery: Option<&str>) -> Record {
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
        delivery: delivery.map(str::to_owned),
    })
}

fn ordered(id: &str, order: serde_json::Value) -> Record {
    Record::DeliveryOrdered(DeliveryOrdered {
        submission_id: id.into(),
        order,
        sent_by: None,
    })
}

fn answered(id: &str, outcome: PromoteOutcome) -> Record {
    Record::SendPromoted(SendPromoted {
        request_id: format!("ask-{id}"),
        caller: "reserved:chat".into(),
        send_id: format!("send-{id}"),
        submission_id: Some(id.into()),
        outcome,
        reason: None,
        run_id: Some("r1".into()),
        at_ms: 7,
    })
}

/// [`answered`], when the active run was `run_id`.
fn promoted_into(id: &str, run_id: &str) -> Record {
    let Record::SendPromoted(mut answer) = answered(id, PromoteOutcome::Promoted) else {
        unreachable!()
    };
    answer.run_id = Some(run_id.into());
    Record::SendPromoted(answer)
}

fn folded(records: &[Record]) -> Operations {
    let mut operations = Operations::default();
    for record in records {
        operations.apply(record).unwrap();
    }
    operations
}

/// A promoted send keeps its place, may start a run whatever its list said, and no longer expires.
/// The others stay as they were.
#[test]
fn a_promoted_send_keeps_its_place_and_drops_what_only_its_list_said() {
    let waiting = [
        queued("sub-1", None),
        ordered(
            "sub-2",
            json!({"modes": ["tool_result"], "expires_at_ms": 5}),
        ),
        queued("sub-2", None),
        ordered(
            "sub-3",
            json!({"modes": ["tool_result"], "expires_at_ms": 5}),
        ),
        queued("sub-3", None),
        queued("sub-4", Some("interrupt")),
    ];
    let before = folded(&waiting);
    let order = ["sub-4", "sub-1", "sub-2", "sub-3"];
    let ids = |operations: &Operations| -> Vec<String> {
        let queue = operations.queue.iter();
        queue.map(|send| send.submission_id.clone()).collect()
    };
    assert_eq!(ids(&before), order);
    assert!(before.queue[2].expired_at(6) && before.queue[2].waits_for_run == Some(true));

    let mut records = waiting.to_vec();
    for id in ["sub-1", "sub-2", "sub-4"] {
        records.push(answered(id, PromoteOutcome::Promoted));
    }
    let after = folded(&records);
    assert_eq!(ids(&after), order);
    for (at, send) in after.queue.iter().enumerate() {
        let promoted = send.submission_id != "sub-3";
        assert_eq!(send.was_promoted(), promoted);
        assert_eq!(send.joins_run("r1"), promoted);
        assert!(send.meets_boundaries_of("r1"));
        // The promotion holds for the run it was made for. In a later one the send waits as a
        // plain one does.
        assert_eq!(send.meets_boundaries_of("r2"), !promoted);
        if promoted {
            assert!(!send.expired_at(u64::MAX) && send.waits_for_run.is_none());
        } else {
            assert_eq!(send, &before.queue[at]);
        }
        assert_eq!(send.ordered, before.queue[at].ordered);
        assert_eq!(send.interrupts(), before.queue[at].interrupts());
    }
}

/// A send that is promoted again, in a later run, belongs to that one.
#[test]
fn a_later_promotion_replaces_the_run() {
    let mut records = vec![queued("sub-1", None), promoted_into("sub-1", "r1")];
    records.push(promoted_into("sub-1", "r2"));
    let again = folded(&records);
    assert!(again.queue[0].joins_run("r2") && !again.queue[0].joins_run("r1"));
    assert_eq!(again.queue.len(), 1);
}

/// Every other answer is only a receipt, and a promoted send leaves the queue like any other.
#[test]
fn other_answers_change_nothing_and_a_promoted_send_leaves_the_queue_once() {
    for outcome in [
        PromoteOutcome::Delivered,
        PromoteOutcome::NotPromoted,
        PromoteOutcome::NotQueued,
    ] {
        let asked = folded(&[queued("sub-1", None), answered("sub-1", outcome)]);
        assert_eq!(asked.queue, folded(&[queued("sub-1", None)]).queue);
    }
    let gone = folded(&[
        queued("sub-1", None),
        answered("sub-1", PromoteOutcome::Promoted),
        Record::SendEnded(SendEnded {
            submission_id: "sub-1".into(),
            reason: None,
        }),
        answered("sub-1", PromoteOutcome::Promoted),
    ]);
    assert!(gone.queue.is_empty());
    let withdrawn = folded(&[
        queued("sub-1", None),
        answered("sub-1", PromoteOutcome::Promoted),
        Record::Retraction(Retraction {
            submission_id: "sub-1".into(),
            failure: None,
            ended: None,
        }),
    ]);
    assert!(withdrawn.queue.is_empty());
}

/// An answer is found by its caller and request id together, and by the send it was about.
#[test]
fn an_answer_is_filed_under_its_caller_and_its_send() {
    let record = answered("sub-1", PromoteOutcome::Promoted);
    assert_eq!(
        Record::decode(record.kind(), &record.encode_body()).unwrap(),
        record
    );
    assert_eq!(
        record_ids(&record),
        [
            (IdKind::SubmissionId, "sub-1".to_owned()),
            (
                IdKind::PromoteRequestId,
                "reserved:chat\u{1f}ask-sub-1".to_owned()
            ),
        ]
    );
    let Record::SendPromoted(mut unknown) = record else {
        unreachable!()
    };
    unknown.submission_id = None;
    assert_eq!(record_ids(&Record::SendPromoted(unknown)).len(), 1);
    assert_ne!(
        promote_request_key("reserved:a", "b"),
        promote_request_key("reserved:ab", "")
    );
}

/// A build from before promotions refuses a checkpoint that carries a promoted send, rather than
/// leave the send queued behind the run it belongs to. An ordinary entry keeps its bytes.
#[test]
fn an_older_reader_refuses_a_promoted_entry() {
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
    let plain = entry(&[queued("sub-1", None)]).encode();
    assert!(PreviousPending::decode(&plain).is_ok());
    let promoted = entry(&[
        queued("sub-1", None),
        answered("sub-1", PromoteOutcome::Promoted),
    ])
    .encode();
    assert_eq!(
        PreviousPending::decode(&promoted).unwrap_err().kind,
        DecodeErrorKind::MustUnderstand { field: 12 }
    );
}

/// The head names the format before the first answer is written, whatever it says, so that an older
/// build refuses the session. After a seal the checkpoint still knows the promoted send, and its
/// answer is found by its id.
#[test]
fn the_first_answer_names_its_format_and_outlives_a_seal() {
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
            features.iter().any(|name| name == SEND_PROMOTED_FEATURE)
        };
        session
            .append(&[queued("sub-1", None)], true)
            .await
            .unwrap();
        assert!(!named(&session), "a queued send alone needs no new format");
        session
            .append(&[answered("sub-9", PromoteOutcome::NotQueued)], true)
            .await
            .unwrap();
        assert!(named(&session));
        session
            .append(&[answered("sub-1", PromoteOutcome::Promoted)], true)
            .await
            .unwrap();
        session.seal(None, 100).await.unwrap();
        session.close().await.unwrap();

        let session = Session::load(&backend, addr, &triple, &deployment)
            .await
            .unwrap();
        assert!(named(&session));
        assert!(session.operations.queue[0].joins_run("r1"));
        let key = promote_request_key("reserved:chat", "ask-sub-1");
        let found = session
            .find_id(IdKind::PromoteRequestId, &key)
            .await
            .unwrap();
        assert!(
            matches!(&found[..], [(_, Record::SendPromoted(answer))] if answer.send_id == "send-sub-1"),
            "{found:?}"
        );
        let other = promote_request_key("reserved:other", "ask-sub-1");
        assert!(session
            .find_id(IdKind::PromoteRequestId, &other)
            .await
            .unwrap()
            .is_empty());
    });
}
