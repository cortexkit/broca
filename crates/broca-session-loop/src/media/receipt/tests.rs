use std::sync::Arc;

use broca_protocol::content::MediaKind;
use broca_protocol::MediaRef;
use broca_session_store::codec::Id128;
use broca_session_store::record::{Input, QueuedSend, RunStart, SendMedia, Steer};
use sha2::{Digest, Sha256};

use super::*;
use crate::{writer::Writer, HeldInputMedia};

mod spy;
use spy::Spy;

fn staged(payload: &[u8], id: &str, tag: char, mime: &str) -> StagedUpload {
    StagedUpload::from_verified(
        MediaRef {
            kind: MediaKind::Image,
            mime: "image/png".into(),
            byte_size: payload.len() as u64,
            sha256: format!("{:x}", Sha256::digest(payload)),
            width: Some(1),
            height: Some(1),
        },
        payload.to_vec(),
        id.into(),
        tag.to_string().repeat(64),
        mime.into(),
    )
}

fn user(uploads: &[&StagedUpload]) -> Message {
    let content = std::iter::once(ContentBlock::Text {
        text: "caption".into(),
    })
    .chain(
        uploads
            .iter()
            .map(|upload| ContentBlock::Media(upload.reference().clone())),
    )
    .collect();
    Message::new(Role::User, content)
}

fn queued(input: Vec<Message>) -> Record {
    Record::QueuedSend(QueuedSend {
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
        submission_id: "submission".into(),
        send_id: None,
        input,
        setup: Vec::new(),
        media: Vec::new(),
        written_at_ms: None,
        ts_ms: None,
        request: None,
        receipt: None,
        delivery: None,
        named_speaker: None,
        kept_notice: None,
        message_marks: None,
    })
}

fn steer(input: Vec<Message>, receipt: Value) -> Record {
    Record::Steer(Steer {
        input,
        media: Vec::new(),
        written_at_ms: None,
        tags_v1: None,
        receipt: Some(Json::from_value(&receipt)),
        named_speaker: None,
        kept_notice: None,
        message_marks: None,
    })
}

fn start(run: &str, seeded: bool, submission: Option<&str>) -> Record {
    let config = broca_core::import::import_marker_config("digest", 0);
    Record::RunStart(Box::new(RunStart {
        model_follow: None,
        refuse_spend_limit: None,
        run_id: run.into(),
        model: config.model,
        setup: Vec::new(),
        renderer_version: 0,
        submission_id: submission.map(str::to_owned),
        send_id: None,
        request_identity_digest: None,
        ts_ms: None,
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: None,
        run_choices: Some(json!({"record": {"marker_order_version": 1}})),
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: seeded.then_some(true),
        refusal_schedule: None,
        imported_ids: None,
        render_identity: None,
        named_speaker: None,
        kept_notice: None,
        message_marks: None,
    }))
}

fn input(run: &str, placement: Placement, message: Message) -> Record {
    Record::Input(Input {
        run_id: run.into(),
        placement,
        message: Arc::new(message),
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
        media: Vec::new(),
    })
}

fn object(seq: u64) -> MediaObject {
    MediaObject {
        part: 0,
        log: Id128([1; 16]),
        generation: Id128([2; 16]),
        seq,
    }
}

fn pointer(block: u32, at: &MediaObject) -> SendMedia {
    SendMedia {
        message: 0,
        block,
        part: None,
        log: at.log,
        generation: at.generation,
        seq: at.seq,
    }
}

fn bodies(records: &[Record]) -> Vec<Vec<u8>> {
    records.iter().map(Record::encode_body).collect()
}

#[tokio::test]
async fn invalid_upload_evidence_never_reaches_the_writer() {
    let a = staged(b"first", "first-id", 'a', "image/jpeg");
    let b = staged(b"second", "second-id", 'b', "image/png");
    let (a_at, b_at) = (object(10), object(11));
    let good = queued(vec![user(&[&a, &b])]);
    let with_pointers = |pointers| {
        let Record::QueuedSend(mut send) = good.clone() else {
            unreachable!()
        };
        send.media = pointers;
        Record::QueuedSend(send)
    };
    let with_changed_reference = |reference| {
        let mut message = user(&[&a, &b]);
        message.content[2] = ContentBlock::Media(reference);
        queued(vec![message])
    };
    let inspected = b.reference();

    for (name, batch, proof) in [
        (
            "missing slot",
            vec![queued(vec![user(&[&a])])],
            vec![&a, &b],
        ),
        ("missing proof", vec![good.clone()], vec![&a]),
        (
            "reordered",
            vec![queued(vec![user(&[&b, &a])])],
            vec![&a, &b],
        ),
        (
            "contradictory length",
            vec![with_changed_reference(MediaRef {
                byte_size: inspected.byte_size + 1,
                ..inspected.clone()
            })],
            vec![&a, &b],
        ),
        (
            "contradictory detected MIME",
            vec![with_changed_reference(MediaRef {
                mime: "image/jpeg".into(),
                ..inspected.clone()
            })],
            vec![&a, &b],
        ),
        (
            "contradictory detected dimensions",
            vec![with_changed_reference(MediaRef {
                width: Some(2),
                height: Some(3),
                ..inspected.clone()
            })],
            vec![&a, &b],
        ),
        (
            "contradictory pointer",
            vec![with_pointers(vec![pointer(1, &object(99))])],
            vec![&a, &b],
        ),
        (
            "pointer to another slot",
            vec![with_pointers(vec![pointer(1, &b_at), pointer(2, &a_at)])],
            vec![&a, &b],
        ),
        (
            "duplicate pointer",
            vec![with_pointers(vec![pointer(1, &a_at), pointer(1, &a_at)])],
            vec![&a, &b],
        ),
        (
            "multiple owners",
            vec![good.clone(), good.clone()],
            vec![&a, &b],
        ),
        ("no user message", vec![queued(Vec::new())], vec![&a, &b]),
        (
            "prefilled receipt",
            vec![steer(vec![user(&[&a, &b])], json!({"uploads": []}))],
            vec![&a, &b],
        ),
    ] {
        let mut writer = Spy::default();
        let mut held = HeldInputMedia::default();
        for upload in proof {
            held.hold_upload(upload, Some(if upload == &a { &a_at } else { &b_at }));
        }
        let next = writer.next_seq();
        let result = held.append(&mut writer, &batch, true).await;
        assert!(
            matches!(
                result,
                Err(SessionError::Backend(BackendError::Corrupt(
                    "upload evidence does not match the accepting batch"
                )))
            ),
            "{name}"
        );
        assert!(writer.batches.is_empty(), "{name}");
        assert!(writer.slots.is_empty(), "{name}");
        assert!(writer.verified.is_empty(), "{name}");
        assert_eq!(writer.next_seq(), next, "{name}");
        assert!(held.is_empty(), "{name}");
        assert!(held.verified.is_empty(), "{name}");
        held.hold_upload(&a, None);
        held.hold_upload(&b, None);
        let (at, returned) = held
            .append(&mut writer, std::slice::from_ref(&good), true)
            .await
            .unwrap();
        assert_eq!(at, next, "{name}");
        assert_eq!(bodies(&returned), bodies(&writer.batches[0]), "{name}");
        let Record::QueuedSend(send) = &returned[0] else {
            unreachable!()
        };
        assert_eq!(
            send.receipt.as_ref().unwrap().parse(),
            json!({"uploads": [
                {"tag": "a".repeat(64), "sha256": a.reference().sha256, "bytes": 5, "mime": "image/jpeg"},
                {"tag": "b".repeat(64), "sha256": b.reference().sha256, "bytes": 6, "mime": "image/png"},
            ]}),
            "{name}"
        );
        assert!(held.is_empty(), "{name}");
    }
}

#[tokio::test]
async fn only_the_last_user_message_of_a_direct_start_consumes_uploads() {
    let upload = staged(b"attachment", "direct-id", 'c', "image/png");
    let at = object(10);
    let mut held = HeldInputMedia::default();
    held.hold_upload(&upload, Some(&at));
    let mut writer = Spy::default();
    let unrelated = [
        start("seeded", true, None),
        start("drained", false, Some("submission")),
        input("drained", Placement::RunInput, user(&[&upload])),
    ];
    let (_, returned) = held.append(&mut writer, &unrelated, true).await.unwrap();
    assert_eq!(bodies(&returned), bodies(&unrelated));
    assert!(writer.slots.is_empty());
    assert!(writer.verified.is_empty());
    assert_eq!(held.bytes.len(), 1);
    assert_eq!(held.verified.len(), 1);
    assert_eq!(held.uploads.len(), 1);

    let accepting = [
        start("direct", false, None),
        input("direct", Placement::RunInput, user(&[&upload])),
        input("direct", Placement::RunInput, user(&[&upload])),
        input("earlier", Placement::RunInput, user(&[&upload])),
        input("direct", Placement::Delivered, user(&[&upload])),
    ];
    let (seq, returned) = held.append(&mut writer, &accepting, true).await.unwrap();
    assert_eq!(seq, unrelated.len() as u64);
    assert_eq!(bodies(&returned), bodies(&writer.batches[1]));
    assert_eq!(bodies(&returned[1..]), bodies(&accepting[1..]));
    assert_eq!(writer.slots.len(), 1);
    let slot = &writer.slots[0];
    assert_eq!(
        (slot.record, slot.message, slot.block, slot.part),
        (2, 0, 1, None)
    );
    assert_eq!(writer.verified.get(&upload.reference().sha256), Some(&at));
    let Record::RunStart(start) = &returned[0] else {
        unreachable!()
    };
    assert_eq!(
        start.run_choices.as_ref().unwrap()["record"],
        json!({
            "marker_order_version": 1,
            "uploads": [{"tag": "c".repeat(64), "sha256": upload.reference().sha256, "bytes": 10, "mime": "image/png"}],
        })
    );
    assert!(held.is_empty());
}

#[tokio::test]
async fn steer_keeps_declarations_and_repeated_uploads_in_order() {
    let a = staged(b"same", "first-id", 'a', "image/jpeg");
    let b = staged(b"same", "second-id", 'b', "image/png");
    let mut held = HeldInputMedia::default();
    let mut writer = Spy::default();
    let at = object(10);
    let mut record = steer(vec![user(&[&a, &b, &a])], json!({"existing": 3}));
    let Record::Steer(steer) = &mut record else {
        unreachable!()
    };
    steer.media.push(pointer(1, &at));

    // Same digest and an object verified for the second attachment do not establish where
    // the first attachment is stored.
    held.hold_upload(&a, None);
    held.hold_upload(&b, Some(&at));
    held.hold_upload(&a, None);
    assert!(matches!(
        held.append(&mut writer, std::slice::from_ref(&record), true)
            .await,
        Err(SessionError::Backend(BackendError::Corrupt(_)))
    ));
    assert!(writer.batches.is_empty());
    assert_eq!(writer.next_seq(), 0);

    held.hold_upload(&a, Some(&at));
    held.hold_upload(&b, None);
    held.hold_upload(&a, Some(&at));
    assert_eq!(format!("{held:?}"), "HeldInputMedia { .. }");
    let debug = format!("{:?}", held.uploads[0]);
    for private in ["first-id", a.proof().tag(), "[115, 97, 109, 101]"] {
        assert!(!debug.contains(private));
    }
    let (_, returned) = held.append(&mut writer, &[record], true).await.unwrap();
    assert_eq!(bodies(&returned), bodies(&writer.batches[0]));
    let Record::Steer(steer) = &returned[0] else {
        unreachable!()
    };
    assert_eq!(steer.media, [pointer(1, &at)]);
    assert_eq!(
        writer
            .slots
            .iter()
            .map(|slot| slot.block)
            .collect::<Vec<_>>(),
        [2, 3]
    );
    let a_entry = json!({"tag": "a".repeat(64), "sha256": a.reference().sha256, "bytes": 4, "mime": "image/jpeg"});
    let b_entry = json!({"tag": "b".repeat(64), "sha256": a.reference().sha256, "bytes": 4, "mime": "image/png"});
    assert_eq!(
        steer.receipt.as_ref().unwrap().parse(),
        json!({"existing": 3,"uploads": [a_entry, b_entry, a_entry]})
    );
    assert!(held.is_empty());
}

#[tokio::test]
async fn an_append_error_does_not_leave_uploads_for_the_next_send() {
    let upload = staged(b"do not reuse", "failed-id", 'f', "image/png");
    let mut held = HeldInputMedia::default();
    let mut writer = Spy::failing_next_append();
    held.hold_upload(&upload, Some(&object(10)));
    let failed = queued(vec![user(&[&upload])]);
    assert!(matches!(
        held.append(&mut writer, &[failed], true).await,
        Err(SessionError::Backend(BackendError::Fenced))
    ));
    assert!(held.is_empty());
    assert!(held.verified.is_empty());
    assert_eq!(writer.next_seq(), 0);
    let next = [queued(vec![user(&[])])];
    let (_, written) = held.append(&mut writer, &next, true).await.unwrap();
    assert_eq!(bodies(&written), bodies(&next));
}
