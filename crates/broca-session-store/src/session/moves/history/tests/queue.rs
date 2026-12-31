use super::{
    placements::{ended_send, input_delivery_cases, retract, send, tool_delivery_cases},
    Verdict::*,
    *,
};
use crate::{
    record::{DeliveryOrdered, PartKind, QueuedSend},
    session::moves::LeftMark,
    setup::SetupStore,
};
use serde_json::json;

mod append_claims;
mod sealed;
mod starts;

cipher_tests!(
    incoming_queue_requires_the_whole_send_and_order,
    incoming_queue_proves_only_a_qualifying_outcome,
    incoming_queue_requires_uncertain_ends_to_be_shared,
    incoming_queue_pending_needs_an_own_part_mark,
    incoming_queue_reuses_delivered_input_proof,
    incoming_queue_reuses_tool_result_proof,
);

fn queued() -> Record {
    send(
        "submission",
        Some("send"),
        vec![text_message("queued text")],
    )
}

fn order() -> Record {
    Record::DeliveryOrdered(DeliveryOrdered {
        submission_id: "submission".into(),
        order: json!({"modes":["steer", "new_turn"], "expires_at_ms": 1}),
        sent_by: Some(json!({"sender":"synthetic sender"})),
    })
}

fn incoming_queue_requires_the_whole_send_and_order(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = fixture.deployment.setup_key_for(cipher).unwrap();
        let (part, _) = SetupStore::new(&store, &key)
            .put(PartKind::SystemText, b"synthetic setup")
            .await
            .unwrap();
        let mut session = fixture.create(&store).await;
        let mut anchor = reverts::exchange("anchor", "keep", 1, "anchor-mid");
        let Record::RunStart(start) = &mut anchor[0] else {
            unreachable!()
        };
        start.setup.push(part.clone());
        session.append(&anchor, true).await.unwrap();
        let attachment = send("attachment-anchor", None, vec![placements::media_message()]);
        let (_, stored) = session
            .append_input_media(&[attachment], placements::new_media(0), true)
            .await
            .unwrap();
        let mut end_anchor = ended_send(Some(json!({"kind":"expired"})));
        let Record::SendEnded(end) = &mut end_anchor else {
            unreachable!()
        };
        end.submission_id = "attachment-anchor".into();
        session.append(&[end_anchor], true).await.unwrap();
        session.close().await.unwrap();
        let seed = fixture.export(&store).await;
        let Record::QueuedSend(anchor) = &stored[0] else {
            unreachable!()
        };
        let Record::QueuedSend(mut send) = queued() else {
            unreachable!()
        };
        send.input.push(placements::media_message());
        send.media = anchor.media.clone();
        send.media[0].message = 1;

        let records = [
            order(),
            Record::QueuedSend(send.clone()),
            retract(false, None),
        ];
        let restored = fixture.extend(&seed, &records).await;
        fixture
            .check("whole send and order", &restored, &restored, Preserved)
            .await;

        type Change = fn(&mut QueuedSend);
        let changes: [(&str, Change); 14] = [
            ("submission ID", |send| {
                send.submission_id = "different".into()
            }),
            ("send ID", |send| send.send_id = Some("different".into())),
            ("ordered input", |send| send.input.swap(0, 1)),
            ("content of an input", |send| {
                send.input[0] = text_message("different")
            }),
            ("setup", |send| send.setup.clear()),
            ("write time", |send| send.written_at_ms = Some(10)),
            ("request time", |send| send.ts_ms = Some(10)),
            ("request", |send| {
                send.request = Some(json!({"model":"other"}).into())
            }),
            ("receipt sender", |send| {
                send.receipt = Some(json!({"sender":"other"}).into())
            }),
            ("delivery", |send| send.delivery = Some("interrupt".into())),
            ("media reference", |send| send.media.clear()),
            ("message marks", |send| send.message_marks = Some(json!({}))),
            ("named speaker", |send| send.named_speaker = Some(true)),
            ("kept notice", |send| send.kept_notice = Some(true)),
        ];
        for (label, change) in changes {
            let mut original = send.clone();
            if label == "setup" {
                original.setup = vec![part.clone()];
            } else if label == "ordered input" {
                original
                    .input
                    .insert(0, text_message("first queued message"));
                original.media[0].message = 2;
            }
            let control = fixture
                .extend(
                    &seed,
                    &[
                        order(),
                        Record::QueuedSend(original.clone()),
                        retract(false, None),
                    ],
                )
                .await;
            fixture
                .check(
                    "control before changing the queued record",
                    &control,
                    &control,
                    Preserved,
                )
                .await;
            change(&mut original);
            let arriving = fixture
                .extend(
                    &seed,
                    &[order(), Record::QueuedSend(original), retract(false, None)],
                )
                .await;
            fixture.check(label, &arriving, &control, Different).await;
        }

        for (label, records) in [
            ("missing queue receipt", vec![order(), retract(false, None)]),
            ("missing order", records[1..].to_vec()),
            (
                "changed order",
                vec![
                    Record::DeliveryOrdered(DeliveryOrdered {
                        submission_id: "submission".into(),
                        order: json!({"modes":["new_turn"]}),
                        sent_by: Some(json!({"sender":"synthetic sender"})),
                    }),
                    records[1].clone(),
                    records[2].clone(),
                ],
            ),
            (
                "duplicate order",
                vec![order(), order(), records[1].clone(), records[2].clone()],
            ),
            (
                "ambiguous ID",
                vec![
                    order(),
                    records[1].clone(),
                    records[1].clone(),
                    records[2].clone(),
                ],
            ),
        ] {
            let arriving = fixture.extend(&seed, &records).await;
            fixture.check(label, &arriving, &restored, Different).await;
        }
    });
}

fn incoming_queue_proves_only_a_qualifying_outcome(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let seed = fixture.empty().await;
        let pending = fixture.extend(&seed, &[queued()]).await;
        let restored = fixture.extend(&pending, &[retract(false, None)]).await;
        fixture
            .check("shared plain retraction", &restored, &restored, Preserved)
            .await;
        for reason in [
            json!({"kind":"expired"}),
            json!({"kind":"superseded","by":"later"}),
        ] {
            for record in [
                ended_send(Some(reason.clone())),
                retract(false, Some(reason)),
            ] {
                let arriving = fixture.extend(&pending, &[record]).await;
                fixture
                    .check(
                        "recorded expiry or supersession",
                        &arriving,
                        &restored,
                        Preserved,
                    )
                    .await;
            }
        }
        for (label, records) in [
            ("only failure field added", vec![retract(true, None)]),
            (
                "other known end",
                vec![ended_send(Some(json!({"kind":"catalog_withdrawn"})))],
            ),
            (
                "other known retraction",
                vec![retract(false, Some(json!({"kind":"routing_refused"})))],
            ),
            (
                "two ends",
                vec![
                    retract(false, None),
                    ended_send(Some(json!({"kind":"expired"}))),
                ],
            ),
        ] {
            let arriving = fixture.extend(&pending, &records).await;
            fixture.check(label, &arriving, &restored, Different).await;
        }
    });
}

fn incoming_queue_requires_uncertain_ends_to_be_shared(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let seed = fixture.empty().await;
        let pending = fixture.extend(&seed, &[order(), queued()]).await;
        let retracted = fixture.extend(&pending, &[retract(false, None)]).await;
        let expired = fixture
            .extend(&pending, &[ended_send(Some(json!({"kind":"expired"})))])
            .await;
        let repair = json!({"code":"delivery_unknown","cause":"storage_damage"});
        for end in [
            ended_send(Some(repair.clone())),
            retract(true, Some(repair)),
            ended_send(None),
            ended_send(Some(json!({"kind":"future"}))),
            retract(true, Some(json!(null))),
        ] {
            let restored = fixture.extend(&pending, std::slice::from_ref(&end)).await;
            let shared = fixture.extend(&pending, std::slice::from_ref(&end)).await;
            fixture
                .check("same uncertain end", &shared, &restored, Preserved)
                .await;
            fixture
                .check("no incoming end", &pending, &restored, Different)
                .await;
            fixture
                .check(
                    "uncertain end replaced by expiry",
                    &expired,
                    &restored,
                    Different,
                )
                .await;
            fixture
                .check(
                    "plain retraction replaced by uncertain end",
                    &shared,
                    &retracted,
                    Different,
                )
                .await;
            let two_ends = fixture.extend(&shared, &[retract(false, None)]).await;
            fixture
                .check(
                    "shared end is not the only outcome",
                    &two_ends,
                    &restored,
                    Different,
                )
                .await;
        }
    });
}

fn incoming_queue_pending_needs_an_own_part_mark(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let seed = fixture.empty().await;
        let (head, _) = seed.head(&fixture.addr, &fixture.deployment).unwrap();
        for has_expiry in [false, true] {
            let mut records: Vec<_> = has_expiry.then(order).into_iter().collect();
            records.push(queued());
            let pending = fixture.extend(&seed, &records).await;
            let restored = fixture.extend(&pending, &[retract(false, None)]).await;
            fixture
                .check("pending with no mark", &pending, &restored, Different)
                .await;
            let mark = LeftMark {
                move_id: "synthetic move".into(),
                request_key: "synthetic request".into(),
                left_at_ms: 10,
                incarnation: head.incarnation,
                own_part: false,
            };
            let mut marked = fixture.copy(&pending);
            marked.header.left = Some(mark);
            fixture
                .check("left without an own part", &marked, &restored, Different)
                .await;
            marked.header.left.as_mut().unwrap().own_part = true;
            fixture
                .check("left own part", &marked, &restored, Preserved)
                .await;
            marked.header.left.as_mut().unwrap().incarnation = random_id();
            fixture
                .check(
                    "mark belongs to another incarnation",
                    &marked,
                    &restored,
                    Unreadable,
                )
                .await;
        }
    });
}

fn incoming_queue_reuses_delivered_input_proof(cipher: Cipher) {
    input_delivery_cases(cipher, true);
}

fn incoming_queue_reuses_tool_result_proof(cipher: Cipher) {
    tool_delivery_cases(cipher, true);
}
