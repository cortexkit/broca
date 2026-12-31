use super::{
    reverts::{exchange, revert},
    Verdict::*,
    *,
};
use crate::{
    record::{
        DeliveredMessage, Delivery, InputMedia, QueueEnd, QueuedSend, ResultAppend, Retraction,
        RideEnvelope, RideForm, SendEnded, SendMedia, Steer,
    },
    session::NewInputMedia,
};
use serde_json::json;

cipher_tests!(
    restored_queue_distinguishes_known_ends_from_unproved_ones,
    restored_steers_require_all_their_original_placements,
    restored_input_delivery_proves_messages_and_attachments,
    restored_tool_delivery_requires_a_unique_append_to_a_placed_result,
    restored_tool_delivery_requires_the_latest_placed_carrier_across_a_seal,
);

pub(super) fn send(id: &str, send_id: Option<&str>, input: Vec<Message>) -> Record {
    Record::QueuedSend(QueuedSend {
        submission_id: id.into(),
        send_id: send_id.map(str::to_owned),
        input,
        setup: Vec::new(),
        written_at_ms: None,
        ts_ms: None,
        request: None,
        receipt: None,
        delivery: None,
        media: Vec::new(),
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
    })
}

pub(super) fn ended_send(reason: Option<serde_json::Value>) -> Record {
    Record::SendEnded(SendEnded {
        submission_id: "submission".into(),
        reason,
    })
}

pub(super) fn retract(failure: bool, reason: Option<serde_json::Value>) -> Record {
    Record::Retraction(Retraction {
        submission_id: "submission".into(),
        failure: failure.then(|| json!({"message":"synthetic refusal"})),
        ended: reason.map(|reason| QueueEnd { reason, at_ms: 10 }),
    })
}

fn restored_queue_distinguishes_known_ends_from_unproved_ones(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let seed = fixture.empty().await;
        let queued = send(
            "submission",
            Some("send"),
            vec![text_message("queued text")],
        );
        let expiry = ended_send(Some(json!({"kind":"expired"})));
        let superseded = ended_send(Some(json!({"kind":"superseded","by":"later"})));
        let pending = fixture.extend(&seed, std::slice::from_ref(&queued)).await;
        for (label, outcome) in [
            ("expiry", expiry.clone()),
            ("superseded", superseded.clone()),
            ("admission failure without a queue end", retract(true, None)),
            (
                "catalog refused",
                retract(true, Some(json!({"kind":"catalog_withdrawn"}))),
            ),
        ] {
            let settled = fixture.extend(&pending, &[outcome]).await;
            fixture.check(label, &settled, &settled, Preserved).await;
        }
        let mut start = start("run", Vec::new());
        start.submission_id = Some("submission".into());
        start.send_id = Some("send".into());
        let start = Record::RunStart(Box::new(start));
        let started_records = [start.clone(), input("run", "admitted text"), ended("run")];
        let started = fixture.extend(&pending, &started_records).await;
        fixture
            .check("started send", &started, &started, Preserved)
            .await;

        fixture
            .check("still pending", &pending, &pending, Different)
            .await;
        for (label, outcome) in [
            ("two ends", vec![expiry.clone(), superseded]),
            ("two queued records", vec![queued, expiry.clone()]),
            (
                "two starts",
                [started_records.as_slice(), &[start, ended("run")]].concat(),
            ),
            (
                "end and start",
                [started_records.as_slice(), &[expiry]].concat(),
            ),
        ] {
            let unsettled = fixture.extend(&pending, &outcome).await;
            fixture
                .check(label, &unsettled, &unsettled, Different)
                .await;
        }
    });
}

fn placed(
    message: Message,
    run: &str,
    placement: Placement,
    receipt: u64,
    submission: Option<&str>,
    media: Vec<InputMedia>,
) -> Record {
    let Record::Input(mut placed) = input(run, "fixture placeholder") else {
        unreachable!()
    };
    placed.message = Arc::new(message);
    placed.placement = placement;
    placed.receipt_seq = Some(receipt);
    placed.submission_id = submission.map(str::to_owned);
    placed.media = media;
    Record::Input(placed)
}

const MEDIA: &[u8] = b"synthetic attached image";

fn media_block() -> ContentBlock {
    ContentBlock::Media(
        serde_json::from_value(json!({
            "kind":"image", "mime":"image/png", "byte_size":MEDIA.len(),
            "sha256":crate::codec::hex(&digest(MEDIA)), "width":1, "height":1,
        }))
        .unwrap(),
    )
}

pub(super) fn media_message() -> Message {
    Message::new(Role::User, vec![media_block()])
}

pub(super) fn new_media(index: u32) -> Vec<NewInputMedia> {
    vec![NewInputMedia {
        record: 0,
        message: index,
        block: 0,
        part: None,
        bytes: MEDIA.to_vec(),
    }]
}

fn placed_media(stored: &SendMedia, block: u32) -> InputMedia {
    InputMedia {
        block,
        part: stored.part,
        log: stored.log,
        generation: stored.generation,
        seq: stored.seq,
    }
}

async fn other_object(session: &Session<&LocalBackend>, original: &InputMedia) -> InputMedia {
    // Both names authenticate the same bytes. Only one of these objects was named by the receipt.
    let mut other = original.clone();
    other.seq = session.next_seq();
    let object = session.media_name_at(
        &other.log,
        &other.generation,
        other.seq,
        &crate::codec::hex(&digest(MEDIA)),
    );
    let sealed = session.key.frame_key().seal_unit(object.as_bytes(), MEDIA);
    session
        .backend
        .put_object(&session.addr, &object, &sealed, session.version)
        .await
        .unwrap();
    session
        .backend
        .sync_objects(&session.addr, &session.log, session.version)
        .await
        .unwrap();
    other
}

fn steer(input: Vec<Message>) -> Record {
    Record::Steer(Steer {
        input,
        written_at_ms: None,
        tags_v1: None,
        receipt: None,
        media: Vec::new(),
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
    })
}

fn restored_steers_require_all_their_original_placements(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let seed = fixture.empty().await;
        for case in [
            "both",
            "none",
            "first",
            "different object",
            "out-of-range attachment",
            "different run",
            "reordered",
            "undone",
            "unrelated revert",
            "empty",
        ] {
            let root = Root::new();
            let store = fixture.install(&seed, &root).await;
            let mut session = fixture.open(&store).await;
            let mut records = exchange("run", "before steer", 1, "m0");
            records.pop();
            session.append(&records, true).await.unwrap();
            if case == "empty" {
                session.append(&[steer(Vec::new())], true).await.unwrap();
            } else {
                let messages = [text_message("first"), media_message()];
                let mut acceptance = [steer(messages.to_vec())];
                let seq = session.next_seq();
                assert!(session
                    .store_input_media(&mut acceptance, seq, new_media(1), &Default::default())
                    .await
                    .unwrap());
                store
                    .sync_objects(&fixture.addr, &session.log, session.version)
                    .await
                    .unwrap();
                let [Record::Steer(stored)] = &mut acceptance else {
                    unreachable!()
                };
                let exact = placed_media(&stored.media[0], 0);
                if case == "out-of-range attachment" {
                    let mut extra = stored.media[0].clone();
                    extra.message = messages.len() as u32;
                    stored.media.push(extra);
                }
                let receipt = session.append(&acceptance, true).await.unwrap();
                let media = if case == "different object" {
                    other_object(&session, &exact).await
                } else {
                    exact
                };
                let mut copies = vec![
                    placed(
                        messages[0].clone(),
                        "run",
                        Placement::Steer,
                        receipt,
                        None,
                        Vec::new(),
                    ),
                    placed(
                        messages[1].clone(),
                        if case == "different run" {
                            "other"
                        } else {
                            "run"
                        },
                        Placement::Steer,
                        receipt,
                        None,
                        vec![media],
                    ),
                ];
                match case {
                    "first" => copies.truncate(1),
                    "none" | "unrelated revert" => copies.clear(),
                    "reordered" => copies.reverse(),
                    _ => {}
                }
                if !copies.is_empty() {
                    session.append(&copies, true).await.unwrap();
                }
            }
            session.append(&[ended("run")], true).await.unwrap();
            if case == "undone" {
                revert(&mut session, "m0", "redo").await;
            } else if case == "unrelated revert" {
                session
                    .append(&exchange("later", "later input", 2, "m1"), true)
                    .await
                    .unwrap();
                revert(&mut session, "m1", "redo").await;
            }
            session.close().await.unwrap();
            let restored = fixture.export(&store).await;
            fixture
                .check(
                    case,
                    &restored,
                    &restored,
                    if matches!(case, "both" | "empty") {
                        Preserved
                    } else {
                        Different
                    },
                )
                .await;
        }
    });
}

pub(super) fn delivery(mode: &str, input: Vec<Message>) -> Delivery {
    Delivery {
        submission_id: "submission".into(),
        run_id: "run".into(),
        mode: mode.into(),
        input,
        tool_call_id: None,
        appended_text: None,
        written_at_ms: None,
        tags_v1: None,
        input_listed: None,
        message: None,
    }
}

fn restored_input_delivery_proves_messages_and_attachments(cipher: Cipher) {
    input_delivery_cases(cipher, false);
}

pub(super) fn input_delivery_cases(cipher: Cipher, incoming: bool) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let seed = fixture.empty().await;
        for case in [
            "steer",
            "turn system",
            "pruned",
            "unplaced",
            "partial",
            "wrong receipt",
            "absent receipt",
            "wrong mid",
            "wrong message",
            "wrong media",
            "missing media",
            "duplicate delivery",
            "end and delivery",
            "start and delivery",
            "undone",
        ] {
            let root = Root::new();
            let store = fixture.install(&seed, &root).await;
            let mut session = fixture.open(&store).await;
            let mut records = exchange("run", "before delivery", 1, "m0");
            let Record::RunStart(receiving) = &mut records[0] else {
                unreachable!()
            };
            receiving.submission_id = Some("receiving-submission".into());
            records.pop();
            if !incoming {
                session.append(&records, true).await.unwrap();
            }
            let queued = send(
                "submission",
                None,
                vec![media_message(), text_message("before transform")],
            );
            let (_, stored) = session
                .append_input_media(&[queued], new_media(0), true)
                .await
                .unwrap();
            let [Record::QueuedSend(stored)] = stored.as_slice() else {
                unreachable!()
            };
            let settlement = if incoming {
                let pending = fixture.export(&store).await;
                session.append(&records, true).await.unwrap();
                Some(fixture.extend(&pending, &[retract(false, None)]).await)
            } else {
                None
            };
            let (mode, placement, role) = if case == "turn system" {
                ("turn_system", Placement::DeliveredTurnSystem, Role::System)
            } else {
                ("steer", Placement::Delivered, Role::User)
            };
            let delivered = [
                Message::new(
                    role,
                    vec![ContentBlock::Reasoning {
                        text: "delivered".into(),
                        signature: Some("opaque".into()),
                    }],
                ),
                Message::new(
                    role,
                    vec![
                        ContentBlock::Text {
                            text: "transformed".into(),
                        },
                        media_block(),
                    ],
                ),
            ];
            let mut delivery = delivery(mode, delivered.to_vec());
            delivery.message = Some(DeliveredMessage {
                mid: Some(
                    if case == "wrong mid" {
                        "different-mid"
                    } else {
                        "delivered-mid"
                    }
                    .into(),
                ),
                call_key: None,
            });
            let receipt_record = Record::Delivery(delivery);
            let receipt = session
                .append(std::slice::from_ref(&receipt_record), true)
                .await
                .unwrap();
            let exact = placed_media(&stored.media[0], 1);
            let media = match case {
                "wrong media" => vec![other_object(&session, &exact).await],
                "missing media" => Vec::new(),
                _ => vec![exact],
            };
            let first = placed(
                delivered[0].clone(),
                "run",
                placement,
                receipt,
                Some("submission"),
                Vec::new(),
            );
            let first_facts = entry(facts(&first, 2, "delivered-mid"));
            let second_message = if case == "wrong message" {
                text_message("different")
            } else {
                delivered[1].clone()
            };
            let second_receipt = if case == "wrong receipt" {
                receipt + 1
            } else {
                receipt
            };
            let second_media = if case == "wrong message" {
                Vec::new()
            } else {
                media
            };
            let mut second = placed(
                second_message,
                "run",
                placement,
                second_receipt,
                Some("submission"),
                second_media,
            );
            if case == "absent receipt" {
                let Record::Input(input) = &mut second else {
                    unreachable!()
                };
                input.receipt_seq = None;
            }
            if case != "unplaced" {
                session.append(&[first, first_facts], true).await.unwrap();
                if case != "partial" {
                    let second_facts = entry(facts(&second, 3, "second-delivered-mid"));
                    session.append(&[second, second_facts], true).await.unwrap();
                }
            }
            if case == "duplicate delivery" {
                session.append(&[receipt_record], true).await.unwrap();
            } else if case == "end and delivery" {
                session
                    .append(&[ended_send(Some(json!({"kind":"expired"})))], true)
                    .await
                    .unwrap();
            }
            session.append(&[ended("run")], true).await.unwrap();
            if case == "start and delivery" {
                let mut start = start("second-outcome", Vec::new());
                start.submission_id = Some("submission".into());
                session
                    .append(
                        &[Record::RunStart(Box::new(start)), ended("second-outcome")],
                        true,
                    )
                    .await
                    .unwrap();
            }
            if case == "pruned" {
                let next = session
                    .append(
                        &[started("next"), input("next", "cut here"), ended("next")],
                        true,
                    )
                    .await
                    .unwrap();
                session.seal(Some(next + 1), 300).await.unwrap();
                assert!(session.records_from(0).await.unwrap().iter().any(
                    |(_, record)| matches!(record, Record::Input(input) if !input.pruned.is_empty())
                ));
            } else if case == "undone" {
                revert(&mut session, "m0", "redo").await;
            }
            session.close().await.unwrap();
            let restored = fixture.export(&store).await;
            fixture
                .check(
                    case,
                    &restored,
                    settlement.as_ref().unwrap_or(&restored),
                    if matches!(case, "steer" | "turn system" | "pruned") {
                        Preserved
                    } else {
                        Different
                    },
                )
                .await;
        }
    });
}

fn restored_tool_delivery_requires_a_unique_append_to_a_placed_result(cipher: Cipher) {
    tool_delivery_cases(cipher, false);
}

pub(super) fn tool_delivery_cases(cipher: Cipher, incoming: bool) {
    use broca_protocol::ids::ToolCallId;

    block_on(async {
        let fixture = Fixture::new(cipher);
        let seed = fixture.empty().await;
        for case in [
            "complete",
            "unkeyed send",
            "legacy receipt",
            "missing mid",
            "wrong mid",
            "wrong call key",
            "wrong call",
            "wrong text",
            "wrong send id",
            "missing send id",
            "no append",
            "two appends",
            "shared append",
            "before reply",
            "undone",
        ] {
            let mut records = exchange("run", "before the result", 1, "m0");
            records.pop();
            let send_id = if case == "unkeyed send" {
                None
            } else {
                Some("send")
            };
            records.push(send(
                "submission",
                send_id,
                vec![text_message("append this")],
            ));
            let settlement = if incoming {
                Some(
                    fixture
                        .extend(
                            &seed,
                            &[records.last().unwrap().clone(), retract(false, None)],
                        )
                        .await,
                )
            } else {
                None
            };
            if case == "shared append" {
                records.push(send(
                    "other-submission",
                    send_id,
                    vec![text_message("append this")],
                ));
            }
            records.push(tool_turn("run", &["call"]));
            let result = reply("run", "call", "fixture response");
            let result_facts = entry(facts(&result, 3, "result-mid"));
            if case != "before reply" {
                records.extend([result.clone(), result_facts.clone()]);
            }
            let append = Record::ResultAppend(ResultAppend {
                run_id: "run".into(),
                tool_call_id: ToolCallId(
                    if case == "wrong call" {
                        "other-call"
                    } else {
                        "call"
                    }
                    .into(),
                ),
                text: if case == "wrong text" {
                    "different text"
                } else {
                    "append this"
                }
                .into(),
                notice: None,
                written_at_ms: None,
                send_id: match case {
                    "wrong send id" => Some("different-send".into()),
                    "missing send id" => None,
                    _ => Some(send_id.unwrap_or("submission").into()),
                },
                ride: Some(RideEnvelope {
                    call_key: "fixture-key".into(),
                    sender: "fixture-sender".into(),
                    forms: vec!["tool_result".into()],
                    form: RideForm::Append,
                    speaks_for: None,
                    named_speaker: None,
                }),
            });
            if case != "no append" {
                records.push(append.clone());
                if case == "two appends" {
                    records.push(append);
                }
            }
            if case == "before reply" {
                records.extend([result, result_facts]);
            }
            let mut delivered = delivery("tool_result", Vec::new());
            delivered.tool_call_id = Some(ToolCallId("call".into()));
            delivered.appended_text = Some("append this".into());
            delivered.message = (case != "legacy receipt").then(|| DeliveredMessage {
                mid: match case {
                    "wrong mid" => Some("wrong-mid".into()),
                    "missing mid" => None,
                    _ => Some("result-mid".into()),
                },
                call_key: Some(
                    if case == "wrong call key" {
                        "different-key"
                    } else {
                        "fixture-key"
                    }
                    .into(),
                ),
            });
            records.push(Record::Delivery(delivered.clone()));
            if case == "shared append" {
                delivered.submission_id = "other-submission".into();
                records.push(Record::Delivery(delivered));
            }
            records.push(ended("run"));

            let restored = if case == "undone" {
                let root = Root::new();
                let store = fixture.install(&seed, &root).await;
                let mut session = fixture.open(&store).await;
                session.append(&records, true).await.unwrap();
                revert(&mut session, "m0", "redo").await;
                session.close().await.unwrap();
                fixture.export(&store).await
            } else {
                fixture.extend(&seed, &records).await
            };
            fixture
                .check(
                    case,
                    &restored,
                    settlement.as_ref().unwrap_or(&restored),
                    if matches!(
                        case,
                        "complete" | "unkeyed send" | "legacy receipt" | "missing mid"
                    ) {
                        Preserved
                    } else {
                        Different
                    },
                )
                .await;
        }
    });
}

fn restored_tool_delivery_requires_the_latest_placed_carrier_across_a_seal(cipher: Cipher) {
    use broca_protocol::ids::ToolCallId;

    block_on(async {
        let fixture = Fixture::new(cipher);
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = fixture.create(&store).await;
        let old_input = input("old", "first run");
        let old_answer = tool_turn("old", &["reused"]);
        let old_result = reply("old", "reused", "first result");
        session
            .append(
                &[
                    started("old"),
                    old_input.clone(),
                    entry(facts(&old_input, 1, "old-input")),
                    old_answer.clone(),
                    old_result.clone(),
                    entry(facts(&old_answer, 2, "old-answer")),
                    entry(facts(&old_result, 3, "old-result")),
                    ended("old"),
                ],
                true,
            )
            .await
            .unwrap();
        let latest_input = input("latest", "second run");
        let next = session
            .append(
                &[
                    started("latest"),
                    latest_input.clone(),
                    entry(facts(&latest_input, 4, "latest-input")),
                ],
                true,
            )
            .await
            .unwrap();
        session.seal(Some(next + 1), 300).await.unwrap();
        assert!(session.head().transcript_dir.is_some());
        let latest_result = reply("latest", "reused", "second result");
        session
            .append(
                &[
                    tool_turn("latest", &["reused"]),
                    latest_result.clone(),
                    entry(facts(&latest_result, 6, "latest-result")),
                ],
                true,
            )
            .await
            .unwrap();
        session.close().await.unwrap();
        let seed = fixture.export(&store).await;

        for (label, run, mid, partial, verdict) in [
            (
                "latest carrier",
                "latest",
                Some("latest-result"),
                false,
                Preserved,
            ),
            (
                "stale run and message",
                "old",
                Some("old-result"),
                false,
                Different,
            ),
            (
                "stale run without message ID",
                "old",
                None,
                false,
                Different,
            ),
            (
                "later unfinished tool turn",
                "latest",
                Some("latest-result"),
                true,
                Preserved,
            ),
        ] {
            let mut records = Vec::new();
            if partial {
                records.extend([
                    ended("latest"),
                    started("partial"),
                    input("partial", "third run"),
                    tool_turn("partial", &["reused", "waiting"]),
                    reply("partial", "reused", "partial result"),
                ]);
            }
            let mut delivery = delivery("tool_result", Vec::new());
            delivery.run_id = run.into();
            delivery.tool_call_id = Some(ToolCallId("reused".into()));
            delivery.appended_text = Some("append text".into());
            delivery.message = mid.map(|mid| DeliveredMessage {
                mid: Some(mid.into()),
                call_key: None,
            });
            records.extend([
                send(
                    "submission",
                    Some("send"),
                    vec![text_message("append text")],
                ),
                Record::ResultAppend(ResultAppend {
                    run_id: run.into(),
                    tool_call_id: ToolCallId("reused".into()),
                    text: "append text".into(),
                    notice: None,
                    written_at_ms: None,
                    send_id: Some("send".into()),
                    ride: Some(RideEnvelope {
                        call_key: "fixture-key".into(),
                        sender: "fixture-sender".into(),
                        forms: vec!["tool_result".into()],
                        form: RideForm::Append,
                        speaks_for: None,
                        named_speaker: None,
                    }),
                }),
                Record::Delivery(delivery),
            ]);
            let restored = fixture.extend(&seed, &records).await;
            let view = restored
                .checked_history(&fixture.addr, &fixture.deployment)
                .await
                .unwrap();
            let window = &view.conversation;
            // The real fold attaches the append to the second run's assistant message even
            // when the receipt claims the first run, or the third run has replied only in part.
            let latest_answer = (5 - window.window_start()) as usize;
            assert_eq!(window.entries[latest_answer].delivered.len(), 1);
            assert_eq!(window.open_tool_turn().is_some(), partial);
            fixture.check(label, &restored, &restored, verdict).await;
        }
    });
}
