use broca_protocol::content::FinishReason;
use broca_session_store::backend::{LocalBackend, MemoryBackend};
use broca_session_store::record::{
    DeliveryOrdered, Event, Notice, Retraction, SendEnded, SteerPlace, StepEnd,
};
use broca_session_store::session::{Carry, Cold, Reverted};

use super::super::{
    interval as reader,
    placements::{AttestedEntry, Entries, EntryDecision, QueueOccurrences},
    ReadError, Reason,
};
use super::*;

const SEND: &str = "test-submission";
const OWNER: &str = "test-owner";
const GATEWAY: &str = "test-gateway";

async fn append<B: SessionBackend>(session: &mut Session<B>, records: &[Record]) -> u64 {
    session.append(records, true).await.unwrap()
}

async fn read<B: SessionBackend>(
    session: &Session<B>,
    run: &str,
) -> Result<Vec<EntryDecision>, ReadError> {
    let position = (session.position(), session.next_seq());
    let mut entries = Entries::default();
    let ordinals = reader::read(session, run, |seq, record, _| {
        entries.observe(run, seq, record)
    })
    .await?
    .unwrap();
    let rows = entries
        .resolve(session, &ordinals, &mut QueueOccurrences::default())
        .await?;
    assert_eq!((session.position(), session.next_seq()), position);
    Ok(rows)
}

fn attested(mid: &str, ordinal: u64, sender: &str) -> Result<Option<AttestedEntry>, Reason> {
    Ok(Some(AttestedEntry {
        mid: mid.into(),
        ordinal,
        sender: sender.into(),
    }))
}

async fn check<B: SessionBackend>(session: &Session<B>, expected: &[EntryDecision]) {
    assert_eq!(read(session, RUN).await.unwrap(), expected);
    assert_query(
        session,
        "answer",
        &people(&[PERSON, OWNER, GATEWAY]),
        expected_entries(expected, None),
    )
    .await;
}

async fn check_history(
    fixture: &Fixture,
    backend: &MemoryBackend,
    session: Session<&MemoryBackend>,
    expected: &[EntryDecision],
) {
    check(&session, expected).await;
    for view in fixture.sealed_and_cold(backend, session).await {
        check(&view, expected).await;
    }
}

fn retract(id: &str) -> Record {
    Record::Retraction(Retraction {
        submission_id: id.into(),
        failure: None,
        ended: None,
    })
}

fn send(id: &str, module: &str, marks: Option<Value>) -> Record {
    queued(id, json!({"sent_by": principal(module)}), marks)
}

fn marks() -> Value {
    json!({"notice": false})
}

#[tokio::test]
async fn queue_projection_keeps_each_occurrences_own_order_and_principals() {
    for contract in [false, true] {
        queue_projection_keeps_each_occurrences_own_order_and_principals_on_layout(contract).await;
    }
}

async fn queue_projection_keeps_each_occurrences_own_order_and_principals_on_layout(
    contract: bool,
) {
    let fixture = Fixture::new(Cipher::None);
    let backend = MemoryBackend::default();
    let mut session = fixture.create(&backend).await;
    let order = |sender| {
        Record::DeliveryOrdered(DeliveryOrdered {
            submission_id: SEND.into(),
            order: json!({"modes": ["steer"]}),
            sent_by: sender,
        })
    };
    let Record::QueuedSend(mut first) = queued(
        SEND,
        json!({"sent_by": principal(PERSON), "principal": principal(OWNER)}),
        Some(marks()),
    ) else {
        unreachable!()
    };
    first.send_id = Some("first-caller-send".into());
    let seq = append(
        &mut session,
        &[
            start(RUN, contract),
            order(Some(principal(GATEWAY))),
            Record::QueuedSend(first),
            delivery(SEND, "steer", None),
            order(None),
            queued(SEND, json!({"sent_by": null}), None),
            delivery(SEND, "steer", None),
            order(Some(principal(OWNER))),
            Record::Event(Event {
                name: "between order and queue".into(),
                run_id: None,
                body: None,
            }),
            send(SEND, GATEWAY, None),
            delivery(SEND, "steer", None),
        ],
    )
    .await;
    let mut queue = QueueOccurrences::default();
    let third = queue
        .before(&session, SEND, seq + 10)
        .await
        .unwrap()
        .unwrap();
    assert!(third.order.is_none());
    assert_eq!(third.receipt_sent_by, Some(principal(GATEWAY)));

    let first = queue
        .before(&session, SEND, seq + 3)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.send_id.as_deref(), Some("first-caller-send"));
    assert_eq!(first.receipt_sent_by, Some(principal(PERSON)));
    assert_eq!(first.receipt_principal, Some(principal(OWNER)));
    assert_eq!(
        first.order.as_ref().unwrap().sent_by,
        Some(principal(GATEWAY))
    );
    assert_eq!(first.marks, Some(marks()));

    let second = queue
        .before(&session, SEND, seq + 6)
        .await
        .unwrap()
        .unwrap();
    assert!(second.send_id.is_none());
    assert!(second.receipt_principal.is_none());
    assert_eq!(second.receipt_sent_by, Some(Value::Null));
    assert!(second.order.as_ref().unwrap().sent_by.is_none());
    append(
        &mut session,
        &[
            input(RUN, Role::User, Placement::BudgetNudge),
            entry_facts(1, "runner note", Some(RUN), None, None),
        ],
    )
    .await;
    check_history(&fixture, &backend, session, &[]).await;
}

#[tokio::test]
async fn supplied_history_and_runner_placements_are_not_entries() {
    for contract in [false, true] {
        supplied_history_and_runner_placements_are_not_entries_on_layout(contract).await;
    }
}

async fn supplied_history_and_runner_placements_are_not_entries_on_layout(contract: bool) {
    let fixture = Fixture::new(Cipher::None);
    let backend = MemoryBackend::default();
    let mut session = fixture.create(&backend).await;
    let mut start = opening(RUN, contract);
    start.principal = Some(principal(PERSON));
    let start_seq = append(
        &mut session,
        &[
            Record::RunStart(start),
            input(RUN, Role::System, Placement::RunInput),
            input(RUN, Role::Assistant, Placement::RunInput),
            input(RUN, Role::User, Placement::RunInput),
            input(RUN, Role::User, Placement::Imported),
            input(RUN, Role::User, Placement::BudgetNudge),
            input(RUN, Role::User, Placement::DamageNotice),
            entry_facts(1, "system", Some(RUN), None, None),
            entry_facts(2, "history", Some(RUN), None, None),
            entry_facts(3, "person", Some(RUN), Some(PERSON), None),
            entry_facts(4, "imported", None, None, None),
            entry_facts(5, "budget", Some(RUN), None, None),
            entry_facts(6, "damage", Some(RUN), None, None),
        ],
    )
    .await;
    append(
        &mut session,
        &[
            Record::StepStart(step_start(1)),
            assistant(1, vec![text("reply")], false),
            Record::EntryFacts(facts(7, "assistant", Some(RUN), true).into()),
            Record::StepEnd(StepEnd {
                run_id: RUN.into(),
                step_id: 1,
                usage: None,
                finish_reason: Some(FinishReason::Stop),
                retries_used: 0,
                service_tier_used: None,
                speed_used: None,
                call_count: 0,
                fallback: None,
                hooks: None,
                budget_finalize: None,
                total_usage: None,
                stop_met: None,
                limiting_stop_met: None,
                by_model: Vec::new(),
                estimated: Vec::new(),
                stopped: None,
            }),
        ],
    )
    .await;
    let mut step = step_start(2);
    step.answer_check = Some(true);
    let mut reminder = facts(8, &session.message_id(2), Some(RUN), true);
    reminder.notice = Some(
        Notice {
            sender: "broca".into(),
            template: None,
            answer_check: Some(true),
        }
        .into(),
    );
    append(
        &mut session,
        &[
            input(RUN, Role::User, Placement::AnswerCheck),
            Record::StepStart(step),
            Record::EntryFacts(reminder.into()),
        ],
    )
    .await;
    check_history(
        &fixture,
        &backend,
        session,
        &[(start_seq + 3, attested("person", 3, PERSON))],
    )
    .await;
}

#[tokio::test]
async fn steer_needs_the_accepting_record() {
    for contract in [false, true] {
        steer_needs_the_accepting_record_on_layout(contract).await;
    }
}

async fn steer_needs_the_accepting_record_on_layout(contract: bool) {
    for wrong_kind in [false, true] {
        let fixture = Fixture::new(Cipher::None);
        let backend = MemoryBackend::default();
        let mut session = fixture.create(&backend).await;
        let start = append(&mut session, &[start(RUN, contract)]).await;
        let seq = append(
            &mut session,
            &[
                linked_input(Placement::Steer, wrong_kind.then_some(start), None),
                entry_facts(1, "first", Some(RUN), Some(PERSON), None),
            ],
        )
        .await;
        check_history(
            &fixture,
            &backend,
            session,
            &[(seq, Err(Reason::PlacementFacts))],
        )
        .await;
    }
}

#[tokio::test]
async fn receipt_mid_names_only_the_first_input_in_a_multi_message_send() {
    for contract in [false, true] {
        receipt_mid_names_only_the_first_input_in_a_multi_message_send_on_layout(contract).await;
    }
}

async fn receipt_mid_names_only_the_first_input_in_a_multi_message_send_on_layout(contract: bool) {
    for (placement, mode) in [
        (Placement::Steer, None),
        (Placement::Delivered, Some("steer")),
        (Placement::DeliveredTurnSystem, Some("turn_system")),
    ] {
        for (mid, first_stamp) in [
            (Some("z-first"), Some(RUN)),
            (None, Some(RUN)),
            (Some("a-second"), Some(RUN)),
            (Some("z-first"), None),
            (Some("z-first"), Some(PREVIOUS)),
        ] {
            let fixture = Fixture::new(Cipher::None);
            let backend = MemoryBackend::default();
            let mut session = fixture.create(&backend).await;
            append(&mut session, &[start(RUN, contract)]).await;
            if mode.is_some() {
                append(&mut session, &[send(SEND, PERSON, Some(marks()))]).await;
            }
            let receipt = session.next_seq();
            let mut start = step_start(1);
            if mode.is_none() {
                start.steers.push(SteerPlace {
                    seq: receipt,
                    mid: mid.map(Into::into),
                });
            }
            let mut batch = vec![match mode {
                Some(mode) => delivery(SEND, mode, mid),
                None => steer(Some(principal(PERSON)), Some(marks())),
            }];
            for _ in 0..2 {
                batch.push(linked_input(placement, Some(receipt), mode.map(|_| SEND)));
            }
            batch.push(Record::StepStart(start));
            if let Some(stamp) = first_stamp {
                batch.push(entry_facts(
                    1,
                    "z-first",
                    Some(stamp),
                    Some(PERSON),
                    Some(marks()),
                ));
            }
            batch.push(entry_facts(
                2,
                "a-second",
                Some(RUN),
                Some(PERSON),
                Some(marks()),
            ));
            append(&mut session, &batch).await;

            let contradicted = mid == Some("a-second");
            let first = if contradicted || first_stamp != Some(RUN) {
                Err(Reason::PlacementFacts)
            } else {
                attested("z-first", 1, PERSON)
            };
            let second = if contradicted {
                Err(Reason::PlacementFacts)
            } else {
                attested("a-second", 2, PERSON)
            };
            check_history(
                &fixture,
                &backend,
                session,
                &[(receipt + 1, first), (receipt + 2, second)],
            )
            .await;
        }
    }
}

#[tokio::test]
async fn a_fresh_opening_attests_each_message_independently() {
    for contract in [false, true] {
        for (missing_sender, missing_marks) in [
            (None, None),
            (Some(1), None),
            (Some(2), None),
            (None, Some(1)),
            (None, Some(2)),
        ] {
            let fixture = Fixture::new(Cipher::None);
            let backend = MemoryBackend::default();
            let mut session = fixture.create(&backend).await;
            let mut start = opening(RUN, contract);
            start.principal = Some(principal(PERSON));
            start.message_marks = Some(marks());
            let mut batch = vec![
                Record::RunStart(start),
                input(RUN, Role::User, Placement::RunInput),
                input(RUN, Role::User, Placement::RunInput),
            ];
            for (ordinal, mid) in [(1, "z-first"), (2, "a-second")] {
                batch.push(entry_facts(
                    ordinal,
                    mid,
                    Some(RUN),
                    (missing_sender != Some(ordinal)).then_some(PERSON),
                    (missing_marks != Some(ordinal)).then(marks),
                ));
            }
            let seq = append(&mut session, &batch).await;
            let rows = [(1, "z-first"), (2, "a-second")].map(|(ordinal, mid)| {
                let expected = if missing_sender == Some(ordinal) {
                    Err(Reason::Identity)
                } else if missing_marks == Some(ordinal) {
                    Err(Reason::Marks)
                } else {
                    attested(mid, ordinal, PERSON)
                };
                (seq + ordinal, expected)
            });
            check_history(&fixture, &backend, session, &rows).await;
        }
    }
}

#[tokio::test]
async fn a_disagreeing_delivery_submission_is_not_excused_by_equal_sender_and_marks() {
    for contract in [false, true] {
        a_disagreeing_delivery_submission_is_not_excused_by_equal_sender_and_marks_on_layout(
            contract,
        )
        .await;
    }
}

async fn a_disagreeing_delivery_submission_is_not_excused_by_equal_sender_and_marks_on_layout(
    contract: bool,
) {
    let fixture = Fixture::new(Cipher::None);
    let backend = MemoryBackend::default();
    let mut session = fixture.create(&backend).await;
    append(
        &mut session,
        &[start(RUN, contract), send(SEND, PERSON, Some(marks()))],
    )
    .await;
    let accepted = session.next_seq();
    append(
        &mut session,
        &[
            delivery(SEND, "steer", Some("first")),
            linked_input(
                Placement::Delivered,
                Some(accepted),
                Some("different-submission"),
            ),
            entry_facts(1, "first", Some(RUN), Some(PERSON), Some(marks())),
        ],
    )
    .await;
    check_history(
        &fixture,
        &backend,
        session,
        &[(accepted + 1, Err(Reason::PlacementFacts))],
    )
    .await;
}

#[tokio::test]
async fn opening_uses_the_first_present_principal_not_the_first_module() {
    for contract in [false, true] {
        opening_uses_the_first_present_principal_not_the_first_module_on_layout(contract).await;
    }
}

async fn opening_uses_the_first_present_principal_not_the_first_module_on_layout(contract: bool) {
    let cases = [
        (
            None,
            Some(principal(PERSON)),
            Some(PERSON),
            attested("first", 1, PERSON),
        ),
        (
            Some(principal(GATEWAY)),
            Some(principal(OWNER)),
            Some(GATEWAY),
            attested("first", 1, GATEWAY),
        ),
        (
            Some(principal(GATEWAY)),
            Some(principal(OWNER)),
            Some(OWNER),
            Err(Reason::Identity),
        ),
        (
            Some(json!({"kind": "direct"})),
            Some(principal(PERSON)),
            None,
            Ok(None),
        ),
        (
            Some(json!({"kind": "damaged"})),
            Some(principal(PERSON)),
            None,
            Err(Reason::Identity),
        ),
        (None, Some(principal(PERSON)), None, Err(Reason::Identity)),
        (None, None, Some(PERSON), Err(Reason::Identity)),
        (None, None, None, Ok(None)),
    ];
    for (sent_by, owner, sender, expected) in cases {
        let fixture = Fixture::new(Cipher::None);
        let backend = MemoryBackend::default();
        let mut session = fixture.create(&backend).await;
        let mut start = opening(RUN, contract);
        start.principal = owner;
        start.run_choices = sent_by.map(|value| json!({"record": {"sent_by": value}}));
        let seq = append(
            &mut session,
            &[
                Record::RunStart(start),
                input(RUN, Role::User, Placement::RunInput),
                entry_facts(1, "first", Some(RUN), sender, None),
            ],
        )
        .await;
        if matches!(&expected, Ok(Some(row)) if row.sender == GATEWAY) {
            assert_query(
                &session,
                "answer",
                &people(&[GATEWAY]),
                proven("first", 1, vec![]),
            )
            .await;
            assert_query(&session, "answer", &people(&[OWNER]), Outcome::NoPerson).await;
        }
        check_history(&fixture, &backend, session, &[(seq + 1, expected)]).await;
    }
}

#[tokio::test]
async fn a_nonfresh_opening_attests_neither_sender_nor_marks() {
    for contract in [false, true] {
        a_nonfresh_opening_attests_neither_sender_nor_marks_on_layout(contract).await;
    }
}

async fn a_nonfresh_opening_attests_neither_sender_nor_marks_on_layout(contract: bool) {
    for (sender, stamped_marks, expected) in [
        (None, None, Ok(None)),
        (Some(PERSON), None, Err(Reason::Identity)),
        (None, Some(marks()), Err(Reason::Marks)),
    ] {
        let fixture = Fixture::new(Cipher::None);
        let backend = MemoryBackend::default();
        let mut session = fixture.create(&backend).await;
        let mut start = opening(RUN, contract);
        start.origin = None;
        start.principal = Some(principal(PERSON));
        start.message_marks = Some(marks());
        let seq = append(
            &mut session,
            &[
                Record::RunStart(start),
                input(RUN, Role::User, Placement::RunInput),
                entry_facts(1, "first", Some(RUN), sender, stamped_marks),
            ],
        )
        .await;
        check_history(&fixture, &backend, session, &[(seq + 1, expected)]).await;
    }
}

#[tokio::test]
async fn a_queued_opening_uses_the_occurrence_live_at_start_and_the_effective_marks() {
    for contract in [false, true] {
        a_queued_opening_uses_the_occurrence_live_at_start_and_the_effective_marks_on_layout(
            contract,
        )
        .await;
    }
}

async fn a_queued_opening_uses_the_occurrence_live_at_start_and_the_effective_marks_on_layout(
    contract: bool,
) {
    for (receipt, stamped, override_marks, expected) in [
        (
            json!({"sent_by": principal(PERSON), "principal": principal(OWNER)}),
            Some(PERSON),
            true,
            attested("opening", 1, PERSON),
        ),
        (
            json!({"principal": principal(PERSON)}),
            Some(PERSON),
            false,
            attested("opening", 1, PERSON),
        ),
        (
            json!({"sent_by": {"kind": "direct"}, "principal": principal(PERSON)}),
            Some(GATEWAY),
            false,
            attested("opening", 1, GATEWAY),
        ),
        (
            json!({"sent_by": {"kind": "damaged"}, "principal": principal(PERSON)}),
            Some(GATEWAY),
            false,
            Err(Reason::Identity),
        ),
    ] {
        let fixture = Fixture::new(Cipher::None);
        let backend = MemoryBackend::default();
        let mut session = fixture.create(&backend).await;
        let mut start = opening(RUN, contract);
        start.submission_id = Some(SEND.into());
        start.run_choices = Some(json!({"record": {"sent_by": principal(GATEWAY)}}));
        start.principal = Some(principal(GATEWAY));
        start.message_marks = override_marks.then(marks);
        append(
            &mut session,
            &[
                send(SEND, OWNER, Some(json!({"notice": true}))),
                retract(SEND),
                queued(SEND, receipt, Some(json!({"notice": override_marks}))),
            ],
        )
        .await;
        let seq = append(
            &mut session,
            &[
                Record::RunStart(start),
                input(RUN, Role::User, Placement::RunInput),
                entry_facts(1, "opening", Some(RUN), stamped, Some(marks())),
            ],
        )
        .await;
        append(
            &mut session,
            &[send(SEND, OWNER, Some(json!({"notice": true})))],
        )
        .await;
        if matches!(&expected, Ok(Some(row)) if row.sender == PERSON) {
            assert_query(
                &session,
                "answer",
                &people(&[PERSON]),
                proven("opening", 1, vec![]),
            )
            .await;
            assert_query(&session, "answer", &people(&[GATEWAY]), Outcome::NoPerson).await;
        }
        check_history(&fixture, &backend, session, &[(seq + 1, expected)]).await;
    }
}

#[tokio::test]
async fn a_queued_opening_requires_exactly_one_live_occurrence() {
    for contract in [false, true] {
        a_queued_opening_requires_exactly_one_live_occurrence_on_layout(contract).await;
    }
}

async fn a_queued_opening_requires_exactly_one_live_occurrence_on_layout(contract: bool) {
    for live in [0, 2] {
        let fixture = Fixture::new(Cipher::None);
        let backend = MemoryBackend::default();
        let mut session = fixture.create(&backend).await;
        let mut previous = opening(PREVIOUS, false);
        previous.submission_id = Some(SEND.into());
        append(
            &mut session,
            &[
                send(SEND, PERSON, None),
                Record::RunStart(previous),
                end(PREVIOUS),
                send(SEND, PERSON, None),
                Record::SendEnded(SendEnded {
                    submission_id: SEND.into(),
                    reason: None,
                }),
            ],
        )
        .await;
        for _ in 0..live {
            append(&mut session, &[send(SEND, PERSON, None)]).await;
        }
        let mut start = opening(RUN, contract);
        start.submission_id = Some(SEND.into());
        start.principal = Some(principal(PERSON));
        let seq = append(
            &mut session,
            &[
                Record::RunStart(start),
                input(RUN, Role::User, Placement::RunInput),
                entry_facts(1, "opening", Some(RUN), Some(PERSON), None),
            ],
        )
        .await;
        check_history(
            &fixture,
            &backend,
            session,
            &[(seq + 1, Err(Reason::QueueOccurrence))],
        )
        .await;
    }
}

#[tokio::test]
async fn sealed_and_cold_views_keep_receipt_joins_across_pages_and_runs() {
    for cipher in Cipher::ALL {
        let fixture = Fixture::new(cipher);
        let dir = broca_test_support::scratch_root().join(format!("placement-pages-{cipher:?}"));
        let backend = LocalBackend::new(&dir);
        let mut writer = fixture.create(&backend).await;
        append(
            &mut writer,
            &[
                start(PREVIOUS, false),
                send(SEND, PERSON, Some(marks())),
                end(PREVIOUS),
            ],
        )
        .await;
        let mut start = opening(RUN, true);
        start.submission_id = Some(SEND.into());
        let start_seq = append(
            &mut writer,
            &[
                Record::RunStart(start),
                input(RUN, Role::User, Placement::RunInput),
                entry_facts(1, "opening", Some(RUN), Some(PERSON), Some(marks())),
                send(SEND, GATEWAY, Some(marks())),
            ],
        )
        .await;
        let padding = Record::Event(Event {
            name: "page padding".into(),
            run_id: None,
            body: None,
        });
        append(&mut writer, &vec![padding; 123]).await;
        let receipt = writer.next_seq();
        assert_eq!(receipt, start_seq + 127);
        append(
            &mut writer,
            &[
                delivery(SEND, "turn_system", Some("delivery")),
                linked_input(Placement::DeliveredTurnSystem, Some(receipt), Some(SEND)),
                entry_facts(2, "delivery", Some(RUN), Some(GATEWAY), Some(marks())),
            ],
        )
        .await;
        let consumed = writer.next_seq();
        let cut = append(
            &mut writer,
            &[
                delivery(SEND, "steer", None),
                linked_input(Placement::Delivered, Some(consumed), None),
                entry_facts(3, "no-new-send", Some(RUN), None, None),
                assistant(1, vec![text("reply")], false),
                Record::EntryFacts(facts(4, "assistant", Some(RUN), true).into()),
                end(RUN),
            ],
        )
        .await
            + 3;
        let expected = [
            (start_seq + 1, attested("opening", 1, PERSON)),
            (receipt + 1, attested("delivery", 2, GATEWAY)),
            (consumed + 1, Err(Reason::QueueOccurrence)),
        ];
        check(&writer, &expected).await;

        let sealed = writer.seal(Some(cut), 50).await.unwrap();
        assert!(sealed.ledger_records > 128 && sealed.transcript_records > 0);
        let view = fixture.view(LocalBackend::new(&dir)).await;
        check(&view, &expected).await;
        drop(view);

        let cold = writer.cold(100, 1, &Carry::default()).await.unwrap();
        assert!(matches!(cold, Cold::Applied { pruned: true, .. }));
        writer.close().await.unwrap();
        drop(backend);
        let cold = fixture.view(LocalBackend::new(&dir)).await;
        check(&cold, &expected).await;
    }
}

#[tokio::test]
async fn the_store_revert_opening_uses_only_the_resend_attestation() {
    for contract in [false, true] {
        the_store_revert_opening_uses_only_the_resend_attestation_on_layout(contract).await;
    }
}

async fn the_store_revert_opening_uses_only_the_resend_attestation_on_layout(contract: bool) {
    for cipher in Cipher::ALL {
        let fixture = Fixture::new(cipher);
        let backend = MemoryBackend::default();
        let mut session = fixture.create(&backend).await;
        let mut abandoned = opening(PREVIOUS, false);
        abandoned.submission_id = Some(SEND.into());
        append(
            &mut session,
            &[send(SEND, OWNER, Some(json!({"notice": true})))],
        )
        .await;
        let target = session.message_id(2);
        append(
            &mut session,
            &[
                Record::RunStart(abandoned),
                input(PREVIOUS, Role::User, Placement::RunInput),
                entry_facts(
                    1,
                    &target,
                    Some(PREVIOUS),
                    Some(OWNER),
                    Some(json!({"notice": true})),
                ),
                end(PREVIOUS),
            ],
        )
        .await;
        let mut resend = opening(RUN, contract);
        resend.send_id = Some("edited-send".into());
        resend.principal = Some(principal(PERSON));
        resend.message_marks = Some(marks());
        let Reverted::Applied { mid, ordinal, .. } = session
            .revert(
                &target,
                vec![
                    Record::RunStart(resend),
                    input(RUN, Role::User, Placement::RunInput),
                    entry_facts(0, "", Some(RUN), Some(PERSON), Some(marks())),
                ],
                None,
                100,
            )
            .await
            .unwrap()
        else {
            panic!("the revert must commit a resend")
        };
        assert_eq!(ordinal, 1);
        assert_ne!(mid, target);
        // The revert ends the new log with RunStart, Input, EntryFacts, without repopulating
        // the writer's in-memory record cache. Read the committed branch through a view.
        let input_seq = session.next_seq() - 2;
        let view = fixture.view(&backend).await;
        assert_eq!(view.position(), session.position());
        check(&view, &[(input_seq, attested(&mid, 1, PERSON))]).await;
        assert!(matches!(
            read(&view, PREVIOUS).await,
            Err(ReadError::WrongRun)
        ));
    }
}
