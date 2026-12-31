use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use broca_session_store::backend::LocalBackend;
use broca_session_store::codec::Digest;
use broca_session_store::record::{
    BatchEnd, BatchStart, CallOutcome, Event, Notice, PromoteOutcome, Retraction, SendPromoted,
    ToolIntent, ToolOutcome,
};
use broca_session_store::session::{Carry, Cold};
use cortexkit_role_llm_runner::delivery_order::PlanSender;

use super::super::{
    interval as reader,
    placements::{AttestedEntry, Entries, EntryDecision, QueueOccurrences},
    Reason,
};
use super::*;

const SECOND: &str = "prefrontal";
const NONPERSON: &str = "not-on-plan";
const SEND: &str = "sender-test-submission";

struct Saved {
    writer: Session<LocalBackend>,
    fixture: Fixture,
    dir: std::path::PathBuf,
    answered: Option<Candidate>,
}

impl Saved {
    async fn new(cipher: Cipher) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let fixture = Fixture::new(cipher);
        let dir = broca_test_support::scratch_root().join(format!(
            "sender-evidence-{}",
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let writer = fixture.create(LocalBackend::new(&dir)).await;
        Self {
            writer,
            fixture,
            dir,
            answered: None,
        }
    }

    async fn append(&mut self, records: &[Record]) -> u64 {
        self.writer.append(records, true).await.unwrap()
    }

    async fn check(self, cases: &[(&[PlanSender], &[EntryDecision])]) {
        self.check_with_cut(cases, None).await;
    }

    async fn check_with_cut(
        mut self,
        cases: &[(&[PlanSender], &[EntryDecision])],
        cut: Option<u64>,
    ) {
        self.check_at(cases).await;

        // Keep the final response in the open log so the view has to read across the seal.
        let response_ordinal = self.writer.conversation.placed + 1;
        let mut closing_step = step_start(9);
        closing_step.mid = Some("close".into());
        let close = self
            .append(&[
                Record::StepStart(closing_step),
                assistant(9, vec![text("closing response")], false),
                Record::EntryFacts(facts(response_ordinal, "close", Some(RUN), true).into()),
                end(RUN),
            ])
            .await
            + 1;
        let cut = cut.unwrap_or(close);
        let sealed = self.writer.seal(Some(cut), 50).await.unwrap();
        assert!(sealed.ledger_records > 0 && sealed.transcript_records > 0);
        let view = self.fixture.view(LocalBackend::new(&self.dir)).await;
        for &(plan, rows) in cases {
            assert_rows(&view, plan, rows, self.answered.as_ref()).await;
        }
        drop(view);

        let cold = self.writer.cold(100, 1, &Carry::default()).await.unwrap();
        assert!(matches!(cold, Cold::Applied { pruned: true, .. }));
        self.writer.close().await.unwrap();
        let cold = self.fixture.view(LocalBackend::new(&self.dir)).await;
        for &(plan, rows) in cases {
            assert_rows(&cold, plan, rows, self.answered.as_ref()).await;
        }
    }

    async fn check_at(&self, cases: &[(&[PlanSender], &[EntryDecision])]) {
        for &(plan, rows) in cases {
            assert_rows(&self.writer, plan, rows, self.answered.as_ref()).await;
        }
    }
}

async fn assert_rows<B: SessionBackend>(
    session: &Session<B>,
    plan: &[PlanSender],
    expected: &[EntryDecision],
    answer: Option<&Candidate>,
) {
    let position = (session.position(), session.next_seq());
    let mut entries = Entries::default();
    let ordinals = reader::read(session, RUN, |seq, record, _| {
        entries.observe(RUN, seq, record);
    })
    .await
    .unwrap()
    .unwrap();
    let rows = entries
        .resolve_people(session, &ordinals, &mut QueueOccurrences::default(), plan)
        .await
        .unwrap();
    assert_eq!(rows, expected, "plan: {plan:?}");
    assert_query(session, "say", plan, expected_entries(expected, answer)).await;
    assert_eq!((session.position(), session.next_seq()), position);
}

fn plan(value: Value) -> Vec<PlanSender> {
    serde_json::from_value(value).unwrap()
}

fn person(seq: u64, mid: &str, ordinal: u64, sender: &str) -> EntryDecision {
    (
        seq,
        Ok(Some(AttestedEntry {
            mid: mid.into(),
            ordinal,
            sender: sender.into(),
        })),
    )
}

fn opening_row(
    contract: bool,
    by: Option<Value>,
    original_marks: Option<Value>,
    stamped: Option<&str>,
    stamped_marks: Option<Value>,
) -> [Record; 3] {
    let mut start = opening(RUN, contract);
    start.principal = by;
    start.message_marks = original_marks;
    [
        Record::RunStart(start),
        linked_input(Placement::RunInput, None, None),
        entry_facts(1, "z-opening", Some(RUN), stamped, stamped_marks),
    ]
}

async fn base(saved: &mut Saved, contract: bool) -> u64 {
    saved
        .append(&opening_row(
            contract,
            Some(principal(PERSON)),
            None,
            Some(PERSON),
            None,
        ))
        .await
        + 1
}

fn padding(count: usize) -> Vec<Record> {
    vec![
        Record::Event(Event {
            name: "page padding".into(),
            run_id: None,
            body: None,
        });
        count
    ]
}

fn layouts() -> impl Iterator<Item = (bool, Cipher)> {
    Cipher::ALL
        .into_iter()
        .flat_map(|cipher| [(false, cipher), (true, cipher)])
}

fn notice() -> Value {
    json!({"notice": true})
}

fn malformed() -> Value {
    json!({"notice": "yes"})
}

async fn answer(saved: &mut Saved) {
    let mut step = step_start(1);
    step.mid = Some("answer".into());
    let Record::ToolReply(mut result) = reply("answer-call") else {
        unreachable!()
    };
    result.batch_id = Some("answer-batch".into());
    let step_start_seq = saved
        .append(&[
            Record::StepStart(step),
            assistant(1, vec![call("answer-call", "say")], false),
            Record::EntryFacts(facts(2, "answer", Some(RUN), true).into()),
            Record::BatchStart(BatchStart {
                run_id: RUN.into(),
                batch_id: "answer-batch".into(),
                step_id: 1,
                planned: vec![ToolCallId("answer-call".into())],
                mid: Some("results".into()),
                shown_tags: Vec::new(),
            }),
            Record::ToolIntent(ToolIntent {
                run_id: RUN.into(),
                batch_id: "answer-batch".into(),
                tool_call_id: ToolCallId("answer-call".into()),
                tool_name: None,
                module_id: None,
                args_digest: Digest([1; 32]),
                args: None,
                call_key: Some("durable-answer-key".into()),
                approval_digest: None,
                dispatched_at_ms: Some(TIME),
                schema_pin: None,
                hooks: None,
                key_derived: None,
                tool_route: None,
                wake_at_ms: None,
            }),
            Record::ToolReply(result),
            Record::ToolOutcome(ToolOutcome {
                run_id: RUN.into(),
                batch_id: "answer-batch".into(),
                tool_call_id: ToolCallId("answer-call".into()),
                outcome: CallOutcome::Completed,
                result_digest: Digest([2; 32]),
                is_error: false,
                reason: None,
                finished_at_ms: Some(TIME),
                detail: None,
                hooks: None,
                call_key: None,
                yielded_by: None,
                unsent_intent_key: None,
                display_fact: None,
                activity_watermark_ms: None,
            }),
            Record::EntryFacts(facts(3, "results", Some(RUN), true).into()),
            Record::BatchEnd(BatchEnd {
                run_id: RUN.into(),
                batch_id: "answer-batch".into(),
            }),
        ])
        .await;
    saved.answered = Some(Candidate {
        mid: "answer".into(),
        ordinal: 2,
        step_id: 1,
        step_start_seq,
        attempt_seq: None,
        generated_under: None,
    });
}

fn send(id: &str, module: &str, marks: Option<Value>) -> Record {
    queued(id, json!({"sent_by": principal(module)}), marks)
}

fn deliver(receipt: u64, placement: Placement, id: &str, mid: Option<&str>) -> [Record; 2] {
    let mode = if placement == Placement::DeliveredTurnSystem {
        "turn_system"
    } else {
        "steer"
    };
    [
        delivery(id, mode, mid),
        linked_input(placement, Some(receipt), Some(id)),
    ]
}

#[tokio::test]
async fn saved_sender_matches_the_end_plan_exactly_or_one_hop_either_way() {
    for (contract, cipher) in layouts() {
        let mut saved = Saved::new(cipher).await;
        let seq = saved
            .append(&opening_row(
                contract,
                Some(principal(SECOND)),
                None,
                Some(SECOND),
                None,
            ))
            .await
            + 1;

        let exact = people(&[SECOND]);
        let renamed = people(&["prefrontal-core"]);
        let predecessor = plan(json!([
            {"module": PERSON, "person": true},
            {"module": SECOND, "person": false, "succeeds": PERSON},
        ]));
        let successor = plan(json!([
            {"module": PERSON, "person": true, "succeeds": "prefrontal-core"},
        ]));
        let two_hops = plan(json!([
            {"module": PERSON, "person": true},
            {"module": "middle", "succeeds": PERSON},
            {"module": SECOND, "succeeds": "middle"},
        ]));
        let removed = plan(json!([
            {"module": NONPERSON, "person": true},
            {"module": SECOND, "succeeds": PERSON},
        ]));
        let yes = [person(seq, "z-opening", 1, SECOND)];
        let no = [(seq, Ok(None))];
        saved
            .check(&[
                (&exact, &yes),
                (&renamed, &yes),
                (&predecessor, &yes),
                (&successor, &yes),
                (&two_hops, &no),
                (&removed, &no),
            ])
            .await;
    }
}

#[tokio::test]
async fn no_module_sender_never_replaces_a_person() {
    for contract in [false, true] {
        no_module_sender_never_replaces_a_person_on_layout(contract).await;
    }
}

async fn no_module_sender_never_replaces_a_person_on_layout(contract: bool) {
    let plan = people(&[PERSON]);
    for by in [
        None,
        Some(json!({"kind": "direct"})),
        Some(json!({"kind": "unverified"})),
    ] {
        let mut saved = Saved::new(Cipher::None).await;
        let seq = saved
            .append(&opening_row(false, by.clone(), None, None, None))
            .await
            + 1;
        saved.check(&[(&plan, &[(seq, Ok(None))])]).await;

        let mut saved = Saved::new(Cipher::None).await;
        let first = base(&mut saved, contract).await;
        answer(&mut saved).await;
        let receipt = saved.writer.next_seq();
        saved
            .append(&[
                steer(by, None),
                linked_input(Placement::Steer, Some(receipt), None),
                entry_facts(4, "a-direct", Some(RUN), None, None),
            ])
            .await;
        saved
            .check(&[(
                &plan,
                &[
                    person(first, "z-opening", 1, PERSON),
                    (receipt + 1, Ok(None)),
                ],
            )])
            .await;
    }
}

#[tokio::test]
async fn steer_marks_decide_before_identity_and_plan_membership() {
    for contract in [false, true] {
        steer_marks_decide_before_identity_and_plan_membership_on_layout(contract).await;
    }
}

async fn steer_marks_decide_before_identity_and_plan_membership_on_layout(contract: bool) {
    let plan = people(&[PERSON]);
    let damaged = || Some(json!({"kind": "damaged"}));
    for (by, sender, marks, copy, expected) in [
        (damaged(), None, None, None, Err(Reason::Identity)),
        (None, Some(PERSON), None, None, Err(Reason::Identity)),
        (
            None,
            None,
            Some(malformed()),
            Some(malformed()),
            Err(Reason::Marks),
        ),
        (
            Some(principal(NONPERSON)),
            Some(NONPERSON),
            Some(malformed()),
            Some(malformed()),
            Err(Reason::Marks),
        ),
        (
            damaged(),
            Some(PERSON),
            Some(notice()),
            Some(notice()),
            Ok(None),
        ),
        (
            Some(principal(PERSON)),
            Some(PERSON),
            Some(notice()),
            None,
            Err(Reason::Marks),
        ),
        (
            Some(principal(PERSON)),
            Some(PERSON),
            None,
            Some(json!({"notice": false})),
            Err(Reason::Marks),
        ),
        (
            Some(principal(PERSON)),
            Some(PERSON),
            Some(json!({"notice": false})),
            Some(json!({})),
            Err(Reason::Marks),
        ),
        (
            Some(principal(PERSON)),
            Some(PERSON),
            Some(json!({"speaks_for": {"agent_id": "agent"}})),
            Some(json!({"speaks_for": {"agent_id": "agent"}})),
            Ok(None),
        ),
        (
            Some(principal(PERSON)),
            Some(PERSON),
            Some(json!({"speaks_for": {"agent_id": "agent", "name": "Ada"}})),
            Some(json!({"speaks_for": {"agent_id": "agent", "name": "Ada"}})),
            Ok(None),
        ),
    ] {
        let mut saved = Saved::new(Cipher::None).await;
        let first = base(&mut saved, contract).await;
        answer(&mut saved).await;
        let receipt = saved.writer.next_seq();
        saved
            .append(&[
                steer(by, marks),
                linked_input(Placement::Steer, Some(receipt), None),
                entry_facts(4, "a-steer", Some(RUN), sender, copy),
            ])
            .await;
        saved
            .check(&[(
                &plan,
                &[
                    person(first, "z-opening", 1, PERSON),
                    (receipt + 1, expected),
                ],
            )])
            .await;
    }
}

#[tokio::test]
async fn opening_needs_equal_marks_but_a_template_alone_excludes_nothing() {
    for contract in [false, true] {
        opening_needs_equal_marks_but_a_template_alone_excludes_nothing_on_layout(contract).await;
    }
}

async fn opening_needs_equal_marks_but_a_template_alone_excludes_nothing_on_layout(contract: bool) {
    let plan = people(&[PERSON]);
    for (copy, expected) in [(None, Err(Reason::Marks)), (Some(notice()), Ok(None))] {
        let mut saved = Saved::new(Cipher::None).await;
        let seq = saved
            .append(&opening_row(
                contract,
                Some(principal(PERSON)),
                Some(notice()),
                Some(PERSON),
                copy,
            ))
            .await
            + 1;
        saved.check(&[(&plan, &[(seq, expected)])]).await;
    }

    let mut saved = Saved::new(Cipher::None).await;
    let mut records = opening_row(true, Some(principal(PERSON)), None, Some(PERSON), None);
    let Record::EntryFacts(facts) = &mut records[2] else {
        unreachable!()
    };
    Arc::make_mut(facts).notice = Some(
        Notice {
            sender: PERSON.into(),
            template: Some("person-template".into()),
            answer_check: None,
        }
        .into(),
    );
    let seq = saved.append(&records).await + 1;
    saved
        .check(&[(&plan, &[person(seq, "z-opening", 1, PERSON)])])
        .await;
}

#[tokio::test]
async fn a_delivered_sender_and_marks_need_their_own_receipt_copies() {
    for contract in [false, true] {
        a_delivered_sender_and_marks_need_their_own_receipt_copies_on_layout(contract).await;
    }
}

async fn a_delivered_sender_and_marks_need_their_own_receipt_copies_on_layout(contract: bool) {
    let plan = people(&[PERSON]);
    for (receipt, marks, expected) in [
        (json!({}), None, Err(Reason::Identity)),
        (
            json!({"sent_by": principal(PERSON)}),
            Some(notice()),
            Err(Reason::Marks),
        ),
    ] {
        let mut saved = Saved::new(Cipher::None).await;
        let first = base(&mut saved, contract).await;
        answer(&mut saved).await;
        saved.append(&[queued(SEND, receipt, marks)]).await;
        let seq = saved.writer.next_seq();
        saved
            .append(&deliver(
                seq,
                Placement::Delivered,
                SEND,
                Some("a-delivered"),
            ))
            .await;
        saved
            .append(&[entry_facts(4, "a-delivered", Some(RUN), Some(PERSON), None)])
            .await;
        saved
            .check(&[(
                &plan,
                &[person(first, "z-opening", 1, PERSON), (seq + 1, expected)],
            )])
            .await;
    }
}

#[tokio::test]
async fn delivery_requires_one_live_occurrence_at_acceptance_even_with_id_reuse() {
    for contract in [false, true] {
        delivery_requires_one_live_occurrence_at_acceptance_even_with_id_reuse_on_layout(contract)
            .await;
    }
}

async fn delivery_requires_one_live_occurrence_at_acceptance_even_with_id_reuse_on_layout(
    contract: bool,
) {
    let plan = people(&[PERSON, SECOND]);
    for (live, stamped) in [(0, true), (1, true), (2, true), (0, false)] {
        let mut saved = Saved::new(Cipher::None).await;
        saved
            .append(&[
                start(PREVIOUS, false),
                send(SEND, NONPERSON, Some(notice())),
                Record::Retraction(Retraction {
                    submission_id: SEND.into(),
                    failure: None,
                    ended: None,
                }),
                end(PREVIOUS),
            ])
            .await;
        let first = base(&mut saved, contract).await;
        answer(&mut saved).await;
        if live > 0 {
            saved.append(&[send(SEND, SECOND, None)]).await;
        }
        if live > 1 {
            saved.append(&[send(SEND, NONPERSON, Some(notice()))]).await;
        }
        let receipt = saved.writer.next_seq();
        saved
            .append(&deliver(
                receipt,
                Placement::Delivered,
                SEND,
                Some("a-delivered"),
            ))
            .await;
        if stamped {
            saved
                .append(&[entry_facts(4, "a-delivered", Some(RUN), Some(SECOND), None)])
                .await;
        }
        saved.append(&[send(SEND, NONPERSON, Some(notice()))]).await;
        let row = if !stamped {
            (receipt + 1, Err(Reason::PlacementFacts))
        } else if live == 1 {
            person(receipt + 1, "a-delivered", 4, SECOND)
        } else {
            (receipt + 1, Err(Reason::QueueOccurrence))
        };
        // The store cannot seal past a placement that still owes its EntryFacts.
        saved
            .check_with_cut(
                &[(&plan, &[person(first, "z-opening", 1, PERSON), row])],
                (!stamped).then_some(receipt + 1),
            )
            .await;
    }
}

#[tokio::test]
async fn a_queued_opening_attests_every_user_row_to_the_same_sender_and_marks() {
    let plan = people(&[SECOND]);
    let other = people(&[PERSON]);
    for (contract, cipher) in layouts() {
        for marked in [false, true] {
            let mut saved = Saved::new(cipher).await;
            let marks = marked.then(notice);
            saved
                .append(&[
                    start(PREVIOUS, false),
                    queued(SEND, json!({"principal": principal(SECOND)}), marks.clone()),
                    end(PREVIOUS),
                ])
                .await;
            let mut start = opening(RUN, contract);
            start.submission_id = Some(SEND.into());
            start.principal = Some(principal(PERSON));
            start.run_choices = Some(json!({"record": {"sent_by": principal(PERSON)}}));
            let first = saved
                .append(&[
                    Record::RunStart(start),
                    linked_input(Placement::RunInput, None, None),
                    linked_input(Placement::RunInput, None, None),
                    entry_facts(1, "z-first", Some(RUN), Some(SECOND), marks.clone()),
                    entry_facts(2, "a-newest", Some(RUN), Some(SECOND), marks),
                    Record::StepStart(step_start(1)),
                ])
                .await
                + 1;
            let no = [(first, Ok(None)), (first + 1, Ok(None))];
            let yes = [
                person(first, "z-first", 1, SECOND),
                person(first + 1, "a-newest", 2, SECOND),
            ];
            saved
                .check(&[(&plan, if marked { &no } else { &yes }), (&other, &no)])
                .await;
        }
    }
}

#[tokio::test]
async fn newest_eligible_steer_and_deliveries_win_by_placement_across_pages() {
    let both = people(&[PERSON, SECOND]);
    let previous = people(&[PERSON]);
    for (contract, cipher) in layouts() {
        for placement in [
            Placement::Steer,
            Placement::Delivered,
            Placement::DeliveredTurnSystem,
        ] {
            let mut saved = Saved::new(cipher).await;
            let first = base(&mut saved, contract).await;
            saved.append(&padding(123)).await;
            let mut expected = vec![person(first, "z-opening", 1, PERSON)];
            for (mid, ordinal, sender, marks) in [
                ("z-older", 2, PERSON, None),
                ("a-newest", 3, SECOND, None),
                ("0-notice", 4, PERSON, Some(notice())),
            ] {
                if placement != Placement::Steer || ordinal == 2 {
                    // The Steer path uses one more padding slot instead of a QueuedSend.
                    let preceding = if placement == Placement::Steer {
                        padding(1).pop().unwrap()
                    } else {
                        send(SEND, sender, marks.clone())
                    };
                    saved.append(&[preceding]).await;
                }
                let receipt = saved.writer.next_seq();
                if ordinal == 2 {
                    assert_eq!(receipt, first + 126);
                }
                let mut records = if placement == Placement::Steer {
                    vec![
                        steer(Some(principal(sender)), marks.clone()),
                        linked_input(placement, Some(receipt), None),
                    ]
                } else {
                    deliver(receipt, placement, SEND, Some(mid)).to_vec()
                };
                records.push(entry_facts(ordinal, mid, Some(RUN), Some(sender), marks));
                saved.append(&records).await;
                expected.push(if ordinal == 4 {
                    (receipt + 1, Ok(None))
                } else {
                    person(receipt + 1, mid, ordinal, sender)
                });
            }
            saved.append(&[Record::StepStart(step_start(1))]).await;

            let without_second = [
                person(first, "z-opening", 1, PERSON),
                person(first + 127, "z-older", 2, PERSON),
                (expected[2].0, Ok(None)),
                (expected[3].0, Ok(None)),
            ];
            saved
                .check(&[(&both, &expected), (&previous, &without_second)])
                .await;
        }
    }
}

#[tokio::test]
async fn a_plain_send_promoted_into_this_run_needs_no_delivery_order() {
    for contract in [false, true] {
        a_plain_send_promoted_into_this_run_needs_no_delivery_order_on_layout(contract).await;
    }
}

async fn a_plain_send_promoted_into_this_run_needs_no_delivery_order_on_layout(contract: bool) {
    let mut saved = Saved::new(Cipher::None).await;
    let first = base(&mut saved, contract).await;
    let marks = Some(json!({"notice": false}));
    let Record::QueuedSend(mut pending) =
        queued(SEND, json!({"principal": principal(SECOND)}), marks.clone())
    else {
        unreachable!()
    };
    pending.send_id = Some("plain-send".into());
    saved
        .append(&[
            Record::QueuedSend(pending),
            Record::SendPromoted(SendPromoted {
                request_id: "promote-plain".into(),
                caller: format!("reserved:{SECOND}"),
                send_id: "plain-send".into(),
                submission_id: Some(SEND.into()),
                outcome: PromoteOutcome::Promoted,
                reason: None,
                run_id: Some(RUN.into()),
                at_ms: TIME,
            }),
        ])
        .await;
    let pending = &saved.writer.operations.queue[0];
    assert!(pending.was_promoted() && pending.joins_run(RUN));
    let receipt = saved.writer.next_seq();
    saved
        .append(&deliver(
            receipt,
            Placement::Delivered,
            SEND,
            Some("a-promoted"),
        ))
        .await;
    saved
        .append(&[entry_facts(2, "a-promoted", Some(RUN), Some(SECOND), marks)])
        .await;
    saved
        .check(&[(
            &people(&[PERSON, SECOND]),
            &[
                person(first, "z-opening", 1, PERSON),
                person(receipt + 1, "a-promoted", 2, SECOND),
            ],
        )])
        .await;
}

#[tokio::test]
async fn the_earliest_surviving_doubt_wins_independently_of_page_boundaries() {
    for contract in [false, true] {
        the_earliest_surviving_doubt_wins_independently_of_page_boundaries_on_layout(contract)
            .await;
    }
}

async fn the_earliest_surviving_doubt_wins_independently_of_page_boundaries_on_layout(
    contract: bool,
) {
    let plan = people(&[PERSON, SECOND]);
    for (cross_page, recover) in [(false, false), (true, false), (true, true)] {
        let mut saved = Saved::new(Cipher::None).await;
        let first = base(&mut saved, contract).await;
        answer(&mut saved).await;
        if cross_page {
            saved
                .append(&padding((first + 126 - saved.writer.next_seq()) as usize))
                .await;
        }
        let steer_seq = saved.writer.next_seq();
        saved
            .append(&[
                steer(Some(principal(PERSON)), Some(malformed())),
                linked_input(Placement::Steer, Some(steer_seq), None),
                entry_facts(4, "bad-marks", Some(RUN), Some(PERSON), Some(malformed())),
            ])
            .await;
        let delivery_seq = saved.writer.next_seq();
        saved
            .append(&deliver(delivery_seq, Placement::Delivered, SEND, None))
            .await;
        saved
            .append(&[entry_facts(5, "missing-send", Some(RUN), None, None)])
            .await;
        let mut expected = vec![
            person(first, "z-opening", 1, PERSON),
            (steer_seq + 1, Err(Reason::Marks)),
            (delivery_seq + 1, Err(Reason::QueueOccurrence)),
        ];
        if recover {
            let receipt = saved.writer.next_seq();
            saved
                .append(&[
                    steer(Some(principal(SECOND)), None),
                    linked_input(Placement::Steer, Some(receipt), None),
                    entry_facts(6, "a-recovery", Some(RUN), Some(SECOND), None),
                ])
                .await;
            expected.push(person(receipt + 1, "a-recovery", 6, SECOND));
        }
        saved.check(&[(&plan, &expected)]).await;
    }
}
