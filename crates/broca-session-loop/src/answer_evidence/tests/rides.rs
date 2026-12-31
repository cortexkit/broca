use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use broca_session_store::backend::LocalBackend;
use broca_session_store::codec::Digest;
use broca_session_store::record::{
    BatchEnd, BatchStart, CallOutcome, DeliveryOrdered, Event, ResultAppend, Retraction,
    RideEnvelope, RideForm, ToolIntent, ToolOutcome,
};
use broca_session_store::session::{Carry, Cold};
use cortexkit_role_llm_runner::delivery_order::PlanSender;

use super::super::{
    interval as reader,
    placements::QueueOccurrences,
    replies::{Candidate, Replies},
    rides::{RideDecision, RideSource, Rides},
    Reason,
};
use super::*;

const TOOL: &str = "module.answer";
const OTHER: &str = "module.carrier";
const ID: &str = "carrying-call";
const SEND: &str = "submission";
const KEY: &str = "writer:carrier";
const OWNER: &str = "owner";
const GATEWAY: &str = "gateway";
const OUTSIDER: &str = "outsider";

#[tokio::test]
async fn keeping_the_carrier_counts_only_if_the_newest_delivery_is_selected() {
    use super::{decision, visibility};
    use crate::answer_check::{Decision, Reason as End};
    use cortexkit_role_compaction::view::{Edit, EditOp, View};

    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for selected in [0, 1] {
            let mut saved = Saved::new(cipher, true, false, &[]).await;
            saved.carry().await;
            for send in ["earlier", "newer"] {
                saved
                    .append(&ordered(send, Some(principal(PERSON)), None, None, None))
                    .await;
                let Record::ResultAppend(mut ride) = envelope(ID, KEY, PERSON, send, None) else {
                    unreachable!()
                };
                ride.notice = Some(broca_session_store::record::Notice {
                    sender: PERSON.into(),
                    template: None,
                    answer_check: None,
                });
                saved
                    .append(&[
                        Record::ResultAppend(ride),
                        delivered(
                            send,
                            ID,
                            Some(DeliveredMessage {
                                mid: Some("results".into()),
                                call_key: None,
                            }),
                        ),
                    ])
                    .await;
            }
            let cut = visibility::guard(&mut saved.writer).await;
            let stored = saved.writer.entries(3, 1).await.unwrap().pop().unwrap();
            let carrier = crate::entries::project(&stored).unwrap();
            let view = View::seal(
                1,
                vec![Edit::new(
                    1,
                    EditOp::Replace {
                        mid: "answer".into(),
                        part: "0".into(),
                        field: "delivered".into(),
                        value: json!([selected]),
                        expect: carrier.parts[0].digest.clone(),
                    },
                )],
            );
            let records = [
                visibility::view_record(None, &view),
                visibility::applied(&view, 2),
            ];
            saved.append(&records).await;
            visibility::answer(&mut saved.writer, 2, Some(visibility::reference(&view))).await;
            let expected = if selected == 1 {
                Decision::End(End::Answered)
            } else {
                decision::remind()
            };
            assert_eq!(decision::decision(&saved.writer).await, expected);

            let carry = Carry {
                records: &records,
                ..Carry::default()
            };
            let sealed = saved
                .writer
                .seal_carrying(Some(cut), &carry, 50)
                .await
                .unwrap();
            assert!(sealed.ledger_records > 0 && sealed.transcript_records > 0);
            let view = saved.fixture.view(LocalBackend::new(&saved.dir)).await;
            assert_eq!(decision::decision(&view).await, expected);
            drop(view);
            assert!(matches!(
                saved.writer.cold(100, 1, &carry).await.unwrap(),
                Cold::Applied { .. }
            ));
            saved.writer.close().await.unwrap();
            let view = saved.fixture.view(LocalBackend::new(&saved.dir)).await;
            assert_eq!(decision::decision(&view).await, expected);
        }
    }
}

struct Saved {
    writer: Session<LocalBackend>,
    fixture: Fixture,
    dir: PathBuf,
    cut: u64,
    opening_seq: u64,
    answered: Option<Candidate>,
}

impl Saved {
    async fn new(cipher: Cipher, contract: bool, person: bool, previous: &[Record]) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let fixture = Fixture::new(cipher);
        let dir = broca_test_support::scratch_root().join(format!(
            "ride-evidence-{}",
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let writer = fixture
            .create_with_appends(LocalBackend::new(&dir), !contract)
            .await;
        let mut saved = Self {
            writer,
            fixture,
            dir,
            cut: 0,
            opening_seq: 0,
            answered: None,
        };
        if !previous.is_empty() {
            saved.append(&[start(PREVIOUS, contract)]).await;
            saved.append(previous).await;
            saved.append(&[end(PREVIOUS)]).await;
        }
        let mut open = opening(RUN, contract);
        let sender = person.then_some(PERSON);
        open.principal = sender.map(principal);
        let start = saved
            .append(&[
                Record::RunStart(open),
                input(RUN, Role::User, Placement::RunInput),
                entry_facts(1, "asking", Some(RUN), sender, None),
                input(RUN, Role::User, Placement::BudgetNudge),
                entry_facts(2, "budget note", Some(RUN), None, None),
            ])
            .await;
        saved.opening_seq = start + 1;
        saved.cut = start + 3;
        saved
    }

    async fn append(&mut self, records: &[Record]) -> u64 {
        self.writer.append(records, true).await.unwrap()
    }

    async fn answer(&mut self) {
        let mut start = step_start(1);
        start.mid = Some("answer".into());
        let step_start_seq = self.append(&[Record::StepStart(start)]).await;
        self.turn(1, vec![call(ID, TOOL)], &[(ID, KEY)], Stamp::Run, true)
            .await;
        self.answered = Some(Candidate {
            mid: "answer".into(),
            ordinal: 3,
            step_id: 1,
            step_start_seq,
            attempt_seq: None,
            generated_under: None,
        });
    }

    async fn turn(
        &mut self,
        step: u64,
        blocks: Vec<ContentBlock>,
        keys: &[(&str, &str)],
        stamp: Stamp,
        results: bool,
    ) -> u64 {
        let batch = format!("batch-{step}");
        let ordinal = self.writer.conversation.placed + 1;
        let seq = self.append(&[assistant(step, blocks, false)]).await;
        let mid = if step == 1 { "answer" } else { "carrier" };
        if !matches!(stamp, Stamp::Missing) {
            self.append(&[Record::EntryFacts(
                facts(ordinal, mid, stamp.run(), true).into(),
            )])
            .await;
        }
        self.append(&[Record::BatchStart(BatchStart {
            run_id: RUN.into(),
            batch_id: batch.clone(),
            step_id: step,
            planned: keys
                .iter()
                .map(|(id, _)| ToolCallId((*id).into()))
                .collect(),
            mid: None,
            shown_tags: Vec::new(),
        })])
        .await;
        let mut seen = Vec::new();
        for &(id, key) in keys {
            self.append(&terminal(&batch, id, key, seen.contains(&id)))
                .await;
            seen.push(id);
        }
        if results {
            let mid = if step == 1 {
                "results"
            } else {
                "second results"
            };
            self.append(&[entry_facts(ordinal + 1, mid, Some(RUN), None, None)])
                .await;
        }
        self.append(&[Record::BatchEnd(BatchEnd {
            run_id: RUN.into(),
            batch_id: batch,
        })])
        .await;
        seq
    }

    async fn carry(&mut self) {
        self.turn(1, vec![call(ID, OTHER)], &[(ID, KEY)], Stamp::Run, true)
            .await;
    }

    async fn ride(
        &mut self,
        send: &str,
        sender: &str,
        marks: Option<Value>,
        mid: Option<&str>,
    ) -> u64 {
        self.append(&ordered(send, Some(principal(sender)), None, None, marks))
            .await;
        self.append(&[
            envelope(ID, KEY, sender, send, None),
            delivered(
                send,
                ID,
                mid.map(|mid| DeliveredMessage {
                    mid: Some(mid.into()),
                    call_key: None,
                }),
            ),
        ])
        .await
            + 1
    }

    async fn across_views(self, plan: &[PlanSender], expected: Expect<'_>) {
        self.across_cases(&[(plan, expected)]).await;
    }

    async fn across_cases(mut self, cases: &[(&[PlanSender], Expect<'_>)]) {
        for (plan, expected) in cases {
            self.check(&self.writer, plan, expected).await;
        }
        let sealed = self.writer.seal(Some(self.cut), 50).await.unwrap();
        assert!(sealed.ledger_records > 0 && sealed.transcript_records > 0);
        let view = self.fixture.view(LocalBackend::new(&self.dir)).await;
        for (plan, expected) in cases {
            self.check(&view, plan, expected).await;
        }
        drop(view);
        let cold = self.writer.cold(100, 1, &Carry::default()).await.unwrap();
        assert!(matches!(cold, Cold::Applied { .. }));
        // Check the cold view without a previous reader or a shared backend instance.
        let view = self.fixture.view(LocalBackend::new(&self.dir)).await;
        for (plan, expected) in cases {
            self.check(&view, plan, expected).await;
        }
        self.writer.close().await.unwrap();
    }

    async fn check<B: SessionBackend>(
        &self,
        session: &Session<B>,
        plan: &[PlanSender],
        expected: &Expect<'_>,
    ) {
        let before = (session.position(), session.next_seq());
        let mut replies = Replies::new(RUN, TOOL);
        let mut rides = Rides::new(
            RUN,
            session.conversation.appends_in_conversation,
            session.conversation.joined_through,
        );
        let ordinals = reader::read(session, RUN, |seq, record, ordinal| {
            rides.visit(seq, record, ordinal);
            replies.visit(seq, record);
        })
        .await
        .unwrap()
        .unwrap();
        let mut queue = QueueOccurrences::default();
        let rows = rides
            .resolve_people(session, &ordinals, &mut queue, &replies, plan)
            .await
            .unwrap();
        assert_eq!(rows, expected.rows);
        let outcome = match (expected.reason, expected.source) {
            (Some(reason), _) => Outcome::Unproven { reason },
            (None, None) => Outcome::NoPerson,
            (None, Some(seq)) if seq == self.opening_seq => {
                proven("asking", 1, self.answered.iter().cloned().collect())
            }
            (None, Some(seq)) => {
                let source = expected
                    .rows
                    .iter()
                    .find_map(|(at, row)| {
                        (*at == seq).then(|| row.as_ref().unwrap().as_ref().unwrap().clone())
                    })
                    .map_or_else(|| entry_source("newer question", 5), Source::Ride);
                Outcome::Proven {
                    source,
                    candidates: vec![],
                }
            }
        };
        assert_query(session, TOOL, plan, outcome).await;
        if let Some(ordinal) = expected.folded {
            let (_, entry) = session.conversation.window_entry(ordinal).unwrap();
            for ride in rows
                .iter()
                .filter_map(|(_, row)| row.as_ref().ok()?.as_ref())
            {
                let delivered = entry
                    .delivered
                    .iter()
                    .filter(|item| item.part == ride.part)
                    .nth(ride.index as usize)
                    .unwrap();
                assert_eq!(delivered.ride.as_ref().unwrap().call_key, ride.call_key);
                // The fixture uses the submission as send id, so this also identifies the slot.
                assert_eq!(
                    delivered.send_id.as_deref(),
                    Some(ride.submission_id.as_str())
                );
            }
        }
        assert_eq!((session.position(), session.next_seq()), before);
    }
}

struct Expect<'a> {
    rows: &'a [RideDecision],
    source: Option<u64>,
    reason: Option<Reason>,
    folded: Option<u64>,
}

fn expect(rows: &[RideDecision], source: Option<u64>, reason: Option<Reason>) -> Expect<'_> {
    Expect {
        rows,
        source,
        reason,
        folded: None,
    }
}

#[tokio::test]
async fn the_newest_proven_placement_wins_across_entries_and_rides() {
    use super::replies::{batch, batch_end, intent, success};

    async fn answer(saved: &mut Saved, step: u64, mid: &str, ordinal: u64) -> Candidate {
        let id = format!("answer-{step}");
        let mut request = step_start(step);
        request.mid = Some(mid.into());
        let [result, outcome] = success(&id, &id);
        let step_start_seq = saved
            .append(&[
                Record::StepStart(request),
                assistant(step, vec![call(&id, TOOL)], false),
                Record::EntryFacts(facts(ordinal, mid, Some(RUN), true).into()),
                batch(step, &id, &[&id]),
                intent(&id, &id, &format!("writer:{id}")),
                result,
                outcome,
                entry_facts(
                    ordinal + 1,
                    &format!("{mid}-results"),
                    Some(RUN),
                    None,
                    None,
                ),
                batch_end(&id),
            ])
            .await;
        Candidate {
            mid: mid.into(),
            ordinal,
            step_id: step,
            step_start_seq,
            attempt_seq: None,
            generated_under: None,
        }
    }

    for contract in [false, true] {
        for (ride_first, answer_after_entry) in [(true, false), (true, true), (false, false)] {
            let mut saved = Saved::new(Cipher::None, contract, false, &[]).await;
            saved.carry().await;
            let mut after_ride = Vec::new();
            if ride_first {
                saved.ride(SEND, PERSON, None, Some("results")).await;
                after_ride.push(answer(&mut saved, 2, "reply-to-ride", 5).await);
            }
            let entry_ordinal = if ride_first { 7 } else { 5 };
            let receipt = saved.append(&[steer(Some(principal(GATEWAY)), None)]).await;
            saved
                .append(&[
                    linked_input(Placement::Steer, Some(receipt), None),
                    entry_facts(
                        entry_ordinal,
                        "steered question",
                        Some(RUN),
                        Some(GATEWAY),
                        None,
                    ),
                ])
                .await;
            if !ride_first {
                saved.ride(SEND, PERSON, None, Some("results")).await;
            }
            let mut after_entry = Vec::new();
            if answer_after_entry {
                let later = answer(&mut saved, 3, "reply-to-steer", 8).await;
                after_ride.push(later.clone());
                after_entry.push(later);
            }
            let ride = Outcome::Proven {
                source: Source::Ride(RideSource {
                    mid: "answer".into(),
                    ordinal: 3,
                    part: 0,
                    index: 0,
                    call_key: KEY.into(),
                    submission_id: SEND.into(),
                }),
                candidates: after_ride,
            };
            let entry = proven("steered question", entry_ordinal, after_entry);
            let newest = if ride_first {
                entry.clone()
            } else {
                ride.clone()
            };
            // Each sender-only plan proves its placement on the same saved history.
            let cases = [
                (people(&[PERSON, GATEWAY]), newest),
                (people(&[PERSON]), ride),
                (people(&[GATEWAY]), entry),
            ];
            let check = async |session: &Session<LocalBackend>| {
                for (plan, expected) in &cases {
                    assert_query(session, TOOL, plan, expected.clone()).await;
                }
            };
            check(&saved.writer).await;
            let sealed = saved.writer.seal(Some(saved.cut), 50).await.unwrap();
            assert!(sealed.ledger_records > 0 && sealed.transcript_records > 0);
            let view = saved.fixture.view(LocalBackend::new(&saved.dir)).await;
            check(&view).await;
            drop(view);
            let cold = saved.writer.cold(100, 1, &Carry::default()).await.unwrap();
            assert!(matches!(cold, Cold::Applied { .. }));
            saved.writer.close().await.unwrap();
            let view = saved.fixture.view(LocalBackend::new(&saved.dir)).await;
            check(&view).await;
        }
    }
}

#[tokio::test]
async fn doubts_from_entries_and_rides_keep_stored_order() {
    for contract in [false, true] {
        for orphan_first in [false, true] {
            let mut saved = Saved::new(Cipher::None, contract, true, &[]).await;
            saved.answer().await;
            let orphan = envelope(ID, KEY, PERSON, SEND, None);
            let first = if orphan_first {
                Some(saved.append(std::slice::from_ref(&orphan)).await)
            } else {
                None
            };
            let marks = json!({"notice": "yes"});
            let receipt = saved
                .append(&[steer(Some(principal(PERSON)), Some(marks.clone()))])
                .await;
            saved
                .append(&[
                    linked_input(Placement::Steer, Some(receipt), None),
                    entry_facts(5, "malformed marks", Some(RUN), Some(PERSON), Some(marks)),
                ])
                .await;
            let orphan_seq = match first {
                Some(seq) => seq,
                None => saved.append(&[orphan]).await,
            };
            let source = saved.opening_seq;
            let reason = if orphan_first {
                Reason::RideJoin
            } else {
                Reason::Marks
            };
            saved
                .across_views(
                    &people(&[PERSON]),
                    expect(
                        &[(orphan_seq, Err(Reason::RideJoin))],
                        Some(source),
                        Some(reason),
                    ),
                )
                .await;
        }
    }
}

#[derive(Clone, Copy)]
enum Stamp {
    Run,
    Missing,
    Other,
    Absent,
}

impl Stamp {
    fn run(self) -> Option<&'static str> {
        match self {
            Self::Run => Some(RUN),
            Self::Other => Some(PREVIOUS),
            _ => None,
        }
    }
}

fn terminal(batch: &str, id: &str, key: &str, runner_answered: bool) -> Vec<Record> {
    let id = ToolCallId(id.into());
    let mut records = Vec::new();
    if !runner_answered {
        records.push(Record::ToolIntent(ToolIntent {
            run_id: RUN.into(),
            batch_id: batch.into(),
            tool_call_id: id.clone(),
            call_key: Some(key.into()),
            tool_name: None,
            module_id: None,
            args_digest: Digest([1; 32]),
            args: None,
            approval_digest: None,
            dispatched_at_ms: Some(TIME),
            schema_pin: None,
            hooks: None,
            key_derived: None,
            tool_route: None,
            wake_at_ms: None,
        }));
    }
    let Record::ToolReply(mut result) = reply(&id.0) else {
        unreachable!()
    };
    result.batch_id = Some(batch.into());
    records.extend([
        Record::ToolReply(result),
        Record::ToolOutcome(ToolOutcome {
            run_id: RUN.into(),
            batch_id: batch.into(),
            tool_call_id: id,
            outcome: CallOutcome::Completed,
            result_digest: Digest([2; 32]),
            is_error: false,
            reason: None,
            finished_at_ms: Some(TIME),
            detail: None,
            hooks: None,
            call_key: runner_answered.then(|| key.into()),
            yielded_by: None,
            unsent_intent_key: None,
            display_fact: None,
            activity_watermark_ms: None,
        }),
    ]);
    records
}

fn people(modules: &[&str]) -> Vec<PlanSender> {
    serde_json::from_value(Value::Array(
        modules
            .iter()
            .map(|module| json!({"module": module, "person": true}))
            .collect(),
    ))
    .unwrap()
}

fn ordered(
    id: &str,
    by: Option<Value>,
    order_by: Option<Value>,
    owner: Option<Value>,
    marks: Option<Value>,
) -> [Record; 2] {
    let mut receipt = serde_json::Map::new();
    receipt.extend(by.map(|by| ("sent_by".into(), by)));
    receipt.extend(owner.map(|owner| ("principal".into(), owner)));
    [
        Record::DeliveryOrdered(DeliveryOrdered {
            submission_id: id.into(),
            order: json!({"modes": ["tool_result"]}),
            sent_by: order_by,
        }),
        queued(id, Value::Object(receipt), marks),
    ]
}

fn delivered(send: &str, id: &str, message: Option<DeliveredMessage>) -> Record {
    let Record::Delivery(mut delivery) = delivery(send, "tool_result", None) else {
        unreachable!()
    };
    delivery.tool_call_id = Some(ToolCallId(id.into()));
    delivery.appended_text = Some("same words".into());
    delivery.message = message;
    Record::Delivery(delivery)
}

fn envelope(id: &str, key: &str, sender: &str, send: &str, speaks_for: Option<Value>) -> Record {
    Record::ResultAppend(ResultAppend {
        run_id: RUN.into(),
        tool_call_id: ToolCallId(id.into()),
        text: "same words".into(),
        notice: None,
        written_at_ms: Some(TIME),
        send_id: Some(send.into()),
        ride: Some(RideEnvelope {
            call_key: key.into(),
            sender: sender.into(),
            form: RideForm::Append,
            forms: vec!["tool_result".into()],
            named_speaker: None,
            speaks_for,
        }),
    })
}

fn bare_append(id: &str) -> Record {
    let Record::ResultAppend(mut append) = envelope(id, KEY, PERSON, SEND, None) else {
        unreachable!()
    };
    append.ride = None;
    append.send_id = None;
    Record::ResultAppend(append)
}

fn source(seq: u64, step: u64, part: u32, index: u64, key: &str, send: &str) -> RideDecision {
    (
        seq,
        Ok(Some(RideSource {
            mid: if step == 1 { "answer" } else { "carrier" }.into(),
            ordinal: 2 * step + 1,
            part,
            index,
            call_key: key.into(),
            submission_id: send.into(),
        })),
    )
}

#[tokio::test]
async fn ride_uses_the_occurrence_live_at_delivery_across_runs_and_pages() {
    for (cipher, contract) in [(Cipher::None, false), (Cipher::XChaCha20Poly1305, true)] {
        let earlier = ordered(
            SEND,
            Some(principal(PERSON)),
            None,
            None,
            Some(json!({"notice": true})),
        );
        let live = ordered(SEND, Some(principal(PERSON)), None, None, None);
        let previous = [
            earlier.into_iter().collect::<Vec<_>>(),
            vec![Record::Retraction(Retraction {
                submission_id: SEND.into(),
                failure: None,
                ended: None,
            })],
            live.into_iter().collect(),
        ]
        .concat();
        let mut saved = Saved::new(cipher, contract, false, &previous).await;
        saved.carry().await;
        let pad = Record::Event(Event {
            name: "page padding".into(),
            run_id: None,
            body: None,
        });
        let target = saved.opening_seq + 126;
        let padding = (target - saved.writer.next_seq()) as usize;
        saved.append(&vec![pad.clone(); padding]).await;
        let seq = saved
            .append(&[
                envelope(ID, KEY, PERSON, SEND, None),
                pad,
                delivered(SEND, ID, None),
            ])
            .await
            + 2;
        assert_eq!(seq, target + 2);
        saved
            .append(&ordered(
                SEND,
                Some(principal(PERSON)),
                None,
                None,
                Some(json!({"notice": true})),
            ))
            .await;
        saved
            .across_views(
                &people(&[PERSON]),
                expect(&[source(seq, 1, 0, 0, KEY, SEND)], Some(seq), None),
            )
            .await;
    }
}

#[tokio::test]
async fn ambiguous_incomplete_and_missing_queue_evidence_precede_sender_exclusion() {
    for contract in [false, true] {
        ambiguous_incomplete_and_missing_queue_evidence_precede_sender_exclusion_on_layout(
            contract,
        )
        .await;
    }
}

async fn ambiguous_incomplete_and_missing_queue_evidence_precede_sender_exclusion_on_layout(
    contract: bool,
) {
    for case in 0..3 {
        let mut saved = Saved::new(Cipher::None, contract, true, &[]).await;
        saved.answer().await;
        let admission = ordered(SEND, Some(principal(OUTSIDER)), None, None, None);
        if case == 0 {
            saved.append(&admission).await;
            saved
                .append(&ordered(
                    SEND,
                    Some(principal(OUTSIDER)),
                    None,
                    None,
                    Some(json!({"notice": true})),
                ))
                .await;
        } else if case == 1 {
            saved.append(&admission[1..]).await;
        }
        let seq = saved
            .append(&[
                envelope(ID, KEY, OUTSIDER, SEND, None),
                delivered(SEND, ID, None),
            ])
            .await
            + 1;
        let prior = saved.opening_seq;
        saved
            .across_views(
                &people(&[PERSON]),
                expect(
                    &[(seq, Err(Reason::QueueOccurrence))],
                    Some(prior),
                    Some(Reason::QueueOccurrence),
                ),
            )
            .await;
    }
}

#[tokio::test]
async fn sender_precedence_and_valid_fallback_use_only_the_deciding_principal() {
    for contract in [false, true] {
        sender_precedence_and_valid_fallback_use_only_the_deciding_principal_on_layout(contract)
            .await;
    }
}

async fn sender_precedence_and_valid_fallback_use_only_the_deciding_principal_on_layout(
    contract: bool,
) {
    let mut saved = Saved::new(Cipher::None, contract, false, &[]).await;
    saved.carry().await;
    saved
        .append(&ordered(
            SEND,
            None,
            Some(principal(GATEWAY)),
            Some(principal(OWNER)),
            None,
        ))
        .await;
    let seq = saved
        .append(&[
            envelope(ID, KEY, GATEWAY, SEND, None),
            delivered(SEND, ID, None),
        ])
        .await
        + 1;
    saved
        .across_cases(&[
            (&people(&[OWNER]), expect(&[(seq, Ok(None))], None, None)),
            (
                &people(&[GATEWAY]),
                expect(&[source(seq, 1, 0, 0, KEY, SEND)], Some(seq), None),
            ),
        ])
        .await;

    for prior in [false, true] {
        let mut saved = Saved::new(Cipher::None, contract, prior, &[]).await;
        if prior {
            saved.answer().await;
        } else {
            saved.carry().await;
        }
        saved
            .append(&ordered(
                SEND,
                Some(json!({"kind": "direct"})),
                Some(principal(PERSON)),
                None,
                None,
            ))
            .await;
        let seq = saved
            .append(&[
                envelope(ID, KEY, "broca", SEND, None),
                delivered(SEND, ID, None),
            ])
            .await
            + 1;
        let prior = prior.then_some(saved.opening_seq);
        saved
            .across_views(&people(&[PERSON]), expect(&[(seq, Ok(None))], prior, None))
            .await;
    }

    let mut saved = Saved::new(Cipher::None, contract, false, &[]).await;
    saved.carry().await;
    saved
        .append(&ordered(
            SEND,
            Some(json!(17)),
            Some(principal(PERSON)),
            None,
            None,
        ))
        .await;
    let seq = saved
        .append(&[
            envelope(ID, KEY, PERSON, SEND, None),
            delivered(SEND, ID, None),
        ])
        .await
        + 1;
    saved
        .across_views(
            &people(&[PERSON]),
            expect(
                &[(seq, Err(Reason::Identity))],
                None,
                Some(Reason::Identity),
            ),
        )
        .await;
}

#[tokio::test]
async fn one_envelope_cannot_serve_two_deliveries() {
    for contract in [false, true] {
        one_envelope_cannot_serve_two_deliveries_on_layout(contract).await;
    }
}

async fn one_envelope_cannot_serve_two_deliveries_on_layout(contract: bool) {
    for same in [false, true] {
        let mut saved = Saved::new(Cipher::None, contract, false, &[]).await;
        saved.carry().await;
        saved
            .append(&ordered(SEND, Some(principal(PERSON)), None, None, None))
            .await;
        saved
            .append(&ordered(
                "second",
                Some(principal(PERSON)),
                None,
                None,
                None,
            ))
            .await;
        let second = if same { SEND } else { "second" };
        let seq = saved
            .append(&[
                envelope(ID, KEY, PERSON, SEND, None),
                delivered(SEND, ID, None),
                delivered(second, ID, None),
            ])
            .await
            + 1;
        let reason = if same {
            Reason::QueueOccurrence
        } else {
            Reason::RideJoin
        };
        saved
            .across_views(
                &people(&[PERSON]),
                expect(
                    &[source(seq, 1, 0, 0, KEY, SEND), (seq + 1, Err(reason))],
                    Some(seq),
                    Some(reason),
                ),
            )
            .await;
    }
}

#[tokio::test]
async fn reused_id_binds_the_newest_closed_carrier_before_checking_the_key() {
    for contract in [false, true] {
        reused_id_binds_the_newest_closed_carrier_before_checking_the_key_on_layout(contract).await;
    }
}

async fn reused_id_binds_the_newest_closed_carrier_before_checking_the_key_on_layout(
    contract: bool,
) {
    for (key, reason) in [(KEY, Some(Reason::RideJoin)), ("writer:new", None)] {
        let mut saved = Saved::new(Cipher::None, contract, false, &[]).await;
        saved.carry().await;
        saved
            .turn(
                2,
                vec![call(ID, OTHER)],
                &[(ID, "writer:new")],
                Stamp::Run,
                true,
            )
            .await;
        saved
            .append(&[assistant(3, vec![text("final"), call(ID, OTHER)], true)])
            .await;
        saved
            .append(&ordered(SEND, Some(principal(PERSON)), None, None, None))
            .await;
        let seq = saved
            .append(&[
                envelope(ID, key, PERSON, SEND, None),
                delivered(SEND, ID, None),
            ])
            .await
            + 1;
        let row = reason.map_or_else(
            || source(seq, 2, 0, 0, key, SEND),
            |reason| (seq, Err(reason)),
        );
        saved
            .across_views(
                &people(&[PERSON]),
                expect(&[row], reason.is_none().then_some(seq), reason),
            )
            .await;
    }
}

#[tokio::test]
async fn optional_delivery_links_and_first_facts_are_distinct() {
    let rows = [
        (Stamp::Run, true, None, Some(KEY), None),
        (Stamp::Run, true, Some("results"), Some(KEY), None),
        (
            Stamp::Run,
            true,
            None,
            Some("writer:wrong"),
            Some(Reason::RideJoin),
        ),
        (
            Stamp::Run,
            false,
            Some("results"),
            None,
            Some(Reason::PlacementFacts),
        ),
        (
            Stamp::Missing,
            true,
            None,
            None,
            Some(Reason::PlacementFacts),
        ),
        (Stamp::Other, true, None, None, Some(Reason::PlacementFacts)),
        (
            Stamp::Absent,
            true,
            None,
            None,
            Some(Reason::PlacementFacts),
        ),
    ];
    for contract in [false, true] {
        for (stamp, results, mid, key, reason) in rows {
            let mut saved = Saved::new(Cipher::None, contract, false, &[]).await;
            saved
                .turn(1, vec![call(ID, OTHER)], &[(ID, KEY)], stamp, results)
                .await;
            if matches!(stamp, Stamp::Other | Stamp::Absent) {
                saved
                    .append(&[Record::EntryFacts(
                        facts(3, "answer", Some(RUN), true).into(),
                    )])
                    .await;
            }
            saved
                .append(&ordered(SEND, Some(principal(PERSON)), None, None, None))
                .await;
            let message = Some(DeliveredMessage {
                mid: mid.map(Into::into),
                call_key: key.map(Into::into),
            });
            let seq = saved
                .append(&[
                    envelope(ID, KEY, PERSON, SEND, None),
                    delivered(SEND, ID, message),
                ])
                .await
                + 1;
            let row = reason.map_or_else(
                || source(seq, 1, 0, 0, KEY, SEND),
                |reason| (seq, Err(reason)),
            );
            saved
                .across_views(
                    &people(&[PERSON]),
                    expect(&[row], reason.is_none().then_some(seq), reason),
                )
                .await;
        }
    }
}

async fn newer_person(saved: &mut Saved) -> u64 {
    let ordinal = saved.writer.conversation.placed + 1;
    let receipt = saved.append(&[steer(Some(principal(PERSON)), None)]).await;
    saved
        .append(&[
            linked_input(Placement::Steer, Some(receipt), None),
            entry_facts(ordinal, "newer question", Some(RUN), Some(PERSON), None),
        ])
        .await
}

#[tokio::test]
async fn newer_person_supersedes_conflicting_ride_but_only_marks_can_exclude_it_first() {
    for contract in [false, true] {
        newer_person_supersedes_conflicting_ride_but_only_marks_can_exclude_it_first_on_layout(
            contract,
        )
        .await;
    }
}

async fn newer_person_supersedes_conflicting_ride_but_only_marks_can_exclude_it_first_on_layout(
    contract: bool,
) {
    for (mid, sender, notice, supersede) in [
        (Some("wrong"), PERSON, false, false),
        (None, PERSON, false, false),
        (Some("wrong"), PERSON, false, true),
        (Some("wrong"), PERSON, true, false),
        (Some("wrong"), OUTSIDER, false, false),
    ] {
        let mut saved = Saved::new(Cipher::None, contract, true, &[]).await;
        saved.answer().await;
        let seq = saved
            .ride(SEND, sender, notice.then(|| json!({"notice": true})), mid)
            .await;
        let (row, mut newest, mut reason) = if notice {
            ((seq, Ok(None)), saved.opening_seq, None)
        } else if mid.is_none() {
            (source(seq, 1, 0, 0, KEY, SEND), seq, None)
        } else {
            (
                (seq, Err(Reason::RideJoin)),
                saved.opening_seq,
                Some(Reason::RideJoin),
            )
        };
        if supersede {
            newest = newer_person(&mut saved).await;
            reason = None;
        }
        saved
            .across_views(&people(&[PERSON]), expect(&[row], Some(newest), reason))
            .await;
    }
}

#[tokio::test]
async fn orphan_envelope_is_doubt_at_its_own_sequence_but_plain_text_is_not() {
    for contract in [false, true] {
        orphan_envelope_is_doubt_at_its_own_sequence_but_plain_text_is_not_on_layout(contract)
            .await;
    }
}

async fn orphan_envelope_is_doubt_at_its_own_sequence_but_plain_text_is_not_on_layout(
    contract: bool,
) {
    for (with_ride, supersede) in [(true, false), (true, true), (false, false)] {
        let mut saved = Saved::new(Cipher::None, contract, true, &[]).await;
        saved.answer().await;
        let append = if with_ride {
            envelope(ID, KEY, OUTSIDER, SEND, None)
        } else {
            bare_append(ID)
        };
        let seq = saved.append(&[append]).await;
        let newest = if supersede {
            newer_person(&mut saved).await
        } else {
            saved.opening_seq
        };
        let rows = with_ride.then_some((seq, Err(Reason::RideJoin)));
        let reason = (with_ride && !supersede).then_some(Reason::RideJoin);
        saved
            .across_views(
                &people(&[PERSON]),
                expect(rows.as_slice(), Some(newest), reason),
            )
            .await;
    }
}

#[tokio::test]
async fn compare_speaks_for_only_on_the_rides_own_envelope() {
    for contract in [false, true] {
        compare_speaks_for_only_on_the_rides_own_envelope_on_layout(contract).await;
    }
}

async fn compare_speaks_for_only_on_the_rides_own_envelope_on_layout(contract: bool) {
    let agent = json!({"agent_id": "synthetic-agent"});
    for (queued, copy, send_id, reason) in [
        (None, Some(&agent), Some(SEND), Some(Reason::Marks)),
        (Some(&agent), None, Some(SEND), Some(Reason::Marks)),
        (Some(&agent), Some(&agent), Some(SEND), None),
        (Some(&agent), None, None, None),
        (
            None,
            Some(&agent),
            Some("other-send"),
            Some(Reason::RideJoin),
        ),
    ] {
        let mut saved = Saved::new(Cipher::None, contract, true, &[]).await;
        saved.answer().await;
        saved
            .append(&ordered(
                SEND,
                Some(principal(PERSON)),
                None,
                None,
                queued.map(|agent| json!({"speaks_for": agent})),
            ))
            .await;
        if let Some(send_id) = send_id {
            saved
                .append(&[envelope(ID, KEY, PERSON, send_id, copy.cloned())])
                .await;
        }
        let seq = saved.append(&[delivered(SEND, ID, None)]).await;
        let prior = saved.opening_seq;
        saved
            .across_views(
                &people(&[PERSON]),
                expect(&[(seq, reason.map_or(Ok(None), Err))], Some(prior), reason),
            )
            .await;
    }
}

#[tokio::test]
async fn ride_indices_match_folded_parts_and_ignore_text_joined_into_results() {
    const FIRST: &str = "first-call";
    const FIRST_KEY: &str = "writer:first";
    const DUP_KEY: &str = "writer:duplicate";
    for contract in [false, true] {
        let mut saved = Saved::new(Cipher::None, contract, true, &[]).await;
        saved.append(&[Record::StepStart(step_start(1))]).await;
        saved
            .turn(
                1,
                vec![
                    text("thinking"),
                    call(FIRST, TOOL),
                    call(ID, OTHER),
                    call(ID, OTHER),
                ],
                &[(FIRST, FIRST_KEY), (ID, KEY), (ID, DUP_KEY)],
                Stamp::Run,
                true,
            )
            .await;
        saved.append(&[bare_append(ID)]).await;

        let mut rows = Vec::new();
        for (send, id, key, sender, marks, part, index) in [
            ("z-first", FIRST, FIRST_KEY, PERSON, None, 1, 0),
            ("y-second", ID, KEY, PERSON, None, 2, u64::from(contract)),
            (
                "a-newest",
                ID,
                DUP_KEY,
                GATEWAY,
                None,
                2,
                u64::from(contract) + 1,
            ),
            (
                "notice",
                ID,
                KEY,
                GATEWAY,
                Some(json!({"notice": true})),
                2,
                0,
            ),
        ] {
            saved
                .append(&ordered(
                    send,
                    Some(principal(sender)),
                    None,
                    None,
                    marks.clone(),
                ))
                .await;
            let seq = saved
                .append(&[
                    envelope(id, key, sender, send, None),
                    delivered(send, id, None),
                ])
                .await
                + 1;
            rows.push(if marks.is_some() {
                (seq, Ok(None))
            } else {
                source(seq, 1, part, index, key, send)
            });
        }
        let latest = rows[2].0;
        let older = rows[1].0;
        let only_person = [
            source(rows[0].0, 1, 1, 0, FIRST_KEY, "z-first"),
            source(older, 1, 2, u64::from(contract), KEY, "y-second"),
            (latest, Ok(None)),
            (rows[3].0, Ok(None)),
        ];
        saved
            .across_cases(&[
                (
                    &people(&[PERSON]),
                    Expect {
                        folded: Some(3),
                        ..expect(&only_person, Some(older), None)
                    },
                ),
                (
                    &people(&[PERSON, GATEWAY]),
                    Expect {
                        folded: Some(3),
                        ..expect(&rows, Some(latest), None)
                    },
                ),
            ])
            .await;
    }
}

#[tokio::test]
async fn ride_on_the_second_call_uses_content_block_two_and_cannot_count_its_request() {
    for contract in [false, true] {
        ride_on_the_second_call_uses_content_block_two_and_cannot_count_its_request_on_layout(
            contract,
        )
        .await;
    }
}

async fn ride_on_the_second_call_uses_content_block_two_and_cannot_count_its_request_on_layout(
    contract: bool,
) {
    let mut saved = Saved::new(Cipher::None, contract, true, &[]).await;
    let step_start_seq = saved.append(&[Record::StepStart(step_start(1))]).await;
    saved
        .turn(
            1,
            vec![text("thinking"), call("answering", TOOL), call(ID, OTHER)],
            &[("answering", "writer:answer"), (ID, KEY)],
            Stamp::Run,
            true,
        )
        .await;
    saved.answered = Some(Candidate {
        mid: "answer".into(),
        ordinal: 3,
        step_id: 1,
        step_start_seq,
        attempt_seq: None,
        generated_under: None,
    });
    saved
        .check(
            &saved.writer,
            &people(&[PERSON]),
            &expect(&[], Some(saved.opening_seq), None),
        )
        .await;
    let seq = saved.ride(SEND, PERSON, None, Some("results")).await;
    saved
        .across_views(
            &people(&[PERSON]),
            Expect {
                folded: Some(3),
                ..expect(&[source(seq, 1, 2, 0, KEY, SEND)], Some(seq), None)
            },
        )
        .await;
}

#[tokio::test]
async fn envelope_identity_is_not_inferred_from_matching_text_or_call_id() {
    for contract in [false, true] {
        envelope_identity_is_not_inferred_from_matching_text_or_call_id_on_layout(contract).await;
    }
}

async fn envelope_identity_is_not_inferred_from_matching_text_or_call_id_on_layout(contract: bool) {
    for (id, sender, send_id) in [
        ("wrong-call", PERSON, "client-id"),
        (ID, OUTSIDER, "client-id"),
        (ID, PERSON, SEND),
        (ID, PERSON, "client-id"),
    ] {
        let mut saved = Saved::new(Cipher::None, contract, false, &[]).await;
        saved.carry().await;
        let [order, Record::QueuedSend(mut queued)] = ordered(
            SEND,
            Some(principal(PERSON)),
            Some(principal(GATEWAY)),
            Some(principal(OWNER)),
            None,
        ) else {
            unreachable!()
        };
        queued.send_id = Some("client-id".into());
        saved.append(&[order, Record::QueuedSend(queued)]).await;
        let seq = saved
            .append(&[
                envelope(id, KEY, sender, send_id, None),
                delivered(SEND, ID, None),
            ])
            .await
            + 1;
        let reason =
            (id != ID || sender != PERSON || send_id != "client-id").then_some(Reason::RideJoin);
        let row = reason.map_or_else(
            || source(seq, 1, 0, 0, KEY, SEND),
            |reason| (seq, Err(reason)),
        );
        saved
            .across_views(
                &people(&[PERSON]),
                expect(&[row], reason.is_none().then_some(seq), reason),
            )
            .await;
    }
}
