use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use broca_session_store::backend::LocalBackend;
use broca_session_store::codec::Digest;
use broca_session_store::record::{
    Attempt, BatchEnd, BatchStart, CallOutcome, Event, StepRefused, ToolHeld, ToolIntent,
    ToolOutcome, View, ViewApplied, ViewRef,
};
use broca_session_store::session::{Carry, Cold};

use super::super::{
    interval::{self as reader, PlacementEvidence},
    replies::{Candidate, Replies},
    Reason,
};
use super::*;

const TOOL: &str = "module.answer";
const OTHER: &str = "module.answer.other";
const ID: &str = "reused-call-id";
const BATCH: &str = "batch-1";
const KEY: &str = "writer:call";
const MID: &str = "reply-1";

type Decision = (u64, Result<Candidate, Reason>);

#[derive(Clone, Copy)]
struct Person {
    seq: u64,
    mid: &'static str,
    ordinal: u64,
}

struct Saved {
    session: Session<LocalBackend>,
    fixture: Fixture,
    dir: PathBuf,
    source: Person,
    cut: u64,
}

impl Saved {
    async fn new(cipher: Cipher, contract: bool) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let fixture = Fixture::new(cipher);
        let dir = broca_test_support::scratch_root().join(format!(
            "reply-evidence-{}",
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let mut session = fixture.create(LocalBackend::new(&dir)).await;
        let mut open = opening(RUN, contract);
        open.principal = Some(principal(PERSON));
        let source = session
            .append(
                &[
                    Record::RunStart(open),
                    input(RUN, Role::User, Placement::RunInput),
                    entry_facts(1, "asking", Some(RUN), Some(PERSON), None),
                    input(RUN, Role::User, Placement::BudgetNudge),
                    entry_facts(2, "budget note", Some(RUN), None, None),
                ],
                true,
            )
            .await
            .unwrap()
            + 1;
        Self {
            session,
            fixture,
            dir,
            source: Person {
                seq: source,
                mid: "asking",
                ordinal: 1,
            },
            cut: source + 2,
        }
    }

    async fn append(&mut self, records: &[Record]) -> u64 {
        self.session.append(records, true).await.unwrap()
    }

    async fn request(&mut self) -> u64 {
        self.append(&[request(1, MID)]).await
    }

    async fn turn(&mut self, step: u64, mid: &str, calls: &[(&str, &str)]) -> u64 {
        let ordinal = self.session.conversation.placed + 1;
        self.append(&[
            assistant(
                step,
                calls.iter().map(|(id, name)| call(id, name)).collect(),
                false,
            ),
            Record::EntryFacts(facts(ordinal, mid, Some(RUN), true).into()),
        ])
        .await
    }

    async fn assert(&self, source: Person, expected: &[Decision]) {
        check(&self.session, source, expected).await;
    }

    async fn assert_decision_across_seal(mut self, expected: crate::answer_check::Decision) {
        use super::decision::decision;

        assert_eq!(decision(&self.session).await, expected);
        let sealed = self.session.seal(Some(self.cut), 50).await.unwrap();
        assert!(sealed.ledger_records > 0 && sealed.transcript_records > 0);
        self.session.close().await.unwrap();
        let view = self.fixture.view(LocalBackend::new(&self.dir)).await;
        assert_eq!(decision(&view).await, expected);
    }

    async fn across_views(self, source: Person, expected: &[Decision]) {
        self.across_views_carrying(source, expected, &[]).await;
    }

    async fn across_views_carrying(
        mut self,
        source: Person,
        expected: &[Decision],
        records: &[Record],
    ) {
        self.assert(source, expected).await;
        // Cut at the BudgetNudge Input so even malformed or incomplete turns stay in the open log.
        let carry = Carry {
            records,
            ..Carry::default()
        };
        let sealed = self
            .session
            .seal_carrying(Some(self.cut), &carry, 50)
            .await
            .unwrap();
        assert!(sealed.ledger_records > 0 && sealed.transcript_records > 0);
        let view = self.fixture.view(LocalBackend::new(&self.dir)).await;
        check(&view, source, expected).await;
        drop(view);
        let cold = self.session.cold(100, 1, &carry).await.unwrap();
        assert!(matches!(cold, Cold::Applied { .. }));
        self.session.close().await.unwrap();
        let view = self.fixture.view(LocalBackend::new(&self.dir)).await;
        check(&view, source, expected).await;
    }
}

async fn project<B: SessionBackend>(
    session: &Session<B>,
) -> (Replies<'static>, BTreeMap<u64, PlacementEvidence>) {
    let mut replies = Replies::new(RUN, TOOL);
    let ordinals = reader::read(session, RUN, |seq, record, _| replies.visit(seq, record))
        .await
        .unwrap()
        .unwrap();
    (replies, ordinals)
}

async fn check<B: SessionBackend>(session: &Session<B>, source: Person, expected: &[Decision]) {
    let position = (session.position(), session.next_seq());
    let (replies, ordinals) = project(session).await;
    assert_eq!(replies.after(source.seq, &ordinals), expected);
    let expected = match expected.iter().map(|(_, row)| row.clone()).collect() {
        Ok(candidates) => proven(source.mid, source.ordinal, candidates),
        Err(reason) => Outcome::Unproven { reason },
    };
    assert_query(session, TOOL, &people(&[PERSON]), expected).await;
    assert_eq!((session.position(), session.next_seq()), position);
}

fn request(step: u64, mid: &str) -> Record {
    let mut start = step_start(step);
    start.mid = Some(mid.into());
    Record::StepStart(start)
}

pub(super) fn batch(step: u64, id: &str, calls: &[&str]) -> Record {
    Record::BatchStart(BatchStart {
        run_id: RUN.into(),
        batch_id: id.into(),
        step_id: step,
        planned: calls.iter().map(|id| ToolCallId((*id).into())).collect(),
        mid: None,
        shown_tags: Vec::new(),
    })
}

pub(super) fn batch_end(id: &str) -> Record {
    Record::BatchEnd(BatchEnd {
        run_id: RUN.into(),
        batch_id: id.into(),
    })
}

pub(super) fn intent(batch: &str, id: &str, key: &str) -> Record {
    Record::ToolIntent(ToolIntent {
        run_id: RUN.into(),
        batch_id: batch.into(),
        tool_call_id: ToolCallId(id.into()),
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
    })
}

fn result(batch: Option<&str>, id: &str) -> ToolReply {
    let Record::ToolReply(mut reply) = reply(id) else {
        unreachable!()
    };
    reply.batch_id = batch.map(Into::into);
    reply
}

pub(super) fn outcome(batch: &str, id: &str) -> ToolOutcome {
    ToolOutcome {
        run_id: RUN.into(),
        batch_id: batch.into(),
        tool_call_id: ToolCallId(id.into()),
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
    }
}

pub(super) fn success(batch: &str, id: &str) -> [Record; 2] {
    [
        Record::ToolReply(result(Some(batch), id)),
        Record::ToolOutcome(outcome(batch, id)),
    ]
}

fn held(batch: &str, id: &str) -> Record {
    Record::ToolHeld(ToolHeld {
        batch_id: batch.into(),
        tool_call_id: ToolCallId(id.into()),
        call_key: KEY.into(),
        module: "synthetic-tool".into(),
        reason: "pending".into(),
        detail_digest: None,
        held_at_ms: TIME,
        sequential: false,
    })
}

fn candidate(seq: u64, step_start_seq: u64) -> Decision {
    (
        seq,
        Ok(Candidate {
            mid: MID.into(),
            ordinal: 3,
            step_id: 1,
            step_start_seq,
            attempt_seq: None,
            generated_under: None,
        }),
    )
}

fn fact(ordinal: u64, mid: &str) -> Record {
    Record::EntryFacts(facts(ordinal, mid, Some(RUN), false).into())
}

fn event(name: &str) -> Record {
    Record::Event(Event {
        name: name.into(),
        run_id: Some(RUN.into()),
        body: None,
    })
}

fn applied_view(version: u64, step_id: u64) -> [Record; 2] {
    let checksum = format!("view-{version}");
    [
        Record::View(View {
            version,
            checksum: checksum.clone(),
            edits: json!([]).into(),
            built_through: None,
            new_signed: None,
            applied_by: None,
        }),
        Record::ViewApplied(ViewApplied {
            step_id,
            version,
            checksum,
            head_kept: None,
        }),
    ]
}

fn attempt(step_id: u64, outcome: &str, warm: bool) -> Record {
    Record::Attempt(Box::new(Attempt {
        prepaid_refusal: None,
        run_id: RUN.into(),
        step_id,
        attempt: 0,
        attempt_id: None,
        outcome: outcome.into(),
        http_status: Some(200),
        request_body_len: 1,
        request_body_sha256: Digest([3; 32]),
        response_body_len: 1,
        response_body_sha256: Digest([4; 32]),
        ts_ms: TIME,
        sent_at_ms: Some(TIME),
        first_content_at_ms: Some(TIME),
        last_content_at_ms: Some(TIME),
        transport: None,
        served_account_ref: None,
        billing: warm.then(|| json!({"reservation": {"warm": true}}).into()),
        telemetry: None,
        reached_cache: None,
        requested_cache_ttl_ms: None,
        tools_digest: None,
        system_digest: None,
        signed_floor: None,
        removed_reasoning: Vec::new(),
        stopped_usage: None,
        estimated: Vec::new(),
        stopped_after_start: None,
    }))
}

fn refused(step_id: u64) -> Record {
    Record::StepRefused(StepRefused {
        run_id: RUN.into(),
        step_id,
        usage: Default::default(),
        served_model: None,
        usage_iterations: None,
        discarded_blocks: 1,
        schedule: json!({}),
        ts_ms: Some(TIME),
        by_model: Vec::new(),
        category: None,
        credited: None,
    })
}

#[tokio::test]
async fn held_call_settles_after_an_empty_batch_was_replaced() {
    for (cipher, contract) in [(Cipher::None, false), (Cipher::XChaCha20Poly1305, true)] {
        let mut saved = Saved::new(cipher, contract).await;
        let request = saved.request().await;
        let reply = saved.turn(1, MID, &[(ID, TOOL)]).await;
        saved
            .append(&[
                batch(1, "abandoned", &[ID]),
                batch(1, BATCH, &[ID]),
                intent(BATCH, ID, KEY),
                held(BATCH, ID),
            ])
            .await;
        saved.assert(saved.source, &[]).await;
        let mut terminal = outcome(BATCH, ID);
        terminal.reason = Some("late_result".into());
        saved
            .append(&[
                Record::ToolReply(result(Some(BATCH), ID)),
                Record::ToolOutcome(terminal),
                Record::EntryFacts(facts(4, "results", Some(RUN), false).into()),
                batch_end(BATCH),
            ])
            .await;
        let source = saved.source;
        let (replies, ordinals) = project(&saved.session).await;
        assert!(replies.after(request, &ordinals).is_empty());
        saved
            .across_views(source, &[candidate(reply, request)])
            .await;
    }
}

#[tokio::test]
async fn last_request_and_original_facts_survive_an_open_sibling_and_later_applied_view() {
    for contract in [false, true] {
        last_request_and_original_facts_survive_an_open_sibling_and_later_applied_view_on_layout(
            contract,
        )
        .await;
    }
}

async fn last_request_and_original_facts_survive_an_open_sibling_and_later_applied_view_on_layout(
    contract: bool,
) {
    let mut saved = Saved::new(Cipher::XChaCha20Poly1305, contract).await;
    saved.request().await;
    saved.append(&[attempt(1, "complete", false)]).await;
    let latest = saved.request().await;
    saved.append(&applied_view(1, 1)).await;
    saved.append(&[attempt(1, "http_error", false)]).await;
    let producing = saved.append(&[attempt(1, "complete", false)]).await;
    saved
        .append(&[attempt(1, "complete", true), attempt(8, "complete", false)])
        .await;

    let mut reply_facts = facts(3, MID, Some(RUN), true);
    let original = ViewRef {
        version: 1,
        checksum: "view-1".into(),
    };
    reply_facts.generated_under = Some(original.clone().into());
    let seq = saved
        .append(&[
            assistant(1, vec![call(ID, TOOL), call("sibling", OTHER)], false),
            Record::EntryFacts(reply_facts.into()),
            batch(1, BATCH, &[ID, "sibling"]),
            intent(BATCH, ID, KEY),
        ])
        .await;
    // The projected turn must stay open across pages, including between the paired terminals.
    let next_page = saved.cut - 3 + 128;
    let pad = next_page - saved.session.next_seq() - 1;
    saved
        .append(&vec![event("page padding"); usize::try_from(pad).unwrap()])
        .await;
    saved
        .append(&[
            Record::ToolReply(result(Some(BATCH), ID)),
            event("between terminals"),
            Record::ToolOutcome(outcome(BATCH, ID)),
        ])
        .await;
    assert_eq!(saved.session.conversation.placed, 2);
    assert!(saved.session.conversation.open_tool_turn().is_some());
    let expected = [(
        seq,
        Ok(Candidate {
            mid: MID.into(),
            ordinal: 3,
            step_id: 1,
            step_start_seq: latest,
            attempt_seq: Some(producing),
            generated_under: Some(original.into()),
        }),
    )];
    saved.assert(saved.source, &expected).await;

    let mut sibling = outcome(BATCH, "sibling");
    sibling.call_key = Some("writer:synthetic-sibling".into());
    saved
        .append(&[
            Record::ToolReply(result(Some(BATCH), "sibling")),
            Record::ToolOutcome(sibling),
            fact(4, "results"),
            batch_end(BATCH),
        ])
        .await;
    assert_eq!(saved.session.conversation.placed, 4);
    let next_view = applied_view(2, 2);
    saved.append(&next_view).await;
    saved.append(&[end(RUN)]).await;
    let source = saved.source;
    saved
        .across_views_carrying(source, &expected, &next_view)
        .await;
}

#[tokio::test]
async fn refusal_restart_and_warm_do_not_lend_an_attempt_to_an_unmeasured_reply() {
    for contract in [false, true] {
        refusal_restart_and_warm_do_not_lend_an_attempt_to_an_unmeasured_reply_on_layout(contract)
            .await;
    }
}

async fn refusal_restart_and_warm_do_not_lend_an_attempt_to_an_unmeasured_reply_on_layout(
    contract: bool,
) {
    for (before, restart, fallback, measured) in [
        ("http_error", false, false, false),
        ("complete", false, false, false),
        ("complete", true, false, false),
        ("complete", false, true, true),
    ] {
        let mut saved = Saved::new(Cipher::None, contract).await;
        let mut step = saved.request().await;
        saved.append(&[attempt(1, before, false)]).await;
        if restart {
            step = saved.request().await;
        } else if before == "complete" {
            saved.append(&[refused(1)]).await;
        }
        let fallback_seq = if fallback {
            Some(
                saved
                    .append(&[attempt(1, "tool_args_trailing_garbage", false)])
                    .await,
            )
        } else {
            None
        };
        saved.append(&[attempt(1, "complete", true)]).await;
        let seq = saved.turn(1, MID, &[(ID, TOOL)]).await;
        saved
            .append(&[batch(1, BATCH, &[ID]), intent(BATCH, ID, KEY)])
            .await;
        saved.append(&success(BATCH, ID)).await;
        saved.append(&[fact(4, "results"), batch_end(BATCH)]).await;
        let mut expected = candidate(seq, step);
        expected.1.as_mut().unwrap().attempt_seq = if measured { fallback_seq } else { None };
        let source = saved.source;
        saved.across_views(source, &[expected]).await;
    }
}

fn error_output() -> ToolOutput {
    ToolOutput::Error {
        message: "synthetic failure".into(),
        module: None,
        code: None,
        detail: None,
        nothing_sent: None,
        retry: None,
    }
}

#[tokio::test]
async fn failed_denied_and_cancelled_calls_do_not_answer_and_open_calls_block_checking() {
    use super::decision::remind;
    use crate::answer_check::{Decision, Reason as End};

    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for case in ["success", "error", "denied", "cancelled", "open", "held"] {
            const SIBLING: &str = "non-answering-call";
            let mut saved = Saved::new(cipher, true).await;
            saved.request().await;
            saved.turn(1, MID, &[(ID, TOOL), (SIBLING, OTHER)]).await;
            saved
                .append(&[
                    batch(1, BATCH, &[ID, SIBLING]),
                    intent(BATCH, ID, KEY),
                    intent(BATCH, SIBLING, "writer:sibling"),
                ])
                .await;
            // A successful sibling means cancelling just the answering call is not a hard
            // stop of the whole run, and the decision still has to check for an answer.
            saved.append(&success(BATCH, SIBLING)).await;
            let expected = match case {
                "open" => Decision::End(End::OpenCalls),
                "held" => {
                    saved.append(&[held(BATCH, ID)]).await;
                    Decision::End(End::OpenCalls)
                }
                _ => {
                    let mut terminal = outcome(BATCH, ID);
                    let mut reply = result(Some(BATCH), ID);
                    match case {
                        "error" => {
                            terminal.is_error = true;
                            reply.result.is_error = true;
                            reply.result.output = error_output();
                        }
                        "denied" => {
                            reply.result.output = ToolOutput::Denied {
                                reason: "not allowed".into(),
                            }
                        }
                        "cancelled" => terminal.outcome = CallOutcome::Interrupted,
                        "success" => {}
                        _ => unreachable!(),
                    }
                    saved
                        .append(&[
                            Record::ToolReply(reply),
                            Record::ToolOutcome(terminal),
                            fact(4, "results"),
                            batch_end(BATCH),
                        ])
                        .await;
                    if case == "success" {
                        Decision::End(End::Answered)
                    } else {
                        remind()
                    }
                }
            };
            saved.assert_decision_across_seal(expected).await;
        }
    }
}

#[tokio::test]
async fn answering_only_the_older_person_message_does_not_end_the_new_one() {
    use super::decision::{decision, remind, SECOND_PERSON};
    use crate::answer_check::{Decision, Reason as End};

    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let mut saved = Saved::new(cipher, true).await;
        answered_step(&mut saved).await.1.unwrap();
        assert_eq!(decision(&saved.session).await, Decision::End(End::Answered));
        person_steer_from(&mut saved, SECOND_PERSON).await;
        saved.assert_decision_across_seal(remind()).await;
    }
}

#[tokio::test]
async fn consistent_non_successes_are_not_candidates_or_doubts() {
    for contract in [false, true] {
        consistent_non_successes_are_not_candidates_or_doubts_on_layout(contract).await;
    }
}

async fn consistent_non_successes_are_not_candidates_or_doubts_on_layout(contract: bool) {
    use CallOutcome::{Completed, Interrupted, MaxSteps, NotDispatched, Unknown};

    for (name, status, is_error) in [
        ("error", Completed, true),
        ("denial", Completed, true),
        ("refusal", Completed, false),
        ("error", Completed, false),
        ("denial", Completed, false),
        ("own key", Completed, false),
        ("yielded", Completed, false),
        ("terminal", Unknown, false),
        ("cancelled", Interrupted, false),
        ("terminal", MaxSteps, false),
        ("terminal", NotDispatched, false),
        ("unsent", Interrupted, false),
        ("unsent", NotDispatched, false),
    ] {
        let mut saved = Saved::new(Cipher::None, contract).await;
        saved.request().await;
        saved.turn(1, MID, &[(ID, TOOL)]).await;
        saved.append(&[batch(1, BATCH, &[ID])]).await;
        let mut terminal = outcome(BATCH, ID);
        if name == "own key" {
            terminal.call_key = Some("writer:runner".into());
        } else {
            saved.append(&[intent(BATCH, ID, KEY)]).await;
        }
        let mut reply = result(Some(BATCH), ID);
        reply.result.is_error = is_error;
        terminal.is_error = is_error;
        terminal.outcome = status;
        match name {
            "error" => reply.result.output = error_output(),
            "denial" => {
                reply.result.output = ToolOutput::Denied {
                    reason: "policy".into(),
                }
            }
            "refusal" => reply.result.refused = true,
            "yielded" => terminal.yielded_by = Some("synthetic-tool".into()),
            "cancelled" => terminal.reason = Some("cancelled".into()),
            "unsent" => {
                terminal.unsent_intent_key = Some(KEY.into());
                // The unsent link takes precedence over any own key in that outcome.
                terminal.call_key = Some("not-a-separate-occurrence".into());
            }
            _ => {}
        }
        saved
            .append(&[
                Record::ToolReply(reply),
                Record::ToolOutcome(terminal),
                fact(4, "results"),
                batch_end(BATCH),
            ])
            .await;
        if name == "yielded" {
            let marks = json!({"notice": true});
            let submission = "late-result-notice";
            saved
                .append(&[queued(
                    submission,
                    json!({"sent_by": principal(PERSON)}),
                    Some(marks.clone()),
                )])
                .await;
            let receipt = saved
                .append(&[delivery(submission, "steer", Some("late notice"))])
                .await;
            let Record::Input(mut notice) =
                linked_input(Placement::Delivered, Some(receipt), Some(submission))
            else {
                unreachable!()
            };
            notice.notice = Some(broca_session_store::record::Notice {
                sender: PERSON.into(),
                template: Some("late-result".into()),
                answer_check: None,
            });
            saved
                .append(&[
                    Record::Input(notice),
                    entry_facts(5, "late notice", Some(RUN), Some(PERSON), Some(marks)),
                ])
                .await;
        }
        let source = saved.source;
        saved.across_views(source, &[]).await;
    }
}

#[tokio::test]
async fn a_clean_tail_does_not_invent_a_missing_terminal() {
    for contract in [false, true] {
        a_clean_tail_does_not_invent_a_missing_terminal_on_layout(contract).await;
    }
}

async fn a_clean_tail_does_not_invent_a_missing_terminal_on_layout(contract: bool) {
    for records in [vec![], vec![batch(1, BATCH, &[ID]), intent(BATCH, ID, KEY)]] {
        let mut saved = Saved::new(Cipher::None, contract).await;
        saved.request().await;
        saved.turn(1, MID, &[(ID, TOOL)]).await;
        if !records.is_empty() {
            saved.append(&records).await;
        }
        let source = saved.source;
        saved.across_views(source, &[]).await;
    }
}

#[derive(Clone, Copy)]
enum Damage {
    ResultErrorOnly,
    OutcomeErrorOnly,
    CompletedUnsent,
    WrongUnsentKey,
    LostIntent,
    LostResult,
    LostOutcome,
    NoTerminalInEndedBatch,
    TwoFirstTerminals,
    OwnKeyWithNoCopy,
}

fn damaged(batch_id: &str, id: &str, damage: Damage) -> Vec<Record> {
    let mut records = Vec::new();
    let mut reply = result(Some(batch_id), id);
    let mut terminal = outcome(batch_id, id);
    if !matches!(damage, Damage::LostIntent) {
        records.push(intent(batch_id, id, KEY));
    }
    match damage {
        Damage::ResultErrorOnly => reply.result.is_error = true,
        Damage::OutcomeErrorOnly => terminal.is_error = true,
        Damage::CompletedUnsent => terminal.unsent_intent_key = Some(KEY.into()),
        Damage::WrongUnsentKey => {
            terminal.outcome = CallOutcome::Interrupted;
            terminal.unsent_intent_key = Some("other-intent".into());
        }
        Damage::OwnKeyWithNoCopy => terminal.call_key = Some("writer:own-key".into()),
        Damage::NoTerminalInEndedBatch => {
            records.push(batch_end(batch_id));
            return records;
        }
        _ => {}
    }
    if !matches!(damage, Damage::LostResult) {
        records.push(Record::ToolReply(reply));
    }
    if !matches!(damage, Damage::LostOutcome) {
        records.push(Record::ToolOutcome(terminal.clone()));
    }
    if matches!(damage, Damage::TwoFirstTerminals) {
        records.push(Record::ToolReply(result(Some(batch_id), id)));
        records.push(Record::ToolOutcome(terminal));
    }
    records
}

#[tokio::test]
async fn terminal_contradictions_and_gaps_only_raise_doubt_for_the_requested_tool() {
    for contract in [false, true] {
        terminal_contradictions_and_gaps_only_raise_doubt_for_the_requested_tool_on_layout(
            contract,
        )
        .await;
    }
}

async fn terminal_contradictions_and_gaps_only_raise_doubt_for_the_requested_tool_on_layout(
    contract: bool,
) {
    for damage in [
        Damage::ResultErrorOnly,
        Damage::OutcomeErrorOnly,
        Damage::CompletedUnsent,
        Damage::WrongUnsentKey,
        Damage::LostIntent,
        Damage::LostResult,
        Damage::LostOutcome,
        Damage::NoTerminalInEndedBatch,
        Damage::TwoFirstTerminals,
        Damage::OwnKeyWithNoCopy,
    ] {
        for damaged_tool in [TOOL, OTHER] {
            let mut saved = Saved::new(Cipher::XChaCha20Poly1305, contract).await;
            let step = saved.request().await;
            let copies = if matches!(damage, Damage::TwoFirstTerminals) {
                2
            } else {
                1
            };
            let mut calls = vec![(ID, damaged_tool); copies];
            calls.push(("clean", TOOL));
            let mut planned = vec![ID; copies];
            planned.push("clean");
            let seq = saved.turn(1, MID, &calls).await;
            saved
                .append(&[
                    batch(1, BATCH, &planned),
                    intent(BATCH, "clean", "writer:clean"),
                ])
                .await;
            saved.append(&success(BATCH, "clean")).await;
            saved.append(&damaged(BATCH, ID, damage)).await;
            let source = saved.source;
            let expected = if damaged_tool == TOOL {
                (seq, Err(Reason::CallEvidence))
            } else {
                candidate(seq, step)
            };
            saved.across_views(source, &[expected]).await;
        }
    }
}

#[derive(Clone, Copy)]
enum BrokenBatch {
    Missing,
    WrongStep,
    Unplanned,
    StartedLate,
    WrongBatch,
    UnbatchedResult,
    TooFewCopies,
}

async fn answered_step(saved: &mut Saved) -> Decision {
    let request = saved.request().await;
    let reply = saved.turn(1, MID, &[(ID, TOOL)]).await;
    saved
        .append(&[batch(1, BATCH, &[ID]), intent(BATCH, ID, KEY)])
        .await;
    saved.append(&success(BATCH, ID)).await;
    saved.append(&[fact(4, "results"), batch_end(BATCH)]).await;
    candidate(reply, request)
}

#[tokio::test]
async fn broken_batch_links_cannot_borrow_a_previous_turns_success() {
    for contract in [false, true] {
        broken_batch_links_cannot_borrow_a_previous_turns_success_on_layout(contract).await;
    }
}

async fn broken_batch_links_cannot_borrow_a_previous_turns_success_on_layout(contract: bool) {
    use BrokenBatch::*;

    for previous in [false, true] {
        for damage in [
            Missing,
            WrongStep,
            Unplanned,
            StartedLate,
            WrongBatch,
            UnbatchedResult,
            TooFewCopies,
        ] {
            let mut saved = Saved::new(Cipher::None, contract).await;
            let mut expected = Vec::new();
            if previous {
                expected.push(answered_step(&mut saved).await);
            }
            saved.append(&[request(2, "reply-2")]).await;
            let calls = if matches!(damage, TooFewCopies) {
                vec![(ID, TOOL), (ID, TOOL)]
            } else {
                vec![(ID, TOOL)]
            };
            let reply = saved.turn(2, "reply-2", &calls).await;
            let batch_id = "batch-2";
            match damage {
                Missing | StartedLate => {}
                WrongStep => {
                    saved.append(&[batch(3, batch_id, &[ID])]).await;
                }
                Unplanned => {
                    saved.append(&[batch(2, batch_id, &["another-call"])]).await;
                }
                _ => {
                    saved.append(&[batch(2, batch_id, &[ID])]).await;
                }
            }
            let written_batch = if matches!(damage, WrongBatch) {
                BATCH
            } else {
                batch_id
            };
            saved
                .append(&[intent(written_batch, ID, "writer:second")])
                .await;
            if matches!(damage, StartedLate) {
                saved.append(&[batch(2, batch_id, &[ID])]).await;
            }
            if matches!(damage, UnbatchedResult) {
                saved
                    .append(&[
                        Record::ToolReply(result(None, ID)),
                        Record::ToolOutcome(outcome(batch_id, ID)),
                    ])
                    .await;
            } else {
                saved.append(&success(written_batch, ID)).await;
            }
            if matches!(damage, TooFewCopies) {
                let mut runner = outcome(batch_id, ID);
                runner.call_key = Some("writer:runner-copy".into());
                saved
                    .append(&[
                        Record::ToolReply(result(Some(batch_id), ID)),
                        Record::ToolOutcome(runner),
                    ])
                    .await;
            }
            expected.push((reply, Err(Reason::CallEvidence)));
            let source = saved.source;
            saved.across_views(source, &expected).await;
        }
    }
}

#[tokio::test]
async fn requested_damage_survives_success_but_other_tools_cannot_lend_success_or_doubt() {
    for contract in [false, true] {
        requested_damage_survives_success_but_other_tools_cannot_lend_success_or_doubt_on_layout(
            contract,
        )
        .await;
    }
}

async fn requested_damage_survives_success_but_other_tools_cannot_lend_success_or_doubt_on_layout(
    contract: bool,
) {
    for (first, second, first_is_error, expected) in [
        (TOOL, TOOL, false, Some(Reason::CallEvidence)),
        (TOOL, OTHER, false, None),
        (OTHER, TOOL, true, Some(Reason::CallEvidence)),
        (OTHER, TOOL, false, Some(Reason::CallEvidence)),
        (OTHER, OTHER, false, None),
    ] {
        let mut saved = Saved::new(Cipher::None, contract).await;
        let step = saved.request().await;
        let reply = saved
            .turn(1, MID, &[(ID, first), ("damaged", second)])
            .await;
        // The second id has an extra planned copy. Its bad link must be attributed by id.
        saved
            .append(&[
                batch(1, BATCH, &[ID, "damaged", "damaged"]),
                intent(BATCH, ID, KEY),
                intent(BATCH, "damaged", "writer:damaged"),
            ])
            .await;
        let mut pair = success(BATCH, ID);
        let [Record::ToolReply(first_result), Record::ToolOutcome(first_outcome)] = &mut pair
        else {
            unreachable!()
        };
        first_result.result.is_error = first_is_error;
        first_outcome.is_error = first_is_error;
        saved.append(&pair).await;
        saved
            .append(&[Record::ToolReply(result(Some(BATCH), "damaged"))])
            .await;
        let expected = match expected {
            Some(reason) => vec![(reply, Err(reason))],
            None if first == TOOL => vec![candidate(reply, step)],
            None => Vec::new(),
        };
        let source = saved.source;
        saved.across_views(source, &expected).await;
    }

    let mut saved = Saved::new(Cipher::None, contract).await;
    saved.request().await;
    saved.turn(1, MID, &[(ID, TOOL), ("other", OTHER)]).await;
    saved
        .append(&[
            batch(1, BATCH, &[ID, "other"]),
            intent(BATCH, ID, KEY),
            intent(BATCH, "other", "writer:other"),
        ])
        .await;
    let mut failure = result(Some(BATCH), ID);
    failure.result.is_error = true;
    let mut terminal = outcome(BATCH, ID);
    terminal.is_error = true;
    saved
        .append(&[Record::ToolReply(failure), Record::ToolOutcome(terminal)])
        .await;
    saved.append(&success(BATCH, "other")).await;
    let source = saved.source;
    saved.across_views(source, &[]).await;
}

#[tokio::test]
async fn duplicate_occurrences_pair_by_role_even_if_the_runner_answers_first() {
    for contract in [false, true] {
        duplicate_occurrences_pair_by_role_even_if_the_runner_answers_first_on_layout(contract)
            .await;
    }
}

async fn duplicate_occurrences_pair_by_role_even_if_the_runner_answers_first_on_layout(
    contract: bool,
) {
    for (first, second) in [(TOOL, OTHER), (OTHER, TOOL)] {
        for runner_first in [false, true] {
            let mut saved = Saved::new(Cipher::None, contract).await;
            let start = saved.request().await;
            let reply = saved.turn(1, MID, &[(ID, first), (ID, second)]).await;
            saved
                .append(&[batch(1, BATCH, &[ID, ID]), intent(BATCH, ID, KEY)])
                .await;
            let mut runner = outcome(BATCH, ID);
            runner.is_error = true;
            runner.call_key = Some("writer:runner-copy".into());
            let mut refused = result(Some(BATCH), ID);
            refused.result.is_error = true;
            let runner = [Record::ToolReply(refused), Record::ToolOutcome(runner)];
            let dispatched = success(BATCH, ID);
            let (early, late) = if runner_first {
                (runner, dispatched)
            } else {
                (dispatched, runner)
            };
            saved.append(&early).await;
            saved.append(&[event("between copies")]).await;
            saved.append(&late).await;
            saved.append(&[fact(4, "results"), batch_end(BATCH)]).await;
            let expected = if first == TOOL {
                vec![candidate(reply, start)]
            } else {
                Vec::new()
            };
            let source = saved.source;
            saved.across_views(source, &expected).await;
        }
    }
}

#[tokio::test]
async fn two_successes_return_one_reply_and_reuse_in_a_new_batch_is_independent() {
    for contract in [false, true] {
        two_successes_return_one_reply_and_reuse_in_a_new_batch_is_independent_on_layout(contract)
            .await;
    }
}

async fn two_successes_return_one_reply_and_reuse_in_a_new_batch_is_independent_on_layout(
    contract: bool,
) {
    let mut saved = Saved::new(Cipher::XChaCha20Poly1305, contract).await;
    let step = saved.request().await;
    let first = saved.turn(1, MID, &[(ID, TOOL), ("second", TOOL)]).await;
    saved
        .append(&[
            batch(1, BATCH, &[ID, "second"]),
            intent(BATCH, ID, KEY),
            intent(BATCH, "second", "writer:second"),
        ])
        .await;
    let [first_result, first_outcome] = success(BATCH, ID);
    let [other_result, other_outcome] = success(BATCH, "second");
    saved
        .append(&[
            first_result,
            other_result,
            first_outcome,
            other_outcome,
            fact(4, "results"),
            batch_end(BATCH),
        ])
        .await;

    let next_step = saved.append(&[request(2, "reply-2")]).await;
    let next = saved.turn(2, "reply-2", &[(ID, TOOL)]).await;
    saved
        .append(&[
            batch(2, "batch-2", &[ID]),
            intent("batch-2", ID, "writer:new-copy"),
        ])
        .await;
    saved.append(&success("batch-2", ID)).await;
    saved
        .append(&[fact(6, "results-2"), batch_end("batch-2")])
        .await;
    let next_candidate = Candidate {
        mid: "reply-2".into(),
        ordinal: 5,
        step_id: 2,
        step_start_seq: next_step,
        attempt_seq: None,
        generated_under: None,
    };
    let source = saved.source;
    saved
        .across_views(
            source,
            &[candidate(first, step), (next, Ok(next_candidate))],
        )
        .await;
}

#[tokio::test]
async fn successful_replies_need_their_own_first_facts_and_last_request() {
    for (contract, cipher) in [(false, Cipher::None), (true, Cipher::XChaCha20Poly1305)] {
        for (request_kind, facts_kind, expected) in [
            ("present", "missing", Some(Reason::PlacementFacts)),
            ("present", "wrong run", Some(Reason::PlacementFacts)),
            ("present", "absent run", Some(Reason::PlacementFacts)),
            ("missing", "native", Some(Reason::CallEvidence)),
            ("present", "synthetic", None),
        ] {
            let mut saved = Saved::new(cipher, contract).await;
            if request_kind != "missing" {
                saved.request().await;
            }
            let seq = saved
                .append(&[assistant(1, vec![call(ID, TOOL)], false)])
                .await;
            if facts_kind != "missing" {
                let stamp = match facts_kind {
                    "wrong run" => Some(PREVIOUS),
                    "absent run" => None,
                    _ => Some(RUN),
                };
                saved
                    .append(&[Record::EntryFacts(
                        facts(3, MID, stamp, facts_kind != "synthetic").into(),
                    )])
                    .await;
                if stamp != Some(RUN) {
                    saved
                        .append(&[Record::EntryFacts(facts(3, MID, Some(RUN), true).into())])
                        .await;
                }
            }
            saved
                .append(&[batch(1, BATCH, &[ID]), intent(BATCH, ID, KEY)])
                .await;
            saved.append(&success(BATCH, ID)).await;
            saved.append(&[fact(4, "results"), batch_end(BATCH)]).await;
            let expected = expected
                .map(|reason| (seq, Err(reason)))
                .into_iter()
                .collect::<Vec<_>>();
            let source = saved.source;
            saved.across_views(source, &expected).await;
        }
    }
}

#[tokio::test]
async fn a_conflicting_last_request_cannot_fall_back_to_an_earlier_matching_mid() {
    for contract in [false, true] {
        a_conflicting_last_request_cannot_fall_back_to_an_earlier_matching_mid_on_layout(contract)
            .await;
    }
}

async fn a_conflicting_last_request_cannot_fall_back_to_an_earlier_matching_mid_on_layout(
    contract: bool,
) {
    let mut rejected_history = Saved::new(Cipher::None, contract).await;
    rejected_history.request().await;
    let contradictory = request(1, "not-reply-1");
    let assistant = assistant(1, vec![call(ID, TOOL)], false);
    let entry = Record::EntryFacts(facts(3, MID, Some(RUN), true).into());
    let rejected = rejected_history
        .session
        .append(
            &[contradictory.clone(), assistant.clone(), entry.clone()],
            true,
        )
        .await;
    assert!(
        matches!(rejected, Err(broca_session_store::session::SessionError::Fold(ref error))
        if error.contains("message_id_mismatch")),
        "{rejected:?}"
    );

    // A rejected append poisons its writer. Use a separate valid history as the control.
    let mut saved = Saved::new(Cipher::None, contract).await;
    saved.request().await;
    let latest = saved.request().await;
    let reply = saved
        .append(&[
            assistant,
            entry,
            batch(1, BATCH, &[ID]),
            intent(BATCH, ID, KEY),
        ])
        .await;
    saved.append(&success(BATCH, ID)).await;
    saved
        .assert(saved.source, &[candidate(reply, latest)])
        .await;
    // Replace only the stored last request in the projection. The store rejects the mismatch.
    let mut replies = Replies::new(RUN, TOOL);
    let ordinals = reader::read(&saved.session, RUN, |seq, record, _| {
        replies.visit(
            seq,
            if seq == latest {
                &contradictory
            } else {
                record
            },
        );
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        replies.after(saved.source.seq, &ordinals),
        [(reply, Err(Reason::CallEvidence))]
    );
}

async fn person_steer(saved: &mut Saved) -> Person {
    person_steer_from(saved, PERSON).await
}

async fn person_steer_from(saved: &mut Saved, sender: &str) -> Person {
    let receipt = saved.append(&[steer(Some(principal(sender)), None)]).await;
    let ordinal = saved.session.conversation.placed + 1;
    let seq = saved
        .append(&[
            linked_input(Placement::Steer, Some(receipt), None),
            entry_facts(ordinal, "new-person", Some(RUN), Some(sender), None),
        ])
        .await;
    Person {
        seq,
        mid: "new-person",
        ordinal,
    }
}

#[tokio::test]
async fn an_earlier_request_cannot_supply_a_late_answer_to_a_newer_person() {
    for contract in [false, true] {
        an_earlier_request_cannot_supply_a_late_answer_to_a_newer_person_on_layout(contract).await;
    }
}

async fn an_earlier_request_cannot_supply_a_late_answer_to_a_newer_person_on_layout(
    contract: bool,
) {
    for late in [false, true] {
        let mut saved = Saved::new(Cipher::None, contract).await;
        saved.request().await;
        let source = person_steer(&mut saved).await;
        saved.turn(1, MID, &[(ID, TOOL)]).await;
        saved
            .append(&[batch(1, BATCH, &[ID]), intent(BATCH, ID, KEY)])
            .await;
        if late {
            saved.append(&[held(BATCH, ID)]).await;
        }
        saved.append(&success(BATCH, ID)).await;
        saved.append(&[fact(5, "results"), batch_end(BATCH)]).await;
        saved.across_views(source, &[]).await;
    }
}

#[tokio::test]
async fn a_new_person_supersedes_a_reply_missing_its_outcome() {
    for contract in [false, true] {
        a_new_person_supersedes_a_reply_missing_its_outcome_on_layout(contract).await;
    }
}

#[tokio::test]
async fn a_new_person_discards_a_proven_success() {
    for contract in [false, true] {
        let mut saved = Saved::new(Cipher::None, contract).await;
        let request = saved.request().await;
        let answer = saved.turn(1, MID, &[(ID, TOOL)]).await;
        saved
            .append(&[batch(1, BATCH, &[ID]), intent(BATCH, ID, KEY)])
            .await;
        saved.append(&success(BATCH, ID)).await;
        saved.append(&[fact(4, "results"), batch_end(BATCH)]).await;
        saved
            .assert(saved.source, &[candidate(answer, request)])
            .await;

        let newer = person_steer(&mut saved).await;
        assert_eq!(newer.ordinal, 5);
        saved.across_views(newer, &[]).await;
    }
}

async fn a_new_person_supersedes_a_reply_missing_its_outcome_on_layout(contract: bool) {
    let mut saved = Saved::new(Cipher::XChaCha20Poly1305, contract).await;
    saved.request().await;
    let reply = saved.turn(1, MID, &[(ID, TOOL)]).await;
    saved
        .append(&[
            batch(1, BATCH, &[ID]),
            intent(BATCH, ID, KEY),
            Record::ToolReply(result(Some(BATCH), ID)),
            fact(4, "results"),
        ])
        .await;
    saved
        .assert(saved.source, &[(reply, Err(Reason::CallEvidence))])
        .await;
    let source = person_steer(&mut saved).await;
    saved.across_views(source, &[]).await;
}

#[tokio::test]
async fn a_carrier_key_comes_from_its_own_occurrence_even_when_terminal_evidence_is_damaged() {
    for contract in [false, true] {
        a_carrier_key_comes_from_its_own_occurrence_even_when_terminal_evidence_is_damaged_on_layout(contract).await;
    }
}

async fn a_carrier_key_comes_from_its_own_occurrence_even_when_terminal_evidence_is_damaged_on_layout(
    contract: bool,
) {
    let mut saved = Saved::new(Cipher::None, contract).await;
    saved.request().await;
    let first = saved.turn(1, MID, &[(ID, OTHER)]).await;
    saved
        .append(&[batch(1, BATCH, &[ID]), intent(BATCH, ID, KEY)])
        .await;
    saved.append(&success(BATCH, ID)).await;
    saved.append(&[fact(4, "results"), batch_end(BATCH)]).await;
    saved.append(&[request(2, "reply-2")]).await;
    let second = saved.turn(2, "reply-2", &[(ID, OTHER), (ID, OTHER)]).await;
    let new_batch = "second-batch";
    saved
        .append(&[
            batch(2, new_batch, &[ID, ID]),
            intent(new_batch, ID, "writer:second"),
        ])
        .await;
    let mut reply = result(Some(new_batch), ID);
    reply.result.is_error = true;
    saved
        .append(&[
            Record::ToolReply(reply),
            Record::ToolOutcome(outcome(new_batch, ID)),
        ])
        .await;
    let before_runner_key = saved.append(&[event("position before runner key")]).await;
    let mut runner = outcome(new_batch, ID);
    runner.call_key = Some("writer:runner-copy".into());
    let own_key_seq = saved
        .append(&[
            Record::ToolReply(result(Some(new_batch), ID)),
            Record::ToolOutcome(runner),
        ])
        .await
        + 1;
    let (replies, ordinals) = project(&saved.session).await;
    let id = ToolCallId(ID.into());
    assert!(replies.has_call_key(first, before_runner_key, &id, KEY));
    assert!(!replies.has_call_key(second, before_runner_key, &id, KEY));
    assert!(!replies.has_call_key(second, before_runner_key, &id, "writer:runner-copy"));
    assert!(replies.has_call_key(second, own_key_seq + 1, &id, "writer:runner-copy"));
    assert!(replies.has_call_key(second, own_key_seq + 1, &id, "writer:second"));
    assert!(replies.after(saved.source.seq, &ordinals).is_empty());
    let mut requested = Replies::new(RUN, OTHER);
    reader::read(&saved.session, RUN, |seq, record, _| {
        requested.visit(seq, record)
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        requested.after(first, &ordinals),
        [(second, Err(Reason::CallEvidence))]
    );
}

#[tokio::test]
async fn an_overlapping_batch_with_intent_cannot_replace_the_carriers_batch() {
    for contract in [false, true] {
        an_overlapping_batch_with_intent_cannot_replace_the_carriers_batch_on_layout(contract)
            .await;
    }
}

async fn an_overlapping_batch_with_intent_cannot_replace_the_carriers_batch_on_layout(
    contract: bool,
) {
    let mut saved = Saved::new(Cipher::None, contract).await;
    saved.request().await;
    let reply = saved.turn(1, MID, &[(ID, TOOL)]).await;
    let intent_seq = saved
        .append(&[batch(1, BATCH, &[ID]), intent(BATCH, ID, KEY)])
        .await
        + 1;
    let replacement = batch(1, "replacement", &[ID]);
    let at = saved.session.next_seq();
    let rejected = saved
        .session
        .append(std::slice::from_ref(&replacement), true)
        .await;
    assert!(
        matches!(
            rejected,
            Err(broca_session_store::session::SessionError::Fold(_))
        ),
        "{rejected:?}"
    );
    let (mut projection, ordinals) = project(&saved.session).await;
    // The fold won't store an overlapping batch. Feed the rejected record to the same visitor.
    projection.visit(at, &replacement);
    projection.visit(at + 1, &intent("replacement", ID, "writer:replacement"));
    let id = ToolCallId(ID.into());
    assert!(projection.has_call_key(reply, intent_seq, &id, KEY));
    assert!(!projection.has_call_key(reply, at + 2, &id, KEY));
    assert!(!projection.has_call_key(reply, at + 2, &id, "writer:replacement"));
    assert_eq!(
        projection.after(saved.source.seq, &ordinals),
        [(reply, Err(Reason::CallEvidence))]
    );
}
