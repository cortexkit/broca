use broca_core::compaction_v2::conditions::RECORDED_PLAN_VERSION;
use broca_protocol::caller::RunFinishReason;
use broca_protocol::{ContentBlock, Message, MessageId, ModelHandle, Role, ToolCall, ToolCallId};
use broca_protocol::{ToolOutput, ToolResult};
use broca_session_store::backend::{MemoryBackend, SessionAddr, SessionBackend};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::{
    marks_name_speaker, Assistant, DeliveredMessage, Delivery, EntryFacts, Input, Placement,
    QueuedSend, Record, RunEnd, RunStart, Steer, StepStart, ToolReply,
};
use broca_session_store::session::{Carry, Cold, Session, SessionView};
use cortexkit_role_llm_runner::delivery_order::PlanSender;
use serde_json::{json, Value};

use super::{candidates, placements::EntryDecision, Candidate, Outcome, Reason, Source};

mod decision;
mod interval;
mod placements;
mod replies;
mod rides;
mod senders;
mod undo;
mod visibility;

const RUN: &str = "current-run";
const PREVIOUS: &str = "previous-run";
const PERSON: &str = "test-person";
const TIME: u64 = 10;

fn people(modules: &[&str]) -> Vec<PlanSender> {
    serde_json::from_value(Value::Array(
        modules
            .iter()
            .map(|module| json!({"module": module, "person": true}))
            .collect(),
    ))
    .unwrap()
}

fn entry_source(mid: &str, ordinal: u64) -> Source {
    Source::Entry {
        mid: mid.into(),
        ordinal,
    }
}

fn proven(mid: &str, ordinal: u64, candidates: Vec<Candidate>) -> Outcome {
    Outcome::Proven {
        source: entry_source(mid, ordinal),
        candidates,
    }
}

async fn assert_query<B: SessionBackend>(
    session: &Session<B>,
    tool: &str,
    plan: &[PlanSender],
    expected: Outcome,
) {
    let before = (session.position(), session.next_seq());
    assert_eq!(
        candidates(session, RUN, tool, plan).await.unwrap(),
        expected
    );
    assert_eq!((session.position(), session.next_seq()), before);
}

fn expected_entries(rows: &[EntryDecision], answer: Option<&Candidate>) -> Outcome {
    // The fixtures list their expected rows in stored order, independent of the query.
    let newest = rows.iter().rposition(|(_, row)| matches!(row, Ok(Some(_))));
    let remaining = &rows[newest.unwrap_or(0)..];
    if let Some(reason) = remaining.iter().find_map(|(_, row)| row.as_ref().err()) {
        return Outcome::Unproven { reason: *reason };
    }
    let Some((seq, Ok(Some(entry)))) = newest.map(|at| &rows[at]) else {
        return Outcome::NoPerson;
    };
    let candidates = answer
        .filter(|answer| answer.step_start_seq > *seq)
        .cloned()
        .into_iter()
        .collect();
    proven(&entry.mid, entry.ordinal, candidates)
}

struct Fixture {
    addr: SessionAddr,
    triple: SessionTriple,
    key: DeploymentKey,
}

impl Fixture {
    fn new(cipher: Cipher) -> Self {
        Self {
            addr: SessionAddr("0123456789abcdef".into()),
            triple: SessionTriple {
                project_root: "/synthetic-answer-evidence".into(),
                harness: "broca".into(),
                session: "answer-evidence".into(),
            },
            key: DeploymentKey::new(1, &[5; 32]).creating(cipher),
        }
    }

    async fn create<B: SessionBackend>(&self, backend: B) -> Session<B> {
        self.create_with_appends(backend, false).await
    }

    async fn create_with_appends<B: SessionBackend>(
        &self,
        backend: B,
        appends_in_conversation: bool,
    ) -> Session<B> {
        Session::create(
            backend,
            self.addr.clone(),
            self.triple.clone(),
            &self.key,
            appends_in_conversation,
        )
        .await
        .unwrap()
    }

    async fn view<B: SessionBackend>(&self, backend: B) -> SessionView<B> {
        Session::view(backend, self.addr.clone(), &self.triple, &self.key)
            .await
            .unwrap()
    }

    async fn sealed_and_cold(
        &self,
        backend: &MemoryBackend,
        mut writer: Session<&MemoryBackend>,
    ) -> [SessionView<MemoryBackend>; 2] {
        // Seal the ledger and leave the transcript open; some cases deliberately have missing
        // facts, which prevents cutting the transcript at a later entry.
        assert!(writer.seal(None, 50).await.unwrap().ledger_records > 0);
        let sealed = self.view(backend.snapshot()).await;
        let cold = writer.cold(100, 1, &Carry::default()).await.unwrap();
        assert!(matches!(cold, Cold::Applied { .. }), "{cold:?}");
        writer.close().await.unwrap();
        [sealed, self.view(backend.snapshot()).await]
    }
}

fn model() -> ModelHandle {
    ModelHandle::new("synthetic-provider", "synthetic-model")
}

fn start(run: &str, contract: bool) -> Record {
    Record::RunStart(Box::new(RunStart {
        model_follow: None,
        refuse_spend_limit: None,
        run_id: run.into(),
        model: model(),
        setup: Vec::new(),
        renderer_version: 1,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: Some(TIME),
        written_at_ms: Some(TIME),
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: contract.then_some(RECORDED_PLAN_VERSION),
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: None,
        refusal_schedule: None,
        imported_ids: None,
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
        render_identity: None,
    }))
}

fn end(run: &str) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run.into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: Some(TIME),
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

fn text(words: &str) -> ContentBlock {
    ContentBlock::Text { text: words.into() }
}

fn input(run: &str, role: Role, placement: Placement) -> Record {
    Record::Input(Input {
        run_id: run.into(),
        placement,
        message: Message::new(role, vec![text("same words")]).into(),
        written_at_ms: Some(TIME),
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
        media: Vec::new(),
    })
}

fn assistant(step_id: u64, content: Vec<ContentBlock>, budget_finalize: bool) -> Record {
    Record::Assistant(Assistant {
        run_id: RUN.into(),
        step_id,
        provider_message_id: MessageId(format!("provider-{step_id}")),
        message: Message::assistant_from(content, model()).into(),
        usage: None,
        written_at_ms: Some(TIME),
        last_content_at_ms: Some(TIME),
        tags_v1: None,
        budget_finalize: budget_finalize.then_some(true),
        pruned: Vec::new(),
        fallback_reasoning: Vec::new(),
    })
}

fn call(id: &str, name: &str) -> ContentBlock {
    ContentBlock::ToolCall(ToolCall {
        tool_call_id: ToolCallId(id.into()),
        tool_name: name.into(),
        input: json!({"synthetic_parameter": [1, 2, 3]}).into(),
        thought_signature: None,
        provider_state: None,
    })
}

fn reply(id: &str) -> Record {
    Record::ToolReply(ToolReply {
        run_id: RUN.into(),
        batch_id: None,
        result: ToolResult {
            tool_call_id: ToolCallId(id.into()),
            output: ToolOutput::Text {
                text: "synthetic result".into(),
            },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        },
        finished_at_ms: Some(TIME),
        tags_v1: None,
        media: Vec::new(),
    })
}

fn facts(ordinal: u64, mid: &str, run: Option<&str>, native: bool) -> EntryFacts {
    EntryFacts {
        reply_cleaning: None,
        ordinal,
        written_at_ms: Some(TIME),
        tag_base: ordinal * 10,
        notice: None,
        usage: None,
        generated_under: None,
        native,
        render_tags: false,
        clean_reply: false,
        mid: mid.into(),
        run_id: run.map(Into::into),
        created_at_ms: Some(TIME),
        delivery_mode: None,
        delivery_tool_call_id: None,
        client_message_id: None,
        sender: None,
        marks: None,
        no_display_facts: None,
        reasoning_summaries: Vec::new(),
        rich_ui: None,
        reply_method: None,
        imported_display: None,
        changed_by: Vec::new(),
        turn_end_word: None,
        runner_tag_base: None,
        legacy_view_seq: None,
        send_id: None,
        named_speaker: None,
        kept_notice: None,
        notices: Vec::new(),
    }
}

fn principal(module: &str) -> Value {
    json!({"kind": "reserved", "module_id": module})
}

fn opening(run: &str, contract: bool) -> Box<RunStart> {
    let Record::RunStart(mut start) = start(run, contract) else {
        unreachable!()
    };
    start.origin = Some(json!({"kind": "fresh"}));
    start
}

fn entry_facts(
    ordinal: u64,
    mid: &str,
    run: Option<&str>,
    sender: Option<&str>,
    marks: Option<Value>,
) -> Record {
    let mut entry = facts(ordinal, mid, run, false);
    entry.sender = sender.map(Into::into);
    entry.named_speaker = marks_name_speaker(marks.as_ref());
    entry.marks = marks.map(Into::into);
    Record::EntryFacts(entry.into())
}

fn linked_input(placement: Placement, receipt: Option<u64>, submission: Option<&str>) -> Record {
    let role = if placement == Placement::DeliveredTurnSystem {
        Role::System
    } else {
        Role::User
    };
    let Record::Input(mut input) = input(RUN, role, placement) else {
        unreachable!()
    };
    input.receipt_seq = receipt;
    input.submission_id = submission.map(Into::into);
    Record::Input(input)
}

fn queued(id: &str, receipt: Value, marks: Option<Value>) -> Record {
    Record::QueuedSend(QueuedSend {
        refuse_spend_limit: None,
        replaces_send_id: None,
        wait_for_account: None,
        submission_id: id.into(),
        send_id: None,
        input: Vec::new(),
        setup: Vec::new(),
        written_at_ms: Some(TIME),
        ts_ms: Some(TIME),
        request: None,
        receipt: Some(receipt.into()),
        delivery: None,
        media: Vec::new(),
        message_marks: marks,
        named_speaker: None,
        kept_notice: None,
    })
}

fn steer(sender: Option<Value>, marks: Option<Value>) -> Record {
    Record::Steer(Steer {
        input: Vec::new(),
        written_at_ms: Some(TIME),
        tags_v1: None,
        receipt: sender.map(|sender| json!({"sent_by": sender}).into()),
        media: Vec::new(),
        named_speaker: marks_name_speaker(marks.as_ref()),
        message_marks: marks,
        kept_notice: None,
    })
}

fn delivery(id: &str, mode: &str, mid: Option<&str>) -> Record {
    Record::Delivery(Delivery {
        submission_id: id.into(),
        run_id: RUN.into(),
        mode: mode.into(),
        input: Vec::new(),
        tool_call_id: None,
        appended_text: None,
        written_at_ms: Some(TIME),
        tags_v1: None,
        input_listed: None,
        message: mid.map(|mid| DeliveredMessage {
            mid: Some(mid.into()),
            call_key: None,
        }),
    })
}

fn step_start(step_id: u64) -> StepStart {
    StepStart {
        run_id: RUN.into(),
        step_id,
        mid: None,
        started_at_ms: Some(TIME),
        account_ref: None,
        steers: Vec::new(),
        answer_check: None,
    }
}
