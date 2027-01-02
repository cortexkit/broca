//! Generated values of every stored type, for the property tests. A value is generated from a
//! byte string, as a fuzz input is read, so proptest shrinks a failing case by shrinking its
//! bytes, and every field takes the shapes that break codecs: absent and zero, empty and long
//! strings and bytes, base64 runs of either alphabet, and the largest numbers.

use std::collections::BTreeMap;

use broca_protocol::caller::{PauseReason, RunFinishReason};
use broca_protocol::content::{
    ContentBlock, EncryptedReasoningFormat, FinishReason, MediaKind, MediaRef, Message, Role,
    TextProviderFormat, TextProviderState, ToolCall, ToolOutput, ToolOutputPart, ToolResult,
};
use broca_protocol::ids::{MessageId, ToolCallId};
use broca_protocol::request::ModelHandle;
use broca_protocol::usage::Usage;

use super::Input;
use crate::codec::{ByteBuf, Digest, Id128};

/// The source a value is generated from.
pub struct G<'a> {
    input: Input<'a>,
    /// How deep the JSON value being generated is nested.
    depth: u32,
}

impl<'a> G<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self {
            input: Input::new(bytes),
            depth: 0,
        }
    }

    pub fn byte(&mut self) -> u8 {
        self.input.byte()
    }

    pub fn flag(&mut self) -> bool {
        self.byte() & 1 == 1
    }

    /// A collection's length: empty or short mostly, sometimes longer.
    pub fn len(&mut self) -> usize {
        match self.byte() % 16 {
            0..=5 => 0,
            6..=12 => 1 + usize::from(self.byte() % 3),
            _ => 4 + usize::from(self.byte() % 5),
        }
    }

    fn u64(&mut self) -> u64 {
        self.input.u64()
    }

    fn bytes(&mut self) -> Vec<u8> {
        match self.byte() % 6 {
            0 => Vec::new(),
            1 => vec![0; 1 + usize::from(self.byte())],
            2 => (0..=255).collect(),
            _ => self.input.chunk().to_vec(),
        }
    }
}

/// A type values can be generated for.
pub trait Gen: Sized {
    fn gen(g: &mut G<'_>) -> Self;
}

/// A generated value of the type the context asks for.
pub fn gen<T: Gen>(g: &mut G<'_>) -> T {
    T::gen(g)
}

macro_rules! unsigned {
    ($($ty:ty),*) => {$(
        impl Gen for $ty {
            fn gen(g: &mut G<'_>) -> Self {
                match g.byte() % 8 {
                    0 => 0,
                    1 => 1,
                    2 => <$ty>::MAX,
                    3 => <$ty>::MAX - 1,
                    4 => g.byte().into(),
                    5 => (1 << (<$ty>::BITS - 1)),
                    _ => g.u64() as $ty,
                }
            }
        }
    )*};
}
unsigned!(u16, u32, u64);

impl Gen for bool {
    fn gen(g: &mut G<'_>) -> Self {
        g.flag()
    }
}

impl Gen for () {
    fn gen(_: &mut G<'_>) -> Self {}
}

const STANDARD: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const URL_SAFE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// `bytes` as padded base64 in `alphabet`.
fn base64(bytes: &[u8], alphabet: &[u8; 64]) -> String {
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for i in 0..4 {
            out.push(if i <= chunk.len() {
                alphabet[((n >> (18 - 6 * i)) & 63) as usize] as char
            } else {
                '='
            });
        }
    }
    out
}

impl Gen for broca_protocol::text::Text {
    fn gen(g: &mut G<'_>) -> Self {
        String::gen(g).into()
    }
}

impl Gen for String {
    fn gen(g: &mut G<'_>) -> Self {
        match g.byte() % 10 {
            0 | 1 => String::new(),
            2 => "a".repeat(1 + usize::from(g.byte() % 8)),
            3 => "é😀\u{0}\"\\\n\u{7f}\u{2028}".into(),
            4 => "long ".repeat(64 + usize::from(g.byte())),
            // Opaque provider text: a base64 run of either alphabet, long enough to be stored as
            // bytes, with text around it that may itself be base64 characters.
            5 | 6 => {
                let alphabet = if g.flag() { STANDARD } else { URL_SAFE };
                let mut bytes: Vec<u8> = (0..48 + usize::from(g.byte()))
                    .map(|i| (i as u8).wrapping_mul(37) ^ g.byte())
                    .collect();
                if g.flag() {
                    bytes.pop();
                }
                let before =
                    ["", "sig:", "A", "{\"encrypted_content\":\""][usize::from(g.byte() % 4)];
                let after = ["", "\"}", "Z", "=x"][usize::from(g.byte() % 4)];
                format!("{before}{}{after}", base64(&bytes, alphabet))
            }
            // Base64 characters whose run doesn't re-encode exactly: stays text.
            7 => "QUJD".repeat(17) + "R",
            _ => String::from_utf8_lossy(g.input.chunk()).into_owned(),
        }
    }
}

impl Gen for crate::OpeningAgentId {
    fn gen(g: &mut G<'_>) -> Self {
        Self::new(&String::gen(g)).unwrap_or_else(|_| Self::new("a").unwrap())
    }
}

impl Gen for ByteBuf {
    fn gen(g: &mut G<'_>) -> Self {
        ByteBuf(g.bytes())
    }
}

impl Gen for Digest {
    fn gen(g: &mut G<'_>) -> Self {
        let first = g.byte();
        Digest(std::array::from_fn(|i| first.wrapping_add(i as u8)))
    }
}

impl Gen for Id128 {
    fn gen(g: &mut G<'_>) -> Self {
        let first = g.byte();
        Id128(std::array::from_fn(|i| first.wrapping_mul(i as u8 + 1)))
    }
}

impl<T: Gen> Gen for Option<T> {
    fn gen(g: &mut G<'_>) -> Self {
        g.flag().then(|| T::gen(g))
    }
}

impl<T: Gen> Gen for Vec<T> {
    fn gen(g: &mut G<'_>) -> Self {
        (0..g.len()).map(|_| T::gen(g)).collect()
    }
}

impl<T: Gen> Gen for Box<T> {
    fn gen(g: &mut G<'_>) -> Self {
        Box::new(T::gen(g))
    }
}

impl<T: Gen> Gen for std::sync::Arc<T> {
    fn gen(g: &mut G<'_>) -> Self {
        std::sync::Arc::new(T::gen(g))
    }
}

impl<T: Gen> Gen for crate::interned::Interned<T> {
    fn gen(g: &mut G<'_>) -> Self {
        T::gen(g).into()
    }
}

impl Gen for crate::interned::Interned<str> {
    fn gen(g: &mut G<'_>) -> Self {
        String::gen(g).into()
    }
}

impl Gen for crate::interned::SharedJson {
    fn gen(g: &mut G<'_>) -> Self {
        serde_json::Value::gen(g).into()
    }
}

impl Gen for broca_protocol::json::Json {
    fn gen(g: &mut G<'_>) -> Self {
        Self::from_value(&serde_json::Value::gen(g))
    }
}

impl Gen for serde_json::Value {
    fn gen(g: &mut G<'_>) -> Self {
        use serde_json::Value;
        let leaf = g.depth >= 3;
        match g.byte() % if leaf { 6 } else { 8 } {
            0 => Value::Null,
            1 => Value::Bool(g.flag()),
            2 => Value::from(u64::gen(g)),
            3 => Value::from(-(i64::from(u32::gen(g))) - 1),
            4 => {
                let float = f64::from_bits(g.u64());
                let float = if float.is_finite() { float } else { -0.0 };
                serde_json::Number::from_f64(float).map_or(Value::Null, Value::Number)
            }
            5 => Value::String(String::gen(g)),
            6 => {
                g.depth += 1;
                let items = (0..g.len()).map(|_| Value::gen(g)).collect();
                g.depth -= 1;
                Value::Array(items)
            }
            _ => {
                g.depth += 1;
                let map = (0..g.len())
                    .map(|_| (String::gen(g), Value::gen(g)))
                    .collect::<serde_json::Map<_, _>>();
                g.depth -= 1;
                Value::Object(map)
            }
        }
    }
}

/// A generated value of one of a field-less enum's variants.
macro_rules! variants {
    ($ty:ty: $($variant:expr),+ $(,)?) => {
        impl Gen for $ty {
            fn gen(g: &mut G<'_>) -> Self {
                let all = [$($variant),+];
                all[usize::from(g.byte()) % all.len()]
            }
        }
    };
}

/// A generated value of a struct, field by field, every field generated for its own type.
macro_rules! fields {
    ($ty:ident { $($field:ident),* $(,)? } $(runtime { $($runtime:ident),* $(,)? })? $(then $adjust:expr)? $(=> $finish:path)?) => {
        impl $crate::fuzzing::gen::Gen for $ty {
            fn gen(g: &mut $crate::fuzzing::gen::G<'_>) -> Self {
                let value = $ty {
                    $($field: $crate::fuzzing::gen::gen(g),)*
                    $($($runtime: Default::default(),)*)?
                };
                $(let value = $finish(value, g);)?
                $(let value = ($adjust)(value);)?
                value
            }
        }
    };
}
pub(crate) use fields;

pub(crate) fn plain_notice(notice: &mut Option<crate::record::Notice>) {
    if let Some(notice) = notice {
        notice.answer_check = None;
    }
}

variants!(Role: Role::System, Role::User, Role::Assistant, Role::Tool);
variants!(MediaKind: MediaKind::Image, MediaKind::Document, MediaKind::Audio, MediaKind::Video);
variants!(
    EncryptedReasoningFormat: EncryptedReasoningFormat::OpenAiResponses,
    EncryptedReasoningFormat::OpenAiResponsesChatgpt,
    EncryptedReasoningFormat::OpenRouter,
);
variants!(
    TextProviderFormat: TextProviderFormat::OpenAiResponses,
    TextProviderFormat::OpenAiResponsesChatgpt,
    TextProviderFormat::Gemini,
    TextProviderFormat::GoogleCodeAssist,
);
variants!(
    FinishReason: FinishReason::Stop,
    FinishReason::Length,
    FinishReason::ToolCalls,
    FinishReason::ContentFilter,
    FinishReason::Error,
    FinishReason::Other,
);
variants!(
    RunFinishReason: RunFinishReason::Completed,
    RunFinishReason::MaxSteps,
    RunFinishReason::BudgetExhausted,
    RunFinishReason::ContextCeiling,
    RunFinishReason::Cancelled,
    RunFinishReason::Interrupted,
    RunFinishReason::Error,
    RunFinishReason::TransformUnavailable,
);
variants!(
    PauseReason: PauseReason::AuthRequired,
    PauseReason::Restart,
    PauseReason::AccountLimit,
    PauseReason::ToolHeld,
);

impl Gen for MessageId {
    fn gen(g: &mut G<'_>) -> Self {
        MessageId(gen(g))
    }
}

impl Gen for ToolCallId {
    fn gen(g: &mut G<'_>) -> Self {
        ToolCallId(gen(g))
    }
}

impl Gen for ModelHandle {
    fn gen(g: &mut G<'_>) -> Self {
        ModelHandle {
            provider_module_id: gen(g),
            model_id: gen(g),
        }
    }
}

impl Gen for Usage {
    fn gen(g: &mut G<'_>) -> Self {
        Usage {
            input_tokens: gen(g),
            cached_input_tokens: gen(g),
            cache_write_tokens: gen(g),
            cache_write_5m_tokens: gen(g),
            cache_write_1h_tokens: gen(g),
            output_tokens: gen(g),
            reasoning_tokens: gen(g),
        }
    }
}

impl Gen for MediaRef {
    fn gen(g: &mut G<'_>) -> Self {
        let kind: MediaKind = gen(g);
        // Only images have dimensions, and an image has both.
        let (width, height) = if kind == MediaKind::Image {
            (Some(gen(g)), Some(gen(g)))
        } else {
            (None, None)
        };
        MediaRef {
            kind,
            mime: gen(g),
            byte_size: gen(g),
            sha256: gen(g),
            width,
            height,
        }
    }
}

impl Gen for TextProviderState {
    fn gen(g: &mut G<'_>) -> Self {
        TextProviderState {
            format: gen(g),
            data: gen(g),
        }
    }
}

impl Gen for ToolCall {
    fn gen(g: &mut G<'_>) -> Self {
        ToolCall {
            tool_call_id: gen(g),
            tool_name: gen(g),
            input: gen(g),
            thought_signature: gen(g),
            provider_state: gen(g),
        }
    }
}

impl Gen for ToolOutputPart {
    fn gen(g: &mut G<'_>) -> Self {
        if g.flag() {
            ToolOutputPart::Text { text: gen(g) }
        } else {
            ToolOutputPart::Media { media: gen(g) }
        }
    }
}

impl Gen for ToolOutput {
    fn gen(g: &mut G<'_>) -> Self {
        match g.byte() % 5 {
            0 => ToolOutput::Text { text: gen(g) },
            1 => ToolOutput::Json { value: gen(g) },
            2 => ToolOutput::Parts { parts: gen(g) },
            3 => ToolOutput::Denied { reason: gen(g) },
            _ => ToolOutput::Error {
                message: gen(g),
                module: gen(g),
                code: gen(g),
                detail: gen(g),
                nothing_sent: gen(g),
                retry: gen(g),
            },
        }
    }
}

impl Gen for ToolResult {
    fn gen(g: &mut G<'_>) -> Self {
        ToolResult {
            tool_call_id: gen(g),
            output: gen(g),
            cut: None,
            provider_error_code: None,
            is_error: gen(g),
            refused: gen(g),
        }
    }
}

impl Gen for ContentBlock {
    fn gen(g: &mut G<'_>) -> Self {
        match g.byte() % 9 {
            0 => ContentBlock::Media(gen(g)),
            1 => ContentBlock::Text { text: gen(g) },
            2 => ContentBlock::TextWithState {
                text: gen(g),
                provider_state: gen(g),
            },
            3 => ContentBlock::Reasoning {
                text: gen(g),
                signature: gen(g),
            },
            4 => ContentBlock::RedactedReasoning {
                data: gen(g),
                provider_format: gen(g),
            },
            5 => ContentBlock::ToolCall(gen(g)),
            6 => ContentBlock::ToolResult(gen(g)),
            7 => ContentBlock::ProviderItem {
                data: gen(g),
                provider_format: gen(g),
            },
            _ => ContentBlock::ProviderFallback {
                from_model: gen(g),
                to_model: gen(g),
                raw: gen(g),
            },
        }
    }
}

impl Gen for Message {
    fn gen(g: &mut G<'_>) -> Self {
        // `ordinal` and `tags` are derived when a prompt is assembled and never stored, so a
        // stored message always has them unset.
        let mut message = Message::new(gen(g), gen(g));
        message.turn_system = gen(g);
        message.cache_prefix_blocks = gen(g);
        message.origin = gen(g);
        message
    }
}

impl<K: Gen + Ord, V: Gen> Gen for BTreeMap<K, V> {
    fn gen(g: &mut G<'_>) -> Self {
        (0..g.len()).map(|_| (gen(g), gen(g))).collect()
    }
}

// The records of a session log.

mod records {
    use super::{gen, plain_notice, Gen, ToolResult, G};
    use crate::prune::{OpaqueField, PrunedOpaque};
    use crate::record::*;

    variants!(
        Placement: Placement::RunInput,
        Placement::Steer,
        Placement::Delivered,
        Placement::BudgetNudge,
        Placement::Imported,
        Placement::DeliveredTurnSystem,
        Placement::DamageNotice,
        Placement::AnswerCheck,
    );
    variants!(
        PartKind: PartKind::Tools,
        PartKind::ProviderAnswer,
        PartKind::SystemText,
        PartKind::Plan,
        PartKind::RoutedPlan,
        PartKind::Declarations,
        PartKind::ResponseFormat,
        PartKind::GlobalSystem,
        PartKind::RenderConfig,
    );
    variants!(
        CallOutcome: CallOutcome::Completed,
        CallOutcome::Unknown,
        CallOutcome::Interrupted,
        CallOutcome::MaxSteps,
        CallOutcome::NotDispatched,
    );
    variants!(BudgetFiring: BudgetFiring::Nudge, BudgetFiring::Finalize);
    variants!(
        Unanswered: Unanswered::Denied,
        Unanswered::NotExecuted,
        Unanswered::Interrupted,
        Unanswered::Cancelled,
    );
    variants!(CancelPoint: CancelPoint::Now, CancelPoint::StepBoundary);
    variants!(
        ForkEvent: ForkEvent::Prepared,
        ForkEvent::AskStarted,
        ForkEvent::AskUsage,
        ForkEvent::AskFinished,
        ForkEvent::AskRefused,
        ForkEvent::Ended,
        ForkEvent::Revoked,
        ForkEvent::Released,
        ForkEvent::Billed,
    );
    variants!(RetentionEvent: RetentionEvent::Set, RetentionEvent::Released);
    variants!(PlanNoteKind: PlanNoteKind::System, PlanNoteKind::ToolRemoval, PlanNoteKind::ToolAddition, PlanNoteKind::ToolRestored);
    variants!(
        PersistentNoteKind: PersistentNoteKind::ApiRenewal,
        PersistentNoteKind::DeadlineRenewal,
        PersistentNoteKind::TimeReminder,
        PersistentNoteKind::ModeInstructions,
        PersistentNoteKind::TurnBudget,
    );
    variants!(
        ChangeKind: ChangeKind::Cut,
        ChangeKind::LedgerSeal,
        ChangeKind::Revert,
        ChangeKind::Cold,
        ChangeKind::Recover,
    );
    variants!(
        OpaqueField: OpaqueField::ReasoningSignature,
        OpaqueField::RedactedReasoningData,
        OpaqueField::TextProviderState,
        OpaqueField::ToolCallThoughtSignature,
    );

    crate::fuzzing::gen::fields!(PrunedOpaque {
        block,
        field,
        size,
        digest
    });
    impl Gen for Notice {
        fn gen(g: &mut G<'_>) -> Self {
            if g.flag() {
                Self {
                    sender: "broca".into(),
                    template: None,
                    answer_check: Some(true),
                }
            } else {
                Self {
                    sender: gen(g),
                    template: gen(g),
                    answer_check: None,
                }
            }
        }
    }
    crate::fuzzing::gen::fields!(Input {
        run_id,
        placement,
        message,
        written_at_ms,
        submission_id,
        notice,
        tags_v1,
        receipt_seq,
        pruned,
        media,
    } then |mut input: Input| {
        plain_notice(&mut input.notice);
        input
    });
    crate::fuzzing::gen::fields!(Assistant {
        run_id,
        step_id,
        provider_message_id,
        message,
        usage,
        written_at_ms,
        last_content_at_ms,
        tags_v1,
        budget_finalize,
        pruned,
        fallback_reasoning,
    });
    crate::fuzzing::gen::fields!(ToolReply {
        run_id,
        batch_id,
        result,
        finished_at_ms,
        tags_v1,
        media,
    });
    crate::fuzzing::gen::fields!(MediaObject {
        part,
        log,
        generation,
        seq
    });
    crate::fuzzing::gen::fields!(InputMedia {
        block,
        part,
        log,
        generation,
        seq
    });
    crate::fuzzing::gen::fields!(SendMedia {
        message,
        block,
        part,
        log,
        generation,
        seq
    });
    crate::fuzzing::gen::fields!(ImportedIds {
        log,
        generation,
        seq
    });
    crate::fuzzing::gen::fields!(ImportedId { mid, ordinal });
    crate::fuzzing::gen::fields!(ImportedIdMap { ids });
    crate::fuzzing::gen::fields!(ImportedMove {
        mid,
        ordinal,
        finished_summary
    });
    crate::fuzzing::gen::fields!(ImportReceipt {
        import_id,
        digest,
        shape,
        moves,
        imported_messages,
        dropped_system_messages,
        sealed_move,
        move_id,
    });
    crate::fuzzing::gen::fields!(SealedMove {
        reader,
        preset,
        provider,
        model,
        variant,
        id,
        messages,
        bytes,
        sha256,
    });
    crate::fuzzing::gen::fields!(TurnFacts { ordinal, calls });
    crate::fuzzing::gen::fields!(CallDisplayFact {
        finished_at_ms,
        outcome,
        output_bytes,
    });
    crate::fuzzing::gen::fields!(CallFacts {
        tool_call_id,
        call_key,
        schema_pin,
        carrier,
        dispatched_to,
        dispatched_at_ms,
        finished_at_ms,
        unanswered,
        tool_route,
        display_fact,
    });
    crate::fuzzing::gen::fields!(ResultAppend {
        run_id,
        tool_call_id,
        text,
        notice,
        written_at_ms,
        send_id,
        ride,
    } then |mut append: ResultAppend| {
        plain_notice(&mut append.notice);
        append
    });
    variants!(RideForm: RideForm::Append);
    crate::fuzzing::gen::fields!(RideEnvelope {
        call_key,
        sender,
        forms,
        form,
        speaks_for,
        named_speaker,
    });
    crate::fuzzing::gen::fields!(StepUsage {
        prompt_tokens,
        cache_read_tokens,
        cache_write_tokens,
        output_tokens,
        reasoning_tokens,
    });
    crate::fuzzing::gen::fields!(ViewRef { version, checksum });
    crate::fuzzing::gen::fields!(EntryFacts {
        send_id,
        ordinal,
        written_at_ms,
        tag_base,
        notice,
        usage,
        generated_under,
        native,
        render_tags,
        clean_reply,
        mid,
        run_id,
        created_at_ms,
        delivery_mode,
        delivery_tool_call_id,
        client_message_id,
        sender,
        marks,
        no_display_facts,
        reasoning_summaries,
        rich_ui,
        reply_method,
        notices,
        runner_tag_base,
        legacy_view_seq,
        named_speaker,
        kept_notice,
        changed_by,
        turn_end_word,
    } runtime { imported_display, reply_cleaning } then |mut facts: EntryFacts| {
        if facts.has_answer_check_notice() {
            facts.native = true;
            if facts.run_id.as_deref().is_none_or(str::is_empty) {
                facts.run_id = Some("run".into());
            }
            facts.sender = None;
            facts.marks = None;
            facts.named_speaker = None;
            facts.kept_notice = None;
            facts.client_message_id = None;
            facts.send_id = None;
            facts.delivery_mode = None;
            facts.delivery_tool_call_id = None;
            facts.notices.clear();
        }
        facts
    });
    crate::fuzzing::gen::fields!(RideNotice {
        part,
        send_id,
        sender,
        call_key,
        text,
        speaks_for,
        named_speaker,
    });
    crate::fuzzing::gen::fields!(ReasoningSummary { part, text });
    crate::fuzzing::gen::fields!(RichUi {
        dialect,
        catalog_digest
    });
    crate::fuzzing::gen::fields!(PartRef { kind, digest });
    crate::fuzzing::gen::fields!(SetupStub {
        parts,
        model,
        tool_names,
        render_key,
    });
    crate::fuzzing::gen::fields!(RunStart {
        run_id,
        model,
        setup,
        renderer_version,
        submission_id,
        send_id,
        request_identity_digest,
        ts_ms,
        written_at_ms,
        session_class,
        retention_secs,
        title,
        context_limit,
        service_tier,
        route_decision_id,
        compaction_plan_version,
        auth_selection,
        run_choices,
        origin,
        principal,
        scope,
        hooks,
        keep_warm,
        on_restart,
        seeded,
        refusal_schedule,
        imported_ids,
        message_marks,
        named_speaker,
        kept_notice,
        render_identity,
    } runtime { model_follow, refuse_spend_limit });
    crate::fuzzing::gen::fields!(RunEnd {
        run_id,
        reason,
        usage,
        ts_ms,
        retries_used,
        interrupt_reason,
        error,
    });
    crate::fuzzing::gen::fields!(StepStart {
        run_id,
        step_id,
        mid,
        started_at_ms,
        account_ref,
        steers,
        answer_check,
    } then |mut start: StepStart| {
        start.answer_check = start.answer_check.map(|_| true);
        start
    });
    crate::fuzzing::gen::fields!(SteerPlace { seq, mid });
    crate::fuzzing::gen::fields!(StepEnd {
        run_id,
        step_id,
        usage,
        finish_reason,
        retries_used,
        service_tier_used,
        speed_used,
        call_count,
        fallback,
        hooks,
        budget_finalize,
        total_usage,
        stop_met,
        limiting_stop_met,
        by_model,
        estimated,
        stopped,
    });
    crate::fuzzing::gen::fields!(ModelStepUsage {
        provider,
        model,
        variant,
        usage,
    });
    crate::fuzzing::gen::fields!(Attempt {
        run_id,
        step_id,
        attempt,
        attempt_id,
        outcome,
        http_status,
        request_body_len,
        request_body_sha256,
        response_body_len,
        response_body_sha256,
        ts_ms,
        sent_at_ms,
        first_content_at_ms,
        last_content_at_ms,
        transport,
        served_account_ref,
        billing,
        telemetry,
        reached_cache,
        requested_cache_ttl_ms,
        tools_digest,
        system_digest,
        signed_floor,
        removed_reasoning,
        stopped_usage,
        estimated,
        stopped_after_start,
    } runtime { prepaid_refusal });
    crate::fuzzing::gen::fields!(RemovedReasoning { mid, part });
    crate::fuzzing::gen::fields!(BatchStart {
        run_id,
        batch_id,
        step_id,
        planned,
        mid,
        shown_tags
    });
    crate::fuzzing::gen::fields!(TagRange { first, last });
    crate::fuzzing::gen::fields!(BatchEnd { run_id, batch_id });
    crate::fuzzing::gen::fields!(ToolIntent {
        run_id,
        batch_id,
        tool_call_id,
        tool_name,
        module_id,
        args_digest,
        args,
        call_key,
        approval_digest,
        dispatched_at_ms,
        schema_pin,
        hooks,
        key_derived,
        tool_route,
        wake_at_ms,
    });
    crate::fuzzing::gen::fields!(ToolOutcome {
        run_id,
        batch_id,
        tool_call_id,
        outcome,
        result_digest,
        is_error,
        reason,
        finished_at_ms,
        detail,
        hooks,
        call_key,
        yielded_by,
        unsent_intent_key,
        display_fact,
        activity_watermark_ms,
    });
    crate::fuzzing::gen::fields!(OutcomeDisplayFact {
        finished_at_ms,
        outcome,
        output_bytes,
        unanswered,
    });
    crate::fuzzing::gen::fields!(Compaction { version, body });
    crate::fuzzing::gen::fields!(Marker {
        view_version,
        first_kept_mid,
        first_kept_ordinal,
        checkpoint,
        harness,
        session,
    });
    crate::fuzzing::gen::fields!(View {
        version,
        checksum,
        edits,
        built_through,
        new_signed,
        applied_by
    });
    crate::fuzzing::gen::fields!(ViewApplied {
        step_id,
        version,
        checksum,
        head_kept,
    });
    crate::fuzzing::gen::fields!(QueuedSend {
        submission_id,
        send_id,
        input,
        setup,
        written_at_ms,
        ts_ms,
        request,
        receipt,
        delivery,
        media,
        message_marks,
        named_speaker,
        kept_notice,
    } runtime { wait_for_account, replaces_send_id, refuse_spend_limit } => queued_send_evidence);

    fn queued_send_evidence(mut send: QueuedSend, g: &mut G<'_>) -> QueuedSend {
        if send.send_id.as_deref().is_some_and(|s| !s.is_empty()) && g.flag() {
            send.wait_for_account = Some(true);
        }
        if !send.submission_id.is_empty() && g.flag() {
            if let Some(id) = send.send_id.as_deref().filter(|id| !id.is_empty()) {
                send.delivery = Some("selected_turn".into());
                send.replaces_send_id = Some(format!("previous-{id}"));
                send.request = Some(serde_json::json!({
                    "model": { "model_id": "fixture", "provider_module_id": "fixture-provider" },
                    "service_tier_level": null,
                }).into());
            }
        }
        send
    }
    crate::fuzzing::gen::fields!(SessionRefresh {
        generation,
        policy,
        run_in_progress,
        applies_from_next_run,
        setup,
        manifest,
        selection,
        refetch,
        system_note,
        accepted_at_ms,
    } runtime { model_timing });
    crate::fuzzing::gen::fields!(StructuredResult { run_id, result });
    crate::fuzzing::gen::fields!(Resumed {
        run_id,
        resumed_from_seq,
        messages,
        model_steps,
        tool_results,
        redone,
        indeterminate,
        terminal_batch,
    });
    crate::fuzzing::gen::fields!(Redo {
        step_id,
        tool_call_id
    });
    impl Gen for Pause {
        fn gen(g: &mut G<'_>) -> Self {
            Self {
                run_id: gen(g),
                reason: gen(g),
                ts_ms: gen(g),
                error: gen(g),
                account_limit: gen(g),
                spend_limit: None,
                unsettled: None,
                routing_admission: None,
            }
        }
    }
    crate::fuzzing::gen::fields!(ToolHeld {
        batch_id,
        tool_call_id,
        call_key,
        module,
        reason,
        detail_digest,
        held_at_ms,
        sequential,
    });
    crate::fuzzing::gen::fields!(BudgetFire {
        run_id,
        firing,
        threshold,
        ordinal,
        caller_text,
        tags_v1,
        nudge_index,
    });
    crate::fuzzing::gen::fields!(Steer {
        input,
        written_at_ms,
        tags_v1,
        receipt,
        media,
        message_marks,
        named_speaker,
        kept_notice,
    });
    crate::fuzzing::gen::fields!(Delivery {
        submission_id,
        run_id,
        mode,
        input,
        tool_call_id,
        appended_text,
        written_at_ms,
        tags_v1,
        input_listed,
        message,
    });
    crate::fuzzing::gen::fields!(DeliveredMessage { mid, call_key });
    crate::fuzzing::gen::fields!(Retraction {
        submission_id,
        failure,
        ended
    });
    crate::fuzzing::gen::fields!(QueueEnd { reason, at_ms });
    crate::fuzzing::gen::fields!(SendEnded {
        submission_id,
        reason
    });
    crate::fuzzing::gen::fields!(DeliveryOrdered {
        submission_id,
        order,
        sent_by
    });
    crate::fuzzing::gen::fields!(SendPromoted {
        request_id,
        caller,
        send_id,
        submission_id,
        outcome,
        reason,
        run_id,
        at_ms
    });
    variants!(
        PromoteOutcome: PromoteOutcome::Promoted,
        PromoteOutcome::Delivered,
        PromoteOutcome::NotPromoted,
        PromoteOutcome::NotQueued,
    );
    crate::fuzzing::gen::fields!(SendWaiting {
        submission_id,
        reason,
        first_refused_ms,
        waiting,
        at_ms
    });
    variants!(SendWaitReason: SendWaitReason::CredentialVaultUnavailable, SendWaitReason::SpendCheck,);
    variants!(AccountWaitReason:
        AccountWaitReason::AccountLimit,
        AccountWaitReason::AccountFree,
        AccountWaitReason::ConcurrencyFull,
        AccountWaitReason::RoutingHold,
        AccountWaitReason::AuthRequired,
    );
    impl Gen for AccountWait {
        fn gen(g: &mut G<'_>) -> Self {
            let reason = AccountWaitReason::gen(g);
            Self {
                submission_id: gen(g),
                since_ms: gen(g),
                cause_since_ms: gen(g),
                reason,
                next_ms: account_next_ms(reason, g),
                pool_reset: gen(g),
            }
        }
    }

    pub(super) fn account_question(admission_id: &str) -> AccountQuestion {
        let mut question: serde_json::Value = serde_json::from_str(include_str!(
            "../record/account_question/account_question.golden.json"
        ))
        .unwrap();
        question["admission"]["params"]["admission_id"] = admission_id.into();
        <AccountQuestion as crate::codec::Value>::read(crate::codec::Raw::Len(
            question.to_string().as_bytes(),
        ))
        .unwrap()
    }

    impl Gen for QueuedAdmission {
        fn gen(g: &mut G<'_>) -> Self {
            let run = format!("fixture-{}", u64::gen(g));
            let admission_id = broca_records::admission_id::second_admission_id(&run, u64::gen(g));
            Self {
                submission_id: format!("sub-{run}"),
                previous_id: g.flag().then_some(run),
                question: Box::new(account_question(&admission_id)),
            }
        }
    }

    impl Gen for QueuedSpendRetry {
        fn gen(g: &mut G<'_>) -> Self {
            let run = format!("fixture-{}", u64::gen(g));
            let first = u64::gen(g);
            let deadline = first.saturating_add(u16::gen(g) as u64 % 30_001);
            QueuedSpendRetry::new(
                format!("sub-{run}"),
                account_question(&run),
                format!("fixture choice {}", u64::gen(g)),
                first,
                deadline,
                deadline,
            )
            .unwrap()
        }
    }

    impl Gen for BillingBinding {
        fn gen(g: &mut G<'_>) -> Self {
            let id = |g: &mut G<'_>| g.flag().then(|| format!("fixture-{}", u64::gen(g)));
            BillingBinding::new_unchecked(g.flag(), id(g), id(g), g.flag())
        }
    }

    impl Gen for StepSpendQuestion {
        fn gen(g: &mut G<'_>) -> Self {
            let phase = match u16::gen(g) % 3 {
                0 => StepSpendPhase::Lookup,
                1 => StepSpendPhase::Extension,
                _ => StepSpendPhase::Placement,
            };
            let mut terms = serde_json::json!({"kind": "model"});
            if g.flag() {
                terms["est_cost_nanos"] = u16::gen(g).into();
            }
            if phase == StepSpendPhase::Extension {
                terms["hold_id"] = format!("fixture-hold-{}", u64::gen(g)).into();
                terms["request_id"] = format!("fixture-extension-{}", u64::gen(g)).into();
            }
            StepSpendQuestion::new(
                StepSpendQuestionInput {
                    run_id: format!("fixture-run-{}", u64::gen(g)),
                    step_id: u64::gen(g).max(1),
                    placement_id: format!("fixture-placement-{}", u64::gen(g)),
                    issuer: "fixture-issuer".into(),
                    started_at_ms: u64::gen(g),
                    credential_id: "fixture-credential".into(),
                    phase,
                },
                &terms.to_string(),
            )
            .unwrap()
        }
    }

    pub(super) fn account_next_ms(reason: AccountWaitReason, g: &mut G<'_>) -> Option<u64> {
        if reason == AccountWaitReason::AuthRequired {
            None
        } else {
            gen(g)
        }
    }

    crate::fuzzing::gen::fields!(RestoreBoundary { at_ms });
    impl Gen for SessionHold {
        fn gen(g: &mut G<'_>) -> Self {
            Self {
                on: gen(g),
                rev: gen(g),
                reason: hold_reason(g),
                at_ms: gen(g),
            }
        }
    }

    pub(super) fn hold_reason(g: &mut G<'_>) -> Option<String> {
        const CHARS: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789_";
        g.flag().then(|| {
            (0..=g.byte() % 64)
                .map(|_| char::from(CHARS[usize::from(g.byte()) % CHARS.len()]))
                .collect()
        })
    }
    crate::fuzzing::gen::fields!(CeilingDecided { step_id, detail });
    crate::fuzzing::gen::fields!(OutputCapLowered {
        step_id,
        max_output_tokens,
        estimated_input_tokens,
        context_limit,
    });
    crate::fuzzing::gen::fields!(CancelRequest { run_id, at, reason });
    crate::fuzzing::gen::fields!(Event { name, run_id, body });
    crate::fuzzing::gen::fields!(WriterOpened {
        generation,
        opening_agent_id,
    });
    crate::fuzzing::gen::fields!(ChangeIntent { change, kind, cut });
    crate::fuzzing::gen::fields!(TranscriptReverted {
        change,
        from_seq,
        through_seq,
        ordinal,
        history_version,
        tag_high,
    });
    crate::fuzzing::gen::fields!(RecoveryCut {
        change,
        at,
        durable_bound,
        removed_from,
        removed_through,
        loss_aware,
        transcript_from,
        ordinal,
        history_version,
        unattributed_risk,
        saved,
    });
    crate::fuzzing::gen::fields!(ChangeAborted { change });
    crate::fuzzing::gen::fields!(StructuredDowngraded { run_id });
    crate::fuzzing::gen::fields!(Warmed {
        run_id,
        step_id,
        trigger,
        request_body_sha256,
        warm_body_sha256,
        usage,
        served_account_ref,
        sent_at_ms,
        ttl_ms,
        expires_at_ms,
        attempt_id,
        billing,
        ratelimit_headers,
        reached_cache,
        requested_cache_ttl_ms,
    });
    crate::fuzzing::gen::fields!(ConfigRefrozen {
        run_id,
        ts_ms,
        renderer_version,
        render_config,
        context_limit,
    });
    crate::fuzzing::gen::fields!(AuthRefrozen {
        run_id,
        ts_ms,
        auth_selection
    } runtime { replaces });
    crate::fuzzing::gen::fields!(StepRefused {
        run_id,
        step_id,
        usage,
        served_model,
        usage_iterations,
        discarded_blocks,
        schedule,
        ts_ms,
        by_model,
        category,
        credited,
    });
    crate::fuzzing::gen::fields!(Billed { run_id });
    crate::fuzzing::gen::fields!(RefreshPolicy {
        generation,
        policy,
        send_id,
    });
    crate::fuzzing::gen::fields!(PrefixFlush {
        send_id,
        pending_generation,
    });
    crate::fuzzing::gen::fields!(RefreshApplied {
        generation,
        applied_by,
        manifest_digest,
        composition_digest,
        absent_items,
        reason,
        at_step,
    } runtime { removals });
    crate::fuzzing::gen::fields!(CompactionEnrolled {
        through_ordinal,
        tag_floor,
        tag_high,
        overlay,
    });
    crate::fuzzing::gen::fields!(Moved {
        move_id,
        source_activity_ms,
        source_lineage,
    });
    crate::fuzzing::gen::fields!(Fork {
        fork_id,
        event,
        at_ms,
        ask_id,
        attempt,
        question,
        answer,
        finish,
        usage,
        principal,
        base,
        admission_id,
        idle_ms,
        retain_ms,
        detail,
        effort,
        effort_applied,
    });
    crate::fuzzing::gen::fields!(Retention {
        event,
        at_ms,
        policy
    });
    crate::fuzzing::gen::fields!(PlanNoteTool {
        name,
        description,
        input_schema
    });
    impl Gen for PlanNote {
        fn gen(g: &mut G<'_>) -> Self {
            let kind = PlanNoteKind::gen(g);
            let text = String::gen(g);
            Self {
                kind,
                text: if kind == PlanNoteKind::ToolRestored {
                    format!("Tool \"t{text}\" is now available.")
                } else {
                    text
                },
                form: String::gen(g),
                tool: Option::gen(g),
                tool_dispatch: Option::gen(g),
            }
        }
    }
    crate::fuzzing::gen::fields!(PlanNotes {
        generation,
        anchor,
        notes,
        refused_tools,
        model_key,
        blocks,
    } runtime { moved_tools });
    crate::fuzzing::gen::fields!(SessionAdopted {
        send_id,
        plan_identity,
        last_ordinal,
        opening,
        retention_policy,
        at_ms,
        request_plan_digest
    });
    crate::fuzzing::gen::fields!(SessionOpening {
        import_generation,
        principal,
        scope,
        setup,
        manifest
    });
    crate::fuzzing::gen::fields!(PersistentNote {
        run_id,
        anchor,
        kind,
        text,
        at_ms,
    });
    crate::fuzzing::gen::fields!(EnrollmentOverlayRef {
        log,
        generation,
        seq
    });
    crate::fuzzing::gen::fields!(EnrolledEntry {
        ordinal,
        tag_base,
        written_at_ms,
        suppressed,
        notice,
    } then |mut entry: EnrolledEntry| {
        plain_notice(&mut entry.notice);
        entry
    });
    crate::fuzzing::gen::fields!(EnrolledEntries { entries });

    pub(super) fn bounded_move_key(g: &mut G<'_>, max: usize) -> String {
        let text = String::gen(g);
        if text.is_empty() {
            "🗝".into()
        } else {
            text.chars().take(max).collect()
        }
    }

    /// Every record kind, in kind order: a record of kind `KINDS[n]` is generated by
    /// `record_of(n, ...)`.
    pub const KINDS: [u32; 72] = [
        1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78,
        79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93, 94, 95, 96, 97, 98, 99, 100,
        101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 115, 116, 117, 118,
        119, 120, 121, 122, 123, 124, 125,
    ];

    /// A generated record of the `n`th kind in [`KINDS`].
    pub fn record_of(n: usize, g: &mut G<'_>) -> Record {
        match n % KINDS.len() {
            0 => Record::Input(gen(g)),
            1 => Record::Assistant(gen(g)),
            2 => Record::ToolReply(gen(g)),
            3 => Record::ResultAppend(gen(g)),
            4 => Record::SetupStub(gen(g)),
            5 => Record::Compaction(gen(g)),
            6 => Record::Marker(gen(g)),
            7 => Record::EntryFacts(gen(g)),
            8 => Record::TurnFacts(gen(g)),
            9 => Record::PersistentNote(gen(g)),
            10 => Record::RunStart(gen(g)),
            11 => Record::RunEnd(gen(g)),
            12 => Record::StepStart(gen(g)),
            13 => Record::StepEnd(gen(g)),
            14 => Record::Attempt(gen(g)),
            15 => Record::BatchStart(gen(g)),
            16 => Record::BatchEnd(gen(g)),
            17 => Record::ToolIntent(gen(g)),
            18 => Record::ToolOutcome(gen(g)),
            19 => Record::QueuedSend(gen(g)),
            20 => Record::SessionRefresh(gen(g)),
            21 => Record::StructuredResult(gen(g)),
            22 => Record::Event(gen(g)),
            23 => Record::Pause(gen(g)),
            24 => Record::ToolHeld(gen(g)),
            25 => Record::BudgetFire(gen(g)),
            26 => Record::Steer(gen(g)),
            27 => Record::Delivery(gen(g)),
            28 => Record::CancelRequest(gen(g)),
            29 => Record::Retraction(gen(g)),
            30 => Record::SendEnded(gen(g)),
            31 => Record::DeliveryOrdered(gen(g)),
            32 => Record::View(gen(g)),
            33 => Record::ViewApplied(gen(g)),
            34 => Record::WriterOpened(gen(g)),
            35 => Record::ChangeIntent(gen(g)),
            36 => Record::ChangeAborted(gen(g)),
            37 => Record::TranscriptReverted(gen(g)),
            38 => Record::RecoveryCut(gen(g)),
            39 => Record::Resumed(gen(g)),
            40 => Record::CeilingDecided(gen(g)),
            41 => Record::OutputCapLowered(gen(g)),
            42 => Record::StructuredDowngraded(gen(g)),
            43 => Record::Warmed(gen(g)),
            44 => Record::ConfigRefrozen(gen(g)),
            45 => Record::AuthRefrozen(gen(g)),
            46 => Record::StepRefused(gen(g)),
            47 => Record::Billed(gen(g)),
            48 => Record::RefreshPolicy(gen(g)),
            49 => Record::PrefixFlush(gen(g)),
            50 => Record::RefreshApplied(gen(g)),
            51 => Record::CompactionEnrolled(gen(g)),
            52 => Record::Moved(gen(g)),
            53 => Record::Fork(gen(g)),
            54 => Record::Retention(gen(g)),
            55 => Record::PlanNotes(gen(g)),
            56 => Record::SessionAdopted(gen(g)),
            57 => Record::HarnessFrozen(HarnessFrozen {
                move_id: bounded_move_key(g, 128),
                request_key: bounded_move_key(g, 256),
            }),
            58 => Record::HarnessThawed(HarnessThawed {
                move_id: bounded_move_key(g, 128),
                request_key: bounded_move_key(g, 256),
            }),
            59 => {
                let result = ToolResult::gen(g);
                Record::HarnessHeldResult(
                    HarnessHeldResult {
                        run_id: gen(g),
                        batch_id: gen(g),
                        tool_call_id: result.tool_call_id.clone(),
                        module: gen(g),
                        call_key: gen(g),
                        event_id: gen(g),
                        result,
                        hooked: bool::gen(g).then(|| HookedHeldResult {
                            reason: gen(g),
                            hooks: gen(g),
                            unanswered: gen(g),
                        }),
                        media: Vec::new(),
                    }
                    .into(),
                )
            }
            60 => Record::HarnessExported(HarnessExported {
                package_id: bounded_move_key(g, 128),
                receipt: bool::gen(g).then(|| package(g)),
            }),
            61 => Record::SendPromoted(gen(g)),
            62 => Record::SendWaiting(gen(g)),
            63 => Record::RestoreBoundary(gen(g)),
            64 => Record::SessionHold(gen(g)),
            65 => Record::AccountWait(gen(g)),
            66 => Record::QueuedAdmission(gen(g)),
            67 => Record::QueuedSpendRetry(gen(g)),
            68 => Record::BillingBinding(gen(g)),
            69 => Record::StepSpendQuestion(gen(g)),
            70 => Record::ModelChange(Box::new(model_change(g))),
            _ => Record::KeySearch(Box::new(key_search(g))),
        }
    }

    /// Each stage has its own members and no other.
    fn key_search(g: &mut G<'_>) -> KeySearch {
        use KeySearchStage::*;
        let stage = [Asking, Placing, Returning, Over][usize::from(g.byte()) % 4];
        let terms = |g: &mut G<'_>| {
            let terms = serde_json::json!({"est_cost_nanos": u16::gen(g), "kind": "model"});
            crate::codec::Value::read(crate::codec::Raw::Len(terms.to_string().as_bytes())).unwrap()
        };
        let limit = |g: &mut G<'_>| -> broca_protocol::json::Json {
            serde_json::json!({"scope": "fixture", "later_member": u64::gen(g)}).into()
        };
        let admission_id = format!("fixture-admission-{}", u64::gen(g));
        KeySearch {
            run_id: format!("fixture-{}", u64::gen(g)),
            step_id: gen(g),
            round: u64::gen(g).max(1),
            terms: terms(g),
            limited: (0..g.byte() % 4)
                .map(|key| KeySearchLimit {
                    credential_id: format!("fixture-key-{key}"),
                    limit: limit(g),
                })
                .collect(),
            stage,
            question: (stage == Asking).then(|| {
                let question = include_str!("../record/key_search/question.json");
                let question: serde_json::Value = serde_json::from_str(question).unwrap();
                let question = question.to_string();
                let question = crate::codec::Raw::Len(question.as_bytes());
                let question = crate::codec::Value::read(question);
                Box::new(question.unwrap())
            }),
            grant: matches!(stage, Placing | Returning).then(|| {
                let held = g.flag();
                Box::new(KeySearchGrant {
                    auth_selection: serde_json::json!({
                        "credential_id": format!("fixture-key-{}", u64::gen(g)),
                        "account_decision": {"admission_id": &admission_id},
                    })
                    .into(),
                    admission_id,
                    hold_id: held.then(|| format!("fixture-hold-{}", u64::gen(g))),
                    issuer: held.then(|| "fixture-issuer".into()),
                })
            }),
            grant_terms: (stage == Placing).then(|| terms(g)),
            outcome: (stage == Over).then(|| {
                Box::new(KeySearchOutcome {
                    limit: g.flag().then(|| limit(g)),
                    keys_exhausted: g.flag().then_some(true),
                })
            }),
        }
    }

    fn model_change(g: &mut G<'_>) -> ModelChange {
        use ModelChangePhase::*;
        let run_id = format!("fixture-{}", u64::gen(g));
        let phase = [Asked, Sending, Done, Failed, Dropped][usize::from(g.byte()) % 5];
        ModelChange {
            run_id: run_id.clone(),
            generation: gen(g),
            phase,
            step_id: u64::gen(g).max(1),
            attempt: gen(g),
            at_ms: gen(g),
            question: (phase == Asked).then(|| Box::new(account_question(&run_id))),
            settings: (phase == Sending).then(|| {
                Box::new(RunSettings {
                    model: gen(g),
                    setup: gen(g),
                    renderer_version: gen(g),
                    render_identity: gen(g),
                    context_limit: gen(g),
                    service_tier: gen(g),
                    auth_selection: gen(g),
                    refusal_schedule: gen(g),
                    choices: None,
                    admission_id: Option::<u64>::gen(g).map(|unique| {
                        broca_records::admission_id::second_admission_id(&run_id, unique)
                    }),
                    render_key: gen(g),
                })
            }),
            causes: if phase == Failed {
                vec![serde_json::json!({"code": "fixture"})]
            } else {
                Vec::new()
            },
        }
    }

    pub(super) fn package(g: &mut G<'_>) -> HarnessPackage {
        HarnessPackage {
            request_key: bounded_move_key(g, 256),
            reader: bounded_move_key(g, 256),
            through_mid: bounded_move_key(g, 1_024),
            after: gen(g),
            bytes: gen(g),
            sha256: format!("{:02x}", g.byte()).repeat(32),
            entries: gen(g),
            media: gen(g),
            media_bytes: gen(g),
            created_at_ms: gen(g),
            sealed: gen(g),
        }
    }

    impl Gen for Record {
        fn gen(g: &mut G<'_>) -> Self {
            let n = usize::from(g.byte());
            record_of(n, g)
        }
    }
}

pub use records::{record_of, KINDS};

// The operational fold's state. The conversation fold's state has a private member, so its
// generator lives in `fold::conversation`.

mod operations {
    use super::{gen, Gen, G};
    use crate::fold::operations::*;
    use crate::record::{AccountWaitReason, HarnessExported, HarnessFrozen, Record};

    impl Gen for HarnessFreeze {
        fn gen(g: &mut G<'_>) -> Self {
            let mut operations = Operations::default();
            operations
                .apply(&Record::HarnessFrozen(HarnessFrozen {
                    move_id: super::records::bounded_move_key(g, 128),
                    request_key: super::records::bounded_move_key(g, 256),
                }))
                .unwrap();
            for number in 0..g.byte() % 3 {
                let mut receipt = super::records::package(g);
                receipt.request_key = format!("export-{number}");
                let package_id = format!("package-{number}");
                let released = bool::gen(g).then_some(None);
                for receipt in [Some(Some(receipt)), released].into_iter().flatten() {
                    let package_id = package_id.clone();
                    let exported = HarnessExported {
                        package_id,
                        receipt,
                    };
                    operations
                        .apply(&Record::HarnessExported(exported))
                        .unwrap();
                }
            }
            *operations.harness_freeze.unwrap()
        }
    }

    // An arbitrary call lacks the enclosing run and batch identities a saved result needs.
    crate::fuzzing::gen::fields!(Call {
        id,
        intent,
        held,
        terminal,
        key,
        held_reply,
        args,
        routed,
        wake_at_ms,
        slept_from_ms,
        display_fact,
        outcome_call_key,
        schema_pin,
        legacy_answered,
    } runtime { saved_held_result });
    crate::fuzzing::gen::fields!(OpenBatch {
        batch_id,
        step_id,
        calls,
        results_mid
    });
    crate::fuzzing::gen::fields!(PendingInput {
        send_id,
        seq,
        placement,
        messages,
        written_at_ms,
        tags_v1,
        submission_id,
        sender,
        request_identity_digest,
        media,
        message_marks,
        named_speaker,
        kept_notice,
        changed_by,
    });
    crate::fuzzing::gen::fields!(NaturalEnd { stop, extendable });
    crate::fuzzing::gen::fields!(Budget {
        nudges_fired,
        finalize_fired,
        finalize_pending,
    });
    crate::fuzzing::gen::fields!(Run {
        run_id,
        finished,
        paused,
        seeded,
        completed_steps,
        tool_call_count,
        usage,
        retries_used,
        last_finish_reason,
        natural_end,
        open_batch,
        unknown,
        hard_stopped,
        pending_steers,
        cancel,
        cancel_reason,
        budget,
        last_step_usage,
        provider_call_started,
        account_limit_pause,
        keep_warm,
        on_restart,
        start,
        context_ceiling,
        output_cap,
        structured_downgraded,
        warms,
        refrozen_render,
        refrozen_auth,
        refused_step,
        step_request,
        step_attempt,
        end_error,
        end_usage,
        step_mid,
        client_step,
        answer_check_step,
    } runtime { removals, pending_prepaid_refusal, step_spend_question, model_transition, model_placement, key_search, stop_met, scope_given_up, model_wait } then |mut run: Run| {
        run.answer_check_step = if run.seeded || run.completed_steps == 0 {
            None
        } else {
            run.answer_check_step
                .map(|step| step.clamp(2, run.completed_steps.saturating_add(1)))
        };
        run
    });
    crate::fuzzing::gen::fields!(StepAttempt { step_id, ts_ms });
    crate::fuzzing::gen::fields!(StepRequest {
        step_id,
        sent_at_ms
    });
    crate::fuzzing::gen::fields!(OutputCap {
        step_id,
        max_output_tokens
    });
    crate::fuzzing::gen::fields!(OutputMeasure {
        input_tokens,
        request_bytes,
        model,
    });
    crate::fuzzing::gen::fields!(ViewSlot { version, checksum });
    crate::fuzzing::gen::fields!(AppliedView { step_id, view });
    crate::fuzzing::gen::fields!(Pending {
        send_id,
        submission_id,
        interrupt,
        ordered,
        sender,
        request_identity_digest,
        message_marks,
        named_speaker,
        kept_notice,
        waits_for_run,
        expires_at_ms,
        promoted_into,
        first_refused_ms,
        waits_for_vault,
        changed_by,
        first_spend_check_ms,
    } runtime { wait_for_account, account_wait, account_question, waits_for_spend_check, spend_retry, selected_turn, refuse_spend_limit } => pending_waits);

    fn pending_waits(mut pending: Pending, g: &mut G<'_>) -> Pending {
        if g.flag() {
            pending.wait_for_account = Some(true);
            pending.account_wait = gen(g);
            if g.flag() {
                let run = format!("fixture-{}", u64::gen(g));
                pending.submission_id = format!("sub-{run}");
                pending.account_question = Some(Box::new(super::records::account_question(&run)));
            }
        }
        if pending.first_spend_check_ms.is_some() && g.flag() {
            pending.waits_for_spend_check = Some(true);
            pending.waits_for_vault = None;
        }
        if !pending.submission_id.is_empty()
            && pending.send_id.as_deref().is_some_and(|id| !id.is_empty())
            && g.flag()
        {
            pending.selected_turn = Some(true);
            pending.interrupt = false;
            pending.ordered = false;
            pending.waits_for_run = None;
            pending.expires_at_ms = None;
            pending.promoted_into = None;
        }
        pending
    }

    impl Gen for AccountWaitState {
        fn gen(g: &mut G<'_>) -> Self {
            let reason = AccountWaitReason::gen(g);
            Self {
                since_ms: gen(g),
                cause_since_ms: gen(g),
                reason,
                next_ms: super::records::account_next_ms(reason, g),
                pool_reset: gen(g),
            }
        }
    }
    crate::fuzzing::gen::fields!(Operations {
        run,
        refusal_schedule,
        queue,
        view_accepted,
        view_applied,
        open_change,
        transcript_changed,
        history_version,
        unattributed_risk,
        setup,
        ordered_next,
        estimate,
        last_send_run,
        last_send_settings_seq,
        last_cache_send,
        first_protocol_compaction,
        output_measure,
        output_attempt_bytes,
        last_cache_attempt_digest,
        owner,
        session_usage,
        billing_owed,
        imported_ids,
        title,
        plan,
        enrolled,
        tag_high_water,
        source_lineage,
        run_going,
        ordered_next_starts_run,
        ordered_next_waits_for_run,
        ordered_next_expires_at_ms,
        move_cut,
        retention_policy,
        released_at_ms,
        refusal_round_started_at_ms,
        activity_watermark_ms,
        undelivered,
        harness_freeze,
        native_run,
    } runtime {
        ledger_started, pending_refusal_time, hold, spend_retry_count, marked_send_count, queue_occurrences,
    } => with_hold);

    fn with_hold(mut operations: Operations, g: &mut G<'_>) -> Operations {
        if operations.released_at_ms.is_none() && g.flag() {
            let on = g.flag();
            operations.hold = Some(Box::new(SessionHoldState {
                on,
                rev: u64::gen(g).max(1),
                reason: super::records::hold_reason(g),
                changed_at_ms: gen(g),
                since_ms: on.then(|| gen(g)),
                credit_ms: gen(g),
                credit_since_ms: if on { gen(g) } else { None },
            }));
        }
        operations
    }
    crate::fuzzing::gen::fields!(Undelivered {
        run_id,
        error,
        at_ms
    });
    crate::fuzzing::gen::fields!(Enrollment {
        through_ordinal,
        tag_floor,
        tag_high,
        overlay,
        run_id
    });
    crate::fuzzing::gen::fields!(Plan {
        accepted_generation,
        applied_generation,
        pending,
        effective,
        current,
        prefix,
        rebuild_since_accept,
        flushed_since_accept,
        last_model,
        accepted,
        selection,
        pending_since_ms,
        notes,
        pending_note,
    });
    crate::fuzzing::gen::fields!(PendingChange {
        generation,
        policy,
        manifest
    });
    crate::fuzzing::gen::fields!(EffectiveChange {
        generation,
        applied_by,
        manifest_digest,
        composition_digest,
        absent_items,
    });
    crate::fuzzing::gen::fields!(ManifestRef { parts, rest });
    crate::fuzzing::gen::fields!(SessionUsage {
        since,
        totals,
        by_model
    });
    crate::fuzzing::gen::fields!(UsageTotals {
        steps,
        unreported_steps,
        input_tokens,
        cached_input_tokens,
        cache_write_tokens,
        output_tokens,
        reasoning_tokens
    });
    crate::fuzzing::gen::fields!(ModelTotals {
        provider,
        model,
        variant,
        totals
    });
    crate::fuzzing::gen::fields!(Owner {
        episodes,
        first_principal,
        any_unrecorded_principal,
        principals,
        scope,
        first_start,
        adopted_session_class,
        opened_plan,
        billing_binding,
        opening_agent_id,
    });
    crate::fuzzing::gen::fields!(Estimate {
        run_model,
        step_model,
        step_usage,
        step_fallback,
        stepped,
        current_request_bytes,
        previous_request_bytes,
    });
    crate::fuzzing::gen::fields!(WarmSpend {
        step_id,
        reached_cache,
        usage,
        billing,
        ttl_ms
    });
    crate::fuzzing::gen::fields!(CacheSend {
        sent_at_ms,
        run_id,
        requested_ttl_ms
    });
    crate::fuzzing::gen::fields!(SetupInForce { parts, model });
}

mod stored {
    use super::{Gen, G};
    use crate::checkpoint::Checkpoint;
    use crate::directory::{DirEntry, Page, PageRef};
    use crate::fold::media::{Captured, MediaFold, MediaIndexRef};
    use crate::head::*;
    use crate::idindex::*;
    use crate::segment::{BlockBody, BlockEntry, SegmentHeader, SegmentIndex, StoredRecord};

    crate::fuzzing::gen::fields!(Checkpoint {
        covers_through,
        next_seq,
        conversation,
        operational,
        transcript_base,
        ledger_base,
        activity_ms,
        media,
    });
    crate::fuzzing::gen::fields!(MediaIndexRef {
        through,
        object,
        fold
    });
    crate::fuzzing::gen::fields!(Captured { first_accepted });

    impl Gen for MediaFold {
        fn gen(g: &mut G<'_>) -> Self {
            let mut fold =
                MediaFold::from_scalars(super::gen(g), super::gen(g), super::gen(g), super::gen(g));
            fold.captured = super::gen(g);
            fold
        }
    }
    crate::fuzzing::gen::fields!(SessionTriple {
        project_root,
        harness,
        session
    });
    crate::fuzzing::gen::fields!(WrappedKey {
        id,
        deployment,
        wrapped
    });
    crate::fuzzing::gen::fields!(OpenLog { change, synced_len });
    crate::fuzzing::gen::fields!(LastChange { change, intent_seq });
    crate::fuzzing::gen::fields!(PendingDeletion {
        change,
        unreferenced_at_ms,
        logs,
        objects,
        retired_index,
        abandoned,
    });
    impl Gen for Residence {
        fn gen(g: &mut G<'_>) -> Self {
            match g.byte() % 3 {
                0 => Residence::Local(()),
                1 => Residence::Creating(super::gen(g)),
                _ => Residence::Recovering(super::gen(g)),
            }
        }
    }
    crate::fuzzing::gen::fields!(Head {
        format,
        session_id,
        triple,
        incarnation,
        history_version,
        residence,
        features,
        keys,
        generation,
        next_seq,
        open_log,
        last_change,
        transcript_dir,
        ledger_dir,
        pending,
        id_index,
        cold_since_ms,
        appends_in_conversation,
        cipher,
        history_identity,
    } runtime { start, earlier, billing_uncertain });
    variants!(
        crate::keys::Cipher: crate::keys::Cipher::XChaCha20Poly1305,
        crate::keys::Cipher::None,
    );
    crate::fuzzing::gen::fields!(DirEntry {
        object,
        first_seq,
        last_seq,
        size,
        sealed_at_ms,
        first_ordinal,
        last_ordinal,
    });
    crate::fuzzing::gen::fields!(PageRef {
        object,
        level,
        first_seq,
        last_seq,
        count,
        first_ordinal,
        last_ordinal,
    });
    crate::fuzzing::gen::fields!(Page {
        level,
        entries,
        children
    });
    variants!(
        IdKind: IdKind::RunId,
        IdKind::SubmissionId,
        IdKind::SendId,
        IdKind::CallKey,
        IdKind::RefreshGeneration,
        IdKind::PromoteRequestId,
        IdKind::UploadTag,
    );
    crate::fuzzing::gen::fields!(Entry { hash, seq });
    crate::fuzzing::gen::fields!(DataPage { entries });
    crate::fuzzing::gen::fields!(PageInfo {
        object,
        first,
        last,
        count,
        filter
    });
    crate::fuzzing::gen::fields!(RefPage { pages });
    crate::fuzzing::gen::fields!(RefInfo {
        object,
        first,
        last
    });
    crate::fuzzing::gen::fields!(Run { entries, refs });
    crate::fuzzing::gen::fields!(Merge {
        inputs,
        done,
        written,
        next
    });
    crate::fuzzing::gen::fields!(Level { runs, merge });
    crate::fuzzing::gen::fields!(IndexRoot { levels });
    crate::fuzzing::gen::fields!(Retired { refs });
    crate::fuzzing::gen::fields!(StoredRecord { seq, kind, body });
    crate::fuzzing::gen::fields!(BlockBody { records });
    crate::fuzzing::gen::fields!(BlockEntry {
        first_seq,
        offset,
        len,
        records,
        first_ordinal,
    });
    crate::fuzzing::gen::fields!(SegmentHeader {
        format,
        session_id,
        stream,
        first_seq,
        last_seq,
        created_at_ms,
        prefixes,
    });
    crate::fuzzing::gen::fields!(SegmentIndex {
        blocks,
        leading,
        trailer,
        log_start
    });
}
