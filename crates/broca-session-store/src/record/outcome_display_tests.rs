use broca_protocol::content::{MediaKind, MediaRef, ResultCut, ToolOutputPart};
use broca_protocol::structured_output::{SUBMIT_RESULT_RECORDED, SUBMIT_RESULT_TOOL};
use broca_protocol::ToolCallId;

use super::*;
use crate::codec::Digest;

fn terminal(id: &str, output: ToolOutput, is_error: bool) -> (ToolOutcome, ToolReply) {
    let id = ToolCallId(id.into());
    let outcome = ToolOutcome {
        run_id: "run".into(),
        batch_id: "batch".into(),
        tool_call_id: id.clone(),
        outcome: CallOutcome::Completed,
        result_digest: Digest([0; 32]),
        is_error,
        reason: None,
        finished_at_ms: Some(71),
        detail: None,
        hooks: None,
        call_key: None,
        yielded_by: None,
        unsent_intent_key: None,
        display_fact: None,
        activity_watermark_ms: None,
    };
    let reply = ToolReply {
        run_id: "run".into(),
        batch_id: Some("batch".into()),
        result: ToolResult {
            tool_call_id: id,
            output,
            is_error,
            cut: None,
            provider_error_code: None,
        },
        finished_at_ms: Some(71),
        tags_v1: None,
        media: Vec::new(),
    };
    (outcome, reply)
}

fn fact(
    finished_at_ms: u64,
    outcome: &str,
    output_bytes: u64,
    unanswered: Option<Unanswered>,
) -> OutcomeDisplayFact {
    OutcomeDisplayFact {
        finished_at_ms: Some(finished_at_ms),
        outcome: Some(outcome.into()),
        output_bytes: Some(output_bytes),
        unanswered,
    }
}

#[test]
fn provider_success_remains_ok_even_after_cancel() {
    let (outcome, reply) = terminal("call", ToolOutput::Text { text: "yes".into() }, false);
    for cancel in [false, true] {
        assert_eq!(
            OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 90, cancel),
            fact(71, "ok", 3, None)
        );
    }
}

#[test]
fn a_derived_outcome_keeps_the_surviving_reply_time() {
    let (mut outcome, mut reply) = terminal("call", ToolOutput::Text { text: "yes".into() }, false);
    outcome.finished_at_ms = Some(90);
    assert_eq!(
        OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 90, false),
        fact(71, "ok", 3, None)
    );
    reply.finished_at_ms = None;
    assert_eq!(
        OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 90, false),
        fact(90, "ok", 3, None)
    );
}

#[test]
fn runner_answer_with_an_outcome_key_is_ok() {
    let (mut outcome, reply) = terminal(
        SUBMIT_RESULT_TOOL,
        ToolOutput::Text {
            text: SUBMIT_RESULT_RECORDED.into(),
        },
        false,
    );
    // The outcome owns the call key because submit_result has no dispatch intent.
    outcome.call_key = Some("lineage:82".into());
    assert_eq!(
        OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 90, false),
        fact(71, "ok", 43, None)
    );
}

#[test]
fn nothing_sent_changes_unanswered_but_not_error_finish_or_size() {
    let (outcome, mut reply) = terminal("call", ToolOutput::error("bad input"), true);
    assert_eq!(
        OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 90, false),
        fact(71, "error", 9, None)
    );
    let ToolOutput::Error { nothing_sent, .. } = &mut reply.result.output else {
        unreachable!("fixture is an error result");
    };
    *nothing_sent = Some(true);
    assert_eq!(
        OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 90, false),
        fact(71, "error", 9, Some(Unanswered::NotExecuted))
    );
}

#[test]
fn denied_result_records_denied() {
    let (outcome, reply) = terminal(
        "call",
        ToolOutput::Denied {
            reason: "not allowed".into(),
        },
        true,
    );
    assert_eq!(
        OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 90, false),
        fact(71, "denied", 11, Some(Unanswered::Denied))
    );
}

#[test]
fn hook_refusal_projection_uses_the_ledger_reason_without_rewriting_model_output() {
    let (mut outcome, reply) = terminal("call", ToolOutput::error("hook refuses"), true);
    for (reason, name, unanswered) in [
        ("pre_tool_denied", "denied", Unanswered::Denied),
        ("pre_tool_unavailable", "error", Unanswered::NotExecuted),
    ] {
        outcome.reason = Some(reason.into());
        assert_eq!(
            OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 90, false),
            fact(71, name, 12, Some(unanswered))
        );
        assert_eq!(reply.result.output.model_text(), "hook refuses");
        assert_eq!(outcome.display_fact, None);
    }
}

#[test]
fn intake_cut_counts_only_the_stored_utf8_bytes() {
    let (outcome, mut reply) = terminal(
        "call",
        ToolOutput::Text {
            text: "Aé中".into(),
        },
        false,
    );
    reply.result.cut = Some(ResultCut::new(1, 100));
    assert_eq!(
        OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 90, false),
        fact(71, "ok", 6, None)
    );
}

#[test]
fn media_only_output_counts_stored_object_sizes() {
    let media = |byte_size, hash: &str| ToolOutputPart::Media {
        media: MediaRef {
            kind: MediaKind::Image,
            mime: "image/png".into(),
            byte_size,
            sha256: hash.repeat(64),
            width: Some(1),
            height: Some(1),
        },
    };
    let (outcome, reply) = terminal(
        "call",
        ToolOutput::Parts {
            parts: vec![media(124, "0"), media(271, "1")],
        },
        false,
    );
    assert_eq!(
        OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 90, false),
        fact(71, "ok", 395, None)
    );
}

#[test]
fn enriched_error_counts_only_its_message() {
    let (outcome, reply) = terminal(
        "call",
        ToolOutput::Error {
            message: "bad input".into(),
            module: Some("fixture-tool".into()),
            code: Some("invalid_request".into()),
            detail: Some("a second line with details".into()),
            nothing_sent: None,
            retry: None,
        },
        true,
    );
    assert!(reply
        .result
        .output
        .model_text()
        .contains("a second line with details"));
    assert_eq!(
        OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 90, false),
        fact(71, "error", 9, None)
    );
}

#[test]
fn closure_uses_the_variant_and_counts_a_synthetic_result_only_if_stored() {
    let (mut outcome, mut reply) = terminal("call", ToolOutput::error("call closed"), true);
    outcome.finished_at_ms = None;
    reply.finished_at_ms = None;
    for (variant, cancel, name, unanswered) in [
        (
            CallOutcome::Interrupted,
            true,
            "cancelled",
            Unanswered::Interrupted,
        ),
        (
            CallOutcome::Interrupted,
            false,
            "interrupted",
            Unanswered::Interrupted,
        ),
        (
            CallOutcome::Unknown,
            true,
            "interrupted",
            Unanswered::Interrupted,
        ),
        (
            CallOutcome::Unknown,
            false,
            "interrupted",
            Unanswered::Interrupted,
        ),
        (CallOutcome::MaxSteps, false, "error", Unanswered::Cancelled),
    ] {
        outcome.outcome = variant;
        assert_eq!(
            OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 90, cancel),
            fact(90, name, 11, Some(unanswered))
        );
        assert_eq!(
            OutcomeDisplayFact::for_terminal(&outcome, None, 90, cancel),
            fact(90, name, 0, Some(unanswered))
        );
    }
}

#[test]
fn not_dispatched_classification_uses_the_recorded_detail() {
    let (mut outcome, mut reply) = terminal("call", ToolOutput::error("call closed"), true);
    outcome.outcome = CallOutcome::NotDispatched;
    outcome.finished_at_ms = None;
    reply.finished_at_ms = None;
    for (kind, name, unanswered) in [
        ("denied", "denied", Some(Unanswered::Denied)),
        ("policy_blocked", "denied", Some(Unanswered::Denied)),
        ("validation_failed", "error", Some(Unanswered::NotExecuted)),
        ("unavailable", "error", Some(Unanswered::NotExecuted)),
        ("arguments_incomplete", "error", None),
    ] {
        outcome.detail = Some(serde_json::json!({"kind":kind}).into());
        assert_eq!(
            OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 90, false),
            fact(90, name, 11, unanswered)
        );
    }
}
