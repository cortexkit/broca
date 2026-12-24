use broca_protocol::content::{MediaKind, MediaRef, ResultCut, ToolOutputPart};
use broca_protocol::structured_output::{SUBMIT_RESULT_RECORDED, SUBMIT_RESULT_TOOL};
use broca_protocol::ToolCallId;
use broca_records::record::NoDispatchReason;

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
            refused: false,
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
        OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 110, false),
        fact(71, "ok", 3, None)
    );
    reply.finished_at_ms = None;
    assert_eq!(
        OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 110, false),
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
    // The runner handles submit_result internally without dispatching to a module,
    // so the call key is stored on the outcome rather than on a ToolIntent.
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
    for (reason, message, expected) in [
        (
            "pre_tool_denied",
            "hook refuses",
            fact(71, "denied", 12, Some(Unanswered::Denied)),
        ),
        (
            "pre_tool_unavailable",
            "pre_tool_unavailable: check; the tool was not executed",
            fact(71, "error", 54, Some(Unanswered::NotExecuted)),
        ),
    ] {
        let (mut outcome, reply) = terminal("call", ToolOutput::error(message), true);
        outcome.reason = Some(reason.into());
        assert_eq!(
            OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 90, false),
            expected
        );
        assert_eq!(reply.result.output.model_text(), message);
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
    for (reason, output, name, bytes, unanswered) in [
        (
            NoDispatchReason::Denied {
                reason: "permission denied".into(),
            },
            ToolOutput::Denied {
                reason: "permission denied".into(),
            },
            "denied",
            17,
            Some(Unanswered::Denied),
        ),
        (
            NoDispatchReason::PolicyBlocked {
                detail: "blocked by policy".into(),
            },
            ToolOutput::error("blocked by policy"),
            "denied",
            17,
            Some(Unanswered::Denied),
        ),
        (
            NoDispatchReason::ValidationFailed {
                detail: "invalid arguments".into(),
            },
            ToolOutput::error("invalid arguments"),
            "error",
            17,
            Some(Unanswered::NotExecuted),
        ),
        (
            NoDispatchReason::Unavailable {
                detail: "tool plane unavailable".into(),
                module: None,
                code: None,
                refusal_detail: None,
            },
            ToolOutput::error("tool plane unavailable"),
            "error",
            22,
            Some(Unanswered::NotExecuted),
        ),
        (
            NoDispatchReason::ArgumentsIncomplete {
                tool_name: "fixture-tool".into(),
            },
            ToolOutput::error(
                "Tool call `fixture-tool` was not run: the reply hit the output limit before its \
                 arguments were complete. Re-issue it with complete arguments, and split large \
                 payloads into smaller calls.",
            ),
            "error",
            186,
            None,
        ),
    ] {
        let (mut outcome, mut reply) = terminal("call", output, true);
        outcome.outcome = CallOutcome::NotDispatched;
        outcome.finished_at_ms = None;
        reply.finished_at_ms = None;
        if matches!(reason, NoDispatchReason::ArgumentsIncomplete { .. }) {
            outcome.reason = Some("arguments_incomplete".into());
        }
        outcome.detail = Some(serde_json::to_value(reason).unwrap().into());
        assert_eq!(
            OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 90, false),
            fact(90, name, bytes, unanswered)
        );
        assert_eq!(
            OutcomeDisplayFact::for_terminal(&outcome, None, 90, false),
            fact(90, name, 0, unanswered)
        );
    }
}

#[test]
fn unsent_routed_call_without_structured_detail_is_an_error_without_unanswered() {
    for (reason, message, bytes) in [
        (
            None,
            "tool not dispatched: recorded tool target could not be verified",
            63,
        ),
        (
            Some("agent_rebound"),
            "route_drained: the tool was not run because its route was closed (agent_rebound)",
            80,
        ),
    ] {
        let (mut outcome, reply) = terminal("call", ToolOutput::error(message), true);
        outcome.outcome = CallOutcome::NotDispatched;
        outcome.reason = reason.map(str::to_owned);
        outcome.unsent_intent_key = Some("lineage:82".into());
        assert_eq!(
            OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 90, false),
            fact(71, "error", bytes, None)
        );
    }
}

#[test]
fn stop_before_send_is_interrupted_with_or_without_an_unsent_intent_key() {
    let (mut outcome, reply) = terminal(
        "call",
        ToolOutput::error("tool not run: the run was interrupted before this call was dispatched"),
        true,
    );
    outcome.outcome = CallOutcome::Interrupted;
    for key in [None, Some("lineage:82".into())] {
        outcome.unsent_intent_key = key;
        assert_eq!(
            OutcomeDisplayFact::for_terminal(&outcome, Some(&reply), 90, false),
            fact(71, "interrupted", 69, Some(Unanswered::Interrupted))
        );
    }
}
