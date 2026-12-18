//! Only the cut cases run with the switch on; unrelated cases keep the shipping default.

use super::{Capability, CaseOutcome, Value};
use cortexkit_role_llm_runner_conformance::ToolResultCutObservation;

const CUT_CASES: [&str; 4] = [
    "tool_result_cut_over_bytes",
    "tool_result_cut_over_lines",
    "tool_result_cut_error_keeps_code",
    "tool_result_cut_refusal",
];

fn is_session_for(session: &str, case: &str) -> bool {
    session
        .strip_prefix("cf-")
        .and_then(|label| label.strip_prefix(case))
        .and_then(|serial| serial.strip_prefix('-'))
        .is_some_and(|serial| !serial.is_empty() && serial.bytes().all(|b| b.is_ascii_digit()))
}

pub(super) fn cut_session(session: &str) -> bool {
    CUT_CASES.iter().any(|case| is_session_for(session, case))
}

pub(super) fn legacy_reply(session: &str) -> bool {
    CUT_CASES[..2]
        .iter()
        .any(|case| is_session_for(session, case))
}

pub(super) fn observe(message: &Value, id: &str) -> Option<ToolResultCutObservation> {
    let block = message["content"]
        .as_array()?
        .iter()
        .find(|block| block["tool_call_id"].as_str() == Some(id))?;
    let output = &block["output"];
    let code = block["provider_error_code"]
        .as_str()
        .or_else(|| output["code"].as_str())
        .map(str::to_owned);
    Some(ToolResultCutObservation::new(
        output["text"]
            .as_str()
            .or_else(|| output["message"].as_str())?,
        block["is_error"].as_bool()?,
        code,
        block["cut"]["lines_omitted"].as_u64()?,
        block["cut"]["bytes_omitted"].as_u64()?,
    ))
}

pub(super) fn pins() -> impl Iterator<Item = (&'static str, CaseOutcome)> {
    CUT_CASES
        .into_iter()
        .map(|name| (name, CaseOutcome::Passed))
        .chain([
            ("tool_result_too_large_not_repeated", CaseOutcome::Passed),
            (
                "tool_result_too_large_is_error",
                CaseOutcome::Inapplicable {
                    // The conformance suite selects one policy. The store-actor cut sample test
                    // covers the default discard and confirms it stays recorded after restart.
                    reason: format!(
                        "the subject declares every one of {}, so none is left to refuse",
                        Capability::ToolResultCut.name()
                    ),
                },
            ),
        ])
}
