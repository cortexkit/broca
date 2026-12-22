//! Observe the stored output under the runner's intake cut policy.

use super::{Capability, CaseOutcome, Value};
use cortexkit_role_llm_runner_conformance::ToolResultCutObservation;

const CUT_CASES: [&str; 11] = [
    "tool_result_cut_over_bytes",
    "tool_result_cut_note_starts_its_line",
    "tool_result_cut_over_lines",
    "tool_result_cut_error_keeps_code",
    "tool_result_cut_refusal",
    "tool_result_cut_program_data_short",
    "tool_result_cut_program_data_bytes",
    "tool_result_cut_program_data_lines",
    "tool_result_cut_program_data_error",
    "tool_result_cut_program_data_empty",
    "tool_result_cut_program_data_invalid",
];

/// The kit checks this case's note part as stored on its own. Model Runner stores a cut result
/// as one text, the kept text and the note joined, so the adapter can't report a note part and
/// the kit reports the case inapplicable. The other cut cases still check the `\n` before the
/// note in the stored text.
const NOTE_PART_CASE: &str = "tool_result_cut_note_starts_its_line";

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
    CUT_CASES[..3]
        .iter()
        .chain(&CUT_CASES[5..])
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
        .map(|name| {
            let outcome = if name == NOTE_PART_CASE {
                CaseOutcome::Inapplicable {
                    reason: "the adapter doesn't report the stored note part \
                             (ToolResultCutObservation::with_note_part)"
                        .into(),
                }
            } else {
                CaseOutcome::Passed
            };
            (name, outcome)
        })
        .chain([
            ("tool_result_too_large_not_repeated", CaseOutcome::Passed),
            (
                "tool_result_too_large_is_error",
                CaseOutcome::Inapplicable {
                    reason: format!(
                        "the subject declares every one of {}, so none is left to refuse",
                        Capability::ToolResultCut.name()
                    ),
                },
            ),
        ])
}
