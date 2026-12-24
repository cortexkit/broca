//! Refused calls among the results the repetition guidance is worked out from.

use super::*;
use crate::repetition::{
    repetition_checkpoint, restore_repetition_guidance, restore_repetition_guidance_seeded,
    RepetitionCheckpointTaken,
};
use broca_protocol::{ToolCallId, ToolResult};
use serde_json::json;

const ALL_RULES: [WarningRules; 3] = [
    WarningRules::Legacy,
    WarningRules::Consecutive,
    WarningRules::Cycles,
];

/// How one call of a scripted run ended.
#[derive(Debug, Clone, Copy, PartialEq)]
enum End {
    Ok,
    Failed,
    Refused,
}
use End::{Failed, Ok as Done, Refused};

/// One step per call: the call of `tool` with the argument `at`, then its result.
fn run(tool: &str, calls: &[(u32, End)]) -> Vec<Message> {
    let mut prompt = Vec::new();
    for (step, (at, end)) in calls.iter().enumerate() {
        let id = ToolCallId(format!("c{step}"));
        prompt.push(Message::new(
            Role::Assistant,
            vec![ContentBlock::ToolCall(ToolCall {
                tool_call_id: id.clone(),
                tool_name: tool.into(),
                input: json!({ "at": at }).into(),
                thought_signature: None,
                provider_state: None,
            })],
        ));
        prompt.push(Message::new(
            Role::Tool,
            vec![ContentBlock::ToolResult(ToolResult {
                tool_call_id: id,
                output: match end {
                    Done => ToolOutput::Text {
                        text: "same bytes".into(),
                    },
                    Failed => ToolOutput::error("it broke"),
                    Refused => ToolOutput::error("not allowed here"),
                },
                is_error: *end != Done,
                cut: None,
                provider_error_code: None,
                refused: *end == Refused,
            })],
        ));
    }
    prompt
}

/// The text each result of `prompt` shows the model after its guidance is added.
fn shown(prompt: &[Message], rules: WarningRules) -> Vec<String> {
    let mut whole = prompt.to_vec();
    restore_repetition_guidance(&mut whole, rules);
    // A run continued from the counters of its first steps must be told the same.
    for cut in (0..=prompt.len()).step_by(2) {
        let RepetitionCheckpointTaken::Taken(seed) = repetition_checkpoint(&prompt[..cut], None)
        else {
            panic!("whole steps have a checkpoint");
        };
        let mut rest = prompt[cut..].to_vec();
        assert!(restore_repetition_guidance_seeded(&mut rest, &seed, rules));
        assert_eq!(rest, whole[cut..], "continued after message {cut}");
    }
    whole
        .iter()
        .flat_map(|message| &message.content)
        .filter_map(|block| match block {
            ContentBlock::ToolResult(result) => Some(result.output.model_text()),
            _ => None,
        })
        .collect()
}

#[test]
fn three_different_refused_calls_keep_exactly_the_refusals_text() {
    for rules in ALL_RULES {
        assert_eq!(
            shown(
                &run("work", &[(1, Refused), (2, Refused), (3, Refused)]),
                rules
            ),
            ["not allowed here"; 3],
            "{rules:?}"
        );
    }
}

#[test]
fn a_refused_call_repeated_unchanged_gets_no_guidance() {
    for rules in ALL_RULES {
        for tool in ["work", "read"] {
            assert_eq!(
                shown(&run(tool, &[(1, Refused); 4]), rules),
                ["not allowed here"; 4],
                "{rules:?} {tool}"
            );
        }
    }
}

#[test]
fn a_cycle_of_refused_calls_gets_no_guidance() {
    let calls: Vec<_> = (0..8).map(|n| (n % 2, Refused)).collect();
    for rules in ALL_RULES {
        assert_eq!(
            shown(&run("work", &calls), rules),
            ["not allowed here"; 8],
            "{rules:?}"
        );
    }
}

/// A refusal neither adds to a tool's failures nor clears them: the guidance comes at the third
/// failure, and names three.
#[test]
fn failures_around_a_refusal_count_together() {
    let note = "it broke\n\nTool repetition guidance: work has failed 3 times in a row. Something \
                about this tool or its target is not working right now; try a different route to \
                the same goal.";
    let calls = [
        (1, Failed),
        (2, Refused),
        (3, Failed),
        (4, Refused),
        (5, Failed),
        (6, Refused),
    ];
    for rules in ALL_RULES {
        assert_eq!(
            shown(&run("work", &calls), rules),
            [
                "it broke",
                "not allowed here",
                "it broke",
                "not allowed here",
                note,
                "not allowed here"
            ],
            "{rules:?}"
        );
    }
}

/// The counts kept per call are left alone too: the failures of one call, and the equal answers
/// of a read-only one.
#[test]
fn a_refusal_leaves_the_counts_of_the_same_call_alone() {
    let failing = run("work", &[(1, Failed), (1, Refused), (1, Failed)]);
    assert_eq!(
        shown(&failing, WarningRules::Legacy)[1..],
        [
            "not allowed here",
            "it broke\n\nTool repetition guidance: work has now failed 2 times with identical \
             arguments. Read the error and change the arguments or the approach; repeating this \
             call unchanged will fail the same way."
        ]
    );
    let reading = run("read", &[(1, Done), (1, Refused), (1, Done)]);
    assert_eq!(
        shown(&reading, WarningRules::Legacy)[1..],
        [
            "not allowed here",
            "same bytes\n\nTool repetition guidance: read returned exactly the same result 2 \
             times. The information is already available above; use it or change the query rather \
             than asking again."
        ]
    );
}

/// What stops a run still counts a refused call, as any other.
#[test]
fn a_repeated_refused_call_still_reaches_the_stop() {
    let prompt = run("work", &[(1, Refused); 19]);
    let mut fold = RepetitionFold::default().with_rules(WarningRules::Cycles);
    for message in &prompt[..36] {
        fold.push(message);
    }
    let ContentBlock::ToolCall(call) = &prompt[36].content[0] else {
        panic!("the last step makes the call again");
    };
    assert!(!fold.observer.consecutive.stops(call));
    fold.push(&prompt[36]);
    fold.push(&prompt[37]);
    assert!(fold.observer.consecutive.stops(call));

    let cycle: Vec<_> = (0..38).map(|n| (n % 2, Refused)).collect();
    let prompt = run("work", &cycle);
    let mut fold = RepetitionFold::default().with_rules(WarningRules::Cycles);
    for message in &prompt {
        fold.push(message);
    }
    let ContentBlock::ToolCall(call) = &prompt[0].content[0] else {
        panic!("the first step makes the call");
    };
    assert_eq!(fold.observer.cycle_window.stop_period(call), Some(2));
}
