//! Prompts in which several tool calls have one id, rendered for the two families that refuse a
//! request repeating a call id: Anthropic Messages and Bedrock Converse. Gemini sends no call ids,
//! so the ids broca gives its calls start from `call_0` again on every step.

use broca_protocol::{
    content::{ContentBlock, Message, Role, ToolCall, ToolOutput, ToolResult},
    request::{CallOptions, ModelHandle},
    ToolCallId,
};
use broca_provider::families::{
    anthropic_frozen_config, bedrock_frozen_config, AnthropicMessages, BedrockConverse,
};
use broca_provider::wire::WireFamily;
use serde_json::{json, Value};

#[derive(Clone, Copy, Debug)]
enum Family {
    Anthropic,
    Bedrock,
}

const FAMILIES: [Family; 2] = [Family::Anthropic, Family::Bedrock];

/// What a request says about its tool calls, in order: each call's id, and for each result the id
/// it names and its text.
#[derive(Debug, PartialEq)]
struct Tools {
    calls: Vec<String>,
    results: Vec<(String, String)>,
}

impl Family {
    fn bytes(self, prompt: &[Message]) -> Vec<u8> {
        let mut opts = CallOptions::new(prompt.to_vec());
        opts.target_model = Some(ModelHandle::new("anthropic", "claude-opus-4-8"));
        match self {
            Self::Anthropic => {
                AnthropicMessages.render(&anthropic_frozen_config("claude-opus-4-8"), &opts)
            }
            Self::Bedrock => BedrockConverse.render(
                &bedrock_frozen_config("anthropic.claude-3-5-sonnet-20240620-v1:0"),
                &opts,
            ),
        }
    }

    fn messages(self, prompt: &[Message]) -> Vec<Value> {
        let body: Value = serde_json::from_slice(&self.bytes(prompt)).unwrap();
        body["messages"].as_array().unwrap().clone()
    }

    fn tools(self, prompt: &[Message]) -> Tools {
        let text = |value: &Value| value.as_str().unwrap().to_owned();
        let (mut calls, mut results) = (Vec::new(), Vec::new());
        for message in self.messages(prompt) {
            for block in message["content"].as_array().unwrap() {
                match self {
                    Self::Anthropic if block["type"] == "tool_use" => {
                        calls.push(text(&block["id"]));
                    }
                    Self::Anthropic if block["type"] == "tool_result" => {
                        let content = &block["content"];
                        let said = content.as_str().map_or_else(
                            || text(&content[0]["text"]),
                            |content| content.to_owned(),
                        );
                        results.push((text(&block["tool_use_id"]), said));
                    }
                    Self::Bedrock if block.get("toolUse").is_some() => {
                        calls.push(text(&block["toolUse"]["toolUseId"]));
                    }
                    Self::Bedrock if block.get("toolResult").is_some() => {
                        let result = &block["toolResult"];
                        results.push((
                            text(&result["toolUseId"]),
                            text(&result["content"][0]["text"]),
                        ));
                    }
                    _ => {}
                }
            }
        }
        Tools { calls, results }
    }

    /// An id this family's grammar refuses, so that even its first call has an alias.
    fn refused_id(self) -> &'static str {
        "call|0"
    }
}

fn user(text: &str) -> Message {
    Message::new(Role::User, vec![ContentBlock::Text { text: text.into() }])
}

/// A model step that makes one call with each id.
fn step(ids: &[&str]) -> Message {
    let calls = ids.iter().map(|id| {
        ContentBlock::ToolCall(ToolCall {
            thought_signature: None,
            provider_state: None,
            tool_call_id: ToolCallId((*id).into()),
            tool_name: "lookup".into(),
            input: json!({}).into(),
        })
    });
    Message::assistant_from(calls.collect(), ModelHandle::new("google", "gemini"))
}

/// The results of one step, each with the id it answers and its text.
fn results(results: &[(&str, &str)]) -> Message {
    let results = results.iter().map(|(id, text)| {
        ContentBlock::ToolResult(ToolResult {
            tool_call_id: ToolCallId((*id).into()),
            output: ToolOutput::Text {
                text: (*text).into(),
            },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        })
    });
    Message::new(Role::Tool, results.collect())
}

fn assert_accepted(family: Family, calls: &[String]) {
    let distinct: std::collections::BTreeSet<_> = calls.iter().collect();
    assert_eq!(
        distinct.len(),
        calls.len(),
        "{family:?} refuses a repeat: {calls:?}"
    );
    for id in calls {
        assert!(
            !id.is_empty()
                && id.len() <= 64
                && id
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-'),
            "{family:?} refuses the id {id}"
        );
    }
}

/// `(call, text)` for each result, with the call named by its place in the request.
fn pairs(tools: &Tools) -> Vec<(usize, &str)> {
    tools
        .results
        .iter()
        .map(|(id, text)| {
            let call = tools.calls.iter().position(|call| call == id);
            (call.expect("a result names a call"), text.as_str())
        })
        .collect()
}

#[test]
fn each_step_that_repeats_an_id_gets_ids_of_its_own() {
    for family in FAMILIES {
        let prompt = [
            user("go"),
            step(&["call_0"]),
            results(&[("call_0", "one")]),
            step(&["call_0"]),
            results(&[("call_0", "two")]),
            step(&["call_0", "call_1"]),
            results(&[("call_0", "three"), ("call_1", "four")]),
        ];
        let tools = family.tools(&prompt);
        assert_accepted(family, &tools.calls);
        assert_eq!(
            pairs(&tools),
            [(0, "one"), (1, "two"), (2, "three"), (3, "four")]
        );
        assert_eq!(tools.calls[0], "call_0", "the first call keeps its id");
        assert_eq!(
            tools.calls[3], "call_1",
            "a call that repeats none does too"
        );
    }
}

/// Parallel calls of one step can share an id. Their results come in the order of the calls,
/// as the session records them.
#[test]
fn two_calls_with_one_id_in_one_step_get_their_own_results() {
    for family in FAMILIES {
        let mut prompt = vec![
            user("go"),
            step(&["call_0", "call_0"]),
            results(&[("call_0", "first"), ("call_0", "second")]),
        ];
        let tools = family.tools(&prompt);
        assert_accepted(family, &tools.calls);
        assert_eq!(pairs(&tools), [(0, "first"), (1, "second")]);

        // The same step after another one that used the id.
        prompt.extend([
            step(&["call_0", "call_0"]),
            results(&[("call_0", "third"), ("call_0", "fourth")]),
        ]);
        let tools = family.tools(&prompt);
        assert_accepted(family, &tools.calls);
        assert_eq!(
            pairs(&tools),
            [(0, "first"), (1, "second"), (2, "third"), (3, "fourth")]
        );
    }
}

/// A result that came after a later step's belongs to the call still waiting for one.
#[test]
fn a_late_result_answers_the_call_left_without_one() {
    for family in FAMILIES {
        let tools = family.tools(&[
            user("go"),
            step(&["call_0"]),
            step(&["call_0"]),
            results(&[("call_0", "the second call's")]),
            user("and the first?"),
            results(&[("call_0", "the first call's, late")]),
        ]);
        assert_accepted(family, &tools.calls);
        assert_eq!(
            pairs(&tools),
            [(1, "the second call's"), (0, "the first call's, late")]
        );
    }
}

#[test]
fn a_call_that_was_never_answered_takes_no_other_calls_result() {
    for family in FAMILIES {
        let tools = family.tools(&[
            user("go"),
            step(&["call_0"]),
            user("never mind, do this instead"),
            step(&["call_0"]),
            results(&[("call_0", "the second call's")]),
            step(&["call_0"]),
            results(&[("call_0", "the third call's")]),
        ]);
        assert_accepted(family, &tools.calls);
        assert_eq!(
            pairs(&tools),
            [(1, "the second call's"), (2, "the third call's")]
        );
    }
}

/// Every request of a growing chat starts with the messages of the one before it, so the
/// provider's cache of them holds: also when a step repeats an id inside itself, and when the
/// messages were stored and read back in between.
#[test]
fn ids_already_sent_never_change_as_the_chat_grows() {
    for family in FAMILIES {
        for id in ["call_0", family.refused_id()] {
            let mut prompt = vec![user("go")];
            let mut sent: Vec<Value> = family.messages(&prompt);
            for turn in 0..6 {
                if turn % 2 == 0 {
                    prompt.extend([step(&[id, id]), results(&[(id, "a"), (id, "b")])]);
                } else {
                    prompt.extend([step(&[id]), results(&[(id, "c")])]);
                }
                let stored = serde_json::to_string(&prompt).unwrap();
                prompt = serde_json::from_str(&stored).unwrap();
                let next = family.messages(&prompt);
                assert_eq!(next[..sent.len()], sent, "{family:?} after step {turn}");
                sent = next;
            }
            assert_accepted(family, &family.tools(&prompt).calls);
        }
    }
}

/// A request without a repeat is the one sent before repeats had ids of their own: each id as it
/// is, or the alias an id outside the grammar always had. So is everything up to the first repeat.
#[test]
fn a_request_without_a_repeat_keeps_its_bytes() {
    // The aliases of `call|0`, as rendered before repeated calls got ids of their own.
    let alias = |family| match family {
        Family::Anthropic => "t_58trH1TJrIk0dZ2N6BowR3",
        Family::Bedrock => "t_8MueDGUvKcDF5wHky7PyK",
    };
    for family in FAMILIES {
        let with = |ids: [&str; 2]| {
            vec![
                user("go"),
                step(&[ids[0]]),
                results(&[(ids[0], "one")]),
                step(&[ids[1]]),
                results(&[(ids[1], "two")]),
            ]
        };
        let refused = family.refused_id();
        assert_eq!(
            family.tools(&with([refused, "call_1"])).calls,
            [alias(family), "call_1"]
        );
        assert_eq!(
            family.bytes(&with([refused, "call_1"])),
            family.bytes(&with([alias(family), "call_1"])),
            "only the ids differ from a prompt that names the alias itself"
        );
        for id in ["call_0", refused] {
            let repeated = family.messages(&with([id, id]));
            let alone = family.messages(&with([id, "call_1"]));
            assert_eq!(
                repeated[..3],
                alone[..3],
                "{family:?}: the first call and its result"
            );
        }
    }
}

/// An alias never meets an id a call of the same request really has.
#[test]
fn a_repeats_alias_avoids_the_ids_of_other_calls() {
    for family in FAMILIES {
        let repeated = [
            user("go"),
            step(&["call_0"]),
            results(&[("call_0", "one")]),
            step(&["call_0"]),
            results(&[("call_0", "two")]),
        ];
        let taken = family.tools(&repeated).calls[1].clone();
        let mut prompt = repeated.to_vec();
        prompt.extend([step(&[&taken]), results(&[(&taken, "three")])]);
        let tools = family.tools(&prompt);
        assert_accepted(family, &tools.calls);
        assert_eq!(pairs(&tools), [(0, "one"), (1, "two"), (2, "three")]);
        assert_eq!(tools.calls[2], taken, "a real id keeps its bytes");
    }
}
