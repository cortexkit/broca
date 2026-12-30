use super::{chat_profiles, record, request, stored_reply, tool_delta, ReplyMode, TEXT, TOOL_IDS};
use crate::{google_codeassist_render_golden, render_golden_support::render_without_bundle};
use broca_core::compaction_v2::entries::{project, Deliveries, EntryFacts};
use broca_protocol::{
    content::{ContentBlock, EncryptedReasoningFormat},
    request::{CallOptions, EpisodeRenderInput, ModelHandle, RenderHistory},
    tags::{number_message, render_tags_into, ComputedRules, TagRendering},
};
use broca_provider::{
    families::{frozen_config_for_family, openai_chat_frozen_config, OpenAiChat},
    policy::ReasoningEchoPolicy,
    registry::wire_family,
    spec::WireFamilyId,
    wire::{FrozenRenderConfig, WireFamily},
};
use serde_json::{json, Value};

const MODES: [ReplyMode; 3] = [
    ReplyMode::Plain,
    ReplyMode::RouterScalar,
    ReplyMode::RouterDetails,
];

#[derive(Debug)]
struct StreamCase {
    mode: ReplyMode,
    text_first: bool,
    with_calls: bool,
}

fn stream_cases(modes: &[ReplyMode]) -> impl Iterator<Item = StreamCase> + '_ {
    modes.iter().flat_map(|&mode| {
        [false, true].into_iter().flat_map(move |text_first| {
            [false, true].into_iter().map(move |with_calls| StreamCase {
                mode,
                text_first,
                with_calls,
            })
        })
    })
}

impl StreamCase {
    fn stream(&self) -> String {
        let mut stream = String::new();
        if self.with_calls {
            stream.push_str(&record(tool_delta(0)));
        }
        let mut starts = [self.mode.reasoning_delta(0), json!({"content": TEXT[0]})];
        if self.text_first {
            starts.swap(0, 1);
        }
        for delta in starts {
            stream.push_str(&record(delta));
        }
        stream.push_str(&record(json!({"content": TEXT[1]})));
        if self.with_calls {
            stream.push_str(&record(tool_delta(1)));
        }
        stream.push_str(&record(self.mode.reasoning_delta(1)));
        stream.push_str("data: [DONE]\n\n");
        stream
    }

    fn replay_pair(&self, frozen: &FrozenRenderConfig, source: &str) -> (CallOptions, CallOptions) {
        let grouped = stored_reply(frozen, &self.stream());
        assert_eq!(
            grouped.len(),
            if self.with_calls { 4 } else { 2 },
            "{source} {self:?}"
        );
        match (&grouped[0], self.mode) {
            (
                ContentBlock::Reasoning {
                    text,
                    signature: None,
                },
                ReplyMode::Plain,
            ) => {
                assert_eq!(text, "Think twice.");
            }
            (
                ContentBlock::RedactedReasoning {
                    data,
                    provider_format: Some(EncryptedReasoningFormat::OpenRouter),
                },
                ReplyMode::RouterScalar | ReplyMode::RouterDetails,
            ) => {
                let state: Value = serde_json::from_str(data).unwrap();
                assert_eq!(state["reasoning"], "Think twice.");
            }
            (block, _) => {
                panic!("{source} {self:?}: expected intact reasoning at old block 0, got {block:?}")
            }
        }
        assert_eq!(grouped[1], super::text("Look here."), "{source} {self:?}");
        let calls: Vec<_> = grouped[2..]
            .iter()
            .map(|block| match block {
                ContentBlock::ToolCall(call) => call.tool_call_id.0.as_str(),
                other => panic!("{source} {self:?}: expected tool call at tail, got {other:?}"),
            })
            .collect();
        assert_eq!(
            calls.as_slice(),
            if self.with_calls {
                TOOL_IDS.as_slice()
            } else {
                &[]
            },
            "{source} {self:?}"
        );

        let mut today = request(grouped, source);
        if self.with_calls {
            let second = today.prompt.remove(4);
            today.prompt[3].content.extend(second.content);
        } else {
            today.prompt.drain(3..5);
        }
        let mut candidate = today.clone();
        if self.text_first {
            candidate.prompt[2].content.swap(0, 1);
        }
        assert_eq!(
            today.prompt != candidate.prompt,
            self.text_first,
            "{source} {self:?}"
        );
        (today, candidate)
    }
}

fn marked(frozen: &FrozenRenderConfig) -> Value {
    let mut value = serde_json::to_value(frozen).unwrap();
    value["arrival_order"] = json!(true);
    value
}

fn chat_source(mode: ReplyMode) -> (&'static str, FrozenRenderConfig) {
    match mode {
        ReplyMode::Plain => (
            "deepseek/deepseek-v4-pro",
            openai_chat_frozen_config("deepseek-v4-pro"),
        ),
        ReplyMode::RouterScalar | ReplyMode::RouterDetails => {
            let mut config = openai_chat_frozen_config("deepseek/deepseek-v4-pro");
            config.reasoning_echo = Some(ReasoningEchoPolicy::OPENROUTER);
            ("openrouter/deepseek/deepseek-v4-pro", config)
        }
    }
}

fn number_tags(opts: &mut CallOptions, frozen: &FrozenRenderConfig) {
    let rules = ComputedRules {
        render: true,
        clean: true,
    };
    let mut high = 0;
    for msg in &mut opts.prompt[1..] {
        number_message(msg, rules, &mut high).unwrap();
    }
    render_tags_into(
        &mut opts.prompt,
        TagRendering::for_render_config(&serde_json::to_value(frozen).unwrap()),
    );
}

fn assert_equal(before: &[u8], after: &[u8], case: &str) {
    assert!(
        before == after,
        "{case} changed request bytes\nbefore: {}\nafter: {}",
        String::from_utf8_lossy(before),
        String::from_utf8_lossy(after)
    );
}

#[test]
fn whole_blocks_preserve_chat_bytes_with_and_without_computed_tags() {
    for (route, frozen) in chat_profiles() {
        let arrival = serde_json::from_value(marked(&frozen)).unwrap();
        for case in stream_cases(ReplyMode::for_profile(&frozen)) {
            let (mut today, mut candidate) = case.replay_pair(&frozen, route);
            let description = format!("{route} {case:?}");
            let actual = stored_reply(&arrival, &case.stream());
            assert_eq!(actual, candidate.prompt[2].content, "{description}");
            candidate.prompt[2].content = actual;
            let before = render_without_bundle(&OpenAiChat, &frozen, &today);
            let after = render_without_bundle(&OpenAiChat, &arrival, &candidate);
            assert_equal(&before, &after, &description);

            number_tags(&mut today, &frozen);
            number_tags(&mut candidate, &arrival);
            let tagged_before = OpenAiChat.render(&frozen, &today);
            let tagged_after = OpenAiChat.render(&arrival, &candidate);
            assert_ne!(
                before, tagged_before,
                "{description}: the model must see computed tags"
            );
            assert_equal(
                &tagged_before,
                &tagged_after,
                &format!("{description} with computed tags"),
            );
        }
    }
}

const REPLAY_ROUTES: [(WireFamilyId, &str, &str); 6] = [
    (WireFamilyId::OpenAiResponses, "openai", "gpt-5.3-codex"),
    (
        WireFamilyId::OpenAiResponsesChatgpt,
        "openai",
        "gpt-5.3-codex",
    ),
    (
        WireFamilyId::AnthropicMessages,
        "anthropic",
        "claude-sonnet-4-5",
    ),
    (
        WireFamilyId::BedrockConverse,
        "amazon-bedrock",
        "anthropic.claude-sonnet-4-5-20250929-v1:0",
    ),
    (WireFamilyId::Gemini, "google", "gemini-3.5-flash"),
    (
        WireFamilyId::GoogleCodeAssist,
        "google",
        "gemini-3.5-flash-low",
    ),
];

#[test]
fn whole_blocks_preserve_bytes_when_a_later_episode_changes_families_and_models() {
    for (family, provider, model) in REPLAY_ROUTES {
        let wire = wire_family(family);
        let mut frozen = frozen_config_for_family(family, model);
        let step_context = if family == WireFamilyId::GoogleCodeAssist {
            frozen.project_id = Some("project-golden-123".into());
            google_codeassist_render_golden::fixed_request().step_context
        } else {
            None
        };

        for case in stream_cases(&MODES) {
            let (source, chat) = chat_source(case.mode);
            let (mut today, mut candidate) = case.replay_pair(&chat, source);
            for opts in [&mut today, &mut candidate] {
                opts.target_model = Some(ModelHandle::new(provider, model));
                opts.step_context = step_context.clone();
                assert_ne!(opts.prompt[2].origin, opts.target_model);
            }
            let description = format!("{family:?} replay of {source} {case:?}");
            let before = render_without_bundle(wire.as_ref(), &frozen, &today);
            let after = render_without_bundle(wire.as_ref(), &frozen, &candidate);
            assert_equal(&before, &after, &description);

            let rendered = std::str::from_utf8(&before).unwrap();
            assert!(
                rendered.contains("Look here."),
                "{description}: missing assistant text"
            );
            for argument in super::TIME_ZONES {
                assert_eq!(
                    rendered.contains(argument),
                    case.with_calls,
                    "{description}: wrong tool-call payloads"
                );
            }
            today.prompt[2].content.remove(0);
            let without_reasoning = wire.render(&frozen, &today);
            assert_equal(
                &before,
                &without_reasoning,
                &format!("{description} without the reasoning block"),
            );
        }
    }
}

#[test]
fn marked_chat_whole_blocks_preserve_bedrock_bytes_for_a_matching_handle() {
    let family = WireFamilyId::BedrockConverse;
    let wire = wire_family(family);
    for case in stream_cases(&MODES) {
        let (source, chat) = chat_source(case.mode);
        let (today, mut candidate) = case.replay_pair(&chat, source);
        let mut frozen = frozen_config_for_family(family, &chat.wire_model_id);
        assert!(frozen.bedrock_reasoning);
        let before = wire.render(&frozen, &today);
        let mut expected = vec!["text"];
        if matches!(case.mode, ReplyMode::Plain) {
            expected.insert(0, "reasoningContent");
        }
        if case.with_calls {
            expected.extend(["toolUse", "toolUse"]);
        }
        assert_eq!(bedrock_assistant_types(&before), expected, "{case:?}");
        candidate.prompt[2].ordinal = Some(2);
        let next_start = candidate.prompt.len() - 1;
        candidate.render_episodes = std::sync::Arc::new(RenderHistory::from(vec![
            EpisodeRenderInput {
                prompt_start: 1,
                first_user: Some(1),
                frozen_config: marked(&chat).into(),
            },
            EpisodeRenderInput {
                prompt_start: next_start,
                first_user: Some(next_start),
                frozen_config: serde_json::to_value(&frozen).unwrap().into(),
            },
        ]));
        assert_equal(
            &before,
            &wire.render(&frozen, &candidate),
            &format!("{case:?}"),
        );

        if case.text_first && matches!(case.mode, ReplyMode::Plain) {
            // Imported or native Bedrock history did not opt into Chat's storage permutation.
            for source_config in [Value::Null, serde_json::to_value(&frozen).unwrap()] {
                let mut unmarked = candidate.clone();
                std::sync::Arc::make_mut(&mut unmarked.render_episodes).episodes[0].frozen_config =
                    source_config.into();
                let mut expected = expected.clone();
                expected.swap(0, 1);
                assert_eq!(
                    bedrock_assistant_types(&wire.render(&frozen, &unmarked)),
                    expected
                );
            }
        }
        frozen.bedrock_reasoning = false;
        assert_equal(
            &wire.render(&frozen, &today),
            &wire.render(&frozen, &candidate),
            &format!("{case:?}: Bedrock with reasoning disabled"),
        );
    }
}

fn bedrock_assistant_types(bytes: &[u8]) -> Vec<String> {
    let body: Value = serde_json::from_slice(bytes).unwrap();
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "assistant")
        .unwrap()["content"]
        .as_array()
        .unwrap()
        .iter()
        .map(|block| block.as_object().unwrap().keys().next().unwrap().to_owned())
        .collect()
}

#[test]
fn whole_blocks_change_only_reasoning_and_text_part_ids() {
    for case in stream_cases(&MODES) {
        let (source, chat) = chat_source(case.mode);
        let (today, candidate) = case.replay_pair(&chat, source);
        let parts = |opts: &CallOptions| {
            let facts: Vec<_> = (1..=opts.prompt.len())
                .map(|ordinal| EntryFacts {
                    mid: format!("message-{ordinal}"),
                    ordinal: ordinal as u64,
                    ..EntryFacts::default()
                })
                .collect();
            let entries = project(&opts.prompt, &facts, &Deliveries::default(), false);
            assert_eq!(entries[2].mid, "message-3");
            assert_eq!(entries[2].ordinal, 3);
            entries[2].parts.clone()
        };
        let before = parts(&today);
        let after = parts(&candidate);
        assert_eq!(
            before.len(),
            if case.with_calls { 4 } else { 2 },
            "{case:?}"
        );
        assert_eq!(before.len(), after.len(), "{case:?}");
        for (index, new) in after.iter().enumerate() {
            let old_index = if case.text_first && index < 2 {
                1 - index
            } else {
                index
            };
            let old = &before[old_index];
            assert_eq!(old.id, old_index.to_string(), "{case:?}");
            assert_eq!(new.id, index.to_string(), "{case:?}");
            assert_eq!(old.tag, new.tag, "{case:?} at {index}");
            assert_eq!(old.seal, new.seal, "{case:?} at {index}");
            assert_eq!(
                serde_json::to_value(&old.body).unwrap(),
                serde_json::to_value(&new.body).unwrap(),
                "{case:?} at {index}"
            );
        }
    }
}
