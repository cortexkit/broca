//! A message that comes back without what a seal removed is sent, on every provider's wire, as the
//! same message that never had it.

use broca_provider::families::frozen_config_for_family;
use broca_provider::policy::ReasoningEchoPolicy;
use broca_provider::spec::WireFamilyId;

use super::*;

/// The parts of a reply that a seal removes, as `family` writes them, around those it keeps.
fn answer(family: WireFamilyId, name: &str) -> Vec<ContentBlock> {
    let hidden =
        |format: Option<EncryptedReasoningFormat>, data: Value| ContentBlock::RedactedReasoning {
            data: data.to_string().into(),
            provider_format: format,
        };
    let said = |text: &str, format: TextProviderFormat, state: Value| ContentBlock::TextWithState {
        text: text.into(),
        provider_state: TextProviderState {
            format,
            data: state.to_string(),
        },
    };
    let responses = |reasoning, format| {
        vec![
            hidden(
                Some(reasoning),
                json!({"type": "reasoning", "id": format!("rs_{name}"), "summary": [],
                    "encrypted_content": format!("sealed-{name}")}),
            ),
            said("I look.", format, json!({"phase": "commentary"})),
            said(
                &format!("done {name}"),
                format,
                json!({"phase": "final_answer"}),
            ),
        ]
    };
    let gemini = |format| {
        vec![
            thinking(name, true),
            said(
                &format!("done {name}"),
                format,
                json!({"thoughtSignature": "c2lnbmVk"}),
            ),
            // A signature that arrived on an empty text.
            said("", format, json!({"thoughtSignature": "ZW1wdHk="})),
        ]
    };
    match family {
        WireFamilyId::AnthropicMessages | WireFamilyId::BedrockConverse => vec![
            thinking(name, true),
            ContentBlock::RedactedReasoning {
                data: format!("aGlkZGVu{name}").into(),
                provider_format: None,
            },
            text(format!("done {name}")),
        ],
        WireFamilyId::OpenAiChat => vec![
            hidden(
                Some(EncryptedReasoningFormat::OpenRouter),
                json!({"reasoning_details": [{"type": "reasoning.encrypted", "data": name}]}),
            ),
            text(format!("done {name}")),
        ],
        WireFamilyId::OpenAiResponses => responses(
            EncryptedReasoningFormat::OpenAiResponses,
            TextProviderFormat::OpenAiResponses,
        ),
        WireFamilyId::OpenAiResponsesChatgpt => responses(
            EncryptedReasoningFormat::OpenAiResponsesChatgpt,
            TextProviderFormat::OpenAiResponsesChatgpt,
        ),
        WireFamilyId::Gemini => gemini(TextProviderFormat::Gemini),
        WireFamilyId::GoogleCodeAssist => gemini(TextProviderFormat::GoogleCodeAssist),
    }
}

/// `answer` with a tool call in front of its last text, signed where the family signs calls.
fn calling(family: WireFamilyId, name: &str) -> Vec<ContentBlock> {
    let mut content = answer(family, name);
    content.truncate(content.len() - 1);
    let ContentBlock::ToolCall(mut called) = call(name, "src/main.rs") else {
        unreachable!()
    };
    if matches!(
        family,
        WireFamilyId::Gemini | WireFamilyId::GoogleCodeAssist
    ) {
        called.thought_signature = Some("Y2FsbA==".into());
    }
    content.push(ContentBlock::ToolCall(called));
    content
}

#[tokio::test]
async fn a_message_that_lost_its_opaque_parts_is_sent_as_one_that_never_had_them() {
    let families = [
        (WireFamilyId::AnthropicMessages, "claude-sonnet-4-5"),
        (WireFamilyId::BedrockConverse, "anthropic.claude-sonnet-4-5"),
        (WireFamilyId::OpenAiChat, "deepseek/deepseek-r1"),
        (WireFamilyId::OpenAiResponses, "gpt-5.5"),
        (WireFamilyId::OpenAiResponsesChatgpt, "gpt-5.5"),
        (WireFamilyId::Gemini, "gemini-3-pro"),
        (WireFamilyId::GoogleCodeAssist, "gemini-3-pro"),
    ];
    for (family, model) in families {
        let mut config = frozen_config_for_family(family, model);
        config.provider_text_state = true;
        config.bedrock_reasoning = true;
        config.preserved_reasoning = Some(false);
        config.project_id = Some("project".into());
        if family == WireFamilyId::OpenAiChat {
            config.reasoning_echo = Some(ReasoningEchoPolicy::OPENROUTER);
        }
        let config = frozen(&config);
        let mut chats = Chat::pair(&config).await;
        for (chat, bare) in chats.iter_mut().zip([false, true]) {
            // The second chat's replies never had the parts.
            let plain = |mut content: Vec<ContentBlock>| {
                if bare {
                    let mut message = Message::new(Role::Assistant, content);
                    never_had(&mut message);
                    content = message.content;
                }
                Step(content)
            };
            let steps = vec![plain(calling(family, "a")), plain(answer(family, "b"))];
            chat.run("r1", vec![person("go")], steps).await;
            for (version, cut) in [(1, Some(4)), (2, None)] {
                let does: Vec<_> = cut.into_iter().map(Does::Cut).collect();
                let view = chat.view(version, &does, &[]).await;
                chat.accept(view).await;
                let run = format!("v{version}");
                chat.run(&run, vec![person("on")], vec![plain(vec![text("ok")])])
                    .await;
            }
        }
        assert!(
            !chats[0].pruned().await.is_empty(),
            "{family:?}: the seal removed something"
        );
        // The second chat's replies are sent as an import's, which name no model that wrote them:
        // a model's own thinking that never was signed can be sent again where a model writes
        // such thinking, but what is left of signed thinking can't.
        let mut sent = Vec::new();
        for chat in &mut chats {
            let steps = vec![Step(vec![text("last")])];
            sent.push(chat.run("last", vec![person("on")], steps).await.remove(0));
        }
        let got = body(&config, &sent[0]);
        for message in &mut sent[1].prompt {
            message.origin = None;
        }
        assert_eq!(got, body(&config, &sent[1]), "{family:?}");
        assert!(got.contains("done b"), "{family:?}: the messages came back");
    }
}
