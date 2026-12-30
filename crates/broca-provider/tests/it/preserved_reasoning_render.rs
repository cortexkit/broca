//! A run that froze the catalog's `preserved_reasoning` fact renders by it: a Responses or
//! ChatGPT run that froze `true` leaves out the encrypted reasoning items its history's floor
//! covers, and a Bedrock one the signed blocks; a run that froze `false` keeps all of its reasoning, and a config without the fact
//! renders exactly as before the member existed.

use std::sync::Arc;

use broca_protocol::content::EncryptedReasoningFormat;
use broca_protocol::request::ModelHandle;
use broca_protocol::{CallOptions, ContentBlock, Message, Role};
use broca_provider::families::{
    anthropic_frozen_config, bedrock_frozen_config, gemini_frozen_config,
    openai_chat_frozen_config, openai_responses_chatgpt_frozen_config,
    openai_responses_frozen_config, AnthropicMessages, BedrockConverse, Gemini, OpenAiChat,
    OpenAiResponses, OpenAiResponsesChatgpt,
};
use broca_provider::spec::WireFamilyId;
use broca_provider::wire::{FrozenRenderConfig, WireFamily};
use serde_json::json;

fn text(text: &str) -> ContentBlock {
    ContentBlock::Text { text: text.into() }
}

fn encrypted(id: &str, format: EncryptedReasoningFormat) -> ContentBlock {
    ContentBlock::RedactedReasoning {
        data: json!({"type": "reasoning", "id": id, "encrypted_content": format!("cipher:{id}")})
            .to_string()
            .into(),
        provider_format: Some(format),
    }
}

fn signed(id: &str) -> ContentBlock {
    ContentBlock::Reasoning {
        text: format!("thinking {id}").into(),
        signature: Some(format!("signature-{id}").into()),
    }
}

fn message(role: Role, ordinal: u64, content: Vec<ContentBlock>) -> Message {
    let mut message = Message::new(role, content);
    message.ordinal = Some(ordinal);
    message
}

/// Two turns, each answered with reasoning, and a third question. `floor` names the first
/// message whose reasoning may still be sent: the second turn's question, at ordinal 2.
fn two_turns(reasoning: impl Fn(&str) -> ContentBlock, floor: Option<u64>) -> CallOptions {
    let mut opts = CallOptions::new(vec![
        message(Role::User, 0, vec![text("first question")]),
        message(Role::Assistant, 1, vec![reasoning("before"), text("one")]),
        message(Role::User, 2, vec![text("second question")]),
        message(Role::Assistant, 3, vec![reasoning("after"), text("two")]),
        message(Role::User, 4, vec![text("third question")]),
    ]);
    Arc::make_mut(&mut opts.render_episodes).signed_floor = floor;
    opts
}

fn with_fact(mut frozen: FrozenRenderConfig, fact: Option<bool>) -> FrozenRenderConfig {
    frozen.preserved_reasoning = fact;
    frozen
}

fn body(family: &dyn WireFamily, frozen: &FrozenRenderConfig, opts: &CallOptions) -> String {
    String::from_utf8(family.render(frozen, opts)).unwrap()
}

fn responses_routes() -> [(
    &'static dyn WireFamily,
    FrozenRenderConfig,
    EncryptedReasoningFormat,
); 2] {
    [
        (
            &OpenAiResponses,
            openai_responses_frozen_config("gpt-6.2"),
            EncryptedReasoningFormat::OpenAiResponses,
        ),
        (
            &OpenAiResponsesChatgpt,
            openai_responses_chatgpt_frozen_config("gpt-6.2"),
            EncryptedReasoningFormat::OpenAiResponsesChatgpt,
        ),
    ]
}

/// A Responses or ChatGPT run that froze `true` leaves out the encrypted reasoning items before
/// the floor and keeps the ones after it; without a floor it sends every item.
#[test]
fn a_bound_responses_run_leaves_out_reasoning_before_the_floor() {
    for (family, frozen, format) in responses_routes() {
        let bound = with_fact(frozen, Some(true));
        let cut = body(
            family,
            &bound,
            &two_turns(|id| encrypted(id, format), Some(2)),
        );
        assert!(!cut.contains("cipher:before"), "{cut}");
        assert!(cut.contains("cipher:after"), "{cut}");
        let whole = body(family, &bound, &two_turns(|id| encrypted(id, format), None));
        assert!(whole.contains("cipher:before") && whole.contains("cipher:after"));
    }
}

/// Without the fact, and with `false`, a Responses floor changes no byte: the request equals the
/// one rendered with no floor at all.
#[test]
fn an_unbound_or_unknown_responses_run_keeps_its_bytes_under_a_floor() {
    for (family, frozen, format) in responses_routes() {
        let floorless = body(
            family,
            &frozen,
            &two_turns(|id| encrypted(id, format), None),
        );
        assert!(floorless.contains("cipher:before"));
        for fact in [None, Some(false)] {
            let config = with_fact(frozen.clone(), fact);
            let floored = body(
                family,
                &config,
                &two_turns(|id| encrypted(id, format), Some(2)),
            );
            assert_eq!(floored, floorless, "{fact:?}");
        }
    }
}

/// An Anthropic run that froze `false` keeps the signed thinking a floor covers; without the
/// fact it leaves it out, as every v4 run does today.
#[test]
fn an_unbound_anthropic_run_keeps_signed_thinking_under_a_floor() {
    let frozen = anthropic_frozen_config("claude-opus-5");
    let floored = two_turns(signed, Some(2));
    let kept = body(
        &AnthropicMessages,
        &with_fact(frozen.clone(), Some(false)),
        &floored,
    );
    assert!(kept.contains("signature-before"), "{kept}");
    assert_eq!(
        kept,
        body(
            &AnthropicMessages,
            &with_fact(frozen.clone(), Some(false)),
            &two_turns(signed, None)
        )
    );
    let today = body(&AnthropicMessages, &frozen, &floored);
    assert!(!today.contains("signature-before") && today.contains("signature-after"));
    assert_eq!(
        body(&AnthropicMessages, &with_fact(frozen, Some(true)), &floored),
        today
    );
}

/// Claude on Bedrock binds its thinking like Claude at Anthropic does, for the models the catalog
/// says so of. Any other Bedrock run sends all of its thinking back, whatever the floor.
#[test]
fn a_bound_bedrock_run_leaves_out_signed_thinking_before_the_floor() {
    let model = ModelHandle::new("amazon-bedrock", "anthropic.claude-opus-5-5");
    let frozen = bedrock_frozen_config(&model.model_id);
    assert!(frozen.bedrock_reasoning);
    let turns = |floor| {
        let mut opts = two_turns(signed, floor);
        for message in &mut opts.prompt {
            message.origin = Some(model.clone());
        }
        opts.target_model = Some(model.clone());
        opts
    };
    let render = |fact, floor| {
        body(
            &BedrockConverse,
            &with_fact(frozen.clone(), fact),
            &turns(floor),
        )
    };
    let cut = render(Some(true), Some(2));
    assert!(!cut.contains("signature-before"), "{cut}");
    assert!(cut.contains("signature-after"), "{cut}");
    let whole = render(Some(true), None);
    assert!(whole.contains("signature-before") && whole.contains("signature-after"));
    for fact in [None, Some(false)] {
        assert_eq!(render(fact, Some(2)), whole, "{fact:?}");
    }
}

/// Gemini and OpenAI Chat don't drop reasoning whatever the fact says: a floor and the fact
/// leave their requests as they render with neither.
#[test]
fn the_fact_never_drops_on_gemini_or_chat() {
    let routes: [(&dyn WireFamily, FrozenRenderConfig); 2] = [
        (&Gemini, gemini_frozen_config("gemini-3-pro")),
        (&OpenAiChat, openai_chat_frozen_config("gpt-6.2")),
    ];
    for (family, frozen) in routes {
        let plain = body(family, &frozen, &two_turns(signed, None));
        for fact in [Some(true), Some(false)] {
            let config = with_fact(frozen.clone(), fact);
            assert!(!config.drops_reasoning_before_change());
            assert_eq!(
                body(family, &config, &two_turns(signed, Some(2))),
                plain,
                "{:?} {fact:?}",
                frozen.family_id
            );
        }
    }
}

/// The member is omitted when unknown, so every config recorded before it keeps its bytes, and
/// it is spelled as the session store's rollback-floor table lists it.
#[test]
fn the_fact_is_omitted_when_unknown_and_named_as_the_floor_table_lists_it() {
    let frozen = openai_responses_frozen_config("gpt-6.2");
    let unknown = serde_json::to_value(&frozen).unwrap();
    assert!(unknown
        .get(FrozenRenderConfig::PRESERVED_REASONING_MEMBER)
        .is_none());
    let known = serde_json::to_value(with_fact(frozen, Some(true))).unwrap();
    assert_eq!(known["preserved_reasoning"], true);
    assert_eq!(
        FrozenRenderConfig::PRESERVED_REASONING_MEMBER,
        "preserved_reasoning"
    );
    let decoded: FrozenRenderConfig = serde_json::from_value(known).unwrap();
    assert_eq!(decoded.preserved_reasoning, Some(true));
}

/// The decision over every family, renderer version and fact.
#[test]
fn the_decision_table() {
    let anthropic = |version: u32, fact| {
        let mut frozen = with_fact(anthropic_frozen_config("claude-opus-5-5"), fact);
        frozen.renderer_version = version;
        frozen.drops_reasoning_before_change()
    };
    assert!(anthropic(4, None) && anthropic(4, Some(true)) && !anthropic(4, Some(false)));
    assert!(!anthropic(3, None) && !anthropic(3, Some(true)) && !anthropic(3, Some(false)));
    for (_, frozen, _) in responses_routes() {
        assert!(matches!(
            frozen.family_id,
            WireFamilyId::OpenAiResponses | WireFamilyId::OpenAiResponsesChatgpt
        ));
        assert!(with_fact(frozen.clone(), Some(true)).drops_reasoning_before_change());
        assert!(!with_fact(frozen.clone(), Some(false)).drops_reasoning_before_change());
        assert!(!with_fact(frozen, None).drops_reasoning_before_change());
    }
    let bedrock = bedrock_frozen_config("anthropic.claude-opus-5-5");
    assert!(with_fact(bedrock.clone(), Some(true)).drops_reasoning_before_change());
    assert!(!with_fact(bedrock.clone(), Some(false)).drops_reasoning_before_change());
    assert!(!with_fact(bedrock, None).drops_reasoning_before_change());
}
