//! Runs whose render config froze the catalog's `preserved_reasoning` fact: a tool change cuts
//! the reasoning before it on a Responses or ChatGPT run that froze `true`, never on a run that
//! froze `false`, and never on Gemini or OpenAI Chat.

use super::preserved_reasoning::{
    encrypted, next, recorded_floor, render, responses_routes, tools_after, tools_before,
};
use super::revision14::{body, route, signed, start};
use super::*;
use broca_provider::families::{
    gemini_frozen_config, openai_chat_frozen_config, Gemini, OpenAiChat,
};
use broca_provider::wire::WireFamily;

/// GPT-6.2 with the fact `true`, on Responses and on ChatGPT: the run after a tool change leaves
/// out the encrypted reasoning from before it and keeps its own, records the cut on each attempt,
/// and a resume from before its second attempt sends the same bytes.
#[tokio::test]
async fn a_bound_responses_run_drops_reasoning_before_a_tool_change_and_resumes_alike() {
    for (model, config, family, format) in responses_routes() {
        let mut config = config;
        config.preserved_reasoning = Some(true);
        let route = (model, config.clone());
        ROUTE
            .scope(
                route,
                Box::pin(async {
                    let first =
                        next(None, "r1", tools_before(), vec![encrypted("one", format, false)])
                            .await;
                    let second = next(
                        Some(start(first)),
                        "r2",
                        tools_after(),
                        vec![
                            encrypted("two", format, true),
                            encrypted("done", format, false),
                        ],
                    )
                    .await;
                    let requests = &second.outcome.requests;
                    assert_eq!(requests.len(), 2, "{:?}", config.family_id);
                    for request in requests {
                        assert_eq!(request.render_episodes.signed_floor, Some(3));
                        let sent = render(family, &config, request);
                        assert!(!sent.contains("cipher:one"), "{sent}");
                    }
                    let sent = render(family, &config, &requests[1]);
                    assert!(sent.contains("cipher:two"), "{sent}");
                    let floors = recorded_floor(&second, "r2");
                    assert_eq!(floors.len(), 2);
                    assert!(
                        floors.iter().all(|floor| floor.is_some() && *floor == floors[0]),
                        "{floors:?}"
                    );

                    let last_attempt = second
                        .records
                        .iter()
                        .rposition(|record| matches!(record, Record::Attempt(attempt) if attempt.run_id == "r2"))
                        .unwrap();
                    let mut replay = reader_scenario(vec![encrypted("done", format, false)]);
                    replay.tools = tools_after();
                    let resumed = Box::pin(new_source(
                        &replay,
                        Some(second.cut(last_attempt)),
                        replay.steps.clone(),
                    ))
                    .await;
                    assert_eq!(resumed.outcome.requests.len(), 1);
                    assert_eq!(render(family, &config, &resumed.outcome.requests[0]), sent);
                }),
            )
            .await;
    }
}

/// Opus with the fact `false`: a tool change keeps the earlier signed thinking and records no
/// cut. The same session without the fact drops it, as every v4 run does today.
#[tokio::test]
async fn an_unbound_anthropic_run_keeps_signed_thinking_across_a_tool_change() {
    for fact in [Some(false), None] {
        let (model, mut config) = route("claude-opus-5-5", 4);
        config.preserved_reasoning = fact;
        ROUTE
            .scope(
                (model, config.clone()),
                Box::pin(async {
                    let first = next(None, "r1", tools_before(), vec![signed("one", false)]).await;
                    let second = next(
                        Some(start(first)),
                        "r2",
                        tools_after(),
                        vec![signed("two", false)],
                    )
                    .await;
                    let sent = body(&config, &second.outcome.requests[0]);
                    let floors = recorded_floor(&second, "r2");
                    if fact == Some(false) {
                        assert!(sent.contains("signature-one"), "{sent}");
                        assert_eq!(floors, [None]);
                    } else {
                        assert!(!sent.contains("signature-one"), "{sent}");
                        assert!(floors[0].is_some());
                    }
                }),
            )
            .await;
    }
}

/// Gemini and OpenAI Chat with the fact `true` don't drop: the session sends the same bytes and
/// records the same floors as without the fact.
#[tokio::test]
async fn a_bound_fact_drops_nothing_on_gemini_or_chat() {
    let routes: [(ModelHandle, FrozenRenderConfig, &dyn WireFamily); 2] = [
        (
            ModelHandle::new("google", "gemini-3-pro"),
            gemini_frozen_config("gemini-3-pro"),
            &Gemini,
        ),
        (
            ModelHandle::new("moonshot", "k3.1-pro"),
            openai_chat_frozen_config("k3.1-pro"),
            &OpenAiChat,
        ),
    ];
    for (model, config, family) in routes {
        let mut sent = Vec::new();
        for fact in [None, Some(true)] {
            let mut config = config.clone();
            config.preserved_reasoning = fact;
            let session = ROUTE
                .scope(
                    (model.clone(), config.clone()),
                    Box::pin(async {
                        let first =
                            next(None, "r1", tools_before(), vec![signed("one", false)]).await;
                        let second = next(
                            Some(start(first)),
                            "r2",
                            tools_after(),
                            vec![signed("two", false)],
                        )
                        .await;
                        let floors: Vec<bool> = recorded_floor(&second, "r2")
                            .iter()
                            .map(Option::is_some)
                            .collect();
                        let bodies: Vec<String> = second
                            .outcome
                            .requests
                            .iter()
                            .map(|request| render(family, &config, request))
                            .collect();
                        (bodies, floors)
                    }),
                )
                .await;
            sent.push(session);
        }
        assert_eq!(sent[0], sent[1], "{:?}", config.family_id);
        // Gemini echoes the earlier signed reasoning; OpenAI Chat's route sends none at all.
        if config.family_id == broca_provider::spec::WireFamilyId::Gemini {
            assert!(
                sent[0].0.iter().all(|body| body.contains("signature-one")),
                "{:?}",
                sent[0].0
            );
        }
    }
}

/// The run loop and the compaction views decide over a config's JSON form, the renderers over
/// the typed config; both give the same answer for every family, renderer version and fact.
#[test]
fn the_json_and_typed_decisions_agree() {
    use broca_provider::families::{
        anthropic_frozen_config, bedrock_frozen_config, google_codeassist_frozen_config,
        openai_responses_chatgpt_frozen_config, openai_responses_frozen_config,
    };
    let configs = [
        anthropic_frozen_config("claude-opus-5-5"),
        openai_responses_frozen_config("gpt-6.2"),
        openai_responses_chatgpt_frozen_config("gpt-6.2"),
        openai_chat_frozen_config("k3.1-pro"),
        gemini_frozen_config("gemini-3-pro"),
        bedrock_frozen_config("anthropic.claude-opus-5-5"),
        google_codeassist_frozen_config("gemini-3-pro"),
    ];
    let mut dropping = 0;
    for config in configs {
        for version in [3, 4, 9] {
            for fact in [None, Some(true), Some(false)] {
                let mut config = config.clone();
                config.renderer_version = version;
                config.preserved_reasoning = fact;
                let typed = config.drops_reasoning_before_change();
                let json = broca_core::signed_floor::drops_reasoning_before_change(
                    &serde_json::to_value(&config).unwrap(),
                );
                assert_eq!(typed, json, "{:?} v{version} {fact:?}", config.family_id);
                if config.family_id == broca_provider::spec::WireFamilyId::BedrockConverse {
                    assert_eq!(typed, fact == Some(true), "Bedrock v{version} {fact:?}");
                }
                dropping += usize::from(typed);
            }
        }
    }
    // Anthropic v4 and v9 with the fact unknown or true, plus both Responses families and
    // Bedrock Converse with `true` at every version.
    assert_eq!(dropping, 4 + 6 + 3);
}
