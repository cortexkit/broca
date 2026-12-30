//! Fresh direct Claude episodes freeze the renderer version that follows the catalog's facts.
//! On a model whose `preserved_reasoning` is true, Opus 5.6 and Sonnet 5.6 here, their requests
//! bind the signed reasoning they send back.

use super::client_plan::{resolve_thinking_episode, with_thinking_catalog, ADAPTIVE_ONLY_MODELS};
use super::*;
use broca_protocol::gateway::{GatewayEndpoint, GatewayScheme};
use broca_protocol::request::ModelHandle;
use broca_provider::families::{
    ANTHROPIC_CATALOG_FACTS_RENDERER_VERSION, ANTHROPIC_RENDERER_VERSION,
    ANTHROPIC_THINKING_BINDING_RENDERER_VERSION,
};
use broca_provider::wire::{AuthHandle, HttpRequest};
use serde_json::{json, Value};

const BINDING_BETA: &str = "thinking-binding-controls-2026-08-01";

fn drop_block() -> Value {
    json!({"prefix_mismatch_behavior": "drop_block"})
}

/// The episode's frozen config, read back from the provider as a resume would.
fn frozen_of(resolved: &ProviderResolution) -> FrozenRenderConfig {
    serde_json::from_value(resolved.provider.render_config_blob()).unwrap()
}

fn assistant(wire_model: &str, content: Vec<ContentBlock>) -> Message {
    let mut message = Message::new(Role::Assistant, content);
    message.origin = Some(ModelHandle::new("anthropic", wire_model));
    message
}

fn user(text: &str) -> Message {
    Message::new(
        Role::User,
        vec![ContentBlock::Text {
            text: text.to_owned().into(),
        }],
    )
}

fn signed(signature: &str) -> ContentBlock {
    ContentBlock::Reasoning {
        text: "earlier thought".to_owned().into(),
        signature: Some(signature.to_owned().into()),
    }
}

fn redacted(data: &str) -> ContentBlock {
    ContentBlock::RedactedReasoning {
        data: data.to_owned().into(),
        provider_format: None,
    }
}

fn answer() -> ContentBlock {
    ContentBlock::Text {
        text: "earlier answer".to_owned().into(),
    }
}

/// A request to `wire_model` whose prompt is `messages` after the caller's system prompt.
fn request(wire_model: &str, messages: Vec<Message>) -> CallOptions {
    let mut opts = anthropic_options();
    opts.prompt.extend(messages);
    opts.target_model = Some(ModelHandle::new("anthropic", wire_model));
    opts
}

/// The first request of a run, then a later one that sends the first reply's reasoning back.
fn first_and_later(wire_model: &str, reasoning: ContentBlock) -> (CallOptions, CallOptions) {
    let first = request(wire_model, vec![user("first question")]);
    let later = request(
        wire_model,
        vec![
            user("first question"),
            assistant(wire_model, vec![reasoning, answer()]),
            user("second question"),
        ],
    );
    (first, later)
}

fn body(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

fn endpoint(frozen: &FrozenRenderConfig, bytes: Vec<u8>) -> HttpRequest {
    AnthropicMessages.endpoint(frozen, &AuthHandle::None, bytes)
}

/// How many times the request's `anthropic-beta` header names the thinking-binding beta.
fn binding_betas(request: &HttpRequest) -> usize {
    header(request, "anthropic-beta").map_or(0, |betas| {
        betas
            .split(',')
            .filter(|beta| beta.trim() == BINDING_BETA)
            .count()
    })
}

/// The same config at the default renderer version: what the episode sent before this version.
fn at_default_version(frozen: &FrozenRenderConfig) -> FrozenRenderConfig {
    let mut v5 = frozen.clone();
    v5.renderer_version = ANTHROPIC_RENDERER_VERSION;
    v5
}

/// A thinking episode: signed reasoning is sent back, and only then does `thinking` carry the
/// binding. Every other member, and every byte of the first request, matches the default
/// version's request.
fn assert_thinking_episode_binds(wire_model: &str, method: AuthMethod, effort: Option<&str>) {
    let label = format!("{wire_model}/{method:?}/{effort:?}");
    let resolved = resolve_thinking_episode(wire_model, method, effort, None).unwrap();
    assert_eq!(
        resolved.provider.renderer_version(),
        ANTHROPIC_CATALOG_FACTS_RENDERER_VERSION,
        "{label}"
    );
    let frozen = frozen_of(&resolved);
    let v5 = at_default_version(&frozen);
    let mut first_headers = None;
    for reasoning in [signed("sig-1"), redacted("opaque")] {
        let (first, later) = first_and_later(wire_model, reasoning);

        let first_bytes = resolved.provider.render_request(&first);
        assert_eq!(
            first_bytes,
            AnthropicMessages.render(&v5, &first),
            "{label}"
        );
        let first_body = body(&first_bytes);
        assert_eq!(first_body["thinking"]["type"], "adaptive", "{label}");
        assert!(
            first_body["thinking"].get("block_binding").is_none(),
            "{label}"
        );

        let later_bytes = resolved.provider.render_request(&later);
        let mut later_body = body(&later_bytes);
        let mut v5_body = body(&AnthropicMessages.render(&v5, &later));
        assert_eq!(
            later_body["thinking"]["display"], "summarized",
            "the display choice is kept: {label}"
        );
        assert_eq!(
            later_body["thinking"]["block_binding"],
            drop_block(),
            "{label}"
        );
        assert_eq!(
            later_body.get("output_config"),
            v5_body.get("output_config"),
            "no effort is added: {label}"
        );
        // Apart from the binding, the later request is the default version's request.
        later_body["thinking"]
            .as_object_mut()
            .unwrap()
            .remove("block_binding");
        if frozen.claude_code_persona.is_some() {
            // The persona's signed billing text covers the whole body, binding included.
            for value in [&mut later_body, &mut v5_body] {
                value["system"][0].as_object_mut().unwrap().remove("text");
            }
        }
        assert_eq!(later_body, v5_body, "{label}");
        assert_eq!(
            resolved.provider.request_len(&later).unwrap(),
            later_bytes.len(),
            "{label}"
        );

        // The beta is named once, on the first request as on the later one.
        let first_request = endpoint(&frozen, first_bytes);
        let later_request = endpoint(&frozen, later_bytes);
        assert_eq!(binding_betas(&first_request), 1, "{label}");
        assert_eq!(
            header(&first_request, "anthropic-beta"),
            header(&later_request, "anthropic-beta"),
            "{label}"
        );
        let betas = header(&first_request, "anthropic-beta").map(str::to_owned);
        assert_eq!(
            *first_headers.get_or_insert(betas.clone()),
            betas,
            "{label}"
        );
    }
}

#[test]
fn direct_claude_56_thinking_episodes_bind_signed_reasoning() {
    with_thinking_catalog(Some("high"), || {
        for wire_model in ADAPTIVE_ONLY_MODELS {
            // A sign-in that names no effort sends the catalog's default.
            assert_thinking_episode_binds(wire_model, AuthMethod::Oauth, None);
            assert_thinking_episode_binds(wire_model, AuthMethod::Oauth, Some("high"));
            // An API key thinks only with an explicit effort.
            assert_thinking_episode_binds(wire_model, AuthMethod::ApiKey, Some("low"));
        }
    });
}

/// An API-key episode with no effort sends no `thinking` and no reasoning back, whatever its
/// history holds; its body is the default version's.
#[test]
fn direct_claude_56_api_key_without_effort_sends_no_thinking() {
    with_thinking_catalog(Some("high"), || {
        for wire_model in ADAPTIVE_ONLY_MODELS {
            let resolved =
                resolve_thinking_episode(wire_model, AuthMethod::ApiKey, None, None).unwrap();
            assert_eq!(
                resolved.provider.renderer_version(),
                ANTHROPIC_CATALOG_FACTS_RENDERER_VERSION
            );
            let frozen = frozen_of(&resolved);
            let v5 = at_default_version(&frozen);
            for reasoning in [signed("sig-1"), redacted("opaque")] {
                let (first, later) = first_and_later(wire_model, reasoning);
                for opts in [first, later] {
                    let bytes = resolved.provider.render_request(&opts);
                    assert_eq!(bytes, AnthropicMessages.render(&v5, &opts), "{wire_model}");
                    let sent = body(&bytes);
                    assert!(sent.get("thinking").is_none(), "{wire_model}");
                    assert!(sent.get("output_config").is_none(), "{wire_model}");
                    assert!(sent["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .flat_map(|message| message["content"].as_array().unwrap())
                        .all(|block| !block["type"]
                            .as_str()
                            .is_some_and(|kind| kind.contains("thinking"))));
                    let request = endpoint(&frozen, bytes);
                    assert_eq!(binding_betas(&request), 1, "{wire_model}");
                    assert_eq!(header(&request, "x-app"), None);
                }
            }
        }
    });
}

/// Reasoning that does not reach the wire signed, or reaches it on no assistant turn, leaves
/// `thinking` without the binding.
#[test]
fn claude_56_binds_only_signed_reasoning_the_request_sends() {
    with_thinking_catalog(Some("high"), || {
        for wire_model in ADAPTIVE_ONLY_MODELS {
            for method in [AuthMethod::Oauth, AuthMethod::ApiKey] {
                let resolved =
                    resolve_thinking_episode(wire_model, method, Some("high"), None).unwrap();
                let mut from_other_provider =
                    assistant(wire_model, vec![signed("sig-1"), answer()]);
                from_other_provider.origin = Some(ModelHandle::new("openai", "gpt-6.2"));
                let unbound = [
                    // A signature or redacted payload that is empty.
                    vec![assistant(wire_model, vec![signed(""), answer()])],
                    vec![assistant(wire_model, vec![redacted(""), answer()])],
                    // Unsigned reasoning is never sent.
                    vec![assistant(
                        wire_model,
                        vec![
                            ContentBlock::Reasoning {
                                text: "unsigned".to_owned().into(),
                                signature: None,
                            },
                            answer(),
                        ],
                    )],
                    // Reasoning another provider's model produced is removed before sending.
                    vec![from_other_provider],
                    // A user turn's reasoning is never sent.
                    vec![Message::new(
                        Role::User,
                        vec![signed("sig-1"), redacted("opaque")],
                    )],
                ];
                for history in unbound {
                    let mut messages = vec![user("first question")];
                    messages.extend(history);
                    messages.push(user("second question"));
                    let sent = body(
                        &resolved
                            .provider
                            .render_request(&request(wire_model, messages)),
                    );
                    assert_eq!(
                        sent["thinking"]["type"], "adaptive",
                        "{wire_model}/{method:?}"
                    );
                    assert!(
                        sent["thinking"].get("block_binding").is_none(),
                        "{wire_model}/{method:?}: {}",
                        sent["messages"]
                    );
                }
            }
        }
    });
}

/// A thinking object that already names a binding keeps it.
#[test]
fn claude_56_keeps_a_binding_the_thinking_already_names() {
    with_thinking_catalog(Some("high"), || {
        let resolved =
            resolve_thinking_episode("claude-opus-5-6", AuthMethod::Oauth, None, None).unwrap();
        let mut frozen = frozen_of(&resolved);
        let explicit =
            json!({"type": "adaptive", "block_binding": {"prefix_mismatch_behavior": "error"}});
        let Some(broca_provider::variant::FrozenVariant {
            request: broca_provider::variant::VariantRequest::Anthropic { thinking, .. },
            ..
        }) = frozen.variant.as_mut()
        else {
            panic!("an OAuth episode freezes a thinking variant");
        };
        *thinking = Some(explicit.clone());
        let (_, later) = first_and_later("claude-opus-5-6", signed("sig-1"));
        let sent = body(&AnthropicMessages.render(&frozen, &later));
        assert_eq!(sent["thinking"], explicit);
    });
}

/// A run resumes at the version it recorded, with its own bytes: version 5 never binds, version
/// 6 binds as it did, and version 7 by the catalog's fact.
#[test]
fn claude_56_recorded_episodes_resume_with_their_bytes() {
    with_thinking_catalog(Some("high"), || {
        for wire_model in ADAPTIVE_ONLY_MODELS {
            for (method, effort) in [
                (AuthMethod::Oauth, None),
                (AuthMethod::ApiKey, Some("high")),
                (AuthMethod::ApiKey, None),
            ] {
                let fresh = resolve_thinking_episode(wire_model, method, effort, None).unwrap();
                let v7 = frozen_of(&fresh);
                let v5 = at_default_version(&v7);
                let mut v6 = v7.clone();
                v6.renderer_version = ANTHROPIC_THINKING_BINDING_RENDERER_VERSION;
                let (first, later) = first_and_later(wire_model, signed("sig-1"));
                for recorded in [v5, v6, v7] {
                    let blob = serde_json::to_value(&recorded).unwrap();
                    let resumed =
                        resolve_thinking_episode(wire_model, method, effort, Some(&recorded))
                            .unwrap();
                    assert_eq!(resumed.provider.render_config_blob(), blob);
                    assert!(resumed
                        .provider
                        .reproduces_renderer_version(recorded.renderer_version));
                    for opts in [&first, &later] {
                        assert_eq!(
                            resumed.provider.render_request(opts),
                            AnthropicMessages.render(&recorded, opts),
                            "{wire_model}/{method:?}/{effort:?} v{}",
                            recorded.renderer_version
                        );
                    }
                    let sent = body(&resumed.provider.render_request(&later));
                    let bound = sent["thinking"].get("block_binding").is_some();
                    assert_eq!(
                        bound,
                        recorded.renderer_version != ANTHROPIC_RENDERER_VERSION
                            && (effort.is_some() || method == AuthMethod::Oauth),
                        "{wire_model}/{method:?}/{effort:?} v{}",
                        recorded.renderer_version
                    );
                }
            }
        }
    });
}

/// A direct run on a model whose catalog row doesn't promise to keep signed reasoning sends no
/// binding. A company gateway's key and a run with no stated method keep the default version.
#[test]
fn only_direct_claude_episodes_follow_the_catalog_facts() {
    with_thinking_catalog(Some("high"), || {
        for method in [AuthMethod::Oauth, AuthMethod::ApiKey] {
            let other =
                resolve_thinking_episode("claude-opus-5", method, Some("high"), None).unwrap();
            assert_eq!(
                other.provider.renderer_version(),
                ANTHROPIC_CATALOG_FACTS_RENDERER_VERSION
            );
            let (_, later) = first_and_later("claude-opus-5", signed("sig-1"));
            let sent = body(&other.provider.render_request(&later));
            assert!(
                sent["thinking"].get("block_binding").is_none(),
                "{method:?}"
            );
        }

        let gateway = AuthMode::Gateway {
            key: "gateway-key".into(),
            endpoint: GatewayEndpoint {
                base_url: "https://gateway.example".into(),
                auth_header: "x-gateway-key".into(),
                auth_scheme: GatewayScheme::Raw,
                headers: Vec::new(),
            },
        };
        for wire_model in ADAPTIVE_ONLY_MODELS {
            let resolved = resolve_catalog_episode_with_client(
                &format!("anthropic/{wire_model}"),
                None,
                &gateway,
                &ResolveOptions {
                    auth_method: Some(AuthMethod::Gateway),
                    variant: Some("high"),
                    ..ResolveOptions::default()
                },
                broca_provider::build_provider_http_client(),
                EpisodeRenderConfig::default(),
            )
            .unwrap();
            assert_eq!(
                resolved.provider.renderer_version(),
                ANTHROPIC_RENDERER_VERSION
            );
            let (_, later) = first_and_later(wire_model, signed("sig-1"));
            let sent = body(&resolved.provider.render_request(&later));
            assert_eq!(sent["thinking"]["type"], "adaptive");
            assert!(sent["thinking"].get("block_binding").is_none());
            assert_eq!(
                binding_betas(&endpoint(&frozen_of(&resolved), Vec::new())),
                1
            );
        }
    });
    for (provider, method) in [
        ("anthropic", Some(AuthMethod::Gateway)),
        ("anthropic", None),
        ("anthropic-gw-acme", Some(AuthMethod::ApiKey)),
        ("opencode-go", Some(AuthMethod::ApiKey)),
    ] {
        let mut frozen = broca_provider::families::anthropic_frozen_config("claude-opus-5-6");
        frozen.renderer_version = ANTHROPIC_RENDERER_VERSION;
        freeze_catalog_facts_version(&mut frozen, provider, method);
        assert_eq!(
            frozen.renderer_version, ANTHROPIC_RENDERER_VERSION,
            "{provider}/{method:?}"
        );
    }
}
