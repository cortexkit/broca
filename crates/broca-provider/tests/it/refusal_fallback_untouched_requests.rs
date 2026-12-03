//! A Claude refusal-fallback mode never changes a request that has no fallback route: ordinary
//! requests to other providers, and Claude subscription requests to a model the fallback table
//! doesn't name (Opus 4.8, Sonnet 5.5). Each case's whole request (URL, headers and body) is
//! compared with the bytes pinned in `fixtures/refusal_fallback_untouched_requests.json`, which
//! were written by the build before the mode existed, under every mode an episode can freeze.
//!
//! Set `BROCA_BLESS_REFUSAL_FALLBACK_PINS=1` to rewrite the pins; only do that on a build whose
//! requests are known to be unchanged.

use broca_core::refusal_fallback::RefusalFallbackMode;
use broca_protocol::{CallOptions, ContentBlock, Message, Role};
use broca_provider::families::{
    anthropic_apikey_frozen_config, anthropic_frozen_config, gemini_frozen_config,
    openai_chat_frozen_config, openai_responses_frozen_config, AnthropicMessages, Gemini,
    OpenAiChat, OpenAiResponses,
};
use broca_provider::wire::{AuthHandle, ClaudeCodePersona, FrozenRenderConfig, WireFamily};
use serde_json::{json, Value};

const PINS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/refusal_fallback_untouched_requests.json"
);

fn persona() -> ClaudeCodePersona {
    ClaudeCodePersona {
        version: broca_provider::claude_code_persona::CLAUDE_CODE_VERSION.to_string(),
        device_id: "0".repeat(64),
        account_uuid: Some("00000000-0000-4000-8000-000000000001".into()),
        session_id: "00000000-0000-4000-8000-000000000002".into(),
        prompt_id: Some("00000000-0000-4000-8000-000000000003".into()),
        cc_version_suffix: None,
        prompt_ordinal: Some(2),
    }
}

/// A Claude subscription config, as admission freezes one for an OAuth episode.
fn subscription(model: &str) -> FrozenRenderConfig {
    let mut frozen = anthropic_frozen_config(model);
    frozen.claude_code_persona = Some(persona());
    frozen
}

fn cases() -> Vec<(&'static str, &'static dyn WireFamily, FrozenRenderConfig)> {
    vec![
        (
            "claude-opus-4-8 subscription",
            &AnthropicMessages,
            subscription("claude-opus-4-8"),
        ),
        (
            "claude-sonnet-5-5 subscription",
            &AnthropicMessages,
            subscription("claude-sonnet-5-5"),
        ),
        (
            "claude-fable-5 api key",
            &AnthropicMessages,
            anthropic_apikey_frozen_config("claude-fable-5"),
        ),
        (
            "gpt-6.2 responses",
            &OpenAiResponses,
            openai_responses_frozen_config("gpt-6.2"),
        ),
        (
            "gpt-5 chat",
            &OpenAiChat,
            openai_chat_frozen_config("gpt-5"),
        ),
        (
            "gemini-3-pro",
            &Gemini,
            gemini_frozen_config("gemini-3-pro"),
        ),
    ]
}

/// A two-turn conversation with signed thinking in the answer, then a new question.
fn conversation() -> CallOptions {
    CallOptions::new(vec![
        Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "first question".into(),
            }],
        ),
        Message::new(
            Role::Assistant,
            vec![
                ContentBlock::Reasoning {
                    text: "thinking it over".into(),
                    signature: Some("signature-1".into()),
                },
                ContentBlock::Text {
                    text: "an answer".into(),
                },
            ],
        ),
        Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "second question".into(),
            }],
        ),
    ])
}

fn request(family: &dyn WireFamily, frozen: &FrozenRenderConfig) -> Value {
    let body = family.render(frozen, &conversation());
    let request = family.endpoint(frozen, &AuthHandle::Bearer("token".into()), body);
    // Three header values change without the request changing, so the pins can't hold them and
    // only their presence counts: a per-request correlation id drawn fresh for each request, the
    // Claude Code client's OS and architecture headers, which name the machine running the test,
    // and broca's own user agent, which carries the release version.
    let own_user_agent = concat!("broca/", env!("CARGO_PKG_VERSION"));
    let headers: Vec<(String, String)> = request
        .headers
        .into_iter()
        .map(|(name, value)| {
            if name.eq_ignore_ascii_case("x-client-request-id") {
                (name, "<fresh per request>".into())
            } else if name.eq_ignore_ascii_case("x-stainless-os")
                || name.eq_ignore_ascii_case("x-stainless-arch")
            {
                (name, "<this machine>".into())
            } else if name.eq_ignore_ascii_case("user-agent") && value == own_user_agent {
                (name, "broca/<this release>".into())
            } else {
                (name, value)
            }
        })
        .collect();
    json!({
        "url": request.url,
        "headers": headers,
        "body": String::from_utf8(request.body).unwrap(),
    })
}

#[test]
fn a_fallback_mode_leaves_requests_without_a_fallback_route_byte_identical() {
    let mut pinned = serde_json::Map::new();
    let modes = [
        None,
        Some(RefusalFallbackMode::Client),
        Some(RefusalFallbackMode::Server),
        Some(RefusalFallbackMode::Off),
    ];
    let bless = std::env::var_os("BROCA_BLESS_REFUSAL_FALLBACK_PINS").is_some();
    let pins: Value = if bless {
        Value::Null
    } else {
        serde_json::from_str(&std::fs::read_to_string(PINS).expect("the pinned requests")).unwrap()
    };
    for (name, family, frozen) in cases() {
        let legacy = request(family, &frozen);
        if bless {
            pinned.insert(name.into(), legacy.clone());
        } else {
            assert_eq!(legacy, pins[name], "{name}: the pinned request");
        }
        for mode in modes {
            let mut moded = frozen.clone();
            moded.refusal_fallback_mode = mode;
            assert_eq!(request(family, &moded), legacy, "{name} under {mode:?}");
        }
    }
    if bless {
        std::fs::write(
            PINS,
            serde_json::to_string_pretty(&Value::Object(pinned)).unwrap() + "\n",
        )
        .unwrap();
    }
}
