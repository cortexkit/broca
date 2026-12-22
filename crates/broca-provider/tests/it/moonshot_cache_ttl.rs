//! The one-hour prompt cache on Moonshot's paid API, which serves Kimi. A run asks for it with
//! the `1h` retention in its frozen cache policy, and the OpenAI Chat render writes Moonshot's
//! own `prompt_cache_options` member for it, never OpenAI's `prompt_cache_retention`. Without the
//! policy a Kimi request keeps the bytes it had before the option was supported. The Kimi coding
//! plan ignores the option, so a request to the plan never carries it.

use broca_protocol::{CallOptions, ContentBlock, Message, Role};
use broca_provider::{
    families::{
        openai_chat_frozen_config, openai_chat_renderer_version, openai_responses_frozen_config,
        OpenAiChat, OpenAiResponses,
    },
    policy::ReasoningEchoPolicy,
    wire::{
        AuthHandle, CacheClass, CachePolicy, FrozenRenderConfig, WireFamily,
        MOONSHOT_HOUR_RETENTION,
    },
};
use serde_json::{json, Value};

/// Base URL and model id on the coding plan's hosts.
const PLAN: [(&str, &str); 2] = [
    ("https://api.kimi.ai/coding/v1", "k3.1-pro"),
    ("https://api.kimi.com/coding/v1", "k3.1-pro"),
];

/// Base URL and model id on the paid API's hosts.
const PAID: [(&str, &str); 2] = [
    ("https://api.moonshot.ai/v1", "kimi-k3.1-pro"),
    ("https://api.moonshot.cn/v1", "kimi-k3.1-pro"),
];

fn kimi_config(base_url: &str, model: &str) -> FrozenRenderConfig {
    let mut frozen = openai_chat_frozen_config(model);
    frozen.base_url = Some(base_url.into());
    frozen.reasoning_echo = Some(ReasoningEchoPolicy::KIMI);
    frozen.moonshot_schema_types = true;
    frozen.renderer_version = openai_chat_renderer_version(true);
    frozen
}

fn hints(retention: Option<&str>) -> CachePolicy {
    CachePolicy {
        version: 1,
        class: CacheClass::Hints {
            cache_key: "session-cache-key".into(),
            retention: retention.map(str::to_owned),
        },
    }
}

fn request() -> CallOptions {
    let text =
        |role, text: &str| Message::new(role, vec![ContentBlock::Text { text: text.into() }]);
    CallOptions::new(vec![
        text(Role::System, "Be concise."),
        text(Role::User, "Hello"),
    ])
}

fn render(frozen: &FrozenRenderConfig) -> String {
    String::from_utf8(OpenAiChat.render(frozen, &request())).expect("rendered bytes are UTF-8")
}

/// The bytes a Kimi request had before the one-hour cache was supported.
fn default_bytes(model: &str) -> String {
    format!(
        r#"{{"max_tokens":2048,"messages":[{{"content":"Be concise.","role":"system"}},{{"content":"Hello","role":"user"}}],"model":"{model}","stream":true,"stream_options":{{"include_usage":true}}}}"#
    )
}

fn hour_bytes(model: &str) -> String {
    format!(
        r#"{{"max_tokens":2048,"messages":[{{"content":"Be concise.","role":"system"}},{{"content":"Hello","role":"user"}}],"model":"{model}","prompt_cache_key":"session-cache-key","prompt_cache_options":{{"mode":"implicit","ttl":"1h"}},"stream":true,"stream_options":{{"include_usage":true}}}}"#
    )
}

#[test]
fn a_kimi_request_without_a_policy_keeps_its_bytes() {
    for (base_url, model) in PLAN.into_iter().chain(PAID) {
        let frozen = kimi_config(base_url, model);
        let bytes = render(&frozen);
        assert_eq!(bytes, default_bytes(model), "{base_url}");
        let sent = OpenAiChat.endpoint(&frozen, &AuthHandle::None, bytes.into_bytes());
        assert_eq!(sent.url, format!("{base_url}/chat/completions"));
    }
}

#[test]
fn a_paid_api_request_with_the_hour_policy_sends_moonshots_cache_options() {
    for (base_url, model) in PAID {
        let mut frozen = kimi_config(base_url, model);
        frozen.cache = Some(hints(Some(MOONSHOT_HOUR_RETENTION)));
        assert_eq!(render(&frozen), hour_bytes(model), "{base_url}");
    }
}

/// A resume decodes the config the run recorded and renders from it alone.
#[test]
fn a_run_frozen_with_the_hour_policy_resumes_with_the_same_bytes() {
    for (base_url, model) in PAID {
        let mut frozen = kimi_config(base_url, model);
        frozen.cache = Some(hints(Some(MOONSHOT_HOUR_RETENTION)));
        let recorded = serde_json::to_string(&frozen).unwrap();
        let resumed: FrozenRenderConfig = serde_json::from_str(&recorded).unwrap();
        assert_eq!(resumed, frozen);
        assert_eq!(render(&resumed), hour_bytes(model));
        assert_eq!(
            serde_json::to_value(&resumed).unwrap()["cache"],
            json!({
                "version": 1, "class": "hints",
                "cache_key": "session-cache-key", "retention": "1h"
            })
        );
    }
}

/// The caller's own cache key replaces the policy's key, as on OpenAI, and keeps the lifetime.
#[test]
fn a_callers_cache_key_replaces_the_policys_key_only() {
    let (base_url, model) = PAID[0];
    let mut frozen = kimi_config(base_url, model);
    frozen.cache = Some(hints(Some(MOONSHOT_HOUR_RETENTION)));
    frozen.prompt_cache_key = Some("caller-key".into());
    assert_eq!(
        render(&frozen),
        hour_bytes(model).replace("session-cache-key", "caller-key")
    );
}

/// Only the hour on Moonshot's paid API changes shape. Other retentions render as they always
/// did, on that route and on others.
#[test]
fn other_retentions_and_other_routes_render_as_before() {
    let body = |moonshot: bool, retention: Option<&str>| -> Value {
        let mut frozen = kimi_config(PAID[0].0, PAID[0].1);
        frozen.moonshot_schema_types = moonshot;
        frozen.cache = Some(hints(retention));
        serde_json::from_str(&render(&frozen)).unwrap()
    };
    for (moonshot, retention) in [
        (true, None),
        (true, Some("24h")),
        (false, None),
        (false, Some("24h")),
    ] {
        let body = body(moonshot, retention);
        assert_eq!(body["prompt_cache_key"], "session-cache-key");
        assert_eq!(
            body.get("prompt_cache_retention").and_then(Value::as_str),
            retention
        );
        assert!(body.get("prompt_cache_options").is_none());
    }
}

/// The one-hour retention belongs to Moonshot's paid API. A config for the coding plan or for
/// another provider that holds it anyway sends no lifetime, in Chat Completions or in Responses
/// requests: neither Moonshot's member nor OpenAI's `prompt_cache_retention`, which has no such
/// value.
#[test]
fn the_hour_never_reaches_the_plan_or_another_provider() {
    let mut chat = kimi_config("https://gateway.example/v1", "some-model");
    chat.moonshot_schema_types = false;
    let mut responses = openai_responses_frozen_config("some-model");
    let [mut plan_ai, mut plan_com] = PLAN.map(|(base_url, model)| kimi_config(base_url, model));
    for frozen in [&mut chat, &mut responses, &mut plan_ai, &mut plan_com] {
        frozen.cache = Some(hints(Some(MOONSHOT_HOUR_RETENTION)));
    }
    for body in [
        OpenAiChat.shape(&chat, &request()),
        OpenAiResponses.shape(&responses, &request()),
        OpenAiChat.shape(&plan_ai, &request()),
        OpenAiChat.shape(&plan_com, &request()),
    ] {
        assert_eq!(body["prompt_cache_key"], "session-cache-key");
        assert!(body.get("prompt_cache_retention").is_none(), "{body}");
        assert!(body.get("prompt_cache_options").is_none(), "{body}");
    }
}
