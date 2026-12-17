//! xAI routes freeze `drop_tool_schema_patterns` at admission, and a run recorded before the
//! flag existed resumes without it. xAI reads a tool schema's `pattern` as a match of the whole
//! string, so a fresh xAI run sends its tool schemas without the keyword.
//!
//! A separate binary because live resolution installs a process-global catalog fixture.
#![cfg(feature = "bundled-catalog")]

use std::sync::{Arc, Once};

use broca_catalog::{
    live::{
        resolve_catalog_episode_with_client, resolve_provider, AuthMethod, AuthMode,
        EpisodeRenderConfig, ResolveOptions,
    },
    runtime::{install_global_catalog_cache, CatalogCache, CatalogSource},
    Catalog,
};
use broca_protocol::{
    content::{ContentBlock, Message, Role},
    request::Tool,
    CallOptions,
};
use broca_provider::{
    families::{renderer_version_for, resolve_frozen},
    registry::wire_family,
    spec::WireFamilyId,
    wire::FrozenRenderConfig,
};
use serde_json::{json, Value};

const BASE: &str = include_str!("../data/models.dev.json");
const OVERLAY: &str = include_str!("../data/overlay.json");

fn catalog() -> Catalog {
    let mut base: Value = serde_json::from_str(BASE).unwrap();
    let published: broca_catalog::FusiformCatalogResponse =
        serde_json::from_str(include_str!("fixtures/routing-parity/full-url-served.json")).unwrap();
    // The vendored document omits these native API roots; the published fixture supplies them.
    for (provider, row) in [("openai", "openai/gpt-6.1-sol"), ("xai", "xai/grok-4.7")] {
        base[provider]["api"] = published.models[row]["wire.api"]["value"].clone();
    }
    Catalog::from_json_str(&base.to_string(), OVERLAY).unwrap()
}

fn install() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let cache = Arc::new(CatalogCache::empty());
        cache.install_parsed_for_test(&catalog(), 1, CatalogSource::Fusiform);
        install_global_catalog_cache(cache);
    });
}

fn options() -> ResolveOptions<'static> {
    ResolveOptions {
        auth_method: Some(AuthMethod::ApiKey),
        ..Default::default()
    }
}

fn auth() -> AuthMode {
    AuthMode::Secret("not-a-real-key".into())
}

fn request() -> CallOptions {
    let mut opts = CallOptions::new(vec![Message::new(
        Role::User,
        vec![ContentBlock::Text {
            text: "Find the TODOs.".into(),
        }],
    )]);
    opts.tools = Arc::new(vec![Tool {
        name: "grep".into(),
        description: "Search file contents.".into(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "pattern": {"type": "string", "pattern": "\\S"},
                "path": {"type": "string", "pattern": "^/"}
            },
            "required": ["pattern"]
        })
        .into(),
        module: None,
        execution_mode: Default::default(),
        reply: None,
    }]);
    opts
}

fn tool_parameters(bytes: &[u8]) -> Value {
    let body: Value = serde_json::from_slice(bytes).unwrap();
    body["tools"][0]["parameters"].clone()
}

#[test]
fn a_fresh_xai_run_freezes_the_flag_and_sends_schemas_without_pattern() {
    install();
    let resolved = resolve_provider("xai/grok-4.5", None, 1024, &auth(), &options()).unwrap();
    assert_eq!(resolved.family_id, WireFamilyId::OpenAiResponses);
    let blob = resolved.provider.render_config_blob();
    assert_eq!(blob["drop_tool_schema_patterns"], json!(true));
    assert_eq!(
        tool_parameters(&resolved.provider.render_request(&request())),
        json!({
            "type": "object",
            "properties": {"pattern": {"type": "string"}, "path": {"type": "string"}},
            "required": ["pattern"]
        })
    );

    // OpenAI's own route, on the same wire family, keeps the declared schema.
    let openai = resolve_provider("openai/gpt-5.1", None, 1024, &auth(), &options()).unwrap();
    assert_eq!(openai.family_id, WireFamilyId::OpenAiResponses);
    assert!(openai
        .provider
        .render_config_blob()
        .get("drop_tool_schema_patterns")
        .is_none());
    assert_eq!(
        tool_parameters(&openai.provider.render_request(&request())),
        request().tools[0].input_schema.parse()
    );
}

/// An xAI model served over OpenAI Chat freezes the flag too.
#[test]
fn an_xai_chat_route_freezes_the_flag() {
    let mut overlay: Value = serde_json::from_str(include_str!(
        "fixtures/routing-parity/legacy-routing-pins.json"
    ))
    .unwrap();
    overlay["patch"]["xai"]["wire_family"] = json!("openai_chat");
    let chat_catalog = Catalog::from_json_str(BASE, &overlay.to_string()).unwrap();
    let (spec, model) = chat_catalog.model_for_serving("xai", "grok-4.5").unwrap();
    assert_eq!(spec.wire_family, WireFamilyId::OpenAiChat);
    let frozen =
        resolve_frozen(&spec, &model, 1024, renderer_version_for(spec.wire_family)).unwrap();
    assert!(frozen.drop_tool_schema_patterns);
    let body: Value = serde_json::from_slice(
        &wire_family(frozen.family_id)
            .unwrap()
            .render(&frozen, &request()),
    )
    .unwrap();
    assert!(
        !body["tools"][0]["function"]["parameters"]
            .to_string()
            .contains("\"pattern\":\""),
        "{body}"
    );
}

#[test]
fn an_xai_run_recorded_before_the_flag_resumes_with_its_bytes() {
    install();
    let admitted = resolve_provider("xai/grok-4.5", None, 1024, &auth(), &options()).unwrap();
    // The same config as a build without the flag recorded it.
    let mut old_blob = admitted.provider.render_config_blob();
    assert!(old_blob
        .as_object_mut()
        .unwrap()
        .remove("drop_tool_schema_patterns")
        .is_some());
    let recorded: FrozenRenderConfig = serde_json::from_value(old_blob.clone()).unwrap();
    let old_bytes = wire_family(recorded.family_id)
        .unwrap()
        .render(&recorded, &request());

    let resumed = resolve_catalog_episode_with_client(
        "xai/grok-4.5",
        None,
        &auth(),
        &options(),
        broca_provider::build_provider_http_client(),
        EpisodeRenderConfig {
            recorded_config: Some(&recorded),
            ..Default::default()
        },
    )
    .unwrap();
    // The resumed config is the recorded one, so the resume's drift check passes, and the
    // request keeps the declared schema with its patterns.
    assert_eq!(resumed.provider.render_config_blob(), old_blob);
    let bytes = resumed.provider.render_request(&request());
    assert_eq!(bytes, old_bytes);
    assert_eq!(
        tool_parameters(&bytes),
        request().tools[0].input_schema.parse()
    );
}
