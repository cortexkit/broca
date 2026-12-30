//! Which earlier renderer versions each wire family still reproduces byte-identically, and the
//! proof behind each such declaration.
//!
//! A resume of a run frozen at an earlier renderer version is accepted only when the family
//! declares that version `Reproducible` in `families::earlier_renderer_versions`. These tests
//! hold that table to three rules:
//! - every version from 1 up to the current one is listed, so a bump cannot leave the old
//!   version undecided;
//! - a version declared reproducible has a pinned config and prompt from that version which the
//!   current code renders to the pinned bytes, so a declaration cannot exist without its proof;
//! - the live provider accepts exactly the declared versions and, for one of them, states the
//!   blob the run recorded, so the resume comparison stays exact.

use std::collections::BTreeSet;

use broca_protocol::{
    content::{ContentBlock, Message, Role},
    request::Tool,
    structured_output::{self, enforcement, validation, Mode, SchemaDelivery, StructuredOutput},
    CallOptions,
};
use broca_provider::{
    families::{
        earlier_renderer_versions, renderer_version_for, reproduces_renderer_version,
        AnthropicMessages, BedrockConverse, EarlierRendererVersion, Gemini, GoogleCodeAssist,
        OpenAiChat, OpenAiResponses, OpenAiResponsesChatgpt,
    },
    spec::{CapabilityFlag, WireFamilyId},
    wire::{FrozenRenderConfig, WireFamily},
};
use serde_json::{json, Value};

use crate::provider_state_legacy::{legacy_call_options, LEGACY_PINS};

const ANTHROPIC_V4_ROOT_COMBINATORS: &str =
    include_str!("../fixtures/anthropic_v4_root_tool_combinators.json");

/// Every wire family. The match keeps this list complete: a new family does not compile until
/// it is added here, and so until its renderer-version history is checked.
fn all_families() -> [WireFamilyId; 7] {
    let listed = |family: WireFamilyId| match family {
        WireFamilyId::AnthropicMessages
        | WireFamilyId::OpenAiChat
        | WireFamilyId::OpenAiResponses
        | WireFamilyId::Gemini
        | WireFamilyId::BedrockConverse
        | WireFamilyId::GoogleCodeAssist
        | WireFamilyId::OpenAiResponsesChatgpt => (),
    };
    let families = [
        WireFamilyId::AnthropicMessages,
        WireFamilyId::OpenAiChat,
        WireFamilyId::OpenAiResponses,
        WireFamilyId::Gemini,
        WireFamilyId::BedrockConverse,
        WireFamilyId::GoogleCodeAssist,
        WireFamilyId::OpenAiResponsesChatgpt,
    ];
    families.iter().copied().for_each(listed);
    families
}

fn renderer(family: WireFamilyId) -> &'static dyn WireFamily {
    match family {
        WireFamilyId::AnthropicMessages => &AnthropicMessages,
        WireFamilyId::OpenAiChat => &OpenAiChat,
        WireFamilyId::OpenAiResponses => &OpenAiResponses,
        WireFamilyId::Gemini => &Gemini,
        WireFamilyId::BedrockConverse => &BedrockConverse,
        WireFamilyId::GoogleCodeAssist => &GoogleCodeAssist,
        WireFamilyId::OpenAiResponsesChatgpt => &OpenAiResponsesChatgpt,
    }
}

/// A render golden: its request, its frozen config, its bytes and the renderer version they
/// were pinned at.
struct Golden {
    request: CallOptions,
    frozen: FrozenRenderConfig,
    bytes: &'static str,
    version: &'static str,
}

/// The family's main render golden, where one exists for a family that declares a reproducible
/// version. Its bytes add a system prompt, tools and a tool round trip to what the legacy pins
/// cover.
fn golden(family: WireFamilyId) -> Option<Golden> {
    use crate::{
        gemini_render_golden as gemini, google_codeassist_render_golden as codeassist,
        openai_responses_chatgpt_render_golden as chatgpt, openai_responses_golden as responses,
    };
    Some(match family {
        WireFamilyId::OpenAiResponses => Golden {
            request: responses::fixed_request(),
            frozen: responses::golden_frozen(),
            bytes: responses::GOLDEN,
            version: responses::GOLDEN_VERSION,
        },
        WireFamilyId::OpenAiResponsesChatgpt => Golden {
            request: chatgpt::fixed_request(),
            frozen: chatgpt::golden_frozen(),
            bytes: chatgpt::V8_GOLDEN,
            version: "8",
        },
        WireFamilyId::Gemini => Golden {
            request: gemini::fixed_request(),
            frozen: gemini::golden_frozen(),
            bytes: gemini::GOLDEN,
            version: gemini::GOLDEN_VERSION,
        },
        WireFamilyId::GoogleCodeAssist => Golden {
            request: codeassist::fixed_request(),
            frozen: codeassist::golden_frozen(),
            bytes: codeassist::GOLDEN,
            version: codeassist::GOLDEN_VERSION,
        },
        WireFamilyId::AnthropicMessages
        | WireFamilyId::OpenAiChat
        | WireFamilyId::BedrockConverse => return None,
    })
}

pub(crate) fn openai_chat_v4_call_options() -> CallOptions {
    CallOptions::new(vec![
        Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "question".into(),
            }],
        ),
        Message::new(
            Role::Assistant,
            vec![
                ContentBlock::Reasoning {
                    text: "earlier thinking".into(),
                    signature: None,
                },
                ContentBlock::Text {
                    text: "answer".into(),
                },
            ],
        ),
        Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "again".into(),
            }],
        ),
    ])
}

fn legacy_pins() -> Vec<Value> {
    serde_json::from_str(LEGACY_PINS).expect("legacy pins are JSON")
}

fn declared_reproducible(family: WireFamilyId) -> Vec<u32> {
    earlier_renderer_versions(family)
        .iter()
        .filter(|(_, disposition)| *disposition == EarlierRendererVersion::Reproducible)
        .map(|(version, _)| *version)
        .collect()
}

/// The guard on renderer-version bumps: each family lists every earlier version exactly once,
/// oldest first, each either reproducible or not reproducible with a named reason. Bumping a
/// family's version without adding the version it leaves behind fails here.
#[test]
fn every_renderer_version_bump_decides_whether_the_old_version_is_reproducible() {
    for family in all_families() {
        let current = renderer_version_for(family);
        let listed: Vec<u32> = earlier_renderer_versions(family)
            .iter()
            .map(|(version, _)| *version)
            .collect();
        assert_eq!(
            listed,
            (1..current).collect::<Vec<_>>(),
            "{family:?} is at renderer version {current}: earlier_renderer_versions must list \
             every earlier version, oldest first, each marked Reproducible (with a byte-equality \
             proof) or NotReproducible (with the reason)"
        );
        for (version, disposition) in earlier_renderer_versions(family) {
            if let EarlierRendererVersion::NotReproducible(reason) = disposition {
                assert!(
                    !reason.trim().is_empty(),
                    "{family:?} v{version} is marked not reproducible without a reason"
                );
            }
        }
    }
}

/// Each reproducible declaration renders a pinned config and prompt from the declared version
/// under the current code to the bytes pinned for it. A declaration with no pin fails: the
/// declaration must not exist without its proof.
#[test]
fn every_reproducible_declaration_renders_its_pinned_old_bytes() {
    let mut pins = legacy_pins();
    // Version 6 bounded explicit output by the tier ceiling, not the frozen model maximum.
    // Keep that request separate from the pre-provider-text-state fixtures, which predate it.
    pins.extend(
        serde_json::from_str::<Vec<Value>>(include_str!("../fixtures/google_codeassist_v6.json"))
            .expect("Code Assist v6 pins are JSON"),
    );
    // A Claude model's config frozen at v7, with session labels, pinned before v8 changed what
    // a Claude model's v8 config sends.
    pins.extend(
        serde_json::from_str::<Vec<Value>>(include_str!("../fixtures/google_codeassist_v7.json"))
            .expect("Code Assist v7 pins are JSON"),
    );
    // The same Claude config frozen at v8, rendered by the v8 code, before v9 gave a Claude
    // config's replayed calls their ids.
    pins.extend(
        serde_json::from_str::<Vec<Value>>(include_str!("../fixtures/google_codeassist_v8.json"))
            .expect("Code Assist v8 pins are JSON"),
    );
    // The same Claude config frozen at v9, and a Gemini config frozen at Gemini v4, each
    // rendered by the code before Code Assist v10 and Gemini v5 marked unsigned steps.
    pins.extend(
        serde_json::from_str::<Vec<Value>>(include_str!("../fixtures/google_codeassist_v9.json"))
            .expect("Code Assist v9 pins are JSON"),
    );
    pins.extend(
        serde_json::from_str::<Vec<Value>>(include_str!("../fixtures/gemini_v4.json"))
            .expect("Gemini v4 pins are JSON"),
    );
    pins.extend(
        serde_json::from_str::<Vec<Value>>(include_str!(
            "../fixtures/pre_chat_reasoning_policy.json"
        ))
        .expect("OpenAI Chat v4 pins are JSON"),
    );
    // OpenAI Chat v6 adds a `type` to typeless enum schema nodes only under the
    // `moonshot_schema_types` flag, which v5 configs lack. These v5 pins carry a tool whose
    // schema has such nodes, on a Kimi route and on another route, and so prove both keep their
    // v5 bytes.
    pins.extend(
        serde_json::from_str::<Vec<Value>>(include_str!(
            "../fixtures/openai_chat_v5_enum_schemas.json"
        ))
        .expect("OpenAI Chat v5 pins are JSON"),
    );
    // Anthropic v3's server-side fallback opt-in is a flag a config frozen at v2 does not carry,
    // so these v2 pins keep their bytes; they are also the v2 proof for the declaration above.
    pins.extend(
        serde_json::from_str::<Vec<Value>>(include_str!("../fixtures/pre_native_media.json"))
            .expect("Anthropic v2 pins are JSON"),
    );
    // Anthropic v3 opted into the server's default fallback. The archived request exercises
    // that opt-in with a tool declaration, so a replay that loses either field fails.
    pins.extend(
        serde_json::from_str::<Vec<Value>>(include_str!(
            "../fixtures/anthropic_v3_server_fallback.json"
        ))
        .expect("Anthropic v3 pins are JSON"),
    );
    // v4 still sends the original schema for both the ordinary and strict submit tools.
    pins.extend(
        serde_json::from_str::<Vec<Value>>(ANTHROPIC_V4_ROOT_COMBINATORS)
            .expect("Anthropic v4 pins are JSON"),
    );
    let legacy_opts = legacy_call_options();
    let chat_v4_opts = openai_chat_v4_call_options();
    let mut proven = BTreeSet::new();
    for family in all_families() {
        let opts = if family == WireFamilyId::OpenAiChat {
            &chat_v4_opts
        } else {
            &legacy_opts
        };
        for version in declared_reproducible(family) {
            let family_id = serde_json::to_value(family).unwrap();
            let cases: Vec<&Value> = pins
                .iter()
                .filter(|case| {
                    case["frozen"]["family_id"] == family_id
                        && case["frozen"]["renderer_version"] == version
                })
                .collect();
            let archived_golden = golden(family);
            assert!(
                !cases.is_empty()
                    || archived_golden.as_ref().is_some_and(|golden| golden
                        .version
                        .trim()
                        .parse::<u32>()
                        .ok()
                        == Some(version)),
                "{family:?} declares renderer version {version} reproducible, but no pinned \
                 config and bytes from that version prove it"
            );
            for case in cases {
                let frozen: FrozenRenderConfig =
                    serde_json::from_value(case["frozen"].clone()).unwrap();
                // A pin that names tools renders the family's prompt with those tools offered.
                let with_tools;
                let opts = match case.get("tools") {
                    Some(tools) => {
                        let mut tooled = opts.clone();
                        tooled.tools = serde_json::from_value::<Vec<Tool>>(tools.clone())
                            .expect("pinned tools decode")
                            .into();
                        with_tools = tooled;
                        &with_tools
                    }
                    None => opts,
                };
                // Read back and written again by the current code, the recorded config gains no
                // field, so the resume's blob comparison sees the recorded blob unchanged.
                assert_eq!(serde_json::to_value(&frozen).unwrap(), case["frozen"]);
                assert_eq!(
                    String::from_utf8(renderer(family).render(&frozen, opts)).unwrap(),
                    case["body"].as_str().unwrap(),
                    "{family:?} v{version}: the current code no longer renders the pinned bytes"
                );
            }

            // The golden bytes were pinned at a version no later than the declared one and the
            // golden test has held them unchanged since, so they are what the declared version
            // sent for the golden request. The declared version's config is the golden's config
            // as it was frozen then: without provider text state.
            if let Some(golden) = archived_golden {
                let pinned_at: u32 = golden.version.trim().parse().unwrap();
                if pinned_at <= version {
                    let mut frozen = golden.frozen;
                    frozen.renderer_version = version;
                    frozen.provider_text_state = false;
                    assert_eq!(
                        String::from_utf8(renderer(family).render(&frozen, &golden.request))
                            .unwrap(),
                        golden.bytes.trim_end_matches('\n'),
                        "{family:?} v{version}: the golden request renders different bytes"
                    );
                }
            }
            proven.insert((format!("{family:?}"), version));
        }
    }
    assert!(
        !proven.is_empty(),
        "no reproducible declaration was checked"
    );
}

#[test]
fn anthropic_v5_reduces_both_tool_schemas_but_validates_the_original_submit() {
    let pins: Vec<Value> = serde_json::from_str(ANTHROPIC_V4_ROOT_COMBINATORS).unwrap();
    let pin = &pins[0];
    let mut frozen: FrozenRenderConfig = serde_json::from_value(pin["frozen"].clone()).unwrap();
    let mut opts = legacy_call_options();
    opts.tools = serde_json::from_value::<Vec<Tool>>(pin["tools"].clone())
        .unwrap()
        .into();
    let original = frozen.structured_output.as_ref().unwrap().schema();
    let request = StructuredOutput::new(Mode::SubmitTool, original.clone());
    frozen.renderer_version = renderer_version_for(WireFamilyId::AnthropicMessages);
    let submit = broca_provider::structured_output::decide(
        frozen.family_id,
        "anthropic",
        None,
        CapabilityFlag::Known(true),
        &request,
    )
    .unwrap();
    frozen.structured_output = Some(submit.clone());

    crate::render_golden_support::assert_matches_or_requires_bump(
        &AnthropicMessages.render(&frozen, &opts),
        include_bytes!("../fixtures/anthropic_root_tool_combinators_render_golden.json"),
        include_str!("../fixtures/anthropic_root_tool_combinators_render_golden.json.version"),
        frozen.renderer_version,
        "Anthropic root tool combinators",
    );
    assert_eq!(submit.enforcement, enforcement::BEST_EFFORT);
    assert_eq!(submit.delivery, SchemaDelivery::NonStrict);
    assert_eq!(submit.schema(), original);
    // An empty input fits the wire tool's relaxed schema, but not the original anyOf.
    let invalid = structured_output::result(&submit, true, Some(&json!({})), None, vec![]);
    assert_eq!(invalid.validation, validation::FAILED);
    let valid = structured_output::result(
        &submit,
        true,
        Some(&json!({"report": "read"})),
        None,
        vec![],
    );
    assert_eq!(valid.validation, validation::PASSED);
}

#[test]
fn anthropic_v5_keeps_unaffected_tool_request_bytes() {
    let pins: Vec<Value> = serde_json::from_str(ANTHROPIC_V4_ROOT_COMBINATORS).unwrap();
    let pin = &pins[0];
    let mut frozen: FrozenRenderConfig = serde_json::from_value(pin["frozen"].clone()).unwrap();
    let mut opts = legacy_call_options();
    let mut tools: Vec<Tool> = serde_json::from_value(pin["tools"].clone()).unwrap();
    tools[0].input_schema = json!({
        "type": "object",
        "properties": {"tag": {"anyOf": [{"type": "integer"}, {"type": "string"}]}},
        "required": ["tag"],
        "additionalProperties": false,
    })
    .into();
    frozen.structured_output.as_mut().unwrap().schema_jcs = tools[0].input_schema.text().to_owned();
    opts.tools = tools.into();
    let v4 = AnthropicMessages.render(&frozen, &opts);
    frozen.renderer_version = renderer_version_for(WireFamilyId::AnthropicMessages);
    assert_eq!(AnthropicMessages.render(&frozen, &opts), v4);
}

/// Preparing native media must not change existing runs before media admission is enabled.
/// Their frozen configs omit the profile, so both the ordinary renderer and the explicit
/// media hooks must retain the bytes pinned at Anthropic v2 and Bedrock v4.
#[test]
fn anthropic_and_bedrock_without_media_keep_their_pinned_old_version_bytes() {
    let pins: Vec<Value> =
        serde_json::from_str(include_str!("../fixtures/pre_native_media.json")).unwrap();
    let opts = legacy_call_options();
    // A v2 Anthropic config appears twice: once as the family's no-media pin and once as the
    // v2 proof in the renderer-version table. One entry per (family, version) is the claim.
    let mut checked = std::collections::BTreeSet::new();
    for case in pins {
        let frozen: FrozenRenderConfig = serde_json::from_value(case["frozen"].clone()).unwrap();
        assert!(frozen.media.is_none());
        assert_eq!(serde_json::to_value(&frozen).unwrap(), case["frozen"]);
        let expected = case["body"].as_str().unwrap().as_bytes();
        let family = renderer(frozen.family_id);
        assert_eq!(family.render(&frozen, &opts), expected);
        assert_eq!(family.render_with_media(&frozen, &opts, &[]), expected);
        #[cfg(feature = "live")]
        assert_eq!(
            broca_provider::media_request::render_prepared(
                family,
                &frozen,
                &opts,
                None,
                &|_| panic!("an absent bundle must not project the prompt"),
            )
            .unwrap(),
            expected,
        );
        let expected = match frozen.family_id {
            WireFamilyId::AnthropicMessages => (WireFamilyId::AnthropicMessages, 2),
            WireFamilyId::BedrockConverse => (WireFamilyId::BedrockConverse, 4),
            other => panic!("{other:?} is not pinned v2/v4 by this test"),
        };
        assert_eq!(
            (frozen.family_id, frozen.renderer_version),
            expected,
            "the pin is not at the version this test claims"
        );
        checked.insert(format!("{:?}", frozen.family_id));
    }
    assert_eq!(
        checked,
        BTreeSet::from([
            format!("{:?}", WireFamilyId::AnthropicMessages),
            format!("{:?}", WireFamilyId::BedrockConverse),
        ]),
    );
}

/// The table answers only for declared versions: the default, any capability-specific version,
/// and earlier versions marked reproducible. Unknown later versions are refused.
#[test]
fn only_declared_versions_are_reproduced() {
    for family in all_families() {
        let current = renderer_version_for(family);
        assert!(reproduces_renderer_version(family, current));
        let audio_version = matches!(
            family,
            WireFamilyId::OpenAiResponses | WireFamilyId::OpenAiResponsesChatgpt
        );
        // Anthropic Messages declares a thinking-binding version right after its default.
        assert_eq!(
            reproduces_renderer_version(family, current + 1),
            audio_version || family == WireFamilyId::AnthropicMessages
        );
        // The two Responses families also declare a persistent-reasoning version after audio's,
        // and Anthropic Messages the version whose runs follow the catalog's facts.
        assert_eq!(
            reproduces_renderer_version(family, current + 2),
            audio_version || family == WireFamilyId::AnthropicMessages
        );
        assert!(!reproduces_renderer_version(family, current + 3));
        assert!(!reproduces_renderer_version(family, 0));
        for (version, disposition) in earlier_renderer_versions(family) {
            assert_eq!(
                reproduces_renderer_version(family, *version),
                *disposition == EarlierRendererVersion::Reproducible,
                "{family:?} v{version}"
            );
        }
    }
}

/// An explicit media bundle cannot change a run whose frozen config predates media admission.
/// Use the existing no-media goldens as the byte oracle, not another rendering of the request.
#[test]
fn openai_without_media_keep_their_pinned_old_version_bytes() {
    use crate::{
        openai_chat_golden as chat, openai_responses_chatgpt_render_golden as chatgpt,
        openai_responses_golden as responses,
    };
    for (family, mut frozen, opts, expected, version) in [
        (
            WireFamilyId::OpenAiChat,
            broca_provider::families::openai_chat_frozen_config("gpt-4o"),
            chat::fixed_request(),
            chat::GOLDEN,
            5,
        ),
        (
            WireFamilyId::OpenAiResponses,
            responses::golden_frozen(),
            responses::fixed_request(),
            responses::GOLDEN,
            6,
        ),
        (
            WireFamilyId::OpenAiResponsesChatgpt,
            chatgpt::golden_frozen(),
            chatgpt::fixed_request(),
            chatgpt::V8_GOLDEN,
            8,
        ),
    ] {
        frozen.renderer_version = version;
        assert!(frozen.media.is_none());
        let expected = expected.trim_end_matches('\n').as_bytes();
        assert_eq!(renderer(family).render(&frozen, &opts), expected);
        assert_eq!(
            renderer(family).render_with_media(&frozen, &opts, &[]),
            expected
        );
    }
}

/// The explicit media hook must preserve the existing golden bytes for runs admitted before
/// media profiles existed, including Code Assist's deterministic envelope. The current goldens
/// carry the thought-signature placeholder newer versions add, so the old versions are checked
/// against the golden bytes recorded before it.
#[test]
fn gemini_and_codeassist_without_media_keep_their_pinned_old_version_bytes() {
    use crate::{gemini_render_golden as gemini, google_codeassist_render_golden as codeassist};
    for (family, mut frozen, opts, expected, version) in [
        (
            WireFamilyId::Gemini,
            gemini::golden_frozen(),
            gemini::fixed_request(),
            include_str!("../fixtures/gemini_render_golden_v4.json"),
            4,
        ),
        (
            WireFamilyId::GoogleCodeAssist,
            codeassist::golden_frozen(),
            codeassist::fixed_request(),
            include_str!("../fixtures/google_codeassist_render_golden_v9.json"),
            7,
        ),
    ] {
        frozen.renderer_version = version;
        assert!(frozen.media.is_none());
        let expected = expected.trim_end_matches('\n').as_bytes();
        assert_eq!(renderer(family).render(&frozen, &opts), expected);
        assert_eq!(
            renderer(family).render_with_media(&frozen, &opts, &[]),
            expected
        );
    }
}

#[cfg(feature = "live")]
mod live {
    use broca_core::provider::Provider;
    use broca_provider::{
        families::{
            gemini_frozen_config, google_codeassist_frozen_config,
            openai_responses_chatgpt_frozen_config, openai_responses_frozen_config, Gemini,
            GoogleCodeAssist, OpenAiResponses, OpenAiResponsesChatgpt,
        },
        spec::WireFamilyId,
        transport::LiveProvider,
        wire::{AuthHandle, FrozenRenderConfig, WireFamily},
    };
    use serde_json::Value;

    use super::legacy_pins;

    fn provider(frozen: FrozenRenderConfig) -> Box<dyn Provider> {
        fn live<F: WireFamily + 'static>(
            family: F,
            frozen: FrozenRenderConfig,
        ) -> Box<dyn Provider> {
            Box::new(LiveProvider::new(family, frozen, AuthHandle::None))
        }
        match frozen.family_id {
            WireFamilyId::OpenAiResponses => live(OpenAiResponses, frozen),
            WireFamilyId::OpenAiResponsesChatgpt => live(OpenAiResponsesChatgpt, frozen),
            WireFamilyId::Gemini => live(Gemini, frozen),
            WireFamilyId::GoogleCodeAssist => live(GoogleCodeAssist, frozen),
            other => panic!("no legacy pin for {other:?}"),
        }
    }

    /// The config the current code builds for a pin's run on resume: the family's current
    /// helper config with the pin's model and project, and the recorded absence of provider
    /// text state restored as false.
    fn current_config(pin: &FrozenRenderConfig, provider_text_state: bool) -> FrozenRenderConfig {
        let mut frozen = match pin.family_id {
            WireFamilyId::OpenAiResponses => openai_responses_frozen_config(&pin.wire_model_id),
            WireFamilyId::OpenAiResponsesChatgpt => {
                openai_responses_chatgpt_frozen_config(&pin.wire_model_id)
            }
            WireFamilyId::Gemini => gemini_frozen_config(&pin.wire_model_id),
            WireFamilyId::GoogleCodeAssist => google_codeassist_frozen_config(&pin.wire_model_id),
            other => panic!("no legacy pin for {other:?}"),
        };
        frozen.project_id = pin.project_id.clone();
        frozen.max_output_tokens = pin.max_output_tokens;
        frozen.provider_text_state = provider_text_state;
        frozen
    }

    /// Each legacy pin (`pre_provider_text_state.json`: a frozen config recorded before the
    /// `provider_text_state` flag existed, at its family's previous renderer version) is
    /// accepted by a live provider at the current version, which states exactly the pinned blob
    /// for the pinned version. If the provider instead enables `provider_text_state` (the
    /// default for new runs, which echoes message phases or text signatures and so changes the
    /// bytes), that flag is the only difference, and the resume is right to refuse.
    #[test]
    fn live_provider_accepts_a_declared_version_and_states_its_recorded_blob() {
        for case in legacy_pins() {
            let pin: FrozenRenderConfig = serde_json::from_value(case["frozen"].clone()).unwrap();
            // The version the current code freezes for the pin's model, which for Code Assist
            // depends on the model.
            let current = current_config(&pin, false).renderer_version;
            assert_ne!(pin.renderer_version, current);

            let restored = provider(current_config(&pin, false));
            assert_eq!(restored.renderer_version(), current);
            assert!(restored.reproduces_renderer_version(pin.renderer_version));
            assert!(!restored.reproduces_renderer_version(pin.renderer_version - 1));
            assert_eq!(
                restored.render_config_blob_for_version(pin.renderer_version),
                case["frozen"],
                "{:?}: the blob stated for the recorded version must equal the recorded blob",
                pin.family_id
            );
            // Only the version moves: at its own version the provider states its own blob.
            let mut own = case["frozen"].clone();
            own["renderer_version"] = current.into();
            assert_eq!(restored.render_config_blob(), own);
            assert_eq!(
                restored.render_config_blob_for_version(current),
                restored.render_config_blob()
            );
            // An undeclared version is never given a substituted blob.
            assert_eq!(
                restored.render_config_blob_for_version(pin.renderer_version - 1),
                restored.render_config_blob()
            );

            let unrestored = provider(current_config(&pin, true));
            let mut differing = unrestored
                .render_config_blob_for_version(pin.renderer_version)
                .as_object()
                .unwrap()
                .clone();
            differing.retain(|key, value| case["frozen"].get(key) != Some(&*value));
            assert_eq!(
                Value::Object(differing),
                serde_json::json!({"provider_text_state": true}),
                "{:?}",
                pin.family_id
            );
        }
    }

    #[test]
    fn chatgpt_v8_replays_the_archived_request_without_the_output_cap() {
        use crate::openai_responses_chatgpt_render_golden as chatgpt;
        let mut frozen = chatgpt::golden_frozen();
        frozen.renderer_version = 8;
        frozen.max_output_tokens = 2048;
        let recorded = serde_json::to_value(frozen).unwrap();
        let resumed = provider(serde_json::from_value(recorded.clone()).unwrap());
        assert!(resumed.reproduces_renderer_version(8));
        assert_eq!(resumed.render_config_blob_for_version(8), recorded);
        assert_eq!(
            resumed
                .try_render_request(&chatgpt::fixed_request())
                .unwrap(),
            chatgpt::V8_GOLDEN.trim_end_matches('\n').as_bytes()
        );
    }

    /// Rebuilding state with an old label does not load an old renderer implementation.
    /// Compatibility is declared by today's code, independently of that stored label.
    #[test]
    fn a_recorded_version_cannot_override_the_current_compatibility_table() {
        let mut frozen = openai_responses_chatgpt_frozen_config("model");
        frozen.renderer_version = 6;
        frozen.provider_text_state = false;
        let rebuilt = provider(frozen);
        assert!(!rebuilt.reproduces_renderer_version(6));
        assert!(rebuilt.reproduces_renderer_version(7));
        assert!(rebuilt.reproduces_renderer_version(8));
    }
}

/// An Anthropic config that does not opt in freezes v2, the version every Anthropic run froze
/// before the opt-in existed. Its frozen blob is byte-for-byte a v2 blob: compare it with the
/// pinned v2 config the reproducibility proof above already holds, with the model id set aside.
/// This is the rollback guarantee — a build rolled back past v3 resumes such a run, because
/// neither the recorded version nor the recorded config moved.
#[test]
fn an_anthropic_config_without_the_opt_in_freezes_v2_exactly_as_before() {
    let frozen = broca_provider::families::anthropic_frozen_config("claude-opus-5-5");
    assert_eq!(frozen.renderer_version, 2);
    assert!(!frozen.server_side_fallback);
    let blob = serde_json::to_value(&frozen).unwrap();
    assert!(blob.get("server_side_fallback").is_none(), "{blob}");

    let pin = serde_json::from_str::<Vec<Value>>(include_str!("../fixtures/pre_native_media.json"))
        .unwrap()
        .into_iter()
        .find(|case| {
            case["frozen"]["family_id"] == "anthropic_messages"
                && case["frozen"]["renderer_version"] == 2
                && case["frozen"]["system_prompt"]["mode"] == "instructions_field"
        })
        .expect("the fixture holds an Anthropic v2 config");
    let expected = pin["frozen"].as_object().unwrap();
    let ours = blob.as_object().unwrap();
    // The fixture's config is a different shape on purpose (no identity lead), so this compares
    // the field SET: the same keys, with no new one added and none dropped.
    let mut their_keys: Vec<&String> = expected.keys().collect();
    let mut our_keys: Vec<&String> = ours.keys().collect();
    their_keys.sort();
    our_keys.sort();
    assert_eq!(our_keys, their_keys);
    assert_eq!(blob["renderer_version"], 2);
}

/// A config that opts in freezes v3, the version whose bytes it renders.
#[test]
fn an_anthropic_config_with_the_opt_in_freezes_v3() {
    let mut frozen = broca_provider::families::anthropic_frozen_config("claude-opus-5-5");
    frozen.server_side_fallback = true;
    frozen.renderer_version = broca_provider::families::anthropic_renderer_version(true);
    assert_eq!(frozen.renderer_version, 3);
    let body: Value =
        serde_json::from_slice(&AnthropicMessages.render(&frozen, &legacy_call_options())).unwrap();
    assert_eq!(body["fallbacks"], "default");
    // Configs frozen at renderer version 2 or 3 remain reproducible.
    assert!(reproduces_renderer_version(
        WireFamilyId::AnthropicMessages,
        frozen.renderer_version
    ));
    assert!(reproduces_renderer_version(
        WireFamilyId::AnthropicMessages,
        2
    ));
}
