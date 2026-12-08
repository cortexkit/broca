//! Map upstream wire facts to Broca's implemented renderers.
//!
//! Runtime admission requires a row's routing facts, except for credential-owned client
//! personas. The provider-id resolver is compatibility metadata for old documents that
//! did not contain packages; it is never permission to send when live wire facts are missing.

use broca_provider::spec::WireFamilyId;

const CREDENTIAL_PERSONA_ROUTES: &[(&str, &str, WireFamilyId, &str)] = &[(
    "meta",
    "oauth",
    WireFamilyId::OpenAiResponses,
    "https://api.meta.ai/v1",
)];

/// Meta subscription credentials require the Meta Responses client. This endpoint is
/// credential policy, including for curated rows that have no models.dev wire metadata.
pub fn credential_persona_route(
    provider: &str,
    method: &str,
) -> Option<(WireFamilyId, &'static str)> {
    CREDENTIAL_PERSONA_ROUTES
        .iter()
        .find(|(p, m, _, _)| *p == provider && *m == method)
        .map(|(_, _, family, endpoint)| (*family, *endpoint))
}

// Each entry is an exact accepted tuple; an unknown shape must not fall back to another
// wire grammar.
const WIRE_ROUTES: &[(&str, Option<&str>, WireFamilyId)] = &[
    ("@ai-sdk/openai", None, WireFamilyId::OpenAiResponses),
    (
        "@ai-sdk/openai",
        Some("responses"),
        WireFamilyId::OpenAiResponses,
    ),
    ("@ai-sdk/xai", None, WireFamilyId::OpenAiResponses),
    (
        "@ai-sdk/xai",
        Some("responses"),
        WireFamilyId::OpenAiResponses,
    ),
    (
        "@ai-sdk/openai",
        Some("completions"),
        WireFamilyId::OpenAiChat,
    ),
    (
        "@ai-sdk/openai-compatible",
        Some("completions"),
        WireFamilyId::OpenAiChat,
    ),
    (
        "@ai-sdk/openai-compatible",
        Some("responses"),
        WireFamilyId::OpenAiResponses,
    ),
    (
        "@ai-sdk/amazon-bedrock/mantle",
        Some("responses"),
        WireFamilyId::OpenAiResponses,
    ),
    ("@ai-sdk/anthropic", None, WireFamilyId::AnthropicMessages),
    ("@ai-sdk/google", None, WireFamilyId::Gemini),
    (
        "@ai-sdk/amazon-bedrock",
        None,
        WireFamilyId::BedrockConverse,
    ),
    ("@ai-sdk/openai-compatible", None, WireFamilyId::OpenAiChat),
    (
        "@openrouter/ai-sdk-provider",
        None,
        WireFamilyId::OpenAiChat,
    ),
    ("@ai-sdk/cerebras", None, WireFamilyId::OpenAiChat),
];

/// Translate an upstream SDK package and API shape into a renderer Broca implements.
/// Package names describe the upstream protocol, not an endpoint or a model alias.
/// Unknown shapes must not silently fall back to a different request grammar.
pub fn wire_family(npm: &str, shape: Option<&str>) -> Option<WireFamilyId> {
    WIRE_ROUTES
        .iter()
        .find(|(package, api_shape, _)| *package == npm && *api_shape == shape)
        .map(|(_, _, family)| *family)
}

/// Translate the catalog's verified protocol token, which is not an SDK package name.
pub(crate) fn catalog_wire_family(token: &str) -> Option<WireFamilyId> {
    Some(match token {
        "anthropic.messages" => WireFamilyId::AnthropicMessages,
        "aws.bedrock_converse" => WireFamilyId::BedrockConverse,
        "google.code_assist" => WireFamilyId::GoogleCodeAssist,
        "google.generate_content" => WireFamilyId::Gemini,
        "openai.chat_completions" => WireFamilyId::OpenAiChat,
        "openai.chatgpt_responses" => WireFamilyId::OpenAiResponsesChatgpt,
        "openai.responses" => WireFamilyId::OpenAiResponses,
        _ => return None,
    })
}

/// Compatibility metadata for legacy documents with no package field. Published packages
/// take precedence, and live admission still requires complete row routing facts.
const NATIVE_FAMILIES: &[(&str, WireFamilyId)] = &[
    ("anthropic", WireFamilyId::AnthropicMessages),
    ("openai", WireFamilyId::OpenAiChat),
    ("google", WireFamilyId::Gemini),
];

#[cfg(test)]
#[path = "family_agreement_tests.rs"]
mod agreement_tests;

/// Which rule resolved a provider's family — recorded so the per-provider refresh
/// report can show exactly why each provider routes where it does (and a
/// reclassification surfaces as a reviewed row).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolutionSource {
    /// A credential-owned client persona, independent of model metadata.
    CredentialPersona,
    /// An upstream wire package and API shape mapped to a Broca renderer.
    WireFacts,
    /// An explicit `wire_family` in our overlay.
    Overlay,
    /// Our provider-id hand-table.
    ProviderId,
}

impl ResolutionSource {
    /// A stable lowercase tag for the report artifact.
    pub fn tag(self) -> &'static str {
        match self {
            ResolutionSource::CredentialPersona => "credential_persona",
            ResolutionSource::WireFacts => "wire_facts",
            ResolutionSource::Overlay => "overlay",
            ResolutionSource::ProviderId => "provider_id",
        }
    }
}

/// The outcome of resolving a provider's wire family.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FamilyResolution {
    /// A renderer was chosen, with the rule that chose it.
    Supported {
        family: WireFamilyId,
        source: ResolutionSource,
    },
    /// We cannot safely choose a renderer yet. Carries the reason for the report.
    Pending { reason: String },
}

/// Resolve the wire family for a provider from our overlay + the provider-id
/// hand-table. See the module docs for the rule order and guardrails.
pub fn resolve_provider_family(
    provider_id: &str,
    overlay_family: Option<WireFamilyId>,
) -> FamilyResolution {
    // Rule 1: an explicit overlay family is the ultimate override.
    if let Some(family) = overlay_family {
        return FamilyResolution::Supported {
            family,
            source: ResolutionSource::Overlay,
        };
    }
    // Rule 2: known provider id → hand-table.
    if let Some((_, family)) = NATIVE_FAMILIES.iter().find(|(id, _)| *id == provider_id) {
        return FamilyResolution::Supported {
            family: *family,
            source: ResolutionSource::ProviderId,
        };
    }
    // This compatibility resolver does not inspect wire facts. Its callers must explicitly
    // map a published package and shape; an unknown provider id alone names no renderer.
    FamilyResolution::Pending {
        reason: format!(
            "{provider_id}: no overlay wire_family pin and no provider-id hand-table entry"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enumerable_wire_routes_preserve_exact_package_and_shape_matching() {
        let cases = [
            ("@ai-sdk/openai", None, WireFamilyId::OpenAiResponses),
            (
                "@ai-sdk/openai",
                Some("responses"),
                WireFamilyId::OpenAiResponses,
            ),
            ("@ai-sdk/xai", None, WireFamilyId::OpenAiResponses),
            (
                "@ai-sdk/xai",
                Some("responses"),
                WireFamilyId::OpenAiResponses,
            ),
            (
                "@ai-sdk/openai",
                Some("completions"),
                WireFamilyId::OpenAiChat,
            ),
            (
                "@ai-sdk/openai-compatible",
                Some("completions"),
                WireFamilyId::OpenAiChat,
            ),
            (
                "@ai-sdk/openai-compatible",
                Some("responses"),
                WireFamilyId::OpenAiResponses,
            ),
            (
                "@ai-sdk/amazon-bedrock/mantle",
                Some("responses"),
                WireFamilyId::OpenAiResponses,
            ),
            ("@ai-sdk/anthropic", None, WireFamilyId::AnthropicMessages),
            ("@ai-sdk/google", None, WireFamilyId::Gemini),
            (
                "@ai-sdk/amazon-bedrock",
                None,
                WireFamilyId::BedrockConverse,
            ),
            ("@ai-sdk/openai-compatible", None, WireFamilyId::OpenAiChat),
            (
                "@openrouter/ai-sdk-provider",
                None,
                WireFamilyId::OpenAiChat,
            ),
            ("@ai-sdk/cerebras", None, WireFamilyId::OpenAiChat),
        ];
        assert_eq!(WIRE_ROUTES.len(), cases.len());
        for (npm, shape, family) in cases {
            assert_eq!(wire_family(npm, shape), Some(family), "{npm} {shape:?}");
            assert_eq!(wire_family(npm, Some("unknown")), None);
        }
        for (npm, shape) in [
            ("unknown", None),
            ("@ai-sdk/anthropic", Some("responses")),
            ("@ai-sdk/google", Some("completions")),
            ("@ai-sdk/amazon-bedrock/mantle", None),
        ] {
            assert_eq!(wire_family(npm, shape), None, "{npm} {shape:?}");
        }
    }

    fn family(r: &FamilyResolution) -> Option<(WireFamilyId, ResolutionSource)> {
        match r {
            FamilyResolution::Supported { family, source } => Some((*family, *source)),
            FamilyResolution::Pending { .. } => None,
        }
    }

    #[test]
    fn overlay_beats_provider_id() {
        // anthropic is in the provider-id table, yet an explicit overlay still wins.
        let r = resolve_provider_family("anthropic", Some(WireFamilyId::OpenAiResponses));
        assert_eq!(
            family(&r),
            Some((WireFamilyId::OpenAiResponses, ResolutionSource::Overlay))
        );
    }

    #[test]
    fn provider_id_resolves_without_overlay() {
        let r = resolve_provider_family("openai", None);
        assert_eq!(
            family(&r),
            Some((WireFamilyId::OpenAiChat, ResolutionSource::ProviderId))
        );
    }

    #[test]
    fn npm_package_does_not_choose_a_family() {
        // Third-party hosts that used to ride the npm allowlist stay Pending
        // until an overlay pin names the family.
        assert!(matches!(
            resolve_provider_family("minimax", None),
            FamilyResolution::Pending { .. }
        ));
        assert!(matches!(
            resolve_provider_family("vivgrid", None),
            FamilyResolution::Pending { .. }
        ));
        assert!(matches!(
            resolve_provider_family("deepseek", None),
            FamilyResolution::Pending { .. }
        ));
    }

    #[test]
    fn vertex_anthropic_without_endpoint_and_auth_policy_is_typed_pending() {
        let resolution = resolve_provider_family("google-vertex-anthropic", None);
        let FamilyResolution::Pending { reason } = resolution else {
            panic!("Vertex Anthropic must fail closed until its endpoint and auth policy exist");
        };
        assert!(reason.contains("no overlay wire_family pin"));
    }

    #[test]
    fn vertex_without_endpoint_and_auth_policy_is_typed_pending() {
        let resolution = resolve_provider_family("google-vertex", None);
        let FamilyResolution::Pending { reason } = resolution else {
            panic!("Vertex must fail closed until its endpoint and auth policy exist");
        };
        assert!(reason.contains("no overlay wire_family pin"));
    }

    #[test]
    fn unsupported_native_providers_stay_pending() {
        for id in ["mistral", "cohere", "groq", "xai", "azure", "openrouter"] {
            assert!(
                matches!(
                    resolve_provider_family(id, None),
                    FamilyResolution::Pending { .. }
                ),
                "{id} must stay Pending without an overlay pin, not be served"
            );
        }
    }

    #[test]
    fn unknown_provider_is_pending() {
        assert!(matches!(
            resolve_provider_family("mystery", None),
            FamilyResolution::Pending { .. }
        ));
    }
}
