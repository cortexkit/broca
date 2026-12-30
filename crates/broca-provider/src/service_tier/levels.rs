//! Abstract service levels for direct account routes, separate from the legacy wire enum.

use std::collections::BTreeMap;

use broca_protocol::LogicalServiceTier::{self, Fast, Flex, Priority, Spot, Standard, Ultrafast};

use crate::{spec::WireFamilyId, wire::FrozenRenderConfig};

/// The selected account identity and effective wire, not the catalog model's vendor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TierRoute<'a> {
    pub account_provider: &'a str,
    pub wire_api: &'a str,
    pub family: WireFamilyId,
    pub direct: bool,
}

impl<'a> TierRoute<'a> {
    /// Use the routing override when one was selected, not the family's default API name.
    pub fn new(
        account_provider: &'a str,
        wire_api: Option<&'a str>,
        family: WireFamilyId,
        direct: bool,
    ) -> Self {
        Self {
            account_provider,
            wire_api: wire_api.unwrap_or_else(|| routing_wire_api(family)),
            family,
            direct,
        }
    }

    /// The catalog vendor used to price this account's direct route, not its routing provider ID.
    pub fn catalog_vendor(self) -> &'a str {
        match self.account_provider {
            "anthropic-platform" => "anthropic",
            "openai-platform" => "openai",
            provider => provider,
        }
    }

    /// Nonstandard rows defined for this exact route, before model prices and plan checks.
    pub fn mappings(self) -> &'static [TierMapping] {
        if !self.direct {
            return &[];
        }
        use WireFamilyId::*;
        match (self.account_provider, self.wire_api, self.family) {
            ("openai-platform", CHAT, OpenAiChat)
            | ("openai-platform", RESPONSES, OpenAiResponses) => OPENAI,
            ("openai", CHATGPT, OpenAiResponsesChatgpt) => CODEX,
            ("google", GEMINI, Gemini) => GOOGLE,
            ("anthropic" | "anthropic-platform", MESSAGES, AnthropicMessages) => ANTHROPIC,
            ("fireworks-ai", CHAT, OpenAiChat) => FIREWORKS,
            _ => &[],
        }
    }

    /// Whether this route has a parser for tier evidence (including exact twin model IDs).
    pub fn reports_served(self) -> bool {
        !self.mappings().is_empty() && self.family != WireFamilyId::OpenAiResponsesChatgpt
    }
}

const CHAT: &str = "openai.chat_completions";
const RESPONSES: &str = "openai.responses";
const CHATGPT: &str = "openai.chatgpt_responses";
const GEMINI: &str = "google.generate_content";
const MESSAGES: &str = "anthropic.messages";

pub const fn routing_wire_api(family: WireFamilyId) -> &'static str {
    match family {
        WireFamilyId::OpenAiChat => CHAT,
        WireFamilyId::OpenAiResponses => RESPONSES,
        WireFamilyId::OpenAiResponsesChatgpt => CHATGPT,
        WireFamilyId::AnthropicMessages => MESSAGES,
        WireFamilyId::Gemini => GEMINI,
        WireFamilyId::GoogleCodeAssist => "google.code_assist",
        WireFamilyId::BedrockConverse => "aws.bedrock_converse",
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SendAs {
    Body(&'static str),
    AnthropicFast,
    Twin,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TierMapping {
    pub level: LogicalServiceTier,
    send_as: SendAs,
    /// Empty only for subscription routes, whose eligibility is checked by admission.
    quote_modes: &'static [&'static str],
    reserve_standard: bool,
}

impl TierMapping {
    const fn new(
        level: LogicalServiceTier,
        send_as: SendAs,
        quote_modes: &'static [&'static str],
    ) -> Self {
        Self {
            level,
            send_as,
            quote_modes,
            reserve_standard: matches!(level, Flex | Spot),
        }
    }
}

use SendAs::{AnthropicFast, Body, Twin};

const OPENAI: &[TierMapping] = &[
    TierMapping::new(Fast, Body("priority"), &["fast", "priority"]),
    TierMapping::new(Flex, Body("flex"), &["flex"]),
    TierMapping::new(Ultrafast, Body("ultrafast"), &["ultrafast"]),
];
const CODEX: &[TierMapping] = &[
    TierMapping::new(Fast, Body("priority"), &[]),
    TierMapping::new(Ultrafast, Body("ultrafast"), &[]),
];
const GOOGLE: &[TierMapping] = &[
    TierMapping::new(Priority, Body("priority"), &["priority"]),
    TierMapping::new(Flex, Body("flex"), &["flex"]),
];
const ANTHROPIC: &[TierMapping] = &[TierMapping::new(Fast, AnthropicFast, &["fast"])];
const FIREWORKS: &[TierMapping] = &[
    TierMapping::new(Fast, Twin, &["fast"]),
    TierMapping::new(Ultrafast, Twin, &["ultrafast"]),
    TierMapping::new(Flex, Twin, &["flex"]),
    TierMapping::new(Spot, Twin, &["spot"]),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TierReservation {
    Standard,
    Mode(&'static str),
    Subscription,
}

/// An exact render and its pricing requirements, resolved against one catalog model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TierPlan<'a> {
    pub quote_mode: Option<&'static str>,
    pub reservation: TierReservation,
    level: LogicalServiceTier,
    send_as: SendAs,
    twin_id: Option<&'a str>,
}

impl TierPlan<'_> {
    pub fn matches_frozen(self, frozen: &FrozenRenderConfig) -> bool {
        if frozen.service_tier_applied != Some(self.level) {
            return false;
        }
        match self.send_as {
            Body(value) => {
                frozen.service_tier.as_deref() == Some(value)
                    && frozen.wire_mode.is_none()
                    && frozen.speed.is_none()
            }
            AnthropicFast => {
                frozen.speed.as_deref() == Some("fast")
                    && frozen.wire_mode.is_none()
                    && frozen.service_tier.is_none()
            }
            Twin => {
                self.twin_id == Some(frozen.wire_model_id.as_str())
                    && frozen.wire_mode.as_deref() == Some(self.level.as_str())
                    && frozen.service_tier.is_none()
                    && frozen.speed.is_none()
            }
        }
    }

    /// Freeze the parameters and both logical levels in a fresh base render. The caller must
    /// ensure readers understand the new stored fields before persisting this configuration.
    pub fn freeze(self, frozen: &mut FrozenRenderConfig, requested: Option<LogicalServiceTier>) {
        match self.send_as {
            Body(value) => frozen.service_tier = Some(value.into()),
            AnthropicFast => frozen.speed = Some("fast".into()),
            Twin => {
                frozen.wire_model_id = self.twin_id.expect("resolved twin has a model ID").into();
                frozen.wire_mode = Some(self.level.as_str().into());
            }
        }
        frozen.service_tier_requested = requested;
        frozen.service_tier_applied = Some(self.level);
    }
}

/// Resolve one nonstandard row. Rates cannot add a row, and a twin needs its own priced mode
/// and exact wire model ID. Callers give only modes whose input and output are both priced.
pub fn resolve_tier<'a>(
    route: TierRoute<'_>,
    level: LogicalServiceTier,
    priced_modes: &[String],
    mode_wire_ids: &'a BTreeMap<String, String>,
) -> Option<TierPlan<'a>> {
    let row = route.mappings().iter().find(|row| row.level == level)?;
    let quote_mode = if row.quote_modes.is_empty() {
        None
    } else {
        Some(
            *row.quote_modes
                .iter()
                .find(|key| priced_modes.iter().any(|mode| mode == **key))?,
        )
    };
    let twin_id = if row.send_as == Twin {
        Some(
            mode_wire_ids
                .get(level.as_str())
                .filter(|id| !id.is_empty())?
                .as_str(),
        )
    } else {
        None
    };
    Some(TierPlan {
        quote_mode,
        reservation: match quote_mode {
            Some(_) if row.reserve_standard => TierReservation::Standard,
            Some(mode) => TierReservation::Mode(mode),
            None => TierReservation::Subscription,
        },
        send_as: row.send_as,
        twin_id,
        level,
    })
}

/// Reverse the row that actually sent the request. Unrecognized provider strings remain facts.
pub fn project_reported_tier<'a>(route: TierRoute<'_>, raw: Option<&'a str>) -> Option<&'a str> {
    let raw = raw?;
    if raw == "default" && route.mappings() == OPENAI {
        return Some(Standard.as_str());
    }
    Some(
        route
            .mappings()
            .iter()
            .find_map(|row| match row.send_as {
                Body(value) if value == raw => Some(row.level.as_str()),
                _ => None,
            })
            .unwrap_or(raw),
    )
}

/// Match a frozen twin as a Fireworks level only when both the logical level and the mode agree.
pub(crate) fn frozen_twin_level(frozen: &FrozenRenderConfig) -> Option<LogicalServiceTier> {
    let level = frozen.service_tier_applied?;
    FIREWORKS
        .iter()
        .any(|row| row.level == level && row.send_as == Twin)
        .then_some(level)
        .filter(|level| {
            frozen.family_id == WireFamilyId::OpenAiChat
                && frozen.wire_mode.as_deref() == Some(level.as_str())
                && frozen.service_tier.is_none()
                && frozen.speed.is_none()
                && !frozen.wire_model_id.is_empty()
        })
}

#[cfg(feature = "live")]
pub(super) fn frozen_body_level(
    frozen: &FrozenRenderConfig,
    route: TierRoute<'_>,
) -> Option<LogicalServiceTier> {
    let level = frozen.service_tier_applied?;
    route
        .mappings()
        .iter()
        .any(|row| {
            row.level == level
                && match row.send_as {
                    Body(value) => {
                        frozen.service_tier.as_deref() == Some(value) && frozen.wire_mode.is_none()
                    }
                    AnthropicFast => frozen.speed.as_deref() == Some("fast"),
                    Twin => false,
                }
        })
        .then_some(level)
}

#[cfg(test)]
mod tests;
