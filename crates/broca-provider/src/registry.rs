//! Maps a `WireFamilyId` (declarative data) to its `WireFamily` implementation
//! (behavior). This is the single place that knows the closed set of families, so
//! a `ProviderSpec` loaded from the catalog can be turned into a renderer without
//! the rest of the code matching on the id.

use crate::families::{
    AnthropicMessages, BedrockConverse, Gemini, GoogleCodeAssist, OpenAiChat, OpenAiResponses,
    OpenAiResponsesChatgpt,
};
use crate::spec::WireFamilyId;
use crate::wire::WireFamily;

/// Return the `WireFamily` implementation for a decoded family id.
pub fn wire_family(id: WireFamilyId) -> Box<dyn WireFamily> {
    match id {
        WireFamilyId::AnthropicMessages => Box::new(AnthropicMessages),
        WireFamilyId::OpenAiChat => Box::new(OpenAiChat),
        WireFamilyId::OpenAiResponses => Box::new(OpenAiResponses),
        WireFamilyId::Gemini => Box::new(Gemini),
        WireFamilyId::BedrockConverse => Box::new(BedrockConverse),
        WireFamilyId::GoogleCodeAssist => Box::new(GoogleCodeAssist),
        WireFamilyId::OpenAiResponsesChatgpt => Box::new(OpenAiResponsesChatgpt),
    }
}
