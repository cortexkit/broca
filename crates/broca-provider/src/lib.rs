//! broca provider module — library surface.
//!
//! The vendor SSE → canonical stream-parts NORMALIZE path ([`normalize`]) plus
//! minimal SSE framing ([`sse`]). Pure, no IO — driven identically by a live
//! connection and by a captured fixture, so the loop's tests stay
//! deterministic/offline while using real event shapes.
//!
//! The live HTTP/SSE transport leg lives behind the `live` feature and the binary
//! subcommands, not in this library surface.
#![forbid(unsafe_code)]

#[cfg(feature = "live")]
pub(crate) mod attempt_policy;

pub mod cache_evidence;
mod cache_hints;
pub mod cache_markers;
pub mod cache_warm;
#[cfg(any(feature = "live", test))]
mod chatgpt_continuation;
mod chatgpt_error;
pub mod chatgpt_wire;
pub mod claude_code_persona;
mod codex_retry_after;
pub mod conformance;
pub mod credential_hosts;
pub mod credential_refresh;
pub mod effort_change;
pub mod families;
mod google_rpc;
pub mod hash;
mod json_parse;
mod json_text;
pub mod media_profile;
mod media_refusal;
pub mod media_render;
#[cfg(feature = "live")]
pub mod media_request;
pub mod normalize;
mod opencode_go;
pub mod persistent_reasoning;
pub mod person_media;
pub mod policy;
pub mod reasoning;
pub mod registry;
pub mod render_identity;
pub mod request_dump;
mod request_invalid;
mod safe_provider_code;
pub mod service_tier;
pub mod spec;
pub mod sse;
pub mod structured_output;
pub mod tool_id_alias;
pub mod tool_name_alias;
mod tool_schema_enum_types;
mod tool_schema_patterns;
pub mod turn_system;
pub mod variant;
pub mod wire;
pub mod workers_ai;

#[cfg(feature = "live")]
pub mod factory;
#[cfg(feature = "live")]
pub mod live;
#[cfg(feature = "live")]
pub mod proxy;
#[cfg(feature = "live")]
pub mod tls;
#[cfg(feature = "live")]
pub mod transport;

#[cfg(feature = "live")]
pub mod quota;

pub use broca_protocol::provider::NormalizedEvent;
pub use google_rpc::GOOGLE_TOS_VIOLATION;
pub use normalize::{AnthropicNormalizer, NormalizeError};
pub use opencode_go::recognises_model_retirement;
pub use request_invalid::safe_provider_subcode;
pub use safe_provider_code::safe_provider_code;

#[cfg(feature = "live")]
pub use factory::{
    live_provider, live_provider_with_clock_and_refresher, live_provider_with_options,
    ProviderOptions, UnsupportedFamily,
};
#[cfg(feature = "live")]
pub use live::LiveAnthropicProvider;
#[cfg(feature = "live")]
pub use transport::{
    build_provider_http_client, HandoffCheck, HandoffClaim, LiveProvider, ProviderHttpClient,
};
mod content_progress;
mod display_parts;
pub use display_parts::index_resets as display_index_resets;
pub use display_parts::BLOCKS_MOVED;

#[cfg(test)]
#[path = "../tests/support/session_loop_rig.rs"]
pub(crate) mod session_loop_rig;

fn system_time_millis(time: std::time::SystemTime) -> u64 {
    u64::try_from(
        time.duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(u64::MAX)
}
