//! All of this crate's integration tests that can share one process build into this single test
//! binary. Each former `tests/<name>.rs` is the module `<name>` here, so its tests are named
//! `<name>::<test>` (run one file's tests with `cargo test -p broca-provider --test it <name>::`).
//!
//! One binary rather than one per file because every test executable is linked separately and, on
//! macOS, is assessed by the code-signing check the first time it runs, so per-file binaries made
//! the suite slow to build and slow to start.
//!
//! Two groups keep binaries of their own, because sharing a process with these tests would change
//! what they check:
//! - `tests/conformance`: the render-determinism checks rewrite process-wide environment variables
//!   (TZ, LANG, LC_ALL) while they render, and only other conformance checks wait on the lock that
//!   guards that rewrite.
//! - `tests/live`: the live-provider suite. It spends real provider credit, runs only by hand, and
//!   the Rust gate leaves it out by its binary name.

mod cache_warm_e2e;
#[cfg(feature = "live")]
mod family_e2e;
#[path = "../live_common/mod.rs"]
mod live_common;
mod render_golden_support;
// The rig is shared with the library's unit tests, which use parts this binary doesn't.
#[allow(dead_code)]
#[path = "../support/session_loop_rig.rs"]
mod session_loop_rig;

#[cfg(feature = "live")]
mod aimock_guard;
#[cfg(feature = "live")]
mod all_families_smoke;
mod anthropic_apikey_distinctness;
mod anthropic_cross_model_reasoning;
mod anthropic_decode;
#[cfg(feature = "live")]
mod anthropic_e2e;
mod anthropic_family_golden;
mod anthropic_render_golden;
mod anthropic_tool_id_alias;
mod base_url_override;
mod bedrock_converse_golden;
#[cfg(feature = "live")]
mod bedrock_e2e;
mod bedrock_reasoning;
mod bedrock_tool_id_alias;
mod cache_marker_render_view;
mod cache_policy_serde;
mod claude_oauth_wire_vectors;
#[cfg(feature = "live")]
mod claude_picture_by_id;
#[cfg(feature = "live")]
mod claude_version_change;
mod conformance_report_is_not_vacuous;
mod empty_assistant_turn_content;
mod empty_text_drop;
mod frozen_config_excludes_raw;
#[cfg(feature = "live")]
mod gemini_e2e;
mod gemini_media_render;
mod gemini_merged_text_regression;
mod gemini_render_golden;
mod gemini_thought_parts;
mod gemini_unsigned_steps;
mod google_codeassist_render_golden;
mod media_profile_frozen;
#[cfg(feature = "live")]
mod mixed_family_concurrency_e2e;
mod moonshot_cache_ttl;
mod moonshot_schema_types;
mod native_media_render;
mod normalize_fixture;
mod openai_chat_arrival_order;
#[cfg(feature = "live")]
mod openai_chat_e2e;
mod openai_chat_golden;
mod openai_media_render;
mod openai_responses_chatgpt_render_golden;
#[cfg(feature = "live")]
mod openai_responses_e2e;
mod openai_responses_golden;
mod ordinal_render_invariant;
mod preserved_reasoning_render;
mod provider_call_state;
mod provider_fallback_render;
mod provider_state_legacy;
mod provider_text_state;
mod reasoning_content_required;
mod reasoning_context_legacy;
mod refusal_fallback_untouched_requests;
mod render_golden_version_enforcement;
mod renderer_version_reproduction;
mod repeated_tool_ids;
mod responses_cache_write_usage;
mod ride_placement_render;
mod runner_tags_render;
mod service_tier_used;
#[cfg(feature = "live")]
mod stream_errors_e2e;
mod structured_output_render;
mod synthetic_capture_replay;
#[cfg(feature = "live")]
mod tool_arg_errors_e2e;
mod tool_name_alias;
#[cfg(feature = "live")]
mod transport_errors_e2e;
mod usage_presence;
mod xai_tool_schema_patterns;

mod chatgpt_effort_updates;
mod hooks_render_golden;

mod turn_system;
