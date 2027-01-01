//! broca as a subc module: the session actors and their registry.
//!
//! One in-process actor per open session holds that session's lease and its open session in
//! the session store for its lifetime, and runs the agentic loop on behalf of consumers. A
//! process-global registry admits exactly one actor per session and mediates open/close.
//! Fan-out streams a run's control and display events to subscribers with per-subscriber
//! backpressure. The `session.*`/`run.*` handlers live here; subc owns the wire mechanics (see
//! `docs/session-actors.md`).
#![forbid(unsafe_code)]
// A session actor's future holds the futures of all it awaits, deeper than the compiler follows by
// default when it checks that the actor may move between threads.
#![recursion_limit = "256"]

// The memory budget tests count what their thread allocates (see `broca_test_support::alloc`).
// Only the test binary installs the counting allocator.
#[cfg(test)]
#[global_allocator]
static ALLOCATOR: broca_test_support::alloc::CountingAlloc =
    broca_test_support::alloc::CountingAlloc;

pub mod actor;
pub mod adopt;
pub mod billing_owner;
pub mod cache;
pub mod chat_border;
pub mod chat_parts;
/// The run loop's tests and this crate's lay their chats at a later first message alike.
#[cfg(test)]
#[allow(dead_code)]
#[path = "../../broca-session-loop/tests/differential/chat_start.rs"]
mod chat_start;
pub mod claude_code_identity;
mod closed_view_load;
pub mod completion_session;
pub mod diagnostics;
pub mod executor;
pub mod fanout;
pub mod fork_answer;
pub mod fork_spend;
pub mod fork_state;
pub mod harness_move;
pub mod head_time;
pub mod held_slots;
pub mod held_withdrawals;
pub mod history;
pub mod import_list_sources;
pub mod late_results_puller;
pub mod late_results_store;
pub mod lease_sweep;
mod memory_relief;
pub mod memory_report;
pub mod model_change;
pub mod move_in;
pub mod move_package;
mod notice_yield;
pub mod opener;
pub mod output_refs;
mod paid_key;
pub mod person_media;
#[cfg(test)]
mod phase_metrics_tests;
mod plan_change;
mod plan_episode;
mod plan_notes;
pub mod promote;
pub use plan_notes::reconcile_note_route;
pub mod reader_admission;
pub mod registry;
pub mod retention;
mod run_admission;
pub mod run_outcomes;
pub mod sealed_history;
mod send_fate;
mod send_list;
mod sender_admission;
pub mod serve;
pub mod session_class;
pub mod session_cmd;
mod sign_in_waits;
pub mod spend_card;
mod startup_memory;
pub mod step_events;
pub mod stop_all;
pub mod store_actor;
mod store_authorization;
pub mod store_awaits;
pub mod store_billing;
pub mod store_calls;
pub mod store_collect;
pub mod store_control;
pub mod store_entries;
pub mod store_export;
pub mod store_exposure;
pub mod store_fanout;
pub mod store_head;
pub mod store_import;
pub mod store_import_stage;
pub mod store_media;
pub mod store_open;
pub mod store_output_refs;
mod store_plan_change;
pub mod store_plan_view;
pub mod store_publish;
pub mod store_read;
pub mod store_reads;
pub mod store_request_dump;
pub mod store_run_events;
pub mod store_send_states;
mod store_send_waits;
pub mod store_status;
pub mod store_tag_map;
pub mod store_tag_read;
mod store_timing;
pub mod store_tool_calls;
mod upload_links;
mod uploads;

pub use cache::{CacheDeclaration, CacheDeclarer};
pub use executor::{RunExecutor, RunKind, WarmError, WarmJob};
pub use fanout::Delivery;
pub use opener::DefaultOpener;
pub use registry::{LineageKey, LineageRegistry};
pub use send_list::{AccountTime, SendListWait, DUE_TURN_LIST_LIMIT, SEND_LIST_LIMIT};
pub use serve::{
    CancelResponse, RetractResponse, SendRequest, SendResponse, ServeError, ServeHandler,
    SessionImportRequest, SessionImportResponse, SessionReadLineageState, SessionReadMessage,
    SessionReadRequest, SessionReadResponse, StatusResponse, SubscribeFrom,
};

pub mod cut_state;
mod keep_warm;
pub mod move_files;
