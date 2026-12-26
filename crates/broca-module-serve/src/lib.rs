//! The broca subc MODULE serve adapter.
//!
//! HELLO-registers broca as a subc ManagementSurface, then dispatches inbound
//! `session.*`/`run.*` route requests to the `broca_module` coordinator
//! (`ServeHandler`), streaming `session.subscribe` as `StreamData` frames. This is the
//! thin WIRE adapter — the dispatch logic is `broca_module` (transport-agnostic). The
//! pattern mirrors the other Rust subc modules' hand-rolled serve binaries
//! (ai-provider-quota's quota-module is the template).
#![forbid(unsafe_code)]

// The model list's memory test counts what its threads allocate (see
// `broca_test_support::alloc`). Only the test binary installs the counting allocator.
#[cfg(test)]
#[global_allocator]
static ALLOCATOR: broca_test_support::alloc::CountingAlloc =
    broca_test_support::alloc::CountingAlloc;

/// Production `role.describe` and the conformance subject share this retention writer switch.
/// The released v0.3.193 daemon reads retained WALs and deletes expired content, so reverting
/// to that reader after this daemon writes retained sessions preserves deletion promises.
pub const RETENTION_WRITER_ENABLED: bool = true;

pub mod account_routing;
pub mod agent_data;
pub mod auth_routing;
pub mod bus_events;
pub mod bus_events_nats;
pub mod cache_routing;
pub mod cache_warm;
pub mod catalog_refresh;
#[expect(
    dead_code,
    reason = "the serving process opens the trust reader before it uses decisions for admission"
)]
#[doc(hidden)]
pub mod catalog_trust;
#[doc(hidden)]
pub use catalog_trust::CatalogTrustReader;
#[cfg(test)]
mod catalog_trust_contract_tests;
pub mod chatgpt_identity;
pub mod frozen_tier;
pub mod grant_revokes;
// Moved into broca-module so the session converter, which the daemon now depends on, can use it
// without depending on this crate. Kept at this path for every existing caller.
pub use broca_module::claude_code_identity;
pub mod client;
pub mod codeassist_identity;
pub mod config;
pub mod config_home;
pub mod consumer_routes;
pub mod context_management;
pub mod held_runtime;
pub mod keep_warm_quota;
pub mod listing_basis;
pub mod listing_watch;
pub mod llm_tools;
pub mod management_admission;
pub mod manifest;
pub mod memory_relief;
pub mod module_connection;
pub mod opencode_go_identity;
pub mod package_routes;
pub mod part_folders;
pub mod provider_overrides;
pub mod route_facts;
pub mod routing_capabilities;
mod scope_workdir;
pub mod send_audit;
pub mod serve;
#[doc(hidden)]
pub mod serves;
mod session_address_health;
pub mod session_class;
mod session_inventory;
pub mod session_lookup;
mod session_readers;
pub mod settings;
pub mod sign_in_follow;
pub mod stall;
pub mod start_databases;
pub mod state_root;
pub mod state_root_lock;
pub mod step_events;
pub mod store_key;
pub mod store_restore;
pub mod system_one;
pub mod transport_config;
pub mod usage_observe;
pub mod vault_audit;
pub mod vault_config;
// Moved into broca-module with `claude_code_identity`, for the same reason.
pub mod wire;

pub use auth_routing::{family_for_method, AuthMethod, CredentialId, MethodConfig};
pub use cache_routing::{
    resolve_cache_policy, resolve_caller_cache_key, resolve_prompt_cache_key, CacheTtlTable,
};
pub use catalog_refresh::{spawn_catalog_poll, CatalogPoller, CATALOG_POLL_INTERVAL};
pub use client::SessionClient;
pub use consumer_routes::ConsumerRoutes;
pub use serve::{
    serve_connection, serve_connection_configured, serve_connection_with_catalog, ServeEnd,
    ServeIoError,
};
pub use vault_config::{
    scoped_not_found_message, VaultAddressing, VaultHandles, VaultHandlesError,
};

pub mod devtools;
pub mod diagnostics;
pub mod findings_watch;
