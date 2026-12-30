//! Compaction operates on neutral entries, but renders the stored host blocks.
//! The legacy compaction fold and renderer remain independent for recorded requests.

/// The signed floor every view check and render plan takes (`host::view_floor`).
pub use cortexkit_compaction_view::rules::Floor;
/// The newest render-plan version this build can read, not the one a new run records.
pub use cortexkit_compaction_view::PLAN_VERSION;
pub use cortexkit_role_compaction as protocol;

pub mod admission;
pub mod authority;
pub mod between_runs;
pub mod conditions;
pub mod diagnostics;
pub mod entries;
pub mod fold;
pub mod host;
pub mod metadata;
pub mod projection;
pub mod read;
pub mod received;
pub mod render;
pub mod request;
pub mod runtime;
pub mod session;
pub mod shown;
pub mod state;
pub mod storage;
pub mod systems;
pub mod tokens;
pub mod views;

#[cfg(test)]
mod metadata_tests;
#[cfg(test)]
mod tests;
