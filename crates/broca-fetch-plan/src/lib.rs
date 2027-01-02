//! Fetch-plan admission for broca.
//!
//! A session's first `session.send` may carry a fetch plan instead of a tool list and system
//! prompt. Broca then fetches each provider's catalog and system text itself in parallel
//! under one deadline. If an optional tool provider is absent, it recomposes system text
//! against the surviving tools. It checks the answers and freezes exactly what it got
//! in the session's `RunStarted` (`broca_records::record::PlanManifest`). Every later episode and every
//! resume renders from that manifest. New-storage fresh runs separately re-read transport
//! declarations; they never replace the manifest's request inputs.
//!
//! [`plan::parse_plan`] reads and checks the plan before anything is fetched; [`admit::admit`]
//! fetches and checks the answers through a [`admit::Fetcher`] and returns the manifest or a
//! [`refusal::Refusal`]. Nothing in this crate writes.

pub mod admit;
mod folder;
mod keepalive_discovery;
pub mod provider_wait;
mod yield_discovery;
pub use keepalive_discovery::health as keepalive_discovery_health;
pub mod plan;
pub mod refusal;
pub mod session_change;

#[cfg(test)]
mod compaction_tests;
#[cfg(test)]
mod not_returning_tests;

pub use admit::{
    admit, admit_over, baseline_facts, baseline_facts_from_plan, compose, join_system_texts,
    Admitted, BaselineFacts, DescribeAnswer, Earlier, FetchError, Fetcher, PlanAdmitter,
    ScopeFolder, ADMISSION_DEADLINE, CATALOG_OP, DECLARE_OP, JOIN_SEPARATOR, JOIN_VERSION,
};
pub use folder::{
    is_malformed_workdir, probe_folder, select_folder, FolderDecision, FolderHistory,
    FolderObservation, FolderProbe, FolderSelection, FolderStamp, SavedFolder,
};
pub use plan::{
    check_later_plan, check_plan_call_yield, check_send_members, check_send_members_with,
    check_zone, names_confined_preset, parse_plan, parse_plan_with, plan_cache, plan_identity,
    plan_senders, require_compaction_preset, CompactionSupport, OutputRefsSupport, Plan,
    PlanSender, PlanTemplate, SlotType, CALL_YIELD_GROUPS, CONFINED_TOOL_PRESET, SENDERS_MEMBER,
};
pub use refusal::{Refusal, Unanswered};
