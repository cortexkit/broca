//! What the spend-fact builder reads of a session: one entry per record that changes a run's
//! facts, in the session's seq order.
//!
//! Each variant carries the fields the builder's rules read and nothing else. The host builds
//! them from the session's own records, so the builder doesn't depend on how the session is
//! stored.

use broca_protocol::{
    caller::RunFinishReason, usage::UsageIteration, BindIdentity, RunId, SessionScope, StepId,
    Usage,
};
use broca_records::record::{
    AttemptEnvelope, AuthSelection, RunConfig, StepFallback, VaultRequest,
};

/// A refresh can repeat an older request after another account took over the run.
/// Keep only the fields its usage row needs, not the routing decision or the vault snapshot.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WarmPayer {
    pub(super) credential_id: Option<String>,
    pub(super) account_ref: Option<String>,
    pub(super) resolved_credential_id: Option<String>,
    pub(super) vault_request: Option<VaultRequest>,
    pub(super) account_decision: Option<String>,
}

impl WarmPayer {
    pub fn from_selection(selection: Option<&AuthSelection>) -> Self {
        Self {
            credential_id: selection.map(|s| s.credential_id.clone()),
            account_ref: selection.and_then(|s| s.account_ref.clone()),
            resolved_credential_id: selection.and_then(|s| s.resolved_credential_id.clone()),
            vault_request: selection.and_then(|s| s.vault_request.clone()),
            account_decision: selection
                .and_then(|s| s.account_decision.as_ref())
                .map(|d| d.path.clone()),
        }
    }
}

/// One record the builder reads, at its seq in the session. A warm fact's segment ordinal and
/// fact id are made from its seq, so seqs must not repeat within a session.
#[derive(Debug, Clone, PartialEq)]
pub struct BillingRecord {
    pub seq: u64,
    pub event: BillingEvent,
}

/// The records the builder reads, by what they change.
#[derive(Debug, Clone, PartialEq)]
pub enum BillingEvent {
    /// A run started (or resumed after a pause) under `config`. A start closes the run before
    /// it.
    RunStarted {
        run_id: RunId,
        /// A queued run's placement id, validated against its stored start.
        queued_placement_id: Option<String>,
        session: BindIdentity,
        config: Box<RunConfig>,
        ts_ms: Option<u64>,
        scope: Option<SessionScope>,
    },
    /// The running run's render config was frozen again: its later steps bill in a new segment.
    ConfigRefrozen {
        renderer_version: u32,
        ts_ms: Option<u64>,
        frozen_render_config: serde_json::Value,
    },
    /// The running run moved to another account: its later steps bill in a new segment.
    AuthRefrozen {
        ts_ms: Option<u64>,
        auth_selection: AuthSelection,
        /// A search for a less limited key durably replaced the run's billing admission.
        /// Other sign-in changes keep the original admission even if they select another key.
        replacement_admission_id: Option<String>,
    },
    /// Settings already resolved at a model transition in the stored ledger.
    ModelSettings {
        config: Box<RunConfig>,
        admission_id: Option<String>,
        ts_ms: u64,
    },
    /// A step finished with `usage`, served as `fallback` says.
    StepFinished {
        step_id: StepId,
        /// The stored assistant entry, from the entry facts in the step's append.
        reply_mid: Option<String>,
        written_at_ms: Option<u64>,
        usage: Usage,
        /// A side question's own credit facts, not those of the session it forks from.
        credit_details: broca_records::PaidCreditDetails,
        /// A reply cut at the runner's tool-argument limit still closes its step, but the
        /// stopped attempt owns its usage.
        usage_owned_by_attempt: bool,
        retries_used: u32,
        service_tier_used: Option<String>,
        speed_used: Option<String>,
        fallback: Box<StepFallback>,
    },
    /// A step the provider refused after billing it.
    StepRefused {
        step_id: StepId,
        ts_ms: Option<u64>,
        usage: Usage,
        served_model: Option<String>,
        usage_iterations: Option<Vec<UsageIteration>>,
    },
    /// Usage owned by the attempt record itself, not by a later reply's step end.
    StoppedAttempt {
        step_id: StepId,
        ts_ms: u64,
        usage: Usage,
        routed_model: Option<broca_protocol::ModelHandle>,
    },
    /// The run ended. `retries_used` is the run's total.
    RunFinished {
        reason: RunFinishReason,
        ts_ms: Option<u64>,
        retries_used: u32,
    },
    /// The run paused; it may resume under the same run id.
    RunPaused { ts_ms: Option<u64> },
    /// A keep-warm request re-sent step `step_id` of `run_id`.
    Warmed {
        run_id: RunId,
        admission_id: Option<String>,
        /// Absent on old records, which must keep their original, run-based attribution.
        source_payer: Option<Box<WarmPayer>>,
        step_id: StepId,
        usage: Usage,
        sent_at_ms: u64,
        envelope: Option<Box<AttemptEnvelope>>,
        credit_details: broca_records::PaidCreditDetails,
        trigger: Option<String>,
    },
}
