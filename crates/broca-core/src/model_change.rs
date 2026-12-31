//! Decisions about a model choice, made from caller-supplied run and selection facts.

mod outcome;
mod preview;
mod response;
mod selection;

pub use outcome::{
    decide_outcome, settle_choice, AdmissionOperation, AfterCommit, AfterDrop, AttemptAction,
    AttemptInterruption, AttemptOutcome, AttemptStage, CandidateAdmission, ChoiceAction,
    ChoiceSettlement, RunningAdmission, RunningContinuation,
};
pub use preview::{
    preview_model_change, CostAssessment, CostFact, EffortSubstitution, ModelChangePreview,
    NextStepFacts, PreviewEffect, RefusalCauses, TimingFacts, UnreadableAttachments,
};
pub use response::{model_change_costs, ModelChangeCostsError};
pub use selection::{
    accept_refresh, effective_selection, AcceptanceDecision, AcceptanceRefusal, AcceptedChoice,
    AcceptedSelection, ModelTiming, RefreshInput, RefreshSelection, RunningSelection,
    SelectionBasis, SelectionContext, SendProvenance, TurnOrigin,
};
mod request_facts;
pub use request_facts::ModelRequestFacts;
