use cortexkit_role_llm_runner::head_selection::PlanModel;

use super::selection::{AcceptanceDecision, AcceptedChoice, ModelTiming, SelectionContext};

/// The caller's observed stage of the candidate model's first request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttemptStage {
    Unasked,
    /// Also used when the routing reply was lost. This says nothing about a provider send.
    AwaitingRoutingAnswer,
    /// Any routing answer other than yes, including an answer to wait.
    RoutingNotGranted,
    GrantedUnstarted,
    StartedUnsent,
    /// The request may have been sent, and its outcome can still be learned.
    ProviderOutcomePending,
    /// A definite refusal that proves there was neither provider work nor a charge.
    ProviderRefused(CandidateAdmission),
    /// The request may have been sent and an answer began (even a tool call alone), work was
    /// done, a charge was incurred, or the outcome can no longer be learned (e.g. a timeout).
    ProviderIrreversible,
}

/// Whether routing has started the candidate's granted admission at the time of a refusal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CandidateAdmission {
    Unstarted,
    Started,
}

pub enum AttemptInterruption<'a> {
    None,
    Stop,
    Refresh {
        decision: &'a AcceptanceDecision,
        /// The exact effective selection for which the candidate's admission is being tried.
        attempted_effective: &'a PlanModel,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunningAdmission {
    Used,
    GrantedUnused,
    Waiting,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionOperation {
    None,
    AccountRelease,
    RunFinished,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunningContinuation {
    RetainAdmission,
    /// Continue waiting; there is no authorization to run yet.
    KeepWaiting,
    /// Ask under a fresh admission before running the old model again.
    AskFreshAdmission,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AfterDrop {
    /// End the run without scheduling another admission.
    Stop,
    SettleNewerChoice {
        /// Use this continuation only if settlement does not evaluate the newer choice.
        if_not_evaluated: RunningContinuation,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AfterCommit {
    Continue,
    /// Schedule nothing new. The commit itself does not end the run or the new admission.
    Stop,
    /// Settle against the committed model; keep it running if settlement does not evaluate.
    SettleNewerChoice,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttemptAction {
    /// Open a fresh candidate admission, without authorizing preparation or a provider request.
    AskForCandidate,
    /// No new admission or provider request. The same routing question can be repeated under
    /// the same admission ID.
    AwaitRoutingAnswer,
    /// Proceed on the admission already granted; do not ask for a second one.
    ProceedWithCandidate,
    /// Leave both admissions and the request alone. Decide again with the same interruption
    /// once the outcome is final.
    AwaitProviderOutcome,
    ReturnToRunning(RunningContinuation),
    DropCandidate(AfterDrop),
    CommitCandidate(AfterCommit),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AttemptOutcome {
    pub action: AttemptAction,
    pub candidate_operation: AdmissionOperation,
    pub running_operation: AdmissionOperation,
    /// The previous model's admission after both operations. A candidate `RunFinished`
    /// closes it without a separate operation.
    pub running_admission: RunningAdmission,
    /// Report the failure once, defer the choice to `NextRun` with its original acceptance
    /// time, and do not try it again in this run. An overtaken attempt is never failed.
    pub failed: bool,
}

#[derive(Clone, Copy)]
enum Overtaking {
    None,
    Stop,
    NewerChoice,
}

/// Decide how to continue a candidate attempt without performing any admission or provider work.
/// A fresh choice overtakes even for the same model. A carry reuses the attempt only if its
/// effective selection still matches, regardless of whether the refresh named a model.
pub fn decide_outcome(
    stage: AttemptStage,
    interruption: AttemptInterruption<'_>,
    running_admission: RunningAdmission,
) -> AttemptOutcome {
    use AdmissionOperation::{AccountRelease, RunFinished};
    use AttemptStage::*;

    let overtaking = match interruption {
        AttemptInterruption::None => Overtaking::None,
        AttemptInterruption::Stop => Overtaking::Stop,
        AttemptInterruption::Refresh {
            decision,
            attempted_effective,
        } => match decision {
            AcceptanceDecision::Fresh(_) => Overtaking::NewerChoice,
            AcceptanceDecision::Carried(selection)
                if &selection.effective != attempted_effective =>
            {
                Overtaking::NewerChoice
            }
            AcceptanceDecision::Carried(_) | AcceptanceDecision::None => Overtaking::None,
        },
    };

    let unchanged = |action| AttemptOutcome {
        action,
        candidate_operation: AdmissionOperation::None,
        running_operation: AdmissionOperation::None,
        running_admission,
        failed: false,
    };

    let candidate_operation = match (stage, overtaking) {
        (ProviderOutcomePending, _) => return unchanged(AttemptAction::AwaitProviderOutcome),
        (ProviderIrreversible, _) => {
            let after_commit = match overtaking {
                Overtaking::None => AfterCommit::Continue,
                Overtaking::Stop => AfterCommit::Stop,
                Overtaking::NewerChoice => AfterCommit::SettleNewerChoice,
            };
            return AttemptOutcome {
                running_operation: match running_admission {
                    RunningAdmission::Used => RunFinished,
                    RunningAdmission::GrantedUnused | RunningAdmission::Waiting => AccountRelease,
                    RunningAdmission::Closed => AdmissionOperation::None,
                },
                running_admission: RunningAdmission::Closed,
                ..unchanged(AttemptAction::CommitCandidate(after_commit))
            };
        }
        (Unasked, Overtaking::None) => return unchanged(AttemptAction::AskForCandidate),
        (AwaitingRoutingAnswer, Overtaking::None) => {
            return unchanged(AttemptAction::AwaitRoutingAnswer);
        }
        (GrantedUnstarted | StartedUnsent, Overtaking::None) => {
            return unchanged(AttemptAction::ProceedWithCandidate);
        }
        (Unasked, _) => AdmissionOperation::None,
        (
            AwaitingRoutingAnswer
            | RoutingNotGranted
            | GrantedUnstarted
            | ProviderRefused(CandidateAdmission::Unstarted),
            _,
        ) => AccountRelease,
        (StartedUnsent | ProviderRefused(CandidateAdmission::Started), _) => RunFinished,
    };

    // Finishing the candidate's started admission also ends earlier admissions for the run.
    let running_admission = if candidate_operation == RunFinished {
        RunningAdmission::Closed
    } else {
        running_admission
    };
    let continuation = match running_admission {
        RunningAdmission::Used | RunningAdmission::GrantedUnused => {
            RunningContinuation::RetainAdmission
        }
        RunningAdmission::Waiting => RunningContinuation::KeepWaiting,
        RunningAdmission::Closed => RunningContinuation::AskFreshAdmission,
    };
    let (action, failed) = match overtaking {
        Overtaking::None => (AttemptAction::ReturnToRunning(continuation), true),
        Overtaking::Stop => (AttemptAction::DropCandidate(AfterDrop::Stop), false),
        Overtaking::NewerChoice => (
            AttemptAction::DropCandidate(AfterDrop::SettleNewerChoice {
                if_not_evaluated: continuation,
            }),
            false,
        ),
    };
    AttemptOutcome {
        action,
        candidate_operation,
        running_operation: AdmissionOperation::None,
        running_admission,
        failed,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChoiceAction {
    NotInThisTurn,
    /// Keep the choice and settle it again before the first request of a later step.
    Hold,
    /// Ask for the choice next. After a drop, do not ask for the old model first.
    Evaluate,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ChoiceSettlement {
    pub choice: AcceptedChoice,
    pub action: ChoiceAction,
}

/// Recheck a choice before asking for it, with the selection in force after any drop or commit.
/// Pass the effective form of the choice in that context, and all selections replaced by
/// commits in the step being retried (an empty slice for a later step). Unless the result is
/// `Evaluate`, follow the attempt's continuation or keep the current model if there was no attempt.
pub fn settle_choice(
    context: &SelectionContext<'_>,
    mut choice: AcceptedChoice,
    effective: &PlanModel,
    replaced_during_step: &[PlanModel],
) -> ChoiceSettlement {
    choice.timing = context.carry_timing(&choice);
    let action =
        if choice.timing == ModelTiming::NextRun || !context.differs_from_running(effective) {
            ChoiceAction::NotInThisTurn
        } else if replaced_during_step
            .iter()
            .any(|old| old.provider == effective.provider && old.model == effective.model)
        {
            // A different effort or tier cannot make it safe to repeat the step on the old model.
            ChoiceAction::Hold
        } else {
            ChoiceAction::Evaluate
        };
    ChoiceSettlement { choice, action }
}
