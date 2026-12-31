//! Read-only eligibility for one reminder at a run's natural end.

use std::collections::BTreeSet;

use broca_core::capability::ToolManifest;
use broca_protocol::caller::RunFinishReason;
use broca_records::record::PlanManifest;
use broca_session_store::fold::operations::Run;
use cortexkit_role_llm_runner::answer_check::AnswerCheck;

use crate::answer_evidence::{self, Evidence, ReadError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cause {
    /// The model finished on its own, without open calls or a runner-imposed stop.
    ModelEnded,
    Other(RunFinishReason),
    NotModelEnd,
}

/// Facts from the loop's end boundary, including the limits that would apply to another step.
#[derive(Debug, Clone, Copy)]
pub struct EndFacts {
    pub cause: Cause,
    pub structured_output: bool,
    pub fork_ask: bool,
    pub can_take_step: bool,
    pub owns_requests: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    Remind { text: String },
    End(Reason),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    NoRule,
    ToolUnavailable,
    AlreadyReminded,
    NotNaturalEnd,
    StructuredOutput,
    ForkAsk,
    OpenCalls,
    UnknownOutcome,
    Paused,
    NoStepLeft,
    DoesNotOwnRequests,
    NoPerson,
    Unproven(answer_evidence::Reason),
    UnknownVisibility,
    Answered,
}

/// Decides only after the loop has delivered everything that may still join this run. Pass the
/// applied manifest, the tool manifest offered for the next request and its legacy removals,
/// not the run's initial tools or a manifest still waiting to apply. The caller must recheck the
/// boundary before writing a reminder if the session changed during the read.
pub async fn decide(
    session: &impl Evidence,
    run: &Run,
    plan: Option<&PlanManifest>,
    offered: &ToolManifest,
    legacy_removals: &BTreeSet<String>,
    end: EndFacts,
) -> Result<Decision, ReadError> {
    let Some((plan, rule)) = rule_of(plan) else {
        return Ok(Decision::End(Reason::NoRule));
    };
    decide_rule(session, run, plan, rule, offered, legacy_removals, end).await
}

pub(crate) fn rule_of(plan: Option<&PlanManifest>) -> Option<(&PlanManifest, AnswerCheck)> {
    plan.and_then(|plan| {
        let value: serde_json::Value = serde_json::from_str(plan.plan.as_json_text()).ok()?;
        serde_json::from_value::<AnswerCheck>(value.get("answer_check")?.clone())
            .ok()
            .map(|rule| (plan, rule))
    })
}

pub(crate) async fn decide_rule(
    session: &impl Evidence,
    run: &Run,
    plan: &PlanManifest,
    rule: AnswerCheck,
    offered: &ToolManifest,
    legacy_removals: &BTreeSet<String>,
    end: EndFacts,
) -> Result<Decision, ReadError> {
    if offered.get(&rule.tool).is_none()
        || crate::run::plan_notes::removed_tools(session.operations(), legacy_removals, offered)
            .contains_key(rule.tool.as_str())
    {
        return Ok(Decision::End(Reason::ToolUnavailable));
    }
    if let Some(reason) = ineligible(run, end) {
        return Ok(Decision::End(reason));
    }
    let senders = broca_core::admission::plan_senders(&plan.plan);
    match answer_evidence::checked(session, &run.run_id, &rule.tool, &senders).await? {
        answer_evidence::Checked::NoPerson => Ok(Decision::End(Reason::NoPerson)),
        answer_evidence::Checked::Unproven(reason) => Ok(Decision::End(Reason::Unproven(reason))),
        answer_evidence::Checked::Unknown => Ok(Decision::End(Reason::UnknownVisibility)),
        answer_evidence::Checked::Answered => Ok(Decision::End(Reason::Answered)),
        answer_evidence::Checked::Unanswered => Ok(Decision::Remind { text: rule.text }),
    }
}

fn ineligible(run: &Run, end: EndFacts) -> Option<Reason> {
    if run.answer_check_step.is_some() {
        Some(Reason::AlreadyReminded)
    } else if end.cause != Cause::ModelEnded
        || run.hard_stopped.is_some()
        || run.cancel.is_some()
        || run.finished.is_some()
    {
        Some(Reason::NotNaturalEnd)
    } else if end.structured_output {
        Some(Reason::StructuredOutput)
    } else if end.fork_ask {
        Some(Reason::ForkAsk)
    } else if run.open_batch.is_some() {
        Some(Reason::OpenCalls)
    } else if !run.unknown.is_empty() {
        Some(Reason::UnknownOutcome)
    } else if run.paused.is_some() || run.account_limit_pause.is_some() {
        Some(Reason::Paused)
    } else if !end.can_take_step {
        Some(Reason::NoStepLeft)
    } else if !end.owns_requests || run.seeded {
        Some(Reason::DoesNotOwnRequests)
    } else {
        None
    }
}
