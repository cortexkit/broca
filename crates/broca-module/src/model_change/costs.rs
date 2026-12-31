use broca_core::model_change::{
    effective_selection, model_change_costs, CostFact, ModelRequestFacts, NextStepFacts,
    RefusalCauses, TimingFacts, UnreadableAttachments,
};
use broca_session_store::{backend::SessionBackend, record::Record, session::Session};
use cortexkit_role_llm_runner::{
    causes::LlmRunnerCause,
    head_selection::{ModelChangeCosts, PlanModel},
    service_tier::ServiceTier,
};

use super::{running, selection, ModelCostTarget};
use crate::{reader_admission::ReadAccess, serve::ServeError, store_reads::ReadContext};

pub(crate) async fn read_costs<B: SessionBackend>(
    session: &Session<B>,
    ctx: &ReadContext<'_>,
    parts: &dyn broca_session_loop::parts::Parts,
    requested: &PlanModel,
    principal: Option<&broca_protocol::BindPrincipal>,
) -> Result<ModelChangeCosts, ServeError> {
    let access = ReadAccess {
        principal: principal.cloned(),
        op: "session.head".into(),
        ..ReadAccess::default()
    };
    crate::reader_admission::admit(session, parts, &access, ctx.deletion_generation).await?;
    let operations = &session.operations;
    let latest = operations.run.as_ref();
    let start = latest.and_then(|run| run.start.as_ref());
    let frozen = start.map(selection);
    let session_model = broca_session_loop::plan::selection(operations, parts)
        .map_err(ServeError::Transient)?
        .or_else(|| frozen.clone())
        .ok_or(ServeError::UnknownSession)?;
    let active = latest.filter(|run| run.finished.is_none());
    let following = active.and_then(|run| run.start.as_ref()?.model_follow.as_ref());
    let override_tier = following.and_then(|follow| ServiceTier::parse(follow.tier.as_deref()?));
    let mut target = requested.clone();
    let local = ctx
        .labels
        .0
        .as_ref()
        .map_or_else(ModelCostTarget::default, |executor| {
            executor.model_cost_target(&mut target, override_tier)
        });
    let evidence = if operations.last_send_run.is_some() {
        evidence(session).await
    } else {
        Evidence::default()
    };
    let current = active.and(frozen.as_ref()).unwrap_or(&session_model);
    let step = effective_selection(
        target.clone(),
        target.service_tier,
        override_tier,
        local.tier_override_supported,
    );
    let step_model_changed = changes_model(current, &step);
    let step_facts = NextStepFacts {
        common: timing(current, &step, &local, &evidence),
        turn_reasoning_lost: if step_model_changed {
            present(evidence.request.turn_reasoning)
        } else {
            CostFact::Absent
        },
    };
    let next_run = timing(current, &target, &local, &evidence);
    let address = session.address();
    model_change_costs(
        true,
        active
            .zip(frozen.as_ref())
            .map(|(run, effective)| running(run, effective, &address.0)),
        &session_model,
        if following.is_some() { step } else { target },
        step_facts,
        next_run,
    )
    .map_err(|error| ServeError::Transient(error.to_string()))
}

#[derive(Default)]
struct Evidence {
    sent: bool,
    tokens: Option<u64>,
    request: ModelRequestFacts,
}

fn changes_model(current: &PlanModel, target: &PlanModel) -> bool {
    current.provider != target.provider || current.model != target.model
}

fn present(value: Option<bool>) -> CostFact<()> {
    match value {
        Some(true) => CostFact::Known(()),
        Some(false) => CostFact::Absent,
        None => CostFact::Unknown,
    }
}

fn timing(
    current: &PlanModel,
    target: &PlanModel,
    local: &ModelCostTarget,
    evidence: &Evidence,
) -> TimingFacts<LlmRunnerCause> {
    let changed = changes_model(current, target);
    let tier_changed =
        current.service_tier.unwrap_or_default() != target.service_tier.unwrap_or_default();
    let effort_changed = current.variant != target.variant;
    let occupancy = |count: Option<u64>, maximum: Option<u64>| match count {
        Some(0) => Some(0),
        count => count
            .zip(maximum)
            .map(|(count, maximum)| count.saturating_sub(maximum)),
    };
    TimingFacts {
        reasoning_lost: if changed {
            present(evidence.request.signed_reasoning)
        } else {
            CostFact::Absent
        },
        cache_lost: if !evidence.sent {
            CostFact::Absent
        } else if changed || tier_changed {
            CostFact::Known(())
        } else if effort_changed {
            present(local.effort_keeps_cache.map(|keeps| !keeps))
        } else {
            CostFact::Absent
        },
        last_sent_input_tokens: evidence.tokens,
        target_context_limit: if !evidence.sent {
            CostFact::Absent
        } else {
            local
                .context_limit
                .map_or(CostFact::Unknown, CostFact::Known)
        },
        unreadable_attachments: if !evidence.sent {
            CostFact::Absent
        } else {
            CostFact::Known(UnreadableAttachments {
                pictures: occupancy(evidence.request.pictures, local.pictures),
                documents: occupancy(evidence.request.documents, local.documents),
            })
        },
        effort_substitution: match &local.effort_replaced {
            Some(substitution) => CostFact::Known(broca_core::model_change::EffortSubstitution {
                from: substitution.from.clone(),
                to: substitution.to.clone(),
            }),
            None if local.context_limit.is_none() && target.variant.is_some() => CostFact::Unknown,
            None => CostFact::Absent,
        },
        unavailable: match &local.unavailable {
            Some(Some(cause)) => CostFact::Known(RefusalCauses {
                first: cause.clone(),
                rest: Vec::new(),
            }),
            Some(None) => CostFact::Absent,
            None => CostFact::Unknown,
        },
    }
}

async fn evidence<B: SessionBackend>(session: &Session<B>) -> Evidence {
    let mut evidence = Evidence {
        sent: true,
        ..Evidence::default()
    };
    let mut wanted = None;
    let Ok(tail) = session
        .ledger_tail_until(|record| match record {
            Record::Attempt(attempt) if attempt.sent_at_ms.is_some() && wanted.is_none() => {
                wanted = Some((attempt.run_id.clone(), attempt.step_id));
                false
            }
            Record::StepStart(start) => wanted
                .as_ref()
                .is_some_and(|(run, step)| *run == start.run_id && *step == start.step_id),
            _ => false,
        })
        .await
    else {
        return evidence;
    };
    let mut measured = None;
    let mut mid = None;
    let mut sent = None;
    let mut invalidated = false;
    let mut has_request_facts = false;
    let mut tool_loop = false;
    for (_, record) in tail {
        match record {
            Record::StepEnd(end) if sent.is_none() => measured = Some(end),
            Record::ViewApplied(_) | Record::RestoreBoundary(_) if sent.is_none() => {
                invalidated = true;
            }
            Record::Attempt(attempt) if attempt.sent_at_ms.is_some() && sent.is_none() => {
                let end = measured
                    .take()
                    .filter(|end| end.run_id == attempt.run_id && end.step_id == attempt.step_id);
                tool_loop = end.as_ref().is_some_and(|end| end.call_count > 0);
                evidence.tokens = end.and_then(|end| end.usage?.fill_tokens());
                if let Some(facts) = attempt.telemetry.as_ref().and_then(|telemetry| {
                    let mut telemetry = telemetry.parse();
                    let facts = telemetry.as_object_mut()?.remove("request_facts")?;
                    serde_json::from_value(facts).ok()
                }) {
                    evidence.request = facts;
                    has_request_facts = true;
                }
                sent = Some((attempt.run_id.clone(), attempt.step_id));
            }
            Record::StepStart(start)
                if sent
                    .as_ref()
                    .is_some_and(|(run, step)| *run == start.run_id && *step == start.step_id) =>
            {
                mid = start.mid.clone()
            }
            _ => {}
        }
    }
    if invalidated || !has_request_facts {
        evidence.request = ModelRequestFacts::default();
        return evidence;
    }
    let Some(mid) = mid else { return evidence };
    let Ok(entries) = session.entries_by_mid(&[mid]).await else {
        evidence.request = ModelRequestFacts::default();
        return evidence;
    };
    let Some(entry) = entries.first() else {
        return evidence;
    };
    // The start's reserved reply marks the boundary after the prompt. Attachments are references
    // in the following rows, not objects to load; cap the suffix read and omit an unmeasured count.
    let Ok(rows) = session.entries(entry.ordinal, 64).await else {
        evidence.request = ModelRequestFacts::default();
        return evidence;
    };
    if rows.len() == 64 || rows.iter().any(|row| row.pruned) {
        evidence.request = ModelRequestFacts::default();
        return evidence;
    }
    let loop_open = tool_loop
        && session.operations.run.as_ref().is_some_and(|run| {
            run.finished.is_none() && sent.as_ref().is_some_and(|(id, _)| id == &run.run_id)
        });
    if !loop_open && evidence.request.turn_reasoning.is_some() {
        evidence.request.turn_reasoning = Some(false);
    }
    for row in rows {
        evidence.request.observe(
            &row.message,
            true,
            loop_open && row.ordinal == entry.ordinal,
        );
        if let Some(results) = &row.next {
            evidence.request.observe(results, false, false);
        }
    }
    evidence
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_core::model_change::{
        preview_model_change, PreviewEffect, RunningSelection, SelectionContext, TurnOrigin,
    };

    #[test]
    fn model_cost_evidence_reports_measured_losses_and_not_unknown_counts() {
        let current = PlanModel::new("stub", "old");
        let target = PlanModel::new("stub", "new");
        let local = ModelCostTarget {
            context_limit: Some(100),
            pictures: Some(1),
            documents: Some(0),
            unavailable: Some(None),
            ..ModelCostTarget::default()
        };
        let mut measured = Evidence {
            sent: true,
            tokens: Some(120),
            request: ModelRequestFacts {
                signed_reasoning: Some(true),
                turn_reasoning: Some(true),
                pictures: Some(2),
                documents: None,
            },
        };
        let context = SelectionContext::new(
            true,
            Some(RunningSelection {
                lineage_id: "chat",
                run_id: "r1",
                committed_selection_revision: 0,
                origin: TurnOrigin::FollowsSession,
                effective: &current,
            }),
        );
        let assess = |evidence: &Evidence| {
            preview_model_change(
                &context,
                NextStepFacts {
                    common: timing(&current, &target, &local, evidence),
                    turn_reasoning_lost: present(evidence.request.turn_reasoning),
                },
                timing(&current, &target, &local, evidence),
            )
        };
        let preview = assess(&measured);
        assert!(preview.ask);
        let step = preview.next_step.unwrap();
        assert!(step.incomplete);
        assert_eq!(
            step.effects,
            [
                PreviewEffect::ReasoningLost,
                PreviewEffect::TurnReasoningLost,
                PreviewEffect::CacheLost {
                    tokens_at_most: 120
                },
                PreviewEffect::TooLong {
                    tokens: 120,
                    limit_tokens: 100
                },
                PreviewEffect::AttachmentsUnreadable(UnreadableAttachments {
                    pictures: Some(1),
                    documents: None
                }),
            ]
        );
        measured.tokens = None;
        measured.request = ModelRequestFacts::default();
        let preview = assess(&measured);
        assert!(preview.ask, "unmeasured effects must not look free");
        assert!(preview.next_step.unwrap().effects.is_empty());
    }
}
