use broca_protocol::request::SubmissionRequest;
use broca_protocol::{Delivery, DeliveryOrder, PauseReason};
use broca_records::record::PlanManifest;
use broca_session_loop::freeze::{keeps_run, person_pause};
use broca_session_loop::writer::Writer as _;
use broca_session_store::backend::SessionBackend;
use broca_session_store::fold::operations::{Resolution, Run};
use broca_session_store::record::CancelPoint;
use cortexkit_role_llm_runner::errors;

use super::StoreActor;
use crate::actor::{SendKey, SendOutcome, StringSender};
use crate::executor::StoreRunMode;

/// The longest wait for an account's limit that a move sits out. The runner contract sets it
/// (llm-runner `harness_move.paused`).
const LONGEST_WAIT_MS: u64 = 15 * 60 * 1000;

#[cfg(test)]
thread_local! {
    pub(super) static SEND_ID_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static TEMPLATE_PROJECTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) fn harness_frozen(&self) -> bool {
        self.session.operations().harness_freeze.is_some()
    }

    /// Whether the session is frozen and its unfinished run needs a person, so that nothing but a
    /// cancel moves it before the freeze is lifted.
    pub(super) fn freeze_keeps_run(&self) -> bool {
        keeps_run(self.session.operations())
    }

    /// The pause the coordinator is told about, so that it can give the move up: `run` can't go on
    /// without a person, or waits for an account's limit that is far away. A run that waits for
    /// anything else goes on by itself, and the coordinator only has to ask again.
    pub(super) fn pause_to_report(&self, run: &Run) -> Option<PauseReason> {
        person_pause(run).or_else(|| {
            let limit = run.account_limit_pause.as_ref();
            let resumes_at = limit?.get("resume_not_before_ms")?.as_u64()?;
            let far = resumes_at.saturating_sub((self.now_ms)()) > LONGEST_WAIT_MS;
            run.paused
                .filter(|reason| *reason == PauseReason::AccountLimit && far)
        })
    }

    /// On a frozen session, check the send's authority, but not its receipt or the timing of
    /// any scope change. Use the incoming scope: a plan grant does not make a caller's send a
    /// Broca-generated late result.
    pub(super) async fn admit_frozen_send(
        &self,
        request: &SubmissionRequest,
        delivery: Delivery,
        order: Option<&DeliveryOrder>,
        key: &SendKey,
        proposed: Option<&PlanManifest>,
    ) -> Result<(), SendOutcome> {
        let planned_tools = proposed.is_some_and(|manifest| !manifest.tools.is_empty());
        let imported = self.session.operations().owner.awaiting_import_admission();
        if imported {
            // An import first requires its original owner, before consulting any sender grant.
            self.authorize_send_scope(request, false).await?;
        }
        if request.urgent_yield || proposed.is_some() {
            self.check_notice_yield(request, delivery, order, proposed)?;
        }
        let plan_sender = match order {
            Some(order) => self.ordered_sender(request, order, key)?.is_some(),
            None => {
                match self.string_sender(request.principal.as_ref(), &request.scope, delivery)? {
                    StringSender::Owner => false,
                    StringSender::AsOrder(order) => {
                        self.ordered_sender(request, &order, key)?.is_some()
                    }
                    StringSender::Interrupt(_) => true,
                }
            }
        };
        if plan_sender {
            // A granted sender continues under the frozen scope, but still may not carry
            // tools on a model-only route.
            super::scopes::check_agent_run_tools(request, planned_tools)?;
        } else {
            self.authorize_send_scope(request, planned_tools).await?;
        }
        if let Some(order) =
            order.filter(|_| super::ordered::internal_late_notice(&request.scope, key))
        {
            // Intake tries a passive list if the starting list is refused. Frozen notices
            // must wait for an existing turn rather than starting one even with a grant.
            if order.starts_runs() {
                return Err(SendOutcome::DeliveryRefused {
                    code: errors::INVALID_PARAMS,
                    field: "delivery",
                    message: "a late-result notice cannot start a run while the session is frozen"
                        .into(),
                });
            }
            return Ok(());
        }
        Err(SendOutcome::HarnessFrozen)
    }
}

/// A durable stop-now, or any stop of a paused run, has no step boundary left to wait for.
pub(super) fn recovery_stops_now(run: &Run) -> bool {
    run.cancel == Some(CancelPoint::Now)
        || (run.cancel.is_some()
            && (run.paused.is_some() || super::held::has_saved_held_result(run)))
}

/// Recovery of a run that the freeze keeps may finish a durable cancel or natural end, or seal a
/// running crash orphan. A raw pause takes precedence over resolution: a recorded resume without a
/// step still parks.
pub(super) fn recovery_mode(run: &Run) -> Option<StoreRunMode> {
    if recovery_stops_now(run) {
        return Some(StoreRunMode::Resume);
    }
    if run.paused.is_some() {
        return None;
    }
    match run.resolution() {
        Resolution::Resume | Resolution::Interrupted(_) => {
            Some(StoreRunMode::Seal(broca_core::seal::SealCause::CrashOrphan))
        }
        Resolution::Idle(_) => Some(StoreRunMode::Resume),
        Resolution::Paused(_) | Resolution::ProviderHeld(_) => None,
    }
}
