//! Scope admission on a session kept in the session store, by the shared rules in
//! `broca_core::scope_admission`: a send under an agent-run scope, a send that reopens the
//! session's scope at a later epoch, and a cancel from a module other than the session's owner.
//!
//! - An agent-run send (a route stamped with a `run_id`) runs model-only: one declaring tools, of
//!   its own or through its plan, is refused naming the field.
//!   Everything else about it (its carrier, its frozen run and agent identifiers) is decided by
//!   the shared `decide_scope`.
//! - A reopening send is admitted only when it starts its own run at once, since only that
//!   run's start can record the new epoch (`reopen_cannot_start_now`).
//! - A cancel from another module (`LineageCmd::CancelFrom`) is checked again against the
//!   session's owner summary and the senders its latest plan grants before it stops the run
//!   (`cancel_from`).

use broca_protocol::{BindPrincipal, Delivery, RunId, SendScope, SessionScope, SubmissionRequest};
use broca_session_loop::writer::Writer;
use broca_session_store::backend::SessionBackend;

use super::StoreActor;
use crate::actor::{CancelOutcome, ScopeFreezeBusyReason, SendOutcome};

/// A route stamped with a run ID is model-only. Flow routes meet their tool checks separately.
pub(super) fn check_agent_run_tools(
    request: &SubmissionRequest,
    planned_tools: bool,
) -> Result<(), SendOutcome> {
    if matches!(&request.scope, SendScope::Stamped(bind) if bind.scope.run_id.is_some()) {
        let tools = request
            .tools
            .as_ref()
            .is_some_and(|tools| !tools.is_empty());
        if let Some(field) = broca_core::scope_admission::model_only_scope_tool_field(
            &request.scope,
            tools,
            planned_tools,
        ) {
            return Err(SendOutcome::Error(format!(
                "agent-run sends cannot carry {field}"
            )));
        }
    }
    Ok(())
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Validate the presented authority without trying to schedule a scope adoption or reopen.
    pub(super) async fn authorize_send_scope(
        &self,
        request: &SubmissionRequest,
        planned_tools: bool,
    ) -> Result<(broca_core::SessionOwnershipV1, broca_core::ScopeDecision), SendOutcome> {
        check_agent_run_tools(request, planned_tools)?;
        self.authorize_scope(request.principal.as_ref(), &request.scope)
            .await
    }

    /// [`Self::authorize_send_scope`] for a caller that sends nothing.
    pub(super) async fn authorize_scope(
        &self,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
    ) -> Result<(broca_core::SessionOwnershipV1, broca_core::ScopeDecision), SendOutcome> {
        let mut ownership = self.ownership().map_err(SendOutcome::Transient)?;
        if *scope != SendScope::Internal {
            ownership.reservation = self
                .scope_reservation()
                .await
                .map_err(SendOutcome::Transient)?;
        }
        let decision = broca_core::decide_scope(&ownership, principal, scope)
            .map_err(SendOutcome::ScopeRefused)?;
        Ok((ownership, decision))
    }

    /// Why a send that reopens the session's scope at a later epoch can't be admitted now, or
    /// `None` when neither an unfinished run nor another queued send would hold it up. Only
    /// the reopening send's run start can record the new epoch:
    ///
    /// - A steer would join a run (running, or paused) whose tool routes belong to the epoch that
    ///   ended, and a retry of that run's own send would drive it under that epoch. Both are
    ///   refused `scope_owner_mismatch` naming the frozen scope, `frozen`.
    /// - Any other send would wait in the queue while the session still goes by the old epoch. It
    ///   is refused `scope_freeze_busy`, which the caller retries once the
    ///   session is idle. So is an interrupt, though one otherwise always goes through.
    ///
    /// `other_queued_run_starts` excludes the reopening send's own submission on a retry.
    pub(super) fn reopen_cannot_start_now(
        &self,
        run_id: &RunId,
        delivery: Delivery,
        frozen: &SessionScope,
        request: &SubmissionRequest,
        other_queued_run_starts: bool,
    ) -> Option<SendOutcome> {
        let refused = || {
            SendOutcome::ScopeRefused(broca_core::scope_admission::reopen_refused(
                frozen,
                request.principal.as_ref(),
                &request.scope,
            ))
        };
        let busy_with = |run: &RunId| SendOutcome::ScopeFreezeBusy {
            reason: ScopeFreezeBusyReason::RunActive,
            run_id: Some(run.clone()),
        };
        let unfinished = match &self.run {
            // A run whose end is already in the session has ended, and the actor learns it a
            // moment later: the session is about to be idle, so the send is told to retry.
            Some(active) if active.run_id != *run_id && self.ended(&active.run_id) => {
                return Some(busy_with(&active.run_id));
            }
            Some(active) => Some(active.run_id.clone()),
            None => self.paused().map(|(paused, _)| paused),
        };
        if let Some(unfinished) = unfinished {
            if delivery == Delivery::Steer || unfinished == *run_id {
                return Some(refused());
            }
            return Some(busy_with(&unfinished));
        }
        other_queued_run_starts.then_some(SendOutcome::ScopeFreezeBusy {
            reason: ScopeFreezeBusyReason::QueueNonempty,
            run_id: None,
        })
    }

    /// `scope`, under which a send was admitted, when the session doesn't record it yet: the send
    /// adopted it or reopened it at a later epoch, and the run that the send starts records it.
    /// Every queue keeps it in the send's receipt until then.
    pub(super) fn scope_to_record(
        &self,
        scope: Option<SessionScope>,
    ) -> Result<Option<SessionScope>, String> {
        let recorded = self.ownership()?.scope;
        Ok(scope.filter(|scope| recorded.as_ref() != Some(scope)))
    }

    /// The refusal of the send `run_id` that adopts `scope` for the session while another run,
    /// `paused`, is paused: `None` when it adopts nothing. A send can wait behind a pause or end
    /// it, but until its own run starts the session goes by its old owner, and another send could
    /// be admitted under that or under a third scope. It is told to come again once the session is
    /// idle, before anything is stopped, asked or written. One that already waits in the queue
    /// keeps its place.
    pub(super) fn adoption_waits_for_pause(
        &self,
        run_id: &RunId,
        paused: &RunId,
        scope: Option<&SessionScope>,
    ) -> Option<SendOutcome> {
        if paused == run_id || self.is_queued(&format!("sub-{}", run_id.0)) {
            return None;
        }
        match self.scope_to_record(scope.cloned()) {
            Ok(None) => None,
            Ok(Some(_)) => Some(SendOutcome::ScopeFreezeBusy {
                reason: ScopeFreezeBusyReason::RunActive,
                run_id: Some(paused.clone()),
            }),
            Err(error) => Some(SendOutcome::Transient(error)),
        }
    }

    /// Whether the session holds the end of the run `run_id`, its latest.
    pub(super) fn ended(&self, run_id: &RunId) -> bool {
        self.session
            .operations()
            .run
            .as_ref()
            .is_some_and(|run| run.run_id == run_id.0 && run.finished.is_some())
    }

    /// A cancel of `run_id` from `principal`, over a route that says `scope`, which the serve
    /// layer let through because the session's plan grants that module `interrupt`. The grant is
    /// checked again here against the session as it stands now, since a plan refresh accepted
    /// since the serve layer read it may have withdrawn it. The session's owner, over a route
    /// that carries owner authority, cancels as itself. A flow- or run-stamped route never
    /// carries it: such a route's opener sends for an automation, and cancels only with a grant
    /// of its own (`decide_owner_access`). A granted module cancels only at once, never at a
    /// step boundary. Anyone else is refused with the owner check's refusal, writing nothing.
    pub(super) async fn cancel_from(
        &mut self,
        run_id: &RunId,
        at: broca_records::record::RunCancelAt,
        reason: Option<String>,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
    ) -> CancelOutcome {
        let by_grant = match self.admits_cancel(at, principal, scope) {
            Ok(by_grant) => by_grant,
            Err(refused) => return refused,
        };
        let outcome = self.cancel_with_reason(run_id, at, reason).await;
        if let (true, CancelOutcome::Ack, Some(sender)) = (by_grant, &outcome, principal) {
            tracing::info!(
                session = ?self.key,
                run_id = %run_id.0,
                sender = %sender.as_owner_string(),
                "named sender stopped run"
            );
        }
        outcome
    }

    /// Whether `principal`, over a route that says `scope`, may stop the session's run at `at`, and
    /// then whether only by a grant of the plan, or else the refusal.
    pub(super) fn admits_cancel(
        &self,
        at: broca_records::record::RunCancelAt,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
    ) -> Result<bool, CancelOutcome> {
        let ownership =
            broca_session_loop::owner::ownership_with_plan(self.session.operations(), &self.parts)
                .map_err(|error| {
                    CancelOutcome::Error(format!(
                        "the session's stored owner can't be read: {error}"
                    ))
                })?;
        let Err(refusal) =
            broca_core::scope_admission::decide_owner_access(&ownership, principal, scope)
        else {
            return Ok(false);
        };
        let granted = at == broca_records::record::RunCancelAt::Now
            && matches!(principal, Some(BindPrincipal::Reserved { module_id })
                if crate::sender_admission::interrupt_granted(&ownership, module_id));
        if granted {
            Ok(true)
        } else {
            Err(CancelOutcome::ScopeRefused(refusal))
        }
    }
}
