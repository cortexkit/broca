use broca_core::{scope_admission, SessionOwnershipV1};
use broca_protocol::{BindPrincipal, SendScope};
use broca_session_store::OpeningAgentId;

use super::{media_preflight_error, SendRequest, ServeError, ServeHandler};
use crate::actor::{SendKey, SendPlan};
use crate::registry::OpenError;
use crate::store_open::{triple, StoreRuntime};
use crate::store_status::outgoing::SenderList;
use crate::{LineageKey, LineageRegistry};

/// A checked `SendId` request, optionally with its first pass's absent-head decision.
pub(crate) struct AbsentSendGuard {
    pub(crate) preliminary: Option<bool>,
}

#[cfg(all(test, feature = "test-clock"))]
tokio::task_local! {
    pub(crate) static AFTER_ABSENT_STATUS_HIT: (std::sync::Arc<tokio::sync::Barrier>, std::sync::Arc<tokio::sync::Barrier>);
}

impl LineageRegistry {
    pub(super) async fn read_caller_send_status(
        &self,
        session: &LineageKey,
        send_id: &str,
        principal: Option<&broca_protocol::BindPrincipal>,
        opening_agent_id: Option<&broca_session_store::OpeningAgentId>,
    ) -> Result<broca_wire::SendReplyWire, ServeError> {
        let reply = self
            .read_send_status_once(session, send_id, principal, opening_agent_id, true, false)
            .await?;
        if let Some(reply) = reply {
            return Ok(reply);
        }
        if !matches!(
            principal,
            Some(
                broca_protocol::BindPrincipal::Reserved { .. }
                    | broca_protocol::BindPrincipal::Direct
            )
        ) {
            return Err(ServeError::UnknownSend);
        }
        let Some(store) = self
            .store_runtime()
            .filter(|store| store.has_outgoing_receipts())
        else {
            return Err(ServeError::UnknownSend);
        };
        // Check the absent address, not any history in the evidence. Absence due to a move or
        // deletion does not disclose an old receipt.
        if !self.absent_status_allows_evidence(&store, session)?
            || !matches_absent_status(&store, session, send_id, principal, opening_agent_id)
        {
            return Err(ServeError::UnknownSend);
        }
        #[cfg(all(test, feature = "test-clock"))]
        if let Ok((hit, proceed)) = AFTER_ABSENT_STATUS_HIT.try_with(Clone::clone) {
            hit.wait().await;
            proceed.wait().await;
        }
        // The hit is provisional: a creator might have written a receipt or changed who
        // may read here. Check admission against the same history as the second lookup's answer.
        if let Some(reply) = self
            .read_send_status_once(session, send_id, principal, opening_agent_id, true, true)
            .await?
        {
            return Ok(reply);
        }
        if !self.absent_status_allows_evidence(&store, session)? {
            return Err(ServeError::UnknownSend);
        }
        Err(ServeError::ReplacedChatOutcomeUnknown)
    }

    fn absent_status_allows_evidence(
        &self,
        store: &crate::store_open::StoreRuntime,
        session: &LineageKey,
    ) -> Result<bool, ServeError> {
        // Fate reads may answer from a frozen live view. A missing view does not get to
        // substitute private replacement evidence while that address is in a move.
        match store.check_move(session, true) {
            Ok(()) => Ok(self.retention_refusal_without_head(session).is_none()),
            Err(
                OpenError::SessionMoving { .. }
                | OpenError::SessionMoved { .. }
                | OpenError::SessionArchived { .. }
                | OpenError::SessionLeft,
            ) => Ok(false),
            Err(error) => Err(self.read_error_after_retention(session, error.into())),
        }
    }
}

fn matches_absent_status(
    store: &StoreRuntime,
    session: &LineageKey,
    send_id: &str,
    principal: Option<&BindPrincipal>,
    opening_agent_id: Option<&OpeningAgentId>,
) -> bool {
    let Some(sender @ (BindPrincipal::Reserved { .. } | BindPrincipal::Direct)) = principal else {
        return false;
    };
    store.outgoing_receipts().is_some_and(|snapshot| {
        snapshot
            .select_names(&triple(session), None, opening_agent_id)
            .matches_send(
                &SendKey::SendId(send_id.into()),
                Some(sender),
                SenderList::Accepted(&[]),
            )
            == Ok(true)
    })
}

pub(crate) fn displaced_first_send(
    store: &StoreRuntime,
    session: &LineageKey,
    key: &SendKey,
    principal: Option<&BindPrincipal>,
    plan: Option<&SendPlan>,
    opening_agent_id: Option<&OpeningAgentId>,
) -> bool {
    // Local release and forgetting do not erase evidence that this exact send could have run
    // in the displaced store. That evidence expires with the exchange's own checkpoint.
    key.send_id().is_some()
        && (store.outgoing_receipts().is_some_and(|snapshot| {
            // Before the first run, only the fetched plan can declare which sender this
            // caller succeeds and whose receipt could answer the retry.
            snapshot
                .select_names(&triple(session), None, opening_agent_id)
                .matches_send(key, principal, SenderList::FirstSend(plan))
                .unwrap_or(true)
        }) || store.unknown_outgoing_address(session))
}

/// Refuse only the originating request. If a chat appeared during authorization, let its actor
/// enforce access and check live receipts instead.
pub(super) async fn disclose(
    registry: &LineageRegistry,
    req: &SendRequest,
) -> Result<(), ServeError> {
    let authorization = authorize_absent_send_scope(registry, req).await;
    if registry.session_written(&req.session)? {
        return Ok(());
    }
    authorization?;
    Err(ServeError::ReplacedChatOutcomeUnknown)
}

async fn authorize_absent_send_scope(
    registry: &LineageRegistry,
    req: &SendRequest,
) -> Result<(), ServeError> {
    let mut ownership = SessionOwnershipV1::default();
    let principal = req.request.principal.as_ref();
    let scope = &req.request.scope;
    if *scope != SendScope::Internal {
        ownership = registry
            .with_scope_reservation(&req.session, ownership)
            .await
            .map_err(ServeError::Transient)?;
        scope_admission::check_scope_reservation(&ownership, principal, scope)
            .map_err(ServeError::ScopeRefused)?;
    }
    for check in FirstSendTools::CHECKS {
        if check.applies(req) {
            check.authorize(req, &ownership)?;
        }
    }
    broca_core::decide_scope(&ownership, principal, scope)
        .map(|_| ())
        .map_err(ServeError::ScopeRefused)
}

/// Opening an actor writes the session log's first frame. Check tool restrictions before that
/// write for a chat with no run; an existing chat checks its frozen ownership in its actor.
pub(super) async fn check_first_send_tools(
    registry: &LineageRegistry,
    req: &SendRequest,
) -> Result<(), ServeError> {
    for check in FirstSendTools::CHECKS {
        if check.applies(req) {
            if let Some(checks) = registry.optional_bind_checks(&req.session).await {
                if checks.owner.episodes == 0 {
                    check.authorize(req, &checks.owner)?;
                }
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum FirstSendTools {
    ModelOnly,
    PlanRequired,
}

impl FirstSendTools {
    const CHECKS: [Self; 2] = [Self::ModelOnly, Self::PlanRequired];

    fn applies(self, req: &SendRequest) -> bool {
        match self {
            Self::ModelOnly => {
                scope_admission::AGENT_RUN_SCOPES_WRITER_ENABLED
                    && matches!(&req.request.scope, SendScope::Stamped(bind) if bind.scope.run_id.is_some())
            }
            Self::PlanRequired => req.plan.is_none() && has_tools(req),
        }
    }

    fn authorize(
        self,
        req: &SendRequest,
        ownership: &SessionOwnershipV1,
    ) -> Result<(), ServeError> {
        let scope = &req.request.scope;
        if let Self::ModelOnly = self {
            if let Some(field) = scope_admission::model_only_scope_tool_field(
                scope,
                has_tools(req),
                req.plan
                    .as_ref()
                    .and_then(|plan| plan.manifest.as_ref())
                    .is_some_and(|manifest| !manifest.tools.is_empty()),
            ) {
                return Err(ServeError::InvalidParams {
                    field: field.to_owned(),
                    message: format!("agent-run sends cannot carry {field}"),
                });
            }
        }
        let decision = broca_core::decide_scope(ownership, req.request.principal.as_ref(), scope)
            .map_err(ServeError::ScopeRefused)?;
        if matches!(self, Self::PlanRequired) && decision.scope().is_some() {
            return Err(ServeError::PlanRefused(
                broca_fetch_plan::Refusal::ScopedToolsRequirePlan,
            ));
        }
        Ok(())
    }
}

fn has_tools(req: &SendRequest) -> bool {
    req.request
        .tools
        .as_ref()
        .is_some_and(|tools| !tools.is_empty())
}

pub(super) async fn stage(
    registry: &LineageRegistry,
    req: &mut SendRequest,
) -> Result<(), ServeError> {
    crate::send_list::check_before_creating(registry, &req.session, &req.list_wait).await?;
    let mut request = (*req.request).clone();
    crate::person_media::stage(registry.upload_store().as_ref(), &req.session, &mut request)
        .map_err(media_preflight_error)?;
    let profile = registry
        .media_profile(&request)
        .await
        .map_err(media_preflight_error)?;
    let model = format!(
        "{}/{}",
        request.model.provider_module_id, request.model.model_id
    );
    crate::person_media::check(profile.as_deref(), &model, &request.input)
        .map_err(media_preflight_error)?;
    if let Some(held) = &mut request.staged_uploads {
        std::sync::Arc::make_mut(held).profile = profile
            .as_ref()
            .map(|profile| serde_json::to_value(profile).expect("media profile JSON"));
    }
    req.request.staged_uploads = request.staged_uploads;
    Ok(())
}
