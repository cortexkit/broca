//! A session-bound route without a scope may recover only the fate of a paid summary.

use std::{future::Future, sync::Arc, time::Duration};

use broca_protocol::BindPrincipal;
use broca_subc::ScopeDescriber;
use cortexkit_role_llm_runner::{errors, ops};
use subc_protocol::scope::{ParentState, ScopeStatus};
use subc_protocol::{ErrorBody, Frame, Principal};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{
    BindCompletion, BindObservation, BrocaBindIdentity, EgressSender, LineageRegistry, RouteRole,
    Routes, ServeIoError,
};

const WINDOW: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Access {
    Owner,
    Stranger,
}

pub(super) fn describer_for_bind(
    routes: &Routes,
    bind: &BindObservation,
    identity: &BrocaBindIdentity,
    has_stamp: bool,
) -> Option<Arc<broca_subc::ModuleScopeDescriber>> {
    // This is an llm-runner rule. Compaction reads a chat under its own grant and
    // cannot send messages or warm the model cache.
    if routes.bind_payer.declares_billing()
        && !has_stamp
        && bind.management
        && bind.role == RouteRole::LlmRunner
        && !identity.harness.is_empty()
        && !identity.session.is_empty()
    {
        routes.scope_describer.clone()
    } else {
        None
    }
}

pub(super) async fn capture(
    registry: &LineageRegistry,
    completed: &mut BindCompletion,
    describer: Option<&broca_subc::ModuleScopeDescriber>,
) {
    if let Some(describer) = describer.filter(|_| completed.address_refusal.is_none()) {
        completed.bind.ended_link = Box::pin(observe(
            registry,
            &completed.identity,
            completed.bind.principal.as_ref(),
            describer,
            &completed.cancel,
        ))
        .await;
    }
}

async fn observe(
    registry: &LineageRegistry,
    key: &BrocaBindIdentity,
    caller: Option<&BindPrincipal>,
    describer: &dyn ScopeDescriber,
    cancel: &CancellationToken,
) -> Option<Access> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => None,
        access = async {
            let scope = registry.stored_linked_scope(key).await?;
            let BindPrincipal::Reserved { module_id } = &scope.owner else {
                return None;
            };
            let owner = Principal::Reserved { module_id: module_id.clone() };
            let answer = tokio::time::timeout(WINDOW, describer.describe(&owner, &scope.scope_ref))
                .await.ok()?.ok()?;
            let stamp = answer.stamp?;
            // An ended or absent *child* does not prove that its parent's link ended.
            (answer.status == ScopeStatus::Live
                && stamp.owner == owner
                && stamp.scope_ref == scope.scope_ref
                && stamp.scope_epoch >= scope.scope_epoch
                && answer.scope_epoch.is_none_or(|epoch| epoch == stamp.scope_epoch)
                && stamp.parent_state == Some(ParentState::Ended))
                .then_some(if caller == Some(&scope.owner) { Access::Owner } else { Access::Stranger })
        } => access,
    }
}

impl Access {
    fn refusal(self, method: &str) -> Option<ErrorBody> {
        if self == Self::Owner
            && matches!(
                method,
                ops::RUN_RESULT | ops::SESSION_SEND_STATUS | ops::SESSION_RELEASE
            )
        {
            return None;
        }
        // A caller who cannot use a receipt or a fork must not learn whether its ID exists.
        let (code, message) = match method {
            super::OP_SEND_STATUS | ops::SESSION_SEND_STATUS => {
                (errors::UNKNOWN_SEND, "unknown send")
            }
            ops::SESSION_FORK_ASK | ops::SESSION_FORK_END => (errors::UNKNOWN_FORK, "unknown fork"),
            _ => (
                errors::SCOPE_OWNER_MISMATCH,
                "the session's access policy does not admit this caller",
            ),
        };
        Some(ErrorBody::new(code, message))
    }
}

/// Refuse before dispatch: management shortcuts do not reach ordinary session authorization,
/// and a subscription can reserve stream state even before its request task starts.
pub(super) async fn refuse_request(
    writer: &EgressSender<Frame>,
    frame: &Frame,
    session: &BrocaBindIdentity,
    bind: &BindObservation,
) -> Result<bool, ServeIoError> {
    let Some(access) = bind.ended_link else {
        return Ok(false);
    };
    let method = super::request_operation(&frame.body);
    let Some(error) = access.refusal(&method) else {
        return Ok(false);
    };
    let header = &frame.header;
    super::count_management_operation(&method);
    super::log_served_request(
        &method,
        session,
        super::caller_module(bind),
        "reply",
        super::send_error_body(
            writer,
            header.ver,
            header.channel,
            header.epoch,
            header.corr,
            error,
        ),
    )
    .await?;
    Ok(true)
}

pub(super) fn read_deadline(bind: &BindObservation, method: &str) -> Option<Instant> {
    (bind.ended_link == Some(Access::Owner)
        && matches!(method, ops::RUN_RESULT | ops::SESSION_SEND_STATUS))
    .then(|| Instant::now() + WINDOW)
}

pub(super) async fn read<T>(deadline: Option<Instant>, future: impl Future<Output = T>) -> T {
    if let Some(deadline) = deadline {
        LineageRegistry::ended_link_read(deadline, future).await
    } else {
        future.await
    }
}
