//! Bind observations derived from the route that the daemon authenticated.

/// Preserve the scope identity, including the agent and run identifiers of an agent-run scope
/// and its opener. The scoped bind establishes that the daemon allowed
/// this opener to use the scope, either as its owner or as another module allowed to open
/// routes under it. `owner_authorized` describes the scope owner's authority, not the opener's;
/// that flag alone grants no permission, nor do agent delegation attributes.
pub(super) fn to_bind_scope(
    stamp: &subc_protocol::scope::ScopeStamp,
    principal: Option<&subc_protocol::Principal>,
) -> broca_protocol::BindScope {
    let flow_id = stamp.attributes.flow_id.clone();
    let run_id = stamp.attributes.run_id.clone();
    let agent_id = run_id
        .as_ref()
        .or(flow_id.as_ref())
        .and(stamp.attributes.agent_id.as_ref())
        .cloned();
    let sender = flow_id
        .as_ref()
        .or(run_id.as_ref())
        .and(principal)
        .map(to_bind_principal);
    broca_protocol::BindScope {
        scope: broca_protocol::SessionScope {
            owner: to_bind_principal(&stamp.owner),
            agent_id_frozen: false,
            scope_ref: stamp.scope_ref.clone(),
            scope_epoch: stamp.scope_epoch,
            flow_id,
            sender,
            agent_id,
            run_id,
        },
        kind: match stamp.kind {
            subc_protocol::scope::ScopeKind::Head => broca_protocol::ScopeKind::Head,
            subc_protocol::scope::ScopeKind::Worker => broca_protocol::ScopeKind::Worker,
            subc_protocol::scope::ScopeKind::Ephemeral => broca_protocol::ScopeKind::Ephemeral,
            _ => broca_protocol::ScopeKind::Other,
        },
        parent: stamp.parent.as_ref().map(|parent| {
            Box::new(broca_protocol::ScopeParent {
                owner: to_bind_principal(&parent.owner),
                scope_ref: parent.scope_ref.clone(),
                scope_epoch: parent.scope_epoch,
            })
        }),
        parent_state: stamp.parent_state.map(|state| match state {
            subc_protocol::scope::ParentState::Linked => broca_protocol::ParentState::Linked,
            subc_protocol::scope::ParentState::Pending => broca_protocol::ParentState::Pending,
            subc_protocol::scope::ParentState::Ended => broca_protocol::ParentState::Ended,
        }),
        owner_authorized: stamp.owner_authorized,
    }
}

/// A plain head stamp can name a Fonso chat; run, flow and worker stamps name other things.
pub(super) fn attested_opening_name(
    stamp: &subc_protocol::scope::ScopeStamp,
) -> Option<broca_session_store::OpeningAgentId> {
    if stamp.kind != subc_protocol::scope::ScopeKind::Head
        || stamp.attributes.run_id.is_some()
        || stamp.attributes.flow_id.is_some()
    {
        return None;
    }
    broca_session_store::OpeningAgentId::new(stamp.attributes.agent_id.as_deref()?).ok()
}

/// What a bind says about scopes, given whether the daemon advertises `scopes/v1`. A stamp is
/// kept whatever the advertisement says: only a daemon that admits scoped routes can stamp one.
pub(super) fn bind_send_scope(
    stamp: Option<&subc_protocol::scope::ScopeStamp>,
    daemon_scopes: bool,
    principal: Option<&subc_protocol::Principal>,
) -> broca_protocol::SendScope {
    match stamp {
        Some(stamp) => broca_protocol::SendScope::Stamped(to_bind_scope(stamp, principal)),
        None if daemon_scopes => broca_protocol::SendScope::Unstamped,
        None => broca_protocol::SendScope::DaemonWithoutScopes,
    }
}

/// Carry the daemon's principal into broca's own type. The match is exhaustive on purpose: a
/// principal kind added to subc fails to compile here until someone decides how to record it.
pub(super) fn to_bind_principal(
    principal: &subc_protocol::Principal,
) -> broca_protocol::BindPrincipal {
    match principal {
        subc_protocol::Principal::Reserved { module_id } => {
            broca_protocol::BindPrincipal::Reserved {
                module_id: module_id.clone(),
            }
        }
        subc_protocol::Principal::Direct => broca_protocol::BindPrincipal::Direct,
        subc_protocol::Principal::Unverified => broca_protocol::BindPrincipal::Unverified,
    }
}
