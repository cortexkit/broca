use std::path::Path;

use broca_fetch_plan::FolderStamp;
use broca_protocol::{BindIdentity, BindPrincipal, BindScope, ErrorClass, ScopeKind, SendScope};
use broca_session_store::{backend::SessionAddr, session::Session};
use broca_store::session_folder::FolderIdentity;

use super::{folder_observation::Refusal, ordinary_head, render_head, serve_head};
use crate::{serve::ServeError, store_open::StoreRuntime, LineageRegistry};

pub(crate) fn owner_route<'a>(
    principal: Option<&BindPrincipal>,
    scope: &'a SendScope,
) -> Option<&'a BindScope> {
    let SendScope::Stamped(bind) = scope else {
        return None;
    };
    (bind.owner_authorized && principal == Some(&bind.scope.owner)).then_some(bind)
}

pub(crate) async fn serve(
    registry: &LineageRegistry,
    store: &StoreRuntime,
    key: &BindIdentity,
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
    workdir: Option<&Path>,
) -> Result<broca_wire::HeadResponse, ServeError> {
    let Some(bind) = owner_route(principal, scope) else {
        return serve_head(registry, store, key, principal, scope).await;
    };
    let kernel = store.folder_kernel().ok_or_else(retry)?;
    // Take the claim before reading the stored identity. A reader must not use a
    // snapshot from before a move or deletion to write a row for the replacement chat.
    let claim = kernel.claim_bind(key).map_err(refusal)?;
    let epoch = bind.scope.scope_epoch;
    let identity = match identity(store, key, bind).await? {
        Binding::Owned(identity) => *identity,
        Binding::AnotherOwner => return serve_head(registry, store, key, principal, scope).await,
        Binding::NotYetOwned => {
            // A first reservation can still be writing its owner. An entirely
            // unknown chat has nowhere to remember the epoch, and its first
            // run must obtain live evidence itself.
            if claim.older_start_pending(epoch).map_err(refusal)?
                || registry.slot_state(key).is_some()
            {
                return Err(retry());
            }
            let built = ordinary_head(registry, store, key).await?;
            let head = render_head(registry, store, key, principal, scope, built).await;
            if claim.older_start_pending(epoch).map_err(refusal)?
                || registry.slot_state(key).is_some()
            {
                return Err(retry());
            }
            return Ok(head);
        }
    };
    let lifetime = kernel.identify(claim, identity.clone());
    let ticket = kernel.begin(identity, &lifetime).await.map_err(refusal)?;
    if matches!(
        bind.parent_state,
        Some(broca_protocol::ParentState::Pending | broca_protocol::ParentState::Ended)
    ) {
        return Err(retry());
    }
    kernel
        .hear_owner(
            ticket,
            FolderStamp {
                epoch,
                head: bind.kind == ScopeKind::Head,
                workdir: workdir.map(Path::to_path_buf),
            },
        )
        .await
        .map_err(refusal)?;
    // An unsettled start can yield a retry immediately. In particular, do not
    // ask its actor for a head while it is still applying the start.
    if lifetime
        .shared
        .older_start_pending(epoch)
        .map_err(refusal)?
    {
        return Err(retry());
    }
    let built = ordinary_head(registry, store, key).await?;
    let head = render_head(registry, store, key, principal, scope, built).await;
    if lifetime
        .shared
        .older_start_pending(epoch)
        .map_err(refusal)?
    {
        return Err(retry());
    }
    Ok(head)
}

enum Binding {
    NotYetOwned,
    AnotherOwner,
    Owned(Box<FolderIdentity>),
}

async fn identity(
    store: &StoreRuntime,
    key: &BindIdentity,
    bind: &BindScope,
) -> Result<Binding, ServeError> {
    let Some(class) = store.class_of(key).map_err(|_| retry())? else {
        return Ok(Binding::NotYetOwned);
    };
    let addr = SessionAddr(broca_core::session_addr(key));
    let position = Session::stored_position(&store.backend(class), &addr, store.deployment())
        .await
        .map_err(|_| retry())?
        .ok_or_else(retry)?;
    let view = store
        .view_at(key, class, position, "folder_owner")
        .await
        .map_err(|_| retry())?;
    let head = view.head();
    if !matches!(
        head.residence,
        broca_session_store::head::Residence::Local(())
    ) {
        return Err(retry());
    }
    let ownership =
        broca_session_loop::owner::ownership(&view.operations.owner).map_err(|_| retry())?;
    let Some(frozen) = ownership.scope else {
        return Ok(Binding::NotYetOwned);
    };
    let mut supplied = bind.scope.clone();
    supplied.scope_epoch = frozen.scope_epoch;
    supplied.agent_id_frozen = frozen.agent_id_frozen;
    if frozen.flow_id.is_some() && !frozen.agent_id_frozen {
        supplied.agent_id = frozen.agent_id.clone();
    }
    if matches!((&frozen.owner, &supplied.owner),
        (BindPrincipal::Reserved { module_id: a }, BindPrincipal::Reserved { module_id: b })
            if broca_protocol::same_module(a, b))
    {
        supplied.owner = frozen.owner.clone();
    }
    if supplied != frozen {
        return Ok(Binding::AnotherOwner);
    }
    if bind.scope.scope_epoch < frozen.scope_epoch {
        return Err(retry());
    }
    Ok(Binding::Owned(Box::new(FolderIdentity {
        bind: key.clone(),
        class,
        session_id: head.session_id.0,
        incarnation: head.incarnation.0,
        scope: broca_protocol::SessionScope {
            scope_epoch: bind.scope.scope_epoch,
            ..frozen
        },
    })))
}

fn refusal(_: Refusal) -> ServeError {
    retry()
}

fn retry() -> ServeError {
    ServeError::Open(
        "The session's folder handover could not be confirmed. Read its head again.".into(),
        Some(ErrorClass::Transient),
    )
}
