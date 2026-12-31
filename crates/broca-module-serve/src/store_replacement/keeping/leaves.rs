//! Reclaim the marks that close a chat only after older histories can no longer return locally.

use super::*;
use crate::store_replacement::checks::move_pending;
use broca_core::{lease_key_for, session_addr, session_leases, LeaseStore, SessionLeaseStore};
use broca_protocol::BindIdentity;
use broca_records::{
    move_fence::{self, left},
    session_storage::StorageClass,
};
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    codec::hex,
    head::{self, Head},
};

const UNREADABLE: super::super::CheckError =
    super::super::CheckError::Refused(cortexkit_restore::answer::codes::HERE_UNREADABLE);

pub(super) fn sweep(
    root: &Path,
    deployment: &DeploymentKey,
    now_ms: u64,
    stop: &CancellationToken,
) -> CheckResult<()> {
    if !send_pointer::permits_leave_sweep(root, now_ms)? {
        return Ok(());
    }
    let kept = kept_return::parent(root)?;
    if paths::real_dir(&kept)? {
        for entry in fs::read_dir(kept)? {
            if entry?.file_name() != FINDER {
                return Ok(());
            }
        }
    }
    let folder = root.join("session-store-moves/fences");
    if !paths::real_dir(&folder)? {
        return Ok(());
    }
    let mount = Mount::for_cleanup(root, true)?;
    mount.check(&folder)?;
    let leases = session_leases(root);
    let leaves = left::left_names(root)?
        .into_iter()
        .map(|name| (Mark::Left, name));
    let moves = move_fence::moved_names(root)?
        .into_iter()
        .map(|name| (Mark::Moved, name));
    for (mark, (address, history)) in leaves.chain(moves) {
        if stop.is_cancelled() {
            break;
        }
        if let Err(error) = sweep_one(
            root,
            deployment,
            &leases,
            SessionAddr(address.clone()),
            history.as_deref(),
            mark,
        ) {
            tracing::warn!(target: "retention", session = %address, ?error, "an unused terminal move mark could not be swept");
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Mark {
    Left,
    Moved,
}

fn sweep_one(
    root: &Path,
    deployment: &DeploymentKey,
    leases: &SessionLeaseStore,
    addr: SessionAddr,
    history: Option<&str>,
    kind: Mark,
) -> CheckResult<()> {
    let Some(bind) = swept_bind(root, deployment, &addr, history, kind)? else {
        return Ok(());
    };
    if session_addr(&bind) != addr.0 {
        return Ok(());
    }
    let Ok(_lease) = leases.acquire(&lease_key_for(&bind)) else {
        return Ok(());
    };
    // Both the head and the cut may have changed before we took the session's lease.
    if swept_bind(root, deployment, &addr, history, kind)?.as_ref() != Some(&bind)
        || move_pending(root, &addr, &bind)?
    {
        return Ok(());
    }
    match kind {
        Mark::Left => left::remove_history(root, &addr.0, history)?,
        Mark::Moved => move_fence::remove_moved(root, &addr.0, history)?,
    }
    Ok(())
}

fn swept_bind(
    root: &Path,
    deployment: &DeploymentKey,
    addr: &SessionAddr,
    history: Option<&str>,
    kind: Mark,
) -> CheckResult<Option<BindIdentity>> {
    let head = read_head(root, deployment, addr)?;
    Ok(match kind {
        Mark::Left => {
            let mark = left::read_history(root, &addr.0, history);
            if keep_mark(head.as_ref(), &mark, history) {
                None
            } else {
                bind(&head, &mark)
            }
        }
        Mark::Moved => head
            .filter(|head| head.history_identity.map(|id| hex(&id.0)).as_deref() != history)
            .filter(|_| {
                move_fence::read_moved(root, &addr.0, history).is_ok_and(|mark| mark.is_some())
            })
            .map(|head| head_bind(&head)),
    })
}

fn head_bind(head: &Head) -> BindIdentity {
    let triple = &head.triple;
    BindIdentity::new(&triple.project_root, &triple.harness, &triple.session)
}

fn keep_mark(
    head: Option<&Head>,
    mark: &std::io::Result<Option<left::Left>>,
    history: Option<&str>,
) -> bool {
    match (head, mark) {
        (_, Ok(None)) => true,
        (_, Err(_)) if history.is_none() => true,
        (Some(head), _) if head.history_identity.map(|id| hex(&id.0)).as_deref() != history => {
            false
        }
        (None, Ok(Some(_))) => false,
        (Some(head), Ok(Some(mark))) => hex(&head.incarnation.0) == mark.incarnation,
        _ => true,
    }
}

fn bind(head: &Option<Head>, mark: &std::io::Result<Option<left::Left>>) -> Option<BindIdentity> {
    let from_head = head.as_ref().map(head_bind);
    let from_mark = mark
        .as_ref()
        .ok()
        .and_then(|mark| mark.as_ref())
        .map(|mark| {
            let triple = &mark.triple;
            BindIdentity::new(&triple.project_root, &triple.harness, &triple.session)
        });
    if from_head.is_some() && from_mark.is_some() && from_head != from_mark {
        return None;
    }
    from_head.or(from_mark)
}

fn read_head(
    root: &Path,
    deployment: &DeploymentKey,
    addr: &SessionAddr,
) -> CheckResult<Option<Head>> {
    let mut found = None;
    for class in StorageClass::ALL {
        let backend = LocalBackend::for_state_root(class.store_root(root), root);
        let current = backend.read_stored_head(addr).map_err(|_| UNREADABLE)?;
        if let Some((bytes, _)) = current {
            if found.is_some() {
                return Err(UNREADABLE);
            }
            found = Some(head::open(&bytes, deployment).map_err(|_| UNREADABLE)?.0);
        }
    }
    Ok(found)
}
