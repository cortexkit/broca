//! Reading one `scope.describe` answer for a scope a run holds: under the owner or its
//! renamed twin, as current state, and whether a route open may follow it to a later epoch.

use super::*;
use broca_fetch_plan::{is_malformed_workdir, FolderObservation, FolderStamp};
use subc_protocol::scope::ScopeKind;

/// `scope.describe` for `scope_ref` under `owner`, or under the owner's other id when `owner`
/// is a renamed module ([`broca_protocol::RENAMED_MODULES`]) and the scope isn't live under the
/// id the session froze. A renamed owner re-syncs its scopes under its new id, so the scope's
/// twin (same `ref` and `scope_epoch`) is live there while the old id's record is not live, or
/// ended by the handover, or no longer a configured module at all; a route open finds the twin
/// the same way (`SubcConnection::route_open_wire_target`). A live twin's answer is used. A
/// twin that isn't live either replaces a "not live" answer only when it says more (ended), or
/// when the frozen owner isn't configured any more; otherwise the frozen owner's answer stands.
pub(super) async fn describe_either_owner(
    describer: &dyn ScopeDescriber,
    owner: &Principal,
    scope_ref: &str,
) -> Result<DescribedScope, String> {
    let answer = describer.describe(owner, scope_ref).await?;
    if answer.status == ScopeStatus::Live {
        return Ok(answer);
    }
    let Some(twin) = owner_twin(owner) else {
        return Ok(answer);
    };
    match describer.describe(&twin, scope_ref).await {
        Ok(twin_answer) if twin_answer.status == ScopeStatus::Live => Ok(twin_answer),
        Ok(twin_answer)
            if answer.status == ScopeStatus::NotLive
                && (twin_answer.status != ScopeStatus::NotLive || !answer.owner_configured) =>
        {
            Ok(twin_answer)
        }
        _ => Ok(answer),
    }
}

/// A scope may still be live under the module's other name after a rename. If that
/// lookup fails or is waiting for owner sync, an end under the frozen owner only
/// rules out using folder observations saved at earlier epochs.
async fn describe_folder_either_owner(
    describer: &dyn ScopeDescriber,
    scope: &SessionScope,
    owner: &Principal,
    deadline: Option<tokio::time::Instant>,
) -> FolderObservation {
    let Ok(Ok(frozen)) = describe_folder_before(describer, scope, owner, deadline).await else {
        return FolderObservation::Unavailable { ended_epoch: None };
    };
    let twin = match owner {
        Principal::Reserved { module_id } if frozen.status != ScopeStatus::Live => {
            broca_protocol::other_module_name(module_id)
        }
        _ => None,
    };
    let Some(twin) = twin else {
        return folder_observation(scope, owner, frozen, None);
    };
    let twin = Principal::Reserved {
        module_id: twin.to_owned(),
    };
    let ended_epoch = if frozen.status == ScopeStatus::Ended {
        frozen.scope_epoch
    } else {
        None
    };
    let twin = match describe_folder_before(describer, scope, &twin, deadline).await {
        Ok(Ok(twin)) => twin,
        Err(_) if frozen.status == ScopeStatus::Ended => {
            return FolderObservation::Ended { epoch: ended_epoch };
        }
        _ => return FolderObservation::Unavailable { ended_epoch },
    };
    use ScopeStatus::{Ended, Live, NotLive};
    let answer = match (&frozen.status, &twin.status) {
        (_, Live) => return folder_observation(scope, owner, twin, ended_epoch),
        (_, NotLive) if twin.owner_configured && !twin.owner_synced => {
            return FolderObservation::Unavailable { ended_epoch };
        }
        (Ended, Ended) => {
            return FolderObservation::Ended {
                epoch: ended_epoch.zip(twin.scope_epoch).map(|(a, b)| a.max(b)),
            };
        }
        (Ended, NotLive) if twin.owner_configured => {
            // The synced twin has no epoch to report and may have outlasted the frozen record.
            return FolderObservation::Ended { epoch: None };
        }
        (NotLive, Ended) => twin,
        (NotLive, NotLive) if !frozen.owner_configured => twin,
        _ => frozen,
    };
    folder_observation(scope, owner, answer, None)
}

async fn describe_folder_before(
    describer: &dyn ScopeDescriber,
    scope: &SessionScope,
    owner: &Principal,
    deadline: Option<tokio::time::Instant>,
) -> Result<Result<DescribedScope, String>, tokio::time::error::Elapsed> {
    let describe = describer.describe(owner, &scope.scope_ref);
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, describe).await,
        None => Ok(describe.await),
    }
}

/// The folder `scope`'s owner names for its session now, whichever epoch the scope is at.
pub(crate) async fn scope_folder(
    describer: &dyn ScopeDescriber,
    scope: &SessionScope,
) -> broca_fetch_plan::ScopeFolder {
    use broca_fetch_plan::ScopeFolder;
    let Ok(owner) = owner_principal(scope) else {
        return ScopeFolder::None;
    };
    let Ok(answer) = describe_either_owner(describer, &owner, &scope.scope_ref).await else {
        return ScopeFolder::Unknown;
    };
    match answer.status {
        ScopeStatus::Live => answer
            .stamp
            .and_then(|stamp| stamp.workdir)
            .map_or(ScopeFolder::None, |folder| ScopeFolder::At(folder.into())),
        ScopeStatus::NotLive if !answer.owner_synced && answer.owner_configured => {
            ScopeFolder::Unknown
        }
        _ => ScopeFolder::None,
    }
}

/// Observe the folder of the session's own scope without opening a route.
pub(crate) async fn observe_folder(
    describer: Option<&dyn ScopeDescriber>,
    scope: &SessionScope,
    deadline: Option<tokio::time::Instant>,
) -> FolderObservation {
    let Ok(owner) = owner_principal(scope) else {
        return FolderObservation::Unverifiable;
    };
    let Some(describer) = describer else {
        return FolderObservation::Unavailable { ended_epoch: None };
    };
    describe_folder_either_owner(describer, scope, &owner, deadline).await
}

fn folder_observation(
    scope: &SessionScope,
    owner: &Principal,
    answer: DescribedScope,
    ended_epoch: Option<u64>,
) -> FolderObservation {
    match answer.status {
        ScopeStatus::Ended => FolderObservation::Ended {
            epoch: answer.scope_epoch,
        },
        ScopeStatus::NotLive if answer.owner_configured && !answer.owner_synced => {
            FolderObservation::Unavailable { ended_epoch: None }
        }
        ScopeStatus::NotLive => FolderObservation::Ended { epoch: None },
        ScopeStatus::Live => {
            let Some(stamp) = answer.stamp else {
                return FolderObservation::Unverifiable;
            };
            let same_owner = stamp.owner == *owner
                || matches!((owner, &stamp.owner),
                    (Principal::Reserved { module_id }, Principal::Reserved { module_id: stamped })
                        if broca_protocol::other_module_name(module_id) == Some(stamped.as_str()));
            // Parent state only applies if the stamp belongs to this session.
            if !same_owner
                || stamp.scope_ref != scope.scope_ref
                || stamp.scope_epoch < scope.scope_epoch
                || ended_epoch.is_some_and(|epoch| stamp.scope_epoch < epoch)
                || answer
                    .scope_epoch
                    .is_some_and(|epoch| epoch != stamp.scope_epoch)
                || !follows_frozen_identity(scope, &stamp)
            {
                return FolderObservation::Unverifiable;
            }
            if stamp.parent_state == Some(ParentState::Ended) {
                return FolderObservation::Ended {
                    epoch: Some(stamp.scope_epoch),
                };
            }
            let workdir = stamp.workdir.map(PathBuf::from);
            if workdir.as_deref().is_some_and(is_malformed_workdir) {
                return FolderObservation::Unverifiable;
            }
            let folder = FolderStamp {
                epoch: stamp.scope_epoch,
                head: stamp.kind == ScopeKind::Head,
                workdir,
            };
            if stamp.parent_state == Some(ParentState::Pending) {
                FolderObservation::ParentPending(folder)
            } else {
                FolderObservation::Live(folder)
            }
        }
    }
}

/// Read one `scope.describe` answer for a scope a route was opened under at `opened_epoch`.
pub(super) fn read_describe(opened_epoch: u64, answer: &DescribedScope) -> ScopeReading {
    match answer.status {
        ScopeStatus::Ended => ScopeReading::Gone {
            reason: SCOPE_ENDED,
            diagnostic: "scope ended",
        },
        ScopeStatus::NotLive if answer.owner_synced => ScopeReading::Gone {
            reason: SCOPE_NOT_LIVE_REASON,
            diagnostic: "scope is not live after owner sync",
        },
        ScopeStatus::NotLive if !answer.owner_configured => ScopeReading::Gone {
            reason: SCOPE_NOT_LIVE_REASON,
            diagnostic: "the scope's owner is not a configured module, so it will never sync",
        },
        ScopeStatus::NotLive => ScopeReading::NotSynced,
        ScopeStatus::Live => {
            let Some(stamp) = &answer.stamp else {
                return ScopeReading::Unverifiable(
                    "a live scope was described with no stamp".into(),
                );
            };
            let epoch_moved = stamp.scope_epoch != opened_epoch
                || answer
                    .scope_epoch
                    .is_some_and(|epoch| epoch != opened_epoch);
            if epoch_moved {
                ScopeReading::Gone {
                    reason: SCOPE_ENDED,
                    diagnostic: EPOCH_MOVED,
                }
            } else if stamp.parent_state == Some(ParentState::Ended) {
                ScopeReading::Gone {
                    reason: SCOPE_PARENT_ENDED,
                    diagnostic: "scope parent ended",
                }
            } else {
                ScopeReading::Live(Box::new(stamp.clone()))
            }
        }
    }
}

/// The diagnostic for a scope described live at another epoch than the one the run holds.
pub(super) const EPOCH_MOVED: &str = "scope epoch moved";

/// The live stamp, when `answer` describes the run's scope live at a LATER epoch than the run
/// holds and a route opened for the run may follow it there: the same owner (or its renamed
/// twin, which [`describe_either_owner`] may have answered for) and the same ref, the daemon's
/// epoch and the stamp's agreeing, the parent link not ended, and an agent-run or flow scope's
/// frozen identity unchanged ([`follows_frozen_identity`]). The daemon never stamps an ended
/// epoch again, so a later live epoch of the same owner and ref is the owner re-syncing the
/// scope, for example after the session moved to another computer. A lower or equal epoch,
/// an ended or not-live scope, and a parent-ended stamp are never followed.
pub(super) fn followable_later_epoch(
    scope: &SessionScope,
    owner: &Principal,
    answer: &DescribedScope,
) -> Option<ScopeStamp> {
    if answer.status != ScopeStatus::Live {
        return None;
    }
    let stamp = answer.stamp.as_ref()?;
    let later = stamp.scope_epoch > scope.scope_epoch
        && answer
            .scope_epoch
            .is_none_or(|epoch| epoch == stamp.scope_epoch);
    (same_scope_owner(owner, &stamp.owner)
        && stamp.scope_ref == scope.scope_ref
        && later
        && stamp.parent_state != Some(ParentState::Ended)
        && follows_frozen_identity(scope, stamp))
    .then(|| stamp.clone())
}

pub(super) fn owner_twin(owner: &Principal) -> Option<Principal> {
    let Principal::Reserved { module_id } = owner else {
        return None;
    };
    broca_protocol::other_module_name(module_id).map(|twin| Principal::Reserved {
        module_id: twin.to_owned(),
    })
}

pub(super) fn same_scope_owner(owner: &Principal, stamped: &Principal) -> bool {
    owner == stamped
        || matches!((owner, stamped),
            (Principal::Reserved { module_id: a }, Principal::Reserved { module_id: b })
                if broca_protocol::same_module(a, b))
}

/// The stamp that `answer` gives for `scope` as it is now: at the epoch that the session recorded, or
/// at a later one that its routes follow ([`followable_later_epoch`]). The recorded epoch only
/// changes with the owner's next send, so until then the two can differ.
pub fn current_stamp(
    scope: &SessionScope,
    owner: &Principal,
    answer: &DescribedScope,
) -> Option<ScopeStamp> {
    let at_recorded_epoch = answer.stamp.as_ref().filter(|stamp| {
        stamp.scope_epoch == scope.scope_epoch
            && stamp.scope_ref == scope.scope_ref
            && stamp.owner == *owner
    });
    at_recorded_epoch
        .cloned()
        .or_else(|| followable_later_epoch(scope, owner, answer))
}

/// Whether a later epoch's stamp keeps the identity an agent-run or flow scope froze: the same
/// run, flow and agent. With no stamp held at the run's epoch to compare agents with
/// [`same_agent`], this is the only agent check a followed epoch gets. A plain (head, worker)
/// scope needs none here: its ref is bound to one session, so the same ref at a later epoch is
/// that same session's scope re-synced by its owner. A flow scope frozen before flows froze
/// their agent (`agent_id_frozen` false) recorded no agent, so admission does not compare one
/// and neither does this.
pub(super) fn follows_frozen_identity(frozen: &SessionScope, live: &ScopeStamp) -> bool {
    matches_frozen_identity(frozen, live, |expected, actual| expected == actual)
}

/// An incomplete live stamp may still say that a billed parent is pending or ended. But a
/// supplied field that conflicts with the frozen identity means the answer is not for us.
pub(super) fn conflicts_with_frozen_identity(frozen: &SessionScope, live: &ScopeStamp) -> bool {
    !matches_frozen_identity(frozen, live, |expected, actual| {
        actual.is_none() || expected == actual
    })
}

fn matches_frozen_identity(
    frozen: &SessionScope,
    live: &ScopeStamp,
    matches: impl Fn(&Option<String>, &Option<String>) -> bool,
) -> bool {
    if frozen.run_id.is_none() && frozen.flow_id.is_none() {
        return true;
    }
    let agent_compared = frozen.run_id.is_some() || frozen.agent_id_frozen;
    matches(&frozen.run_id, &live.attributes.run_id)
        && matches(&frozen.flow_id, &live.attributes.flow_id)
        && (!agent_compared || matches(&frozen.agent_id, &live.attributes.agent_id))
}

/// The selector a scoped open other than the tool plane's confirmed opens
/// ([`SubcToolPlane::open_confirmed_scope`]) uses, with what `scope.describe` said about the
/// run's scope. It is the run's frozen epoch unless `describer` reports the scope live at a
/// later epoch the run may follow ([`followable_later_epoch`]); then it is that live epoch, and
/// one INFO line says so. `held` is a stamp the caller keeps for this scope at the run's epoch,
/// if any: a later epoch naming another agent than it ([`same_agent`]) is not followed. Every
/// other answer, a describe that fails, and no describer at all leave the frozen selector, so
/// the daemon judges the frozen epoch exactly as it did before. The run's recorded scope is
/// never changed.
pub(crate) async fn followed_scope_selector(
    describer: Option<&dyn ScopeDescriber>,
    scope: &SessionScope,
    held: Option<&ScopeStamp>,
    session: &BindIdentity,
    module: &str,
) -> Result<FollowedSelector, String> {
    let frozen = FollowedSelector {
        selector: frozen_scope_selector(scope)?,
        stamp_at_run_epoch: None,
    };
    let Some(describer) = describer else {
        return Ok(frozen);
    };
    let owner = owner_principal(scope)?;
    let Ok(answer) = describe_either_owner(describer, &owner, &scope.scope_ref).await else {
        return Ok(frozen);
    };
    if let Some(live) = followable_later_epoch(scope, &owner, &answer) {
        if held
            .is_some_and(|held| held.scope_epoch == scope.scope_epoch && !same_agent(held, &live))
        {
            return Ok(frozen);
        }
        let mut followed = scope.clone();
        followed.scope_epoch = live.scope_epoch;
        tracing::info!(target: "broca.tool_routes",
            session = %broca_core::session_addr(session), module = module,
            held_epoch = scope.scope_epoch, live_epoch = live.scope_epoch,
            "scoped route followed its scope to a later epoch");
        return Ok(FollowedSelector {
            selector: frozen_scope_selector(&followed)?,
            stamp_at_run_epoch: None,
        });
    }
    let stamp_at_run_epoch = match read_describe(scope.scope_epoch, &answer) {
        ScopeReading::Live(stamp) => Some(*stamp),
        _ => None,
    };
    Ok(FollowedSelector {
        stamp_at_run_epoch,
        ..frozen
    })
}

/// What [`followed_scope_selector`] chose.
pub(crate) struct FollowedSelector {
    /// The selector to open the route under.
    pub(crate) selector: ScopeSelector,
    /// The stamp the daemon described for the run's own epoch, when it described the scope
    /// live there; a caller may keep it to compare a later epoch's agent with.
    pub(crate) stamp_at_run_epoch: Option<ScopeStamp>,
}

/// The daemon could not say whether it admits scoped routes, so no route is opened.
pub(super) fn capabilities_unread(error: ConnError) -> RouteEnsureError {
    RouteEnsureError::Plane(ToolPlaneError::ScopeRefused {
        code: SCOPE_UNVERIFIABLE.into(),
        detail: format!("could not ask the subc daemon whether it admits scoped routes: {error}"),
    })
}

/// `scope`'s frozen selector, once the daemon said that it admits scoped routes: one that
/// doesn't would open an unscoped route.
pub(super) async fn admitted_selector(
    conn: &dyn ToolPlaneConnection,
    scope: &SessionScope,
) -> Result<ScopeSelector, RouteEnsureError> {
    match conn.server_capabilities().await {
        Ok(capabilities) if capabilities.iter().any(|c| c == CAP_SCOPES_V1) => {}
        Ok(_) => {
            return Err(RouteEnsureError::Plane(ToolPlaneError::ScopeRefused {
                code: SCOPE_UNSUPPORTED.into(),
                detail: format!(
                    "the subc daemon does not advertise {CAP_SCOPES_V1}, so no route is \
                     opened for this scoped session (an unscoped one would drop its scope)"
                ),
            }))
        }
        Err(error) => return Err(capabilities_unread(error)),
    }
    frozen_scope_selector(scope).map_err(|detail| {
        RouteEnsureError::Plane(ToolPlaneError::ScopeRefused {
            code: SCOPE_UNVERIFIABLE.into(),
            detail,
        })
    })
}
