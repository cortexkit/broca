//! Parts of chats in cuts: sessions that were left, which go to another computer for the messages
//! they hold and never run again.
//!
//! Where a part leaves, nothing is frozen, since nothing writes the session. The cut takes a hold
//! on it (`broca_records::move_fence::hold`), keeps the copy it sends in a file of its own, and
//! ends both with its release or its abort. The session stays as it is: it is deleted only once
//! its owner releases the part.
use super::*;
use broca_records::move_fence::{
    hold::{self, Hold},
    left,
};
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    head::EarlierPart,
    session::{
        moves::{self, Export},
        PartSession,
    },
};
use broca_wire::agent_data::{errors::ParticipantFailedDetail, step::Step};
use store::failure;

/// The reason of the refusal of a part that isn't the one held here.
pub const PART_DIFFERS: &str = "sealed_part_differs";

/// The locator of a part held in `session`.
pub fn locator_of(session: &BindIdentity) -> String {
    let addr = SessionAddr(broca_core::session_addr(session));
    PartSession::locator(&addr, &crate::store_open::triple(session))
}

/// What this computer holds of a part that arrives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartHere {
    /// Nothing, or a session that the part equals or continues: the one the chat ran in here
    /// before it moved away, or the part itself.
    AtMostThis,
    /// Something that the part doesn't hold, or that can't be read to tell.
    Differs,
}

/// Compares the part `export` of `session` with what is here. An answer that may change, such as
/// a key that hasn't loaded, is an error.
pub async fn part_here(
    runtime: &crate::store_open::StoreRuntime,
    session: &BindIdentity,
    export: &Export,
) -> Result<PartHere, ErrorBody> {
    let addr = SessionAddr(broca_core::session_addr(session));
    let Some(class) = runtime.class_of(session).map_err(unavailable)? else {
        return Ok(PartHere::AtMostThis);
    };
    let deployment = runtime.deployment();
    let backend =
        LocalBackend::for_state_root(class.store_root(runtime.state_root()), runtime.state_root());
    let compared = async {
        let Some(held) = Export::held(&backend, &addr, class.name(), deployment).await? else {
            return Ok(true);
        };
        let same_place = held.header.class == export.header.class;
        Ok(same_place && export.continues(&held, &addr, deployment).await?)
    };
    match compared.await {
        Ok(true) => Ok(PartHere::AtMostThis),
        Ok(false) => Ok(PartHere::Differs),
        Err(moves::Error::Invalid(reason)) => {
            tracing::warn!(session = %addr.0, %reason,
                "a session here can't be compared with the part of a chat that arrives");
            Ok(PartHere::Differs)
        }
        Err(error) => Err(failure(error)),
    }
}

/// Refuses a part that would replace something it doesn't hold.
pub(super) async fn check_continues(
    runtime: &crate::store_open::StoreRuntime,
    plan: &PlannedSession,
    export: &Export,
) -> Result<(), ErrorBody> {
    match part_here(runtime, &plan.session, export).await? {
        PartHere::AtMostThis => Ok(()),
        PartHere::Differs => Err(ErrorBody::with_participant_failed_detail(
            ParticipantFailedDetail::new(PART_DIFFERS),
            "This computer has other messages for an older part of this chat. Nothing was replaced.",
        )),
    }
}

fn addr_of(plan: &PlannedSession) -> SessionAddr {
    SessionAddr(broca_core::session_addr(&plan.session))
}

/// The hold that a cut has on the part of `plan` here.
pub(super) fn held_by(state_root: &Path, plan: &PlannedSession) -> Result<Option<Hold>, ErrorBody> {
    hold::read_hold(state_root, &addr_of(plan).0).map_err(unavailable)
}

/// The refusal of a part that isn't one of this store, or isn't one any more.
pub fn not_held(locator: &str) -> ErrorBody {
    let kind = RefKind::SealedPart.name();
    let detail = serde_json::json!({"ref_kind": kind, "ref": locator});
    refusal(
        "unknown_ref",
        "broca does not hold this session ref",
        detail,
    )
}

/// Refuses `op` of `cut` on a part here that another cut holds.
pub fn check_not_held(
    state_root: &Path,
    cut: &str,
    plan: &PlannedSession,
    op: Op,
    step: Step,
) -> Result<Option<Hold>, ErrorBody> {
    match held_by(state_root, plan)? {
        Some(hold) if hold.cut_id != cut => Err(foreign_owner(plan, cut, &hold.cut_id, op, step)),
        hold => Ok(hold),
    }
}

/// Whether a source operation of `cut` on the part of `plan` can go on. The session's lease is
/// held, so nothing deletes the part between this and the hold.
pub(super) async fn check_source(
    runtime: &crate::store_open::StoreRuntime,
    cut: &str,
    plan: &PlannedSession,
    op: Op,
    step: Step,
) -> Result<(), ErrorBody> {
    // A release that stopped after the hold was gone is only finished. Whatever became of the
    // part since is no longer its business.
    if op == Op::Release {
        return Ok(());
    }
    let hold = check_not_held(runtime.state_root(), cut, plan, op, step)?;
    if op == Op::Export {
        return match (hold, &plan.hold) {
            (Some(taken), Some(planned)) if taken == *planned => Ok(()),
            _ => Err(unavailable("the cut doesn't hold the part it would send")),
        };
    }
    if !runtime.is_part(&plan.session).map_err(unavailable)? {
        return Err(not_held(&plan.reference));
    }
    Ok(())
}

/// Ends what `cut` has of the part of `plan` as its source, if anything: the copy it sends, and
/// last the hold, so that a repeat after a crash still finds what is left to do. The stream it
/// filled is noted first, to be discarded once the session door allows it.
pub(super) fn end_source(
    state_root: &Path,
    cut: &str,
    plan: &PlannedSession,
) -> Result<(), ErrorBody> {
    let step = || moves::activation_step(state_root).map_err(unavailable);
    let addr = addr_of(plan);
    let copy = hold::part_copy_path(state_root, &addr.0, cut);
    let held = held_by(state_root, plan)?.is_some_and(|hold| hold.cut_id == cut);
    if held || copy.exists() {
        step()?;
        hold::note_used_stream(state_root, &plan.reference).map_err(unavailable)?;
    }
    step()?;
    move_fence::unlink(&copy).map_err(unavailable)?;
    step()?;
    hold::end_hold(state_root, &addr.0, cut).map_err(unavailable)?;
    step()
}

impl FileCutArtifacts {
    /// Keeps the copy of the part of `plan` that `cut` sends, and then takes the hold on the part.
    pub(super) async fn prepare_part(
        &self,
        cut: &str,
        plan: &PlannedSession,
    ) -> Result<(), ErrorBody> {
        let step = || moves::activation_step(&self.state_root).map_err(unavailable);
        let hold = plan
            .hold
            .as_ref()
            .ok_or_else(|| unavailable("the part's copy isn't planned"))?;
        step()?;
        self.driver
            .cache_store_stream(cut, plan, Op::Prepare)
            .await?;
        step()?;
        hold::take_hold(&self.state_root, &addr_of(plan).0, hold)
            .map_err(unavailable)?
            .map_err(|owner| foreign_owner(plan, cut, &owner, Op::Prepare, Step::None))?;
        step()
    }

    /// Puts everything that the cut brings in place. Repeating it after it stopped anywhere
    /// finishes it.
    ///
    /// First of all come the marks of the sessions that were left, so that none of them can run
    /// for a moment. Then the names that say which session needs which part, so that none is
    /// deleted before the session that needs it is here, and that these parts may still be on
    /// their way. Then the files, the parts' before the
    /// chats' that read them, and each session's head last.
    pub(super) async fn activate_all(
        &self,
        cut: &str,
        plans: &[PlannedSession],
        request: &Request,
    ) -> Result<(), ErrorBody> {
        let runtime = self.store_runtime()?;
        let deployment = runtime.deployment();
        let mut needs: Vec<(SessionAddr, Vec<EarlierPart>)> = Vec::new();
        for plan in plans {
            let addr = SessionAddr(broca_core::session_addr(&plan.session));
            let export = self.store_export(plan)?;
            if let Some(mark) = &export.header.left {
                moves::activation_step(&self.state_root).map_err(unavailable)?;
                let mark = mark.mark(&export.header.triple);
                left::write_left(&self.state_root, &addr.0, &mark).map_err(unavailable)?;
            }
            let (head, _) = export.head(&addr, deployment).map_err(failure)?;
            if !head.earlier().is_empty() {
                needs.push((addr, head.earlier().to_vec()));
            }
        }
        // Kept until every head is in place: a name of a session that isn't there protects
        // nothing by itself.
        let _named = if needs.is_empty() {
            None
        } else {
            let needs = needs.iter().map(|(addr, parts)| (&parts[..], addr));
            Some(runtime.name_parts_of(needs).await.map_err(unavailable)?)
        };
        if !needs.is_empty() {
            moves::activation_step(&self.state_root).map_err(unavailable)?;
            let parts = needs.iter().flat_map(|(_, parts)| parts);
            crate::store_open::awaited_parts::expect(&self.state_root, parts)
                .map_err(unavailable)?;
        }
        let (parts, chats): (Vec<_>, Vec<_>) = plans.iter().partition(|plan| plan.is_part());
        for plan in parts.iter().chain(&chats) {
            self.store_apply(cut, plan, Op::Activate, request).await?;
        }
        for plan in parts {
            moves::activation_step(&self.state_root).map_err(unavailable)?;
            hold::note_used_stream(&self.state_root, &plan.reference).map_err(unavailable)?;
        }
        Ok(())
    }
}
