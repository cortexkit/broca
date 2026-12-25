//! Parts of chats that a cut brings here: sessions that were left on another computer, which
//! come for the messages they hold and never run again.
use super::*;
use broca_records::move_fence::left;
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    head::EarlierPart,
    session::{
        moves::{self, Export},
        PartSession,
    },
};
use broca_wire::agent_data::errors::ParticipantFailedDetail;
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

impl FileCutArtifacts {
    /// Puts everything that the cut brings in place. Repeating it after it stopped anywhere
    /// finishes it.
    ///
    /// First of all come the marks of the sessions that were left, so that none of them can run
    /// for a moment. Then the names that say which session needs which part, so that none is
    /// deleted before the session that needs it is here. Then the files, the parts' before the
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
                moves::activation_step().map_err(unavailable)?;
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
        let (parts, chats): (Vec<_>, Vec<_>) = plans.iter().partition(|plan| plan.is_part());
        for plan in parts.into_iter().chain(chats) {
            self.store_apply(cut, plan, Op::Activate, request).await?;
        }
        Ok(())
    }
}
