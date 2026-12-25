//! Parts of chats in cuts (`broca-sealed-part`): sessions that were left, for the messages they
//! hold. `move_files::parts` says what a cut does with one here.
use super::*;
use broca_module::{
    move_files::{
        parts::{check_not_held, not_held, part_here, PartHere, PART_DIFFERS},
        store::failure,
        LocalDivergence,
    },
    store_open::StoreRuntime,
};
use broca_records::session_storage::StorageClass;
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    session::{
        moves::{self, Export},
        PartSession,
    },
};

impl Driver {
    /// What `op` does with the part `locator`, `None` when there is nothing to do with it.
    /// `recorded` is the session that the cut recorded for it when it was imported.
    pub(super) async fn part_plan(
        &self,
        locator: &str,
        recorded: Option<&BindIdentity>,
        cut: &str,
        op: Op,
        receipt: Option<&store::ImportReceipt>,
    ) -> Result<Option<PlannedSession>, ErrorBody> {
        let kind = RefKind::SealedPart;
        match op {
            Op::Abort | Op::Release | Op::Status => {
                Ok(recorded.map(|session| store::named_only(kind, locator, session)))
            }
            Op::Prepare => self.part_to_prepare(locator, cut).await.map(Some),
            Op::Export => match recorded {
                Some(session) => self.prepared_part(locator, session, cut).map(Some),
                None => Err(not_held(locator)),
            },
            Op::Busy => match self.part_session(locator)? {
                Some(session) => Ok(Some(store::named_only(kind, locator, &session))),
                None => Err(not_held(locator)),
            },
            Op::Diverged => self.part_divergence(locator, cut).await,
            Op::Import => {
                let stream = contract::stream_ref(kind.name(), locator);
                let incoming = self.incoming_part(&stream, cut, op).await;
                let incoming = incoming.map_err(|error| error.refusal)?;
                self.incoming_store_plan(kind, locator, incoming)
                    .await
                    .map(Some)
            }
            Op::Activate => {
                let receipt =
                    receipt.ok_or_else(|| unavailable("activation has no staged session"))?;
                self.activation_plan(kind, locator, cut, receipt)
                    .await
                    .map(Some)
            }
            Op::Describe => Err(not_held(locator)),
        }
    }

    /// The copy of the part `locator` that `cut` sends, with the hold it takes for it.
    async fn part_to_prepare(&self, locator: &str, cut: &str) -> Result<PlannedSession, ErrorBody> {
        let kind = RefKind::SealedPart;
        let runtime = self
            .store()
            .ok_or_else(|| unavailable("session storage is unavailable"))?;
        let session = self
            .part_session(locator)?
            .ok_or_else(|| not_held(locator))?;
        if !runtime.is_part(&session).map_err(unavailable)? {
            return Err(not_held(locator));
        }
        let named = store::named_only(kind, locator, &session);
        let step = contract::step::Step::None;
        // Checked again with the session locked. Here it saves reading a whole part for nothing.
        check_not_held(&self.root, cut, &named, Op::Prepare, step)?;
        if runtime.class_of(&session).map_err(unavailable)? == Some(StorageClass::Ephemeral) {
            return Err(refusal(
                "not_exportable",
                "retention session must not leave this computer",
                Value::Null,
            ));
        }
        let bytes = export(&runtime, &session).await?;
        let addr = SessionAddr(broca_core::session_addr(&session));
        let (head, _) = moves::last_export(&bytes)
            .and_then(|frame| Export::decode(frame, &addr, runtime.deployment()))
            .and_then(|export| export.head(&addr, runtime.deployment()))
            .map_err(failure)?;
        let format = format!("{};features={}", moves::FORMAT, head.features.join(","));
        let lineage_id = broca_session_store::codec::hex(&head.session_id.0);
        let stream = contract::stream_ref(kind.name(), locator);
        let hold = self
            .planned_hold(&stream, &addr.0, cut, &bytes, (format, lineage_id))
            .await?;
        Ok(PlannedSession {
            end_offset: hold.end_offset,
            digest: hold.digest.clone(),
            bytes,
            format: hold.format.clone(),
            lineage_id: hold.lineage_id.clone(),
            hold: Some(hold),
            ..named
        })
    }

    /// The session here that holds the part `locator`, or held it before it moved away.
    fn part_session(&self, locator: &str) -> Result<Option<BindIdentity>, ErrorBody> {
        // A locator this build can't read names nothing here.
        let Ok(addr) = PartSession::addr_in(locator) else {
            return Ok(None);
        };
        let class = broca_records::session_storage::session_storage_class(&self.root, &addr.0)
            .map_err(unavailable)?;
        let Some(class) = class else {
            return Ok(None);
        };
        let backend = LocalBackend::for_state_root(class.store_root(&self.root), &self.root);
        let unread = |error: String| unavailable(format!("the part's session: {error}"));
        let Some((stored, _)) = backend
            .read_stored_head(&addr)
            .map_err(|error| unread(format!("{error:?}")))?
        else {
            return Ok(None);
        };
        let triple = broca_session_store::head::stored_triple(&stored)
            .map_err(|error| unread(format!("{error:?}")))?;
        let session = BindIdentity {
            project_root: triple.project_root.clone().into(),
            harness: triple.harness.clone(),
            session: triple.session.clone(),
        };
        Ok((PartSession::locator(&addr, &triple) == locator).then_some(session))
    }

    /// Whether what is here of the part `locator` is in the cut: `None` when nothing is here.
    async fn part_divergence(
        &self,
        locator: &str,
        cut: &str,
    ) -> Result<Option<PlannedSession>, ErrorBody> {
        let kind = RefKind::SealedPart;
        let Some(session) = self.part_session(locator)? else {
            return Ok(None);
        };
        let unknown = |cause: String| {
            tracing::error!(
                part = locator,
                cut,
                cause,
                "agent-data cannot compare the cut with a part held here"
            );
            PlannedSession {
                divergence_reason: Some(cause),
                ..store::unreadable_divergence(kind, locator, &session)
            }
        };
        let stream = contract::stream_ref(kind.name(), locator);
        let incoming = match self.incoming_part(&stream, cut, Op::Diverged).await {
            Ok(incoming) => incoming,
            Err(error) => match error.unknown_cause {
                Some(cause) => return Ok(Some(unknown(cause.into()))),
                None => return Err(error.refusal),
            },
        };
        let mut plan = match self.incoming_store_plan(kind, locator, incoming).await {
            Ok(plan) => plan,
            Err(error) if contract::errors::may_refuse(Op::Diverged, &error.code) => {
                return Err(error)
            }
            Err(error) => return Ok(Some(unknown(error.code.as_str().into()))),
        };
        let runtime = self
            .store()
            .ok_or_else(|| unavailable("session storage is unavailable"))?;
        let addr = SessionAddr(broca_core::session_addr(&session));
        let export = moves::last_export(&plan.bytes)
            .and_then(|frame| Export::decode(frame, &addr, runtime.deployment()))
            .map_err(failure)?;
        plan.divergence = Some(match part_here(&runtime, &session, &export).await? {
            PartHere::AtMostThis => LocalDivergence::AtCut,
            PartHere::Differs => {
                plan.divergence_reason = Some(PART_DIFFERS.into());
                LocalDivergence::Advanced
            }
        });
        Ok(Some(plan))
    }
}

/// The stream that carries `session` to another computer: as a part when it was left here, else as
/// a session that goes on, also one whose older messages are in parts.
pub async fn export(runtime: &StoreRuntime, session: &BindIdentity) -> Result<Vec<u8>, ErrorBody> {
    let addr = SessionAddr(broca_core::session_addr(session));
    let class = runtime
        .class_of(session)
        .map_err(unavailable)?
        .ok_or_else(|| unavailable("store head missing"))?;
    let mark = broca_records::move_fence::left::read_left(runtime.state_root(), &addr.0)
        .map_err(unavailable)?;
    let backend =
        LocalBackend::for_state_root(class.store_root(runtime.state_root()), runtime.state_root());
    let (_, version) = backend
        .read_stored_head(&addr)
        .map_err(|error| unavailable(format!("{error:?}")))?
        .ok_or_else(|| unavailable("store head missing"))?;
    let deployment = runtime.deployment();
    let pinned = Export::pinned(&backend, &addr, version, class.name(), deployment).await;
    let mut export = pinned
        .and_then(|export| match &mark {
            Some(mark) => export.left(mark, &addr, deployment),
            None => Ok(export),
        })
        .map_err(failure)?;
    export.checks = snapshot::store_snapshot(&export, deployment)
        .await
        .map_err(unavailable)?;
    Ok(moves::append_stream(&[], &export))
}
