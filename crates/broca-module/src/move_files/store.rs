use super::*;
use crate::store_head::folder_claim::retirement::RetirementError;
use broca_session_store::codec::hex;
mod returning;
use broca_records::session_storage::StorageClass;
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    head::Residence,
    record::SetupParts,
    session::{
        moves::{self, Export},
        Session,
    },
};
use broca_wire::agent_data::{
    errors::{Detail, IncompatibleVersionDetail},
    release::ReleaseTarget,
};
pub use returning::accepts_return;

pub fn incompatible_version(
    found: impl Into<String>,
    required: impl Into<String>,
    message: impl Into<String>,
) -> ErrorBody {
    ErrorBody::with_typed_detail(
        Detail::IncompatibleVersion(IncompatibleVersionDetail::new(found, required)),
        message,
    )
}

/// A refusal can name a different version, but must not echo arbitrary bytes from the cut.
pub fn format_label(bytes: &[u8], delimiter: u8) -> &str {
    const PREFIX: &[u8] = b"broca-store-export/";
    let Some(version) = bytes.strip_prefix(PREFIX) else {
        return "unknown";
    };
    let digits = version
        .iter()
        .take(10)
        .take_while(|b| b.is_ascii_digit())
        .count();
    if digits > 0 && version.get(digits) == Some(&delimiter) {
        std::str::from_utf8(&bytes[..PREFIX.len() + digits]).expect("format label is ASCII")
    } else {
        "unknown"
    }
}

pub fn failure(error: moves::Error) -> ErrorBody {
    failure_with_format(error, None)
}

pub fn failure_with_format(error: moves::Error, format: Option<(&[u8], u8)>) -> ErrorBody {
    match error {
        moves::Error::DeploymentKeyMissing(id) => refusal("unavailable",
            format!("Model Runner on this computer doesn't have storage key {id}, which this chat is encrypted with. Run `ck setup share-keys --with <paired-computer>` on each of the two computers, naming the other one. The move goes on by itself once the key is here."),
            serde_json::json!({"reason":"deployment_key_missing", "key_id":id})),
        moves::Error::SetupKeyUnavailable => unavailable(crate::store_open::SETUP_KEY_UNAVAILABLE),
        moves::Error::Invalid(reason) if reason.contains("format") => incompatible_version(
            format.map_or("unknown", |(bytes, delimiter)| format_label(bytes, delimiter)),
            moves::FORMAT,
            "unsupported store export format",
        ),
        moves::Error::Invalid(reason) if reason.contains("SHA-256") => refusal("digest_mismatch", "store export file or frame digest differs", Value::Null),
        error => unavailable(format!("{error:?}")),
    }
}

/// The refusal of an activation whose staged bytes, or the sealed stream behind them, no longer
/// match what the cut's import recorded. Before anything was installed (`resuming` unset) it is a
/// clean `digest_mismatch`: nothing was replaced and the cut stays imported. An activation
/// already under way may have installed some files, so the same finding is a permanent fault
/// that stays pending and fenced for the operator, never a claim that nothing changed.
pub fn staging_mismatch(resuming: bool) -> ErrorBody {
    use broca_wire::agent_data::errors::{
        digest_mismatch_reason, DigestMismatchDetail, ParticipantFailedDetail,
    };
    if resuming {
        return ErrorBody::with_participant_failed_detail(
            ParticipantFailedDetail::new("partial_activation_mismatch"),
            "Model Runner found damaged move data while finishing this move. The move is held for review.",
        );
    }
    ErrorBody::with_digest_mismatch_detail(
        DigestMismatchDetail::new(digest_mismatch_reason::STAGING_DIGEST_MISMATCH),
        "Model Runner's copy of this move is damaged. Nothing was installed.",
    )
}

/// The refusal of an activation whose cut has no usable record of its completed import: without
/// it nothing says which bytes the import checked. It can be found while finishing an
/// activation, so it never claims that nothing was installed.
pub fn import_receipt_invalid() -> ErrorBody {
    use broca_wire::agent_data::errors::ParticipantFailedDetail;
    ErrorBody::with_participant_failed_detail(
        ParticipantFailedDetail::new("import_receipt_invalid"),
        "Model Runner has no valid record of this move's import. The move is held for review.",
    )
}

/// The refusal of an activation whose imported cut this release cannot read, as when it was
/// rolled back after a newer release imported the cut.
pub fn reader_too_old() -> ErrorBody {
    use broca_wire::agent_data::errors::ParticipantFailedDetail;
    ErrorBody::with_participant_failed_detail(
        ParticipantFailedDetail::new("reader_too_old"),
        "This Model Runner is too old to install this move. Update Model Runner, then resolve the move.",
    )
}

/// The refusal of an activation that would publish a file where something other than a plain
/// file stands, or keep a setup copy that does not hold the cut's part. Staging can't repair
/// that, so it is a permanent fault for the operator.
pub fn destination_invalid() -> ErrorBody {
    use broca_wire::agent_data::errors::ParticipantFailedDetail;
    ErrorBody::with_participant_failed_detail(
        ParticipantFailedDetail::new("destination_invalid"),
        "Model Runner found unexpected data where this move installs. The move is held for review.",
    )
}

impl FileCutArtifacts {
    pub(super) fn move_sidecar(&self, plan: &PlannedSession) -> PathBuf {
        self.state_root
            .join("session-store-moves/fences")
            .join(broca_core::session_addr(&plan.session))
    }
    pub(super) fn store_runtime(&self) -> Result<Arc<crate::store_open::StoreRuntime>, ErrorBody> {
        self.registry
            .store_runtime()
            .ok_or_else(|| unavailable("session storage is unavailable"))
    }
    pub(super) fn store_staged(&self, cut: &str, plan: &PlannedSession) -> PathBuf {
        self.state_root
            .join("session-store-moves/staging")
            .join(cut)
            .join(broca_core::session_addr(&plan.session))
    }
    /// Only this cut's private copy of this session. A retry can find it already gone.
    pub(super) fn discard_staging(
        &self,
        cut: &str,
        plan: &PlannedSession,
    ) -> Result<(), ErrorBody> {
        let staged = self.store_staged(cut, plan);
        match std::fs::remove_dir_all(&staged) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(unavailable(error)),
        }
        // Other sessions of the same cut can still be here. Never remove them recursively.
        match std::fs::remove_dir(staged.parent().unwrap()) {
            Ok(()) => Ok(()),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::DirectoryNotEmpty
                ) =>
            {
                Ok(())
            }
            Err(error) => Err(unavailable(error)),
        }
    }
    pub(super) fn store_export(&self, plan: &PlannedSession) -> Result<Export, ErrorBody> {
        let frame = moves::last_export(&plan.bytes)
            .map_err(|error| failure_with_format(error, Some((&plan.bytes, b'\n'))))?;
        Export::decode(
            frame,
            &SessionAddr(broca_core::session_addr(&plan.session)),
            self.store_runtime()?.deployment(),
        )
        .map_err(|error| failure_with_format(error, Some((frame, b'\0'))))
    }
    pub(super) fn store_backend(&self, plan: &PlannedSession) -> Result<LocalBackend, ErrorBody> {
        Ok(LocalBackend::for_state_root(
            self.class_root(&self.store_export(plan)?)?,
            &self.state_root,
        ))
    }
    /// Where the storage class `export` names keeps its sessions here.
    fn class_root(&self, export: &Export) -> Result<PathBuf, ErrorBody> {
        StorageClass::ALL
            .into_iter()
            .find(|item| item.name() == export.header.class)
            .map(|class| class.store_root(&self.state_root))
            .ok_or_else(|| unavailable("unknown store class"))
    }
    /// Writes the row of `plan`'s session in the session-ref index. If the index can't take it, it
    /// is marked incomplete until a census repairs it, so a move asking meanwhile is told to retry
    /// rather than that the ref is unknown.
    fn record_address(
        &self,
        plan: &PlannedSession,
    ) -> Result<Option<broca_core::ProjectionAdmission>, ErrorBody> {
        broca_core::record_candidate(
            Some(self.refs.as_ref()),
            &self.state_root,
            &broca_core::session_addr(&plan.session),
            &plan.session,
        )
        .map_err(unavailable)
    }
    /// Takes back the row that the import of `cut` wrote for a chat that now doesn't come. An
    /// abort that failed would keep the chat frozen where it is, so a row that can't be taken
    /// back stays.
    pub(super) fn take_back_address(&self, cut: &str, plan: &PlannedSession) {
        if let Err(error) =
            broca_store::session_address::take_back(&self.state_root, &plan.session, cut)
        {
            tracing::warn!(session_ref = %plan.reference, cut, %error,
                "could not take back the address of a chat whose move was called off");
        }
    }
    pub(super) async fn store_check(
        &self,
        cut: &str,
        plan: &PlannedSession,
        op: Op,
        state: &CutState,
        request: &Request,
    ) -> Result<(), ErrorBody> {
        let runtime = self.store_runtime()?;
        if matches!(op, Op::Abort | Op::Busy | Op::Diverged) {
            return Ok(());
        }
        if let Some(other) =
            move_fence::cut_fence(&self.state_root, &plan.reference).map_err(unavailable)?
        {
            if other != cut {
                return Err(foreign_owner(plan, cut, &other, op, state.step));
            }
        }
        if plan.is_part() && matches!(op, Op::Prepare | Op::Export | Op::Release) {
            return parts::check_source(&runtime, cut, plan, op, state.step).await;
        }
        let export = self.store_export(plan)?;
        let addr = SessionAddr(broca_core::session_addr(&plan.session));
        let resuming = state
            .intent
            .as_ref()
            .is_some_and(|intent| intent.op == "activate");
        // An activation reads what staging and the store hold before anything else, without
        // writing, so that a setup copy the store already holds is checked by the same
        // validation as the cut. Its finding is answered last, after every refusal that comes
        // before it on any operation.
        let (export, staged) = if op == Op::Activate {
            let staged = self.store_staged(cut, plan);
            let root = self.class_root(&export)?;
            let (export, check) = tokio::task::spawn_blocking(move || {
                let check = export.check_staged(&staged, &root, resuming);
                (export, check)
            })
            .await
            .map_err(unavailable)?;
            (export, Some(check))
        } else {
            (export, None)
        };
        let none = std::collections::BTreeMap::new();
        let other_setup = match &staged {
            Some(Ok(check)) => &check.other_setup,
            _ => &none,
        };
        // The plan validated the export itself in this request, so a validation that fails only
        // with a setup copy from the store in place proves that copy is not the cut's part.
        let setup_copy_invalid = match export
            .validate_with_setup(&addr, runtime.deployment(), other_setup)
            .await
        {
            Err(moves::Error::Invalid(_)) if !other_setup.is_empty() => true,
            result => {
                result.map_err(failure)?;
                false
            }
        };
        let backend = self.store_backend(plan)?;
        let local = backend
            .read_stored_head(&addr)
            .map_err(|e| unavailable(format!("{e:?}")))?;
        let live = local
            .as_ref()
            .map(|(bytes, _)| broca_session_store::head::open(bytes, runtime.deployment()))
            .transpose()
            .map_err(|e| unavailable(format!("{e:?}")))?;
        if matches!(op, Op::Prepare | Op::Export | Op::Release) {
            // A chat whose older messages are in other sessions leaves only with all of them. What
            // `prepare` found stands for the rest of the cut, since the session is frozen.
            let holds = |wanted: &broca_wire::agent_data::refs::Ref| match request {
                Request::Prepare(prepare) => {
                    crate::cut_state::cut_holds(&prepare.refs, prepare.others.as_ref(), wanted)
                }
                _ => state.cut_holds(wanted),
            };
            let (exported, _) = export.head(&addr, runtime.deployment()).map_err(failure)?;
            for head in std::iter::once(&exported).chain(live.as_ref().map(|(head, _)| head)) {
                runtime
                    .check_carried(&plan.session, head, holds)
                    .map_err(|why| not_carried(op, &plan.reference, why))?;
            }
        } else if !plan.is_part() {
            // It arrives, since its parts come along. But a chat that went on in another session
            // here isn't started again in this one.
            runtime
                .check_not_left(&plan.session)
                .map_err(|why| not_carried(op, &plan.reference, why))?;
        }
        if matches!(op, Op::Prepare | Op::Export | Op::Release) {
            let target = match request {
                Request::Release(release) => Some(&release.target),
                _ => None,
            };
            if let Some((head, _)) = &live {
                match &head.residence {
                    Residence::Moved(moved) => {
                        if moved.cut_id == cut
                            && matches!(target, Some(ReleaseTarget::Holder { holder, holder_box })
                            if &moved.holder == holder && &moved.holder_box == holder_box)
                        {
                            return Ok(());
                        }
                        return Err(moved_source(plan, &moved.holder, &moved.cut_id));
                    }
                    Residence::Archived(archived) => {
                        if archived.cut_id == cut
                            && matches!(target, Some(ReleaseTarget::Archive { archive })
                            if archived.archive == archive.as_str())
                        {
                            return Ok(());
                        }
                        return Err(archived_source(plan, &archived.archive, &archived.cut_id));
                    }
                    _ => {}
                }
            }
            self.owned_freeze(cut, plan, op != Op::Prepare, op, state.step)?;
            let (head, version) = export.head(&addr, runtime.deployment()).map_err(failure)?;
            let Some((live, _)) = live else {
                return Err(unavailable("source store head missing"));
            };
            if live.session_id != head.session_id {
                return Err(unavailable("source store identity changed"));
            }
            if op == Op::Prepare {
                let memory = export
                    .memory(&addr, runtime.deployment())
                    .await
                    .map_err(failure)?;
                let view = Session::view(&memory, addr.clone(), &head.triple, runtime.deployment())
                    .await
                    .map_err(|e| unavailable(format!("{e:?}")))?;
                if let Some(reason) = store_busy(&view) {
                    return Err(busy(
                        vec![busy_ref(
                            plan.kind,
                            &plan.reference,
                            reason,
                            "source has pending work",
                        )],
                        "source has pending work",
                    ));
                }
            }
            if !export
                .matches_pinned(&backend, &addr, version, runtime.deployment())
                .await
                .map_err(failure)?
            {
                return Err(unavailable("frozen source store bytes changed"));
            }
        } else if matches!(op, Op::Import | Op::Activate) {
            if !plan.is_part()
                && runtime
                    .class_of(&plan.session)
                    .map_err(unavailable)?
                    .is_some_and(|class| class.name() != export.header.class)
            {
                return Err(refusal(
                    "local_advanced",
                    "local session is held in a different storage class",
                    Value::Null,
                ));
            }
            if plan.sealed_digest.as_deref() != Some(&plan.digest) {
                return Err(refusal(
                    "digest_mismatch",
                    "sealed store digest differs",
                    Value::Null,
                ));
            }
            if let Some((head, _)) = live {
                match &head.residence {
                    Residence::Moving(_) => {
                        return Err(busy(
                            vec![busy_ref(
                                plan.kind,
                                &plan.reference,
                                "moving",
                                "receiver is frozen",
                            )],
                            "receiver is frozen",
                        ))
                    }
                    Residence::Local(()) if !resuming && !plan.is_part() => {
                        let version = local.as_ref().unwrap().1;
                        if !accepts_return(&export, &backend, &addr, version, runtime.deployment())
                            .await
                            .map_err(failure)?
                        {
                            return Err(refusal(
                                "local_advanced",
                                "local store differs from incoming cut",
                                Value::Null,
                            ));
                        }
                    }
                    _ => {}
                }
            }
            // An activation under way was checked before it began, and has changed files since.
            if plan.is_part() && !resuming {
                parts::check_not_held(&self.state_root, cut, plan, op, state.step)?;
                parts::check_continues(&runtime, plan, &export).await?;
            }
            // Every session of the cut is checked before the intent is saved and before any
            // session is installed, so one damaged copy installs none. A missing staging
            // folder is missing data like any missing staged file.
            if let Some(staged) = staged {
                let mut found = staged.map_err(failure)?.found;
                if setup_copy_invalid {
                    found = moves::StagedFiles::DestinationInvalid;
                }
                match found {
                    moves::StagedFiles::Ready => {}
                    moves::StagedFiles::Damaged => return Err(staging_mismatch(resuming)),
                    moves::StagedFiles::DestinationInvalid => return Err(destination_invalid()),
                }
            }
        }
        Ok(())
    }
    pub(super) async fn store_apply(
        &self,
        cut: &str,
        plan: &PlannedSession,
        op: Op,
        request: &Request,
    ) -> Result<(), ErrorBody> {
        // `busy` and `diverged` only read; they change nothing to apply.
        if matches!(op, Op::Busy | Op::Diverged) {
            return Ok(());
        }
        let runtime = self.store_runtime()?;
        let addr = SessionAddr(broca_core::session_addr(&plan.session));
        if op == Op::Abort {
            if let Some(class) = runtime.class_of(&plan.session).map_err(unavailable)? {
                moves::abort(
                    &LocalBackend::for_state_root(
                        class.store_root(&self.state_root),
                        &self.state_root,
                    ),
                    &addr,
                    cut,
                    runtime.deployment(),
                )
                .await
                .map_err(failure)?;
            }
            return Ok(());
        }
        if plan.is_part() {
            match op {
                Op::Prepare => return self.prepare_part(cut, plan).await,
                // Its copy lies ready, and `FileCutArtifacts::apply` admits it.
                Op::Export => return Ok(()),
                Op::Release => return parts::end_source(&self.state_root, cut, plan),
                _ => {}
            }
        }
        let export = self.store_export(plan)?;
        let backend = self.store_backend(plan)?;
        let sidecar = self.move_sidecar(plan);
        match op {
            Op::Prepare => {
                self.driver.cache_store_stream(cut, plan, op).await?;
                let (head, version) = export.head(&addr, runtime.deployment()).map_err(failure)?;
                let incarnation = hex(&head.incarnation.0);
                let history = head.history_identity.map(|id| hex(&id.0));
                move_fence::freeze_history(
                    &self.state_root,
                    &sidecar,
                    &Freeze {
                        cut_id: cut.into(),
                        end_offset: plan.end_offset,
                        lineage_id: plan.lineage_id.clone(),
                        store_head_version: Some(version),
                    },
                    history.as_deref().map(|identity| move_fence::MovedHistory {
                        incarnation: &incarnation,
                        identity,
                    }),
                )
                .map_err(unavailable)?
                .map_err(unavailable)?;
                self.registry.end_parked_subscribers(&plan.session);
                moves::freeze(&backend, &addr, version, cut, runtime.deployment())
                    .await
                    .map_err(failure)?;
            }
            Op::Release => {
                let Request::Release(release) = request else {
                    return Err(unavailable("release request missing"));
                };
                if !matches!(
                    &release.target,
                    ReleaseTarget::Holder { .. } | ReleaseTarget::Archive { .. }
                ) {
                    return Err(unavailable("unknown release target"));
                }
                let retirement = runtime
                    .retire_folder_evidence(&plan.session)
                    .map_err(|error| retirement_failure(op, error))?;
                let deployment = runtime.deployment();
                let (head, _) = export.head(&addr, deployment).map_err(failure)?;
                let incarnation = hex(&head.incarnation.0);
                let history = head.history_identity.map(|id| hex(&id.0));
                let history = history.as_deref().map(|identity| move_fence::MovedHistory {
                    incarnation: &incarnation,
                    identity,
                });
                let released = match &release.target {
                    ReleaseTarget::Holder { holder, holder_box } => {
                        moves::release(
                            &backend,
                            &addr,
                            cut,
                            holder,
                            holder_box.as_deref(),
                            deployment,
                        )
                        .await
                    }
                    ReleaseTarget::Archive { archive } => {
                        moves::release_to_archive(
                            &backend,
                            &addr,
                            cut,
                            archive.as_str(),
                            deployment,
                        )
                        .await
                    }
                    _ => unreachable!("the release target was checked"),
                };
                if released.is_ok() {
                    retirement.invalidate();
                }
                runtime
                    .settled_runs()
                    .forget_media(&addr.0, crate::store_status::ForgetMediaReason::MoveRelease);
                released.map_err(failure)?;
                runtime.forget_sealed_view_summary(&addr);
                self.registry.end_parked_subscribers(&plan.session);
                match &release.target {
                    ReleaseTarget::Holder { holder, .. } => move_fence::release_history(
                        &self.state_root,
                        &sidecar,
                        cut,
                        holder,
                        history,
                    ),
                    ReleaseTarget::Archive { archive } => move_fence::release_history_to_archive(
                        &self.state_root,
                        &sidecar,
                        cut,
                        archive.as_str(),
                        history,
                    ),
                    _ => unreachable!("the head release checked the target"),
                }
                .map_err(unavailable)?
                .map_err(unavailable)?;
            }
            Op::Import => {
                // A later move of a session goes on after the stream it came in. A part's stream
                // is thrown away after the move.
                if !plan.is_part() {
                    self.driver.cache_store_stream(cut, plan, op).await?;
                }
                let staged = self.store_staged(cut, plan);
                export
                    .stage(&staged, &addr, runtime.deployment())
                    .await
                    .map_err(failure)?;
                self.driver.verify_store(plan, &staged).await?;
                // The chat keeps the address it was created with. A bind that comes before the
                // activation has to find it here, or it would reserve another one with this
                // computer's folder. A part is never bound.
                if !plan.is_part() {
                    self.record_address(plan)?;
                }
            }
            Op::Activate => {
                use broca_session_loop::parts::Parts as _;
                let memory = export
                    .memory(&addr, runtime.deployment())
                    .await
                    .map_err(failure)?;
                let view = Session::view(
                    &memory,
                    addr.clone(),
                    &export.header.triple,
                    runtime.deployment(),
                )
                .await
                .map_err(|e| unavailable(format!("{e:?}")))?;
                let class = StorageClass::ALL
                    .into_iter()
                    .find(|class| class.name() == export.header.class)
                    .unwrap();
                let setup = broca_session_store::setup::SetupReader::new(
                    &memory,
                    runtime.deployment(),
                    export.header.cipher,
                );
                let mut parts = runtime.parts_for(class, export.header.cipher).clone();
                for (_, record) in view
                    .records_from(0)
                    .await
                    .map_err(|e| unavailable(format!("{e:?}")))?
                {
                    // The export has nothing that only a queued send names.
                    let SetupParts::Kept(named) = record.setup_parts() else {
                        continue;
                    };
                    for part in named.iter() {
                        let bytes = setup
                            .get(part)
                            .await
                            .map_err(|e| unavailable(format!("{e:?}")))?;
                        let value = serde_json::from_slice(&bytes).map_err(unavailable)?;
                        if parts.put(part.kind, &value).map_err(unavailable)? != *part {
                            return Err(unavailable("installed setup digest differs"));
                        }
                    }
                }
                // A part never runs again: it owes no recovery, has no next run and comes due at
                // no time.
                let goes_on = !plan.is_part();
                if goes_on {
                    crate::store_open::recovery::register_candidate(
                        &class.store_root(&self.state_root),
                        &addr,
                    )
                    .map_err(unavailable)?;
                    // Its first run here asks routing to keep the account it last ran on.
                    crate::store_open::moved_here::mark(&class.store_root(&self.state_root), &addr)
                        .map_err(unavailable)?;
                }
                // A later move finds the session by its ref in the session-ref index alone, so
                // its row is written before the session is published. A chat has one since its
                // import, unless the index couldn't take it then or an older version imported
                // the chat.
                let _admission = self.record_address(plan)?;
                // A session that can come due outside the ephemeral root is found by retention's
                // passes only through its mark, which its actor wrote on the computer it came
                // from and the move doesn't carry: marked here before it is published.
                if goes_on && crate::retention::store::marks::needs_mark(class, &view.operations) {
                    crate::retention::store::marks::mark(
                        &class.store_root(&self.state_root),
                        &addr,
                    )
                    .map_err(unavailable)?;
                }
                let retirement = runtime
                    .retire_folder_evidence(&plan.session)
                    .map_err(|error| retirement_failure(op, error))?;
                // A deletion of an earlier copy that a crash cut short is finished first: later it
                // would take the files that arrive here.
                for class in StorageClass::ALL {
                    LocalBackend::for_state_root(
                        class.store_root(&self.state_root),
                        &self.state_root,
                    )
                    .finish_deletion(&addr)
                    .map_err(|error| unavailable(format!("{error:?}")))?;
                }
                // A deletion since the import took the cached stream along, which a later move of
                // the session goes on after.
                let stream = self
                    .state_root
                    .join("session-store-moves/streams")
                    .join(&addr.0);
                if goes_on && !stream.exists() {
                    self.driver.cache_store_stream(cut, plan, op).await?;
                }
                let history = view.head().history_identity.map(|id| hex(&id.0));
                let activated = export.activate(
                    &self.store_staged(cut, plan),
                    &StorageClass::ALL
                        .into_iter()
                        .find(|class| class.name() == export.header.class)
                        .unwrap()
                        .store_root(&self.state_root),
                    &addr,
                    runtime.deployment(),
                    &self.state_root,
                );
                if activated.is_ok() {
                    retirement.invalidate();
                }
                runtime.settled_runs().forget_media(
                    &addr.0,
                    crate::store_status::ForgetMediaReason::MoveActivate,
                );
                activated.map_err(failure)?;
                runtime.forget_sealed_view_summary(&addr);
                moves::activation_step(&self.state_root).map_err(unavailable)?;
                move_fence::remove_moved(&self.state_root, &addr.0, history.as_deref())
                    .map_err(unavailable)?;
                moves::activation_step(&self.state_root).map_err(unavailable)?;
            }
            _ => {}
        }
        Ok(())
    }
}

fn retirement_failure(op: Op, error: RetirementError) -> ErrorBody {
    use broca_wire::agent_data::errors::{may_refuse, ParticipantFailedDetail};

    if error == RetirementError::Lasting {
        let refusal = ErrorBody::with_participant_failed_detail(
            ParticipantFailedDetail::new("folder_observation_retirement_refused"),
            error.to_string(),
        );
        if may_refuse(op, &refusal.code) {
            return refusal;
        }
    }
    unavailable(error)
}

/// The reason of a refusal, and of a `busy` answer, when a copy would lose messages of the chat.
pub const NOT_CARRIED: &str = cortexkit_role_llm_runner::errors::SEALED_HISTORY_NOT_CARRIED;

/// The refusal of `op` on a session whose copy would lose messages that are in other sessions.
pub fn not_carried(op: Op, reference: &str, why: crate::store_open::NotCarried) -> ErrorBody {
    use crate::store_open::NotCarried;
    use broca_wire::agent_data::errors::{may_refuse, ParticipantFailedDetail};
    let message = match why {
        NotCarried::Parts => format!(
            "older messages of {reference} are in parts that this move doesn't carry; nothing was changed"
        ),
        NotCarried::Left => format!("the chat of {reference} went on in another session"),
        NotCarried::Unknown(error) => return unavailable(error),
    };
    let refusal = ErrorBody::with_participant_failed_detail(
        ParticipantFailedDetail::new(NOT_CARRIED),
        message,
    );
    if may_refuse(op, &refusal.code) {
        refusal
    } else {
        unavailable(refusal.message)
    }
}

/// A harness move uses the existing moving reason without naming a machine cut.
pub const HARNESS_FREEZE_BUSY: &str = "moving";

pub fn harness_freeze_refusal(reference: &str) -> ErrorBody {
    let message = "source is frozen for a harness move";
    busy(
        vec![busy_ref(
            RefKind::Session,
            reference,
            HARNESS_FREEZE_BUSY,
            message,
        )],
        message,
    )
}

/// Why the session cannot move. Expired ordered sends do not hold a move: they travel in the
/// log and the next queue drain ends them without delivering them. Nor does the stored result of
/// a handed-back call that only waits for the session's next run: it changes nothing until then,
/// and that run takes it from the log wherever it happens.
pub fn store_busy<B: broca_session_store::backend::SessionBackend>(
    view: &Session<B>,
) -> Option<&'static str> {
    let now_ms = broca_core::clock::epoch_millis().unwrap_or(0);
    if view.operations.queue.iter().any(|pending| {
        let stored_result = pending.waits_for_run == Some(true)
            && pending
                .send_id
                .as_deref()
                .is_some_and(crate::late_results_puller::is_notice_send_id);
        !stored_result && !pending.expired_at(now_ms)
    }) {
        Some("send_queued")
    } else if view
        .operations
        .run
        .as_ref()
        .and_then(|run| run.open_batch.as_ref())
        .is_some_and(|batch| batch.calls.iter().any(|call| call.held.is_some()))
    {
        Some("approval_open")
    } else if view
        .operations
        .run
        .as_ref()
        .is_some_and(|run| run.finished.is_none())
    {
        Some(broca_wire::agent_data::busy::reason_codes::RUN_ACTIVE)
    } else {
        None
    }
}

/// The run id from the session view used to determine the busy reason.
pub fn store_busy_run_id<B: broca_session_store::backend::SessionBackend>(
    view: &Session<B>,
    reason: Option<&str>,
) -> Option<RunId> {
    if reason == Some(broca_wire::agent_data::busy::reason_codes::RUN_ACTIVE) {
        view.operations
            .run
            .as_ref()
            .map(|run| RunId(run.run_id.clone()))
    } else {
        None
    }
}
