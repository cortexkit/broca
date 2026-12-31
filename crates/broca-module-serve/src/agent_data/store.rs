use super::*;
use broca_module::move_files::{
    store::{
        failure, failure_with_format, harness_freeze_refusal, import_receipt_invalid, not_carried,
        reader_too_old, staging_mismatch, store_busy, store_busy_run_id, HARNESS_FREEZE_BUSY,
        NOT_CARRIED,
    },
    LocalDivergence,
};
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    session::{
        moves::{self, Export},
        Session,
    },
};
use broca_wire::agent_data::errors::RefusalCode;

/// The cut that a plan is for.
#[derive(Clone, Copy)]
pub(super) struct Cut<'a> {
    pub(super) id: &'a str,
    pub(super) refs: &'a Refs,
    /// What a `prepare` says about the rest of the cut.
    pub(super) others: Option<&'a Refs>,
}

pub(super) fn stream_lost(error: impl std::fmt::Debug) -> ErrorBody {
    tracing::warn!(error = ?error, "session move stream copy could not be verified");
    refusal(
        "unavailable",
        "move_stream_lost: cached door prefix or partial frame tail is missing or damaged",
        json!({"reason":"move_stream_lost"}),
    )
}

/// What a cut's completed `import` recorded for each session or part it staged, by the stream that
/// brought it: the end and digest of the sealed stream it checked, read back from the import reply
/// the cut state keeps. Activation installs it only when the door still serves exactly that stream.
pub(super) struct ImportReceipt {
    items: BTreeMap<String, (u64, String)>,
    /// An activation of the cut was already under way, so some of its files may be live.
    resuming: bool,
}

impl ImportReceipt {
    /// The receipt of the import `state` completed, which must name each of the cut's refs
    /// exactly once. The cut's own ref set is used once it has one, else `refs`.
    pub(super) fn recorded(
        state: &broca_module::cut_state::CutState,
        refs: &Refs,
    ) -> Result<Self, ErrorBody> {
        let reply = state
            .replies
            .get(Op::Import.method())
            .ok_or_else(import_receipt_invalid)?;
        let reply: contract::import::ImportReply =
            serde_json::from_value(reply.value.clone()).map_err(|_| import_receipt_invalid())?;
        let mut items = BTreeMap::new();
        for item in reply.items {
            if items
                .insert(item.session_ref, (item.end_offset, item.digest))
                .is_some()
            {
                return Err(import_receipt_invalid());
            }
        }
        let bound = state.refs.as_ref().unwrap_or(refs);
        let wanted: BTreeSet<String> = bound
            .iter()
            .map(|r| contract::stream_ref(&r.ref_kind, &r.r#ref))
            .collect();
        if wanted.len() != bound.iter().count() || !items.keys().eq(&wanted) {
            return Err(import_receipt_invalid());
        }
        Ok(Self {
            items,
            resuming: state
                .intent
                .as_ref()
                .is_some_and(|intent| intent.op == "activate"),
        })
    }
}

impl Driver {
    pub(super) async fn cache_stream(
        &self,
        cut: &str,
        plan: &PlannedSession,
        op: Op,
    ) -> Result<(), ErrorBody> {
        use std::io::Write as _;
        if plan.kind == RefKind::SealedPart {
            return self.keep_part_copy(cut, plan);
        }
        let addr = SessionAddr(broca_core::session_addr(&plan.session));
        let path = self.root.join("session-store-moves/streams").join(&addr.0);
        let _stream = self.streams.lock(&path).await;
        if let Some(prefix) = plan.store_prefix {
            let covered = self
                .door
                .durable_offset(&plan.reference)
                .await
                .map_err(unavailable)?;
            if moves::stream_prefix(&path, covered).map_err(stream_lost)? != prefix {
                return Err(stream_lost("door prefix changed before freeze"));
            }
            // The door's end can have moved since the plan, and its bytes below the end can
            // differ from the copy's; appending to the copy then plans a stream the door won't
            // seal. Only the bytes past `covered` are written below.
            self.check_door_prefix(&plan.reference, &path, covered, op)
                .await?;
            if prefix != 0 {
                let file = std::fs::OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .map_err(unavailable)?;
                file.set_len(prefix)
                    .and_then(|_| file.sync_all())
                    .map_err(unavailable)?;
                if prefix > covered {
                    self.door
                        .export_file(&plan.reference, &path, covered)
                        .await
                        .map_err(unavailable)?;
                }
            }
            let (end, digest) =
                moves::append_stream_file(&path, prefix, &plan.bytes).map_err(stream_lost)?;
            if end != plan.end_offset || digest != plan.digest {
                return Err(stream_lost("source prefix changed"));
            }
            return Ok(());
        }
        let parent = path.parent().unwrap();
        broca_records::move_fence::durable_dir(&self.root, parent).map_err(unavailable)?;
        let temp = path.with_extension(cut);
        let mut file = broca_owner_only::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temp)
            .map_err(unavailable)?;
        let mut offset = 0;
        let mut hash = sha2::Sha256::new();
        use sha2::Digest as _;
        loop {
            let page = self
                .door
                .read(&plan.reference, offset, cut)
                .await
                .map_err(|error| door_failure(op, error).refusal)?;
            if page.stream_end != plan.end_offset
                || page.digest != plan.digest
                || page.from_offset != offset
                || page.end_offset <= offset
            {
                return Err(unavailable(
                    "sealed prefix changed while caching store move",
                ));
            }
            file.write_all(&page.bytes).map_err(unavailable)?;
            hash.update(&page.bytes);
            offset = page.end_offset;
            if offset == plan.end_offset {
                break;
            }
        }
        if broca_session_store::codec::hex(&hash.finalize()) != plan.digest {
            return Err(refusal(
                "digest_mismatch",
                "cached stream differs from sealed prefix",
                Value::Null,
            ));
        }
        file.sync_all().map_err(unavailable)?;
        drop(file);
        std::fs::rename(&temp, &path).map_err(unavailable)?;
        broca_records::move_fence::sync_dir(parent).map_err(unavailable)?;
        Ok(())
    }
    pub(super) async fn incoming_store_plan(
        &self,
        kind: RefKind,
        reference: &str,
        incoming: Incoming,
    ) -> Result<PlannedSession, ErrorBody> {
        let Incoming {
            bytes, end, digest, ..
        } = incoming;
        let frame = moves::last_export(&bytes)
            .map_err(|error| failure_with_format(error, Some((&bytes, b'\n'))))?;
        let header = moves::header(frame)
            .map_err(|error| failure_with_format(error, Some((frame, b'\0'))))?;
        let Some(runtime) = self.store() else {
            return Err(header.deployment_key.map_or_else(
                || unavailable("store runtime unavailable"),
                |id| failure(moves::Error::DeploymentKeyMissing(id)),
            ));
        };
        let session = BindIdentity {
            project_root: header.triple.project_root.clone().into(),
            harness: header.triple.harness.clone(),
            session: header.triple.session.clone(),
        };
        let matches = match kind {
            RefKind::Session => contract::matches_session_ref(
                reference,
                &session.harness,
                &session.project_root.to_string_lossy(),
                &session.session,
            ),
            RefKind::SealedPart => {
                reference == broca_module::move_files::parts::locator_of(&session)
            }
        };
        if !matches {
            return Err(refusal(
                "invalid_request",
                "store triple does not match ref",
                Value::Null,
            ));
        }
        // A session that was left never arrives as one that goes on, nor one that goes on as a
        // part, which nothing here would let run again.
        let left = header.left.as_ref();
        if left.map(|left| left.own_part) != (kind == RefKind::SealedPart).then_some(true) {
            return Err(refusal(
                "invalid_request",
                "store export and ref disagree on whether the session was left",
                Value::Null,
            ));
        }
        let addr = SessionAddr(broca_core::session_addr(&session));
        let export = Export::decode(frame, &addr, runtime.deployment())
            .map_err(|error| failure_with_format(error, Some((frame, b'\0'))))?;
        let (head, _) = export.head(&addr, runtime.deployment()).map_err(failure)?;
        let known = broca_records::floor::KNOWN_FEATURES;
        let unknown: Vec<_> = head
            .features
            .iter()
            .filter(|feature| !known.contains(&feature.as_str()))
            .collect();
        if !unknown.is_empty() {
            return Err(incompatible_version(
                format!("{};features={}", moves::FORMAT, head.features.join(",")),
                format!("{};features={}", moves::FORMAT, known.join(",")),
                "store cut requires unknown reader features",
            ));
        }
        export
            .validate(&addr, runtime.deployment())
            .await
            .map_err(failure)?;
        let checks = super::snapshot::store_snapshot(&export, runtime.deployment())
            .await
            .map_err(unavailable)?;
        if checks != export.checks {
            return Err(refusal(
                "digest_mismatch",
                "store verification digests differ or are missing",
                Value::Null,
            ));
        }
        Ok(PlannedSession {
            store_prefix: None,
            hold: None,
            reference: reference.into(),
            session,
            end_offset: end,
            digest: digest.clone(),
            sealed_digest: Some(digest),
            bytes,
            lineage_id: broca_session_store::codec::hex(&head.session_id.0),
            local_archive: None,
            divergence: None,
            divergence_reason: None,
            busy_run_id: None,
            kind,
        })
    }

    /// The plan to activate `reference`: the cut the door serves, checked against what its import
    /// recorded before anything in it is decoded. A stream that differs from the receipt has
    /// changed since the import. One that matches it was readable by the broca that imported
    /// it, so if this broca can't read it, this broca is the older reader.
    pub(super) async fn activation_plan(
        &self,
        kind: RefKind,
        reference: &str,
        cut: &str,
        receipt: &ImportReceipt,
    ) -> Result<PlannedSession, ErrorBody> {
        let stream = contract::stream_ref(kind.name(), reference);
        let Some((end, digest)) = receipt.items.get(&stream) else {
            return Err(import_receipt_invalid());
        };
        let refused = |error: ErrorBody| match error.code {
            RefusalCode::IncompatibleVersion => reader_too_old(),
            RefusalCode::DigestMismatch => staging_mismatch(receipt.resuming),
            _ => error,
        };
        let page = match kind {
            RefKind::Session => self.door.read(&stream, 0, cut).await,
            RefKind::SealedPart => self.door.read_retained(&stream, cut).await,
        };
        let page = page.map_err(|error| refused(door_failure(Op::Activate, error).refusal))?;
        if page.stream_end != *end || page.digest != *digest {
            return Err(staging_mismatch(receipt.resuming));
        }
        let incoming = match kind {
            RefKind::SealedPart => {
                self.incoming_part_from(&stream, cut, page, Op::Activate)
                    .await
            }
            RefKind::Session if !page.bytes.starts_with(b"broca-store-export/") => {
                return Err(reader_too_old())
            }
            RefKind::Session => self.incoming_store(&stream, cut, page, Op::Activate).await,
        };
        let incoming = incoming.map_err(|error| refused(error.refusal))?;
        self.incoming_store_plan(kind, reference, incoming)
            .await
            .map_err(refused)
    }

    pub(super) async fn store_plan(
        &self,
        reference: &str,
        session: &BindIdentity,
        whole: Cut<'_>,
        op: Op,
        receipt: Option<&ImportReceipt>,
    ) -> Result<Option<PlannedSession>, ErrorBody> {
        let cut = whole.id;
        let Some(runtime) = self.store() else {
            return Ok(None);
        };
        let held = runtime.class_of(session).map_err(unavailable)?;
        let addr = broca_core::session_addr(session);
        if op == Op::Abort
            && (held.is_some()
                || self
                    .root
                    .join("session-store-moves/staging")
                    .join(cut)
                    .join(&addr)
                    .exists()
                || self
                    .root
                    .join("session-store-moves/streams")
                    .join(&addr)
                    .exists())
        {
            return Ok(Some(named_only(RefKind::Session, reference, session)));
        }
        let Some(class) = held else {
            return Ok(None);
        };
        if matches!(op, Op::Import | Op::Activate) {
            if let (Op::Activate, Some(receipt)) = (op, receipt) {
                return self
                    .activation_plan(RefKind::Session, reference, cut, receipt)
                    .await
                    .map(Some);
            }
            let bytes = self
                .incoming(reference, cut, op)
                .await
                .map_err(|error| error.refusal)?;
            return self
                .incoming_store_plan(RefKind::Session, reference, bytes)
                .await
                .map(Some);
        }
        let backend = LocalBackend::for_state_root(class.store_root(&self.root), &self.root);
        let addr = SessionAddr(addr);
        // Before every other reason not to move it, and before anything is written: waiting brings
        // no part of the chat into this cut.
        if op == Op::Prepare {
            let (stored, _) = backend
                .read_stored_head(&addr)
                .map_err(|e| unavailable(format!("{e:?}")))?
                .ok_or_else(|| unavailable("store head missing"))?;
            let (head, _) = broca_session_store::head::open(&stored, runtime.deployment())
                .map_err(|e| unavailable(format!("{e:?}")))?;
            runtime
                .check_carried(session, &head, |wanted| {
                    broca_module::cut_state::cut_holds(whole.refs, whole.others, wanted)
                })
                .map_err(|why| not_carried(op, reference, why))?;
        }
        // A session kept with retention lives in the ephemeral class and is deleted when its
        // deadline passes; a move would keep a copy of it beyond that on another computer.
        if op == Op::Prepare && class == broca_records::session_storage::StorageClass::Ephemeral {
            // Report the harness freeze before the ordinary export policy. An unreadable
            // ephemeral session still cannot be exported.
            if broca_module::store_open::load_stored_view(
                &backend,
                &addr,
                &broca_module::store_open::triple(session),
                runtime.deployment(),
                "agent_data.prepare",
            )
            .await
            .is_ok_and(|view| view.operations.harness_freeze.is_some())
            {
                return Err(harness_freeze_refusal(reference));
            }
            return Err(refusal(
                "not_exportable",
                "retention session must not leave this computer",
                Value::Null,
            ));
        }
        let (stored, current) = backend
            .read_stored_head(&addr)
            .map_err(|e| unavailable(format!("{e:?}")))?
            .ok_or_else(|| unavailable("store head missing"))?;
        #[cfg(test)]
        tests::remove_head_after_read();
        let freeze: Option<broca_records::move_fence::Freeze> =
            broca_records::move_fence::read_json(
                &self
                    .root
                    .join("session-store-moves/fences")
                    .join(&addr.0)
                    .with_extension("moving"),
            )
            .map_err(unavailable)?;
        let mut version = freeze
            .as_ref()
            .and_then(|freeze| freeze.store_head_version)
            .unwrap_or(current);
        // The session went to another computer or into an archive, and this is its old copy.
        let mut left_here = false;
        if freeze.is_none() {
            let (head, _) = broca_session_store::head::open(&stored, runtime.deployment())
                .map_err(|e| unavailable(format!("{e:?}")))?;
            if matches!(
                head.residence,
                broca_session_store::head::Residence::Moved(_)
                    | broca_session_store::head::Residence::Archived(_)
            ) {
                left_here = true;
                for kept in backend
                    .head_versions(&addr)
                    .map_err(|e| unavailable(format!("{e:?}")))?
                    .into_iter()
                    .rev()
                {
                    let bytes = backend
                        .read_head_version(&addr, kept)
                        .map_err(|e| unavailable(format!("{e:?}")))?
                        .ok_or_else(|| {
                            unavailable(format!("kept store head version {kept} missing"))
                        })?;
                    let (head, _) = broca_session_store::head::open(&bytes, runtime.deployment())
                        .map_err(|e| unavailable(format!("{e:?}")))?;
                    if matches!(
                        head.residence,
                        broca_session_store::head::Residence::Local(())
                    ) {
                        version = kept;
                        break;
                    }
                }
            }
        }
        if op == Op::Busy && freeze.is_none() && version == current {
            return self
                .busy_store_plan(reference, session, &backend, &addr, runtime.deployment())
                .await
                .map(Some);
        }
        let mut export =
            Export::pinned(&backend, &addr, version, class.name(), runtime.deployment())
                .await
                .map_err(failure)?;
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
        // The busy check below would refuse this too, but as pending work.
        if op == Op::Prepare && view.operations.harness_freeze.is_some() {
            return Err(harness_freeze_refusal(reference));
        }
        let busy = match op {
            Op::Busy | Op::Prepare => self.busy_reason(session, &view).await?,
            _ => store_busy(&view),
        };
        // A prepare of a session with pending work is refused before any door traffic.
        if let (Op::Prepare, Some(reason)) = (op, busy) {
            return Err(broca_module::move_files::busy(
                vec![broca_module::move_files::busy_ref(
                    RefKind::Session,
                    reference,
                    reason,
                    "source has pending work",
                )],
                "source has pending work",
            ));
        }
        // The move checks travel with the export that `prepare` writes into the move's stream, and
        // working them out reads the whole chat several times. `export` and `release` go by that
        // stream. They need no checks of their own: `store_check` refuses them unless the frozen
        // version, which was read whole above, still has exactly the stream's files, and the same
        // files gave these checks when they were prepared.
        if busy.is_none() && op == Op::Prepare {
            export.checks = super::snapshot::store_snapshot(&export, runtime.deployment())
                .await
                .map_err(unavailable)?;
        }
        let (head, _) = export.head(&addr, runtime.deployment()).map_err(failure)?;
        let cached = self.root.join("session-store-moves/streams").join(&addr.0);
        // A session that never moved has no cached stream; `diverged` compares it by its files.
        let streamless = op == Op::Diverged && !cached.exists();
        let stream = if op == Op::Busy || streamless {
            None
        } else {
            Some(self.streams.lock(&cached).await)
        };
        let (bytes, end_offset, digest, store_prefix) = if op == Op::Busy || streamless {
            // A busy answer names only the session's state, never a stream.
            (Vec::new(), 0, String::new(), None)
        } else if op == Op::Prepare {
            // Prepare reports the digest of the copy up to the door's durable end plus the new
            // export, so the door's bytes below that end must be the copy's: they are checked,
            // and the copy is repaired from the door when they differ. A cut frozen by another
            // move is refused before anything changes, so its copy is left alone.
            let covered = if freeze.as_ref().is_some_and(|freeze| freeze.cut_id != cut) {
                self.door
                    .durable_offset(reference)
                    .await
                    .map_err(unavailable)?
            } else {
                self.planned_door_end(reference, &cached, cut).await?
            };
            let prefix = moves::stream_prefix(&cached, covered).map_err(stream_lost)?;
            let latest = moves::append_stream(&[], &export);
            let (end, digest) =
                moves::planned_stream(&cached, prefix, &latest).map_err(stream_lost)?;
            (latest, end, digest, Some(prefix))
        } else {
            let (bytes, end, digest) =
                moves::stream_file(&cached, super::stream::MOVE_IMPORT_BUDGET)
                    .map_err(stream_lost)?;
            (bytes, end, digest, None)
        };
        drop(stream);
        let mut divergence_reason = busy.map(str::to_owned);
        let divergence = if op == Op::Diverged {
            match self.incoming(reference, cut, op).await {
                Ok(incoming) => {
                    // The cached stream is what the last move here brought or sent. Every move
                    // appends one export to the session's stream, so a cut whose stream starts
                    // with this one holds everything it held: the same cut, or one moving the
                    // session back after it went on elsewhere. The session itself can have gone
                    // on here since, which the stream never shows. So the copy is at the cut only
                    // when the cut's stream passes through the cached stream's end with the same
                    // digest, and the session holds no record past the stream's last export.
                    //
                    // Without a cached stream the two are compared file by file.
                    // The restored copy can contain different records at the same length.
                    // Compare the records to rule out work added here since the restore.
                    let restored = !left_here
                        && freeze.is_none()
                        && head
                            .features
                            .iter()
                            .any(|name| name == broca_records::floor::RESTORE_BOUNDARY_FEATURE);
                    let mut at_cut = if streamless || restored {
                        same_files(
                            &incoming.bytes,
                            &backend,
                            &addr,
                            (class.name(), version),
                            runtime.deployment(),
                            restored,
                        )
                        .await
                    } else {
                        Ok(incoming.frame_ends.iter().any(|(end, frame_digest)| {
                            *end == end_offset && *frame_digest == digest
                        }) && view.next_seq()
                            == exported_next_seq(&bytes, &addr, runtime.deployment()).await?)
                    };
                    // An old copy can fall behind its cached stream: a move back here that was
                    // called off after its import has left the stream it brought. And a copy that
                    // came from a backup has none, or an older one. Such a copy is still at the
                    // cut when the cut holds every record of it, which takes reading both.
                    if left_here && matches!(at_cut, Ok(false)) {
                        at_cut =
                            holds_all_of(&incoming.bytes, &export, &addr, runtime.deployment())
                                .await;
                    }
                    Some(match at_cut {
                        Ok(true) => LocalDivergence::AtCut,
                        Ok(false) => LocalDivergence::Advanced,
                        Err(cause) => {
                            tracing::error!(session_ref = %reference, cut, cause, "agent-data cannot compare the cut with a held ref");
                            divergence_reason = Some(cause);
                            LocalDivergence::Unknown
                        }
                    })
                }
                Err(error) => {
                    let cause = error.unknown_cause.ok_or(error.refusal)?;
                    tracing::error!(session_ref = %reference, cut, cause, "agent-data cannot compare the cut with a held ref");
                    divergence_reason = Some(cause.to_owned());
                    Some(LocalDivergence::Unknown)
                }
            }
        } else {
            None
        };
        Ok(Some(PlannedSession {
            kind: RefKind::Session,
            store_prefix,
            hold: None,
            reference: reference.into(),
            session: session.clone(),
            end_offset,
            digest,
            sealed_digest: None,
            bytes,
            lineage_id: broca_session_store::codec::hex(&head.session_id.0),
            local_archive: None,
            divergence,
            divergence_reason,
            busy_run_id: if op == Op::Busy {
                store_busy_run_id(&view, busy)
            } else {
                None
            },
        }))
    }

    /// Why the session can't move now: its chat went on in another one, a freeze for a harness move,
    /// the work its own state shows, or a call that runs on at its provider and whose result only
    /// this computer can write into the session.
    async fn busy_reason<B: broca_session_store::backend::SessionBackend>(
        &self,
        session: &BindIdentity,
        view: &Session<B>,
    ) -> Result<Option<&'static str>, ErrorBody> {
        if let Some(runtime) = self.store() {
            // Whether a cut holds the chat's parts only its `prepare` can say.
            match runtime.check_not_left(session) {
                Ok(()) => {}
                Err(broca_module::store_open::NotCarried::Unknown(error)) => {
                    return Err(unavailable(error))
                }
                Err(_) => return Ok(Some(NOT_CARRIED)),
            }
        }
        if view.operations.harness_freeze.is_some() {
            return Ok(Some(HARNESS_FREEZE_BUSY));
        }
        if let Some(reason) = store_busy(view) {
            return Ok(Some(reason));
        }
        broca_module::late_results_puller::owes_result(&self.registry, session, view)
            .await
            .map(|owed| owed.then_some("background_job"))
            .map_err(|error| unavailable(format!("{error:?}")))
    }

    /// The plan a `busy` probe needs for a stored session without a machine cut: its state
    /// read from a view of the session's open window. A probe never builds an export, so it
    /// costs what reading the session's window costs, whatever the length of the history behind
    /// it.
    async fn busy_store_plan(
        &self,
        reference: &str,
        session: &BindIdentity,
        backend: &LocalBackend,
        addr: &SessionAddr,
        deployment: &broca_session_store::keys::DeploymentKey,
    ) -> Result<PlannedSession, ErrorBody> {
        let view = broca_module::store_open::load_stored_view(
            backend,
            addr,
            &broca_module::store_open::triple(session),
            deployment,
            "agent_data.busy",
        )
        .await
        .map_err(|e| unavailable(format!("{e:?}")))?;
        let busy = self.busy_reason(session, &view).await?;
        Ok(PlannedSession {
            divergence_reason: busy.map(str::to_owned),
            busy_run_id: store_busy_run_id(&view, busy),
            ..named_only(RefKind::Session, reference, session)
        })
    }
}

/// A plan that says only what `reference` names here, with nothing of what a cut holds: enough to
/// undo a cut, or to say that nothing is going on.
pub(super) fn named_only(kind: RefKind, reference: &str, session: &BindIdentity) -> PlannedSession {
    PlannedSession {
        kind,
        store_prefix: None,
        hold: None,
        reference: reference.into(),
        session: session.clone(),
        end_offset: 0,
        digest: String::new(),
        sealed_digest: None,
        bytes: vec![],
        lineage_id: String::new(),
        local_archive: None,
        divergence: None,
        divergence_reason: None,
        busy_run_id: None,
    }
}

/// The plan `diverged` answers for something held here that can't be read: its divergence unknown.
pub(super) fn unreadable_divergence(
    kind: RefKind,
    reference: &str,
    session: &BindIdentity,
) -> PlannedSession {
    PlannedSession {
        divergence: Some(LocalDivergence::Unknown),
        ..named_only(kind, reference, session)
    }
}

/// Compare in the same storage class as import. A restored chat has an extra record marking
/// the end of the backed-up history, even if nobody has used it since.
async fn same_files(
    stream: &[u8],
    store: &LocalBackend,
    addr: &SessionAddr,
    (class, version): (&str, broca_session_store::backend::Version),
    deployment: &broca_session_store::keys::DeploymentKey,
    restored: bool,
) -> Result<bool, String> {
    let frame = moves::last_export(stream).map_err(|error| format!("{error:?}"))?;
    let incoming = Export::decode(frame, addr, deployment).map_err(|error| format!("{error:?}"))?;
    if incoming.header.class != class {
        return Ok(false);
    }
    let compared = if restored {
        broca_module::move_files::store::accepts_return(&incoming, store, addr, version, deployment)
            .await
    } else {
        incoming
            .matches_pinned(store, addr, version, deployment)
            .await
    };
    compared.map_err(|error| format!("{error:?}"))
}

/// Whether the session that the move stream `stream` brings holds every record of `held`, the copy
/// of it that stayed here.
async fn holds_all_of(
    stream: &[u8],
    held: &Export,
    addr: &SessionAddr,
    deployment: &broca_session_store::keys::DeploymentKey,
) -> Result<bool, String> {
    let frame = moves::last_export(stream).map_err(|error| format!("{error:?}"))?;
    let incoming = Export::decode(frame, addr, deployment).map_err(|error| format!("{error:?}"))?;
    if incoming.header.class != held.header.class {
        return Ok(false);
    }
    incoming
        .continues(held, addr, deployment)
        .await
        .map_err(|error| format!("{error:?}"))
}

/// The sequence number the next record of the session at `addr` would take, as the last export
/// in the move stream `stream` holds it.
async fn exported_next_seq(
    stream: &[u8],
    addr: &SessionAddr,
    deployment: &broca_session_store::keys::DeploymentKey,
) -> Result<u64, ErrorBody> {
    let frame = moves::last_export(stream)
        .map_err(|error| failure_with_format(error, Some((stream, b'\n'))))?;
    let export = Export::decode(frame, addr, deployment)
        .map_err(|error| failure_with_format(error, Some((frame, b'\0'))))?;
    let memory = export.memory(addr, deployment).await.map_err(failure)?;
    let view = Session::view(&memory, addr.clone(), &export.header.triple, deployment)
        .await
        .map_err(|e| unavailable(format!("{e:?}")))?;
    Ok(view.next_seq())
}

#[cfg(test)]
mod tests;
