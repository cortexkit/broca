//! The store actor's import commands: a head's file-source import into the empty session, and
//! installing the compaction provider's first view of the imported history.

use broca_session_store::backend::SessionBackend;
use broca_session_store::record::{Record, ViewApplied};
use broca_session_store::session::SessionError;
use broca_wire::head_import::InstallViewReply;

use super::{border::CutRefusal, StoreActor};
use crate::executor::ModelFactsError;
use crate::store_import::{
    delete_sources, newest_of_entry, page_moves, payload_digest, read_source, reply_of,
    seed_with_source_map, ImportCommand, ImportRefusal, InstallViewCommand, SeedFacts,
    StoreCommand, StoreOutcome,
};
use crate::store_import_stage::ImportStaging;

/// What an import's command says of its seed besides its history.
struct ImportFacts<'a> {
    params: &'a broca_wire::head_import::FileImportParams,
    principal: &'a broca_protocol::BindPrincipal,
    scope: Option<&'a broca_protocol::SessionScope>,
    now_ms: u64,
    move_setup: Option<(
        &'a crate::store_import::move_list::SourceMap,
        crate::store_import::MoveSetup,
    )>,
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Serves a command only this storage serves. Returns the outcome, and whether the actor
    /// must go away: after a failed write the session is poisoned, and the next open reloads it.
    pub(super) async fn store_command(&mut self, command: StoreCommand) -> (StoreOutcome, bool) {
        if let Some(active) = &self.run {
            super::warn_refusal(
                &self.key,
                Some(&active.run_id.0),
                "refuse import commands while a run is active",
                "session is busy",
            );
            return (
                StoreOutcome::Refused(ImportRefusal::new(
                    "session_busy",
                    "This session is busy. Try again after its current run ends.",
                )),
                false,
            );
        }
        match command {
            StoreCommand::Import(command) => {
                // A call asking for a page of the move list gets that page of whichever reply the
                // import answers: a new import's, or the receipt's on a repeat.
                let page = command.params.moves_from;
                let (outcome, retire) = self.import(*command).await;
                let outcome = match (outcome, page) {
                    (StoreOutcome::Imported(reply), Some(from)) => match page_moves(reply, from) {
                        Ok(reply) => StoreOutcome::Imported(reply),
                        Err(refusal) => StoreOutcome::Refused(refusal),
                    },
                    (outcome, _) => outcome,
                };
                (outcome, retire)
            }
            StoreCommand::MoveIn(command) => self.move_in(*command).await,
            StoreCommand::InstallView(command) => (self.install_view(*command).await, false),
            StoreCommand::RecordExport(command) => self.record_export(*command).await,
            StoreCommand::ReleasePackage(package_id) => self.release_package(package_id).await,
            // Served by the command loop, which applies a view while a run runs too.
            StoreCommand::ApplyView(_) => {
                tracing::error!(session = ?self.key, error = "session.apply_view reached the import commands", "misrouted request to apply a view");
                (
                    StoreOutcome::Refused(ImportRefusal::new(
                        "internal_error",
                        "broca could not apply the update to this session. Retrying won't help.",
                    )),
                    false,
                )
            }
        }
    }

    /// Whether the session holds nothing but what creating and opening it wrote: no run, no
    /// message, nothing queued and no view. A crash between a session's creation and an
    /// import's batch leaves such a session, and the import's retry writes into it.
    pub(super) fn empty(&self) -> bool {
        let operations = &self.session.operations;
        let conversation = &self.session.conversation;
        operations.run.is_none()
            && operations.owner.episodes == 0
            && operations.owner.opened_plan.is_none()
            && operations.queue.is_empty()
            && operations.view_accepted.is_none()
            && conversation.placed + 1 == conversation.first_ordinal()
            && conversation.open_tool_turn().is_none()
    }

    fn incarnation(&self) -> String {
        broca_session_store::codec::hex(&self.session.head().served_incarnation().0)
    }

    /// The reply this session's import kept.
    async fn stored_reply(&self) -> StoreOutcome {
        match self.session.import_receipt().await {
            Ok(Some(receipt)) => self.reply_from_receipt(&receipt).await,
            Ok(None) => StoreOutcome::Refused(ImportRefusal::new(
                "session_exists",
                "the session exists and holds no import",
            )),
            Err(error) => {
                super::warn_refusal(&self.key, None, "read the session's import receipt", error);
                StoreOutcome::Refused(ImportRefusal::new(
                    "session_needs_recovery",
                    "broca could not read this session's previous import. Wait for the session to recover before trying again.",
                ))
            }
        }
    }

    /// The provider prepared the first view for this pair of model and preset. Check it after
    /// owner admission but before any send record can be appended.
    pub(super) async fn check_move_start(
        &self,
        request: &broca_protocol::request::SubmissionRequest,
        plan: Option<&crate::actor::SendPlan>,
    ) -> Result<(), crate::actor::SendOutcome> {
        self.check_import_selection(
            &request.model.provider_module_id,
            &request.model.model_id,
            request.variant.as_deref(),
            plan.and_then(|plan| plan.manifest.as_deref()),
        )
        .await
    }

    /// Opening a plan without a message must respect the same sealed selection as a send.
    pub(super) async fn check_import_selection(
        &self,
        provider: &str,
        model_id: &str,
        variant: Option<&str>,
        manifest: Option<&broca_records::record::PlanManifest>,
    ) -> Result<(), crate::actor::SendOutcome> {
        use crate::actor::SendOutcome;
        let receipt = self.session.import_receipt().await.map_err(|error| {
            super::warn_refusal(&self.key, None, "check the sealed move's first send", error);
            SendOutcome::Transient("broca could not read this import's sealed settings".into())
        })?;
        // A package's import doesn't say which variant the chat goes on with, so any may.
        let any_variant = receipt
            .as_ref()
            .is_some_and(|receipt| receipt.shape == crate::move_in::RECEIPT_SHAPE);
        let Some(seal) = receipt.and_then(|receipt| receipt.sealed_move) else {
            return Ok(());
        };
        let preset = manifest
            .and_then(|manifest| broca_core::compaction::item(manifest).ok().flatten())
            .and_then(|(_, preset, ..)| preset);
        if provider == seal.provider
            && model_id == seal.model
            && (any_variant || variant == seal.variant.as_deref())
            && preset.as_deref() == Some(&seal.preset)
        {
            return Ok(());
        }
        let model = (!provider.is_empty() && !model_id.is_empty()).then(
            || serde_json::json!({"provider": provider, "model": model_id, "variant": variant}),
        );
        Err(SendOutcome::MoveModelMismatch(serde_json::json!({
            "sealed": {"preset": seal.preset, "model": {"provider": seal.provider, "model": seal.model, "variant": seal.variant}},
            "sent": {"preset": preset, "model": model},
        })))
    }

    /// Imported inputs and their entry facts are immutable. Read the receipt's last imported
    /// ordinal, never the current session head, so views and later owner runs cannot change the
    /// import's newest. Reprojection also supports receipts written before newest was served.
    async fn reply_from_receipt(
        &self,
        receipt: &broca_session_store::record::ImportReceipt,
    ) -> StoreOutcome {
        // The import wrote the session's first messages.
        let newest = self.session.first_ordinal() - 1 + receipt.imported_messages;
        let expected = receipt.moves.iter().find(|row| row.ordinal == Some(newest));
        let entries = match self.session.entries(newest, 1).await {
            Ok(entries) => entries,
            Err(error) => {
                super::warn_refusal(&self.key, None, "read the import's newest entry", error);
                return StoreOutcome::Refused(ImportRefusal::new(
                    "session_needs_recovery",
                    "broca could not read the last message imported into this session. Wait for the session to recover before trying again.",
                ));
            }
        };
        let Some(entry) = entries.first().filter(|entry| {
            entry.ordinal == newest
                && entry
                    .state
                    .facts
                    .as_ref()
                    .is_some_and(|facts| expected.is_some_and(|row| row.mid == facts.mid))
        }) else {
            super::warn_refusal(
                &self.key,
                None,
                "look up the last imported entry",
                "the import's newest entry is no longer retained under its recorded id",
            );
            return StoreOutcome::Refused(ImportRefusal::new(
                "session_needs_recovery",
                "The last message imported into this session is no longer available. Retrying won't help.",
            ));
        };
        let newest = match newest_of_entry(entry) {
            Ok(newest) => newest,
            Err(refusal) => return StoreOutcome::Refused(refusal),
        };
        match reply_of(
            receipt,
            self.session.operations.history_version,
            self.incarnation(),
            newest,
        ) {
            Ok(reply) => StoreOutcome::Imported(reply),
            Err(refusal) => StoreOutcome::Refused(refusal),
        }
    }

    /// Refuses an import that its caller may not make: only the owner of the route's scope brings
    /// a session into being with it.
    pub(super) async fn admit_importer(
        &self,
        principal: &broca_protocol::BindPrincipal,
        scope: Option<&broca_protocol::SessionScope>,
    ) -> Result<(), Box<StoreOutcome>> {
        // The import makes its principal the session's first owner, so it meets the scope
        // reservation as a first send does: only the scope whose stamped bind reserved the
        // session's address may import into it. An unreadable reservation refuses, transiently.
        let reservation = self
            .scope_reservation()
            .await
            .map_err(|error| Box::new(StoreOutcome::Transient(error)))?;
        let reserved = broca_core::SessionOwnershipV1 {
            reservation,
            ..Default::default()
        };
        broca_core::scope_admission::check_reserved_scope(&reserved, Some(principal), scope)
            .map_err(|refused| Box::new(StoreOutcome::ScopeRefused(refused)))?;
        // Only the session's would-be owner imports, on a route scoped to it: the import makes
        // that principal the session's owner.
        let refused = match scope {
            Some(scope) if scope.owner == *principal => return Ok(()),
            Some(_) => ImportRefusal::new(
                "owner_required",
                "only the owner of the route's scope may import into its session",
            ),
            None => ImportRefusal::new("scope_required", "an import arrives on a scoped route"),
        };
        Err(Box::new(StoreOutcome::Refused(refused)))
    }

    async fn import(&mut self, command: ImportCommand) -> (StoreOutcome, bool) {
        let ImportCommand {
            params,
            principal,
            scope,
            roots,
            now_ms,
        } = command;
        let digest = payload_digest(&params);
        // The receipt survives source deletion and the first real owner run, whose start
        // replaces the seed as the session's admitting episode.
        if self.session.operations.imported_ids.is_some() {
            let receipt = match self.session.import_receipt().await {
                Ok(Some(receipt)) => receipt,
                other => {
                    super::warn_refusal(&self.key, None, "read the import receipt", other);
                    return (
                        StoreOutcome::Refused(ImportRefusal::new(
                            "session_needs_recovery",
                            "broca could not read this session's previous import. Wait for the session to recover before trying again.",
                        )),
                        false,
                    );
                }
            };
            if receipt.import_id == params.import_id {
                if receipt.digest != digest {
                    return (
                        StoreOutcome::Refused(ImportRefusal::new(
                            "send_id_reuse",
                            "import_id names an import of another payload",
                        )),
                        false,
                    );
                }
                return (self.stored_reply().await, false);
            }
        }
        if !self.empty() {
            return (
                StoreOutcome::Refused(ImportRefusal::new(
                    "session_exists",
                    "an import creates its session, which already exists",
                )),
                false,
            );
        }
        if let Err(refused) = self.admit_importer(&principal, scope.as_ref()).await {
            return (*refused, false);
        }
        let read = {
            let params = params.clone();
            let roots = std::sync::Arc::clone(&roots);
            tokio::task::spawn_blocking(move || read_source(&params, &roots)).await
        };
        let (sources, history) = match read {
            Ok(Ok(read)) => read,
            Ok(Err(refusal)) => return (StoreOutcome::Refused(refusal), false),
            Err(error) => {
                super::warn_refusal(&self.key, None, "the import source reader stopped", error);
                return (
                    StoreOutcome::Refused(ImportRefusal::new(
                        "import_source_unreadable",
                        "broca could not read the conversation you want to import. Try again.",
                    )),
                    false,
                );
            }
        };
        let move_setup = if let Some(request) = params.move_list.as_ref() {
            let Some(source) = sources.move_source.as_ref() else {
                return (
                    StoreOutcome::Refused(
                        ImportRefusal::new("invalid_params", "move_list has no source coordinates")
                            .with_detail(serde_json::json!({"field": "move_list"})),
                    ),
                    false,
                );
            };
            if request.reader.is_empty() || request.preset.is_empty() {
                return (
                    StoreOutcome::Refused(ImportRefusal::new(
                        "invalid_params",
                        "move_list requires a reader module and a preset",
                    )),
                    false,
                );
            }
            match self.executor.move_setup(request).await {
                Ok(setup) => Some((source, setup)),
                // Refused for good, the caller would give up a move that works in a moment.
                Err(ModelFactsError::NotYet(message)) => {
                    return (StoreOutcome::Transient(message), false)
                }
                Err(ModelFactsError::NoSuchModel(message)) => {
                    return (
                        StoreOutcome::Refused(
                            ImportRefusal::new("invalid_params", message)
                                .with_detail(serde_json::json!({"field": "move_list.model"})),
                        ),
                        false,
                    )
                }
            }
        } else {
            None
        };
        // The import is written into a replacement of this empty session in a private staging
        // folder, in as many batches as it needs, and published whole over it (see
        // `store_import_stage`).
        let Some(staging) = self.import_staging.clone() else {
            tracing::error!(session = ?self.key, error = "this session has nowhere to stage an import", "import staging unavailable");
            return (
                StoreOutcome::Refused(ImportRefusal::new(
                    "internal_error",
                    "broca cannot import into this session. Retrying won't help.",
                )),
                false,
            );
        };
        let attempt = broca_session_store::codec::hex(&broca_session_store::keys::random_id().0);
        let facts = ImportFacts {
            params: &params,
            principal: &principal,
            scope: scope.as_ref(),
            now_ms,
            move_setup,
        };
        let written = self
            .import_staged(staging.as_ref(), &attempt, history, facts)
            .await;
        // A published attempt's staging folder holds nothing more, and a failed one's is never
        // published.
        staging.discard(&attempt);
        let receipt = match written {
            Ok(receipt) => receipt,
            Err((refusal, exit)) => return (StoreOutcome::Refused(refusal), exit),
        };
        delete_sources(&roots, params.source.harness, &sources);
        (self.reply_from_receipt(&receipt).await, false)
    }

    /// Writes the import of `history` into a replacement of this session staged as `attempt`,
    /// then publishes it over this session and takes the published session in. Returns the
    /// import's receipt, or the refusal and whether the actor must go away: once publishing has
    /// begun, the session on disk may be either one, and the next open reads which.
    async fn import_staged(
        &mut self,
        staging: &dyn ImportStaging<B>,
        attempt: &str,
        history: ck_session_import::head::HeadHistory,
        facts: ImportFacts<'_>,
    ) -> Result<broca_session_store::record::ImportReceipt, (ImportRefusal, bool)> {
        let key = self.key.clone();
        let write_failed = |error: String| {
            super::warn_refusal(&key, None, "write an import", error);
            write_failed()
        };
        let refused = |error: SessionError| match error {
            SessionError::Media(media) => {
                super::warn_refusal(&key, None, "store media from an import", media);
                ImportRefusal::new("import_media_refused", "broca could not save an attachment from this import. Try again. If it keeps failing, broca's log has the cause.")
            }
            other => write_failed(format!("{other:?}")),
        };
        // Until the publication, nothing is written to the live session, so it stays as it
        // was, and the actor goes on serving it.
        let backend = staging
            .begin(attempt)
            .map_err(|error| (write_failed(error), false))?;
        let mut staged = self
            .session
            .stage_replacement(backend, (self.now_ms)(), None)
            .await
            .map_err(|error| (refused(error), false))?;
        let prefix = staged.message_id_prefix();
        let mut seed = seed_with_source_map(
            history,
            &SeedFacts {
                params: facts.params,
                principal: facts.principal,
                scope: facts.scope,
                now_ms: facts.now_ms,
                prefix: &prefix,
                first_seq: staged.next_seq(),
                first_ordinal: staged.first_ordinal(),
                tag_before: staged.tag_before(),
            },
            facts.move_setup.as_ref().map(|(source, _)| *source),
        )
        .map_err(|refusal| (refusal, false))?;
        let move_list = if let Some(move_setup) = facts.move_setup {
            let (meta, bytes) = crate::store_import::move_list::seal(
                &key,
                facts
                    .params
                    .move_list
                    .as_ref()
                    .expect("only a list import resolves its Setup"),
                move_setup,
                &seed,
                facts.now_ms,
                facts.params.tag_floor.unwrap_or(0).max(staged.tag_before()),
                (
                    staged.head().appends_in_conversation.unwrap_or(false),
                    staged.first_ordinal(),
                ),
            )
            .map_err(|refusal| (refusal, false))?;
            seed.receipt.sealed_move = Some(meta);
            Some(bytes)
        } else {
            None
        };
        let prepared = staged
            .prepare_import(
                &seed.records,
                seed.media,
                seed.ids,
                &seed.receipt,
                move_list.as_deref(),
            )
            .await
            .map_err(|error| (refused(error), false))?;
        self.import_step("before_first_batch").await;
        let mut batches = prepared.records.chunks(self.import_batch).peekable();
        while let Some(batch) = batches.next() {
            staged
                .append_import_batch(&prepared, batch)
                .await
                .map_err(|error| (refused(error), false))?;
            if batches.peek().is_some() {
                self.import_step("between_batches").await;
            }
        }
        self.import_step("after_last_batch").await;
        drop(staged);
        self.publish_staged(staging, attempt).await?;
        Ok(seed.receipt)
    }

    /// Publishes what `attempt` staged over this session and takes the published session in. An
    /// error says whether the actor must go away: once publishing has begun, the session on disk
    /// may be either one, and the next open reads which.
    pub(super) async fn publish_staged(
        &mut self,
        staging: &dyn ImportStaging<B>,
        attempt: &str,
    ) -> Result<(), (ImportRefusal, bool)> {
        let addr = self.session.address().clone();
        if let Err(error) = staging
            .publish(attempt, &addr, self.session.head_version())
            .await
        {
            // The head may have been replaced before the failure, so this writer's session may
            // no longer be the stored one: the actor goes away, and the next open reads which
            // it is. Nor may its close delete the session as one it created and left untouched.
            self.created = None;
            super::warn_refusal(&self.key, None, "write an import", error);
            return Err((write_failed(), true));
        }
        self.import_step("after_publish").await;
        let triple = self.session.head().triple.clone();
        let published = staging.load(addr, &triple).await.map_err(|error| {
            self.created = None;
            super::warn_refusal(&self.key, None, "load the published import", error);
            (
                ImportRefusal::new(
                    "session_needs_recovery",
                    "broca could not read the session it imported. Wait for the session to recover before trying again.",
                ),
                true,
            )
        })?;
        self.session.replace_with(published);
        // The published session is a new history, which the index of the empty one it replaced
        // never saw: the index starts again from what the published session's open hands over.
        self.reopen_media().await;
        Ok(())
    }

    /// Where a test stops an import as a crash would; nothing outside tests.
    pub(super) async fn import_step(&self, _step: &'static str) {
        #[cfg(test)]
        if let Some(cut) = &self.import_cut {
            cut.hold(_step).await;
        }
    }

    /// Records the compaction provider's view of an imported session as the view the session
    /// applies, version 1, before its first step. Its owner calls this once the provider has
    /// taken the moved head in, so the first Setup reports the view the head's provider already
    /// applies, and the first request carries its history head and cut. Refused once the
    /// session has run a step, and for a session that isn't an import.
    async fn install_view(&mut self, command: InstallViewCommand) -> StoreOutcome {
        let refuse = |code: &'static str, message: &str| {
            StoreOutcome::Refused(ImportRefusal::new(code, message))
        };
        let operations = &self.session.operations;
        if operations.imported_ids.is_none() {
            return refuse(
                "install_view_refused",
                "only an imported session takes an installed view",
            );
        }
        let owner = operations.owner.first_principal.as_ref().and_then(|owner| {
            serde_json::from_value::<broca_protocol::BindPrincipal>(owner.clone()).ok()
        });
        if owner.as_ref() != Some(&command.principal) {
            return refuse("owner_required", "only the session's owner installs a view");
        }
        let seeded_only = operations.owner.episodes == 1
            && operations
                .run
                .as_ref()
                .and_then(|run| run.start.as_ref())
                .is_some_and(|start| start.seeded == Some(true));
        if !seeded_only {
            return refuse(
                "install_view_refused",
                "the session has run a step, so its view comes from its compaction provider",
            );
        }
        if let Some(sent) = command.tag_checkpoint {
            let expected = match broca_session_store::placement::lifetime_tag_high(
                &self.session.conversation,
                operations,
            ) {
                Ok(expected) => expected,
                Err(error) => {
                    super::warn_refusal(
                        &self.key,
                        None,
                        "check the imported tag checkpoint",
                        error,
                    );
                    return refuse(
                        "session_needs_recovery",
                        "broca could not read this import's tag checkpoint",
                    );
                }
            };
            // A chat that moved here before anything of it was sealed has no number before its first
            // message, and its provider says 0.
            let begins_here =
                self.session.session_start().is_some() && self.session.border().is_none();
            if sent != expected && !(sent == 0 && begins_here) {
                return StoreOutcome::Refused(
                    ImportRefusal::new(
                        "tag_checkpoint_mismatch",
                        "tag_checkpoint differs from the imported history's highest part number",
                    )
                    .with_detail(serde_json::json!({"expected": expected, "sent": sent})),
                );
            }
        }
        let received = match broca_core::compaction_v2::received::ReceivedView::parse(&command.view)
        {
            Ok(received) => received,
            Err(error) => {
                super::warn_refusal(
                    &self.key,
                    None,
                    "parse a compaction view from an install request",
                    error,
                );
                return refuse(
                    "invalid_params",
                    "The requested update is not a valid compaction view. Correct it and try again.",
                );
            }
        };
        let view = received.view();
        if !view.verify() {
            return refuse("invalid_params", "view's checksum doesn't match its edits");
        }
        if view.version != 1 {
            return refuse(
                "invalid_params",
                "an installed view is the session's first, version 1",
            );
        }
        if let Err(refused) = self.check_cut(view).await {
            return match refused {
                CutRefusal::BeforeBorder(moved_through) => StoreOutcome::Refused(
                    ImportRefusal::new(
                        "cut_before_move",
                        "the view has no cut, or cuts before the messages this session was given",
                    )
                    .with_detail(serde_json::json!({"moved_through": moved_through})),
                ),
                CutRefusal::Unreadable(refusal) => {
                    StoreOutcome::Refused(super::border::unreadable(refusal))
                }
                CutRefusal::Storage(error) => {
                    super::warn_refusal(&self.key, None, "find an installed view's cut", error);
                    refuse(
                        "session_needs_recovery",
                        "broca could not read the imported conversation. Wait for the session to recover before trying again.",
                    )
                }
            };
        }
        // The view must fit the imported history as its provider read it: every message and
        // part it names is one the import wrote, by its source id. Rendering filters out an edit
        // naming a message it doesn't hold, so a view naming an id the import never had would
        // otherwise lose that edit silently.
        let entries = match self.fits_history(view).await {
            Ok(entries) => entries,
            Err(message) => return refuse("invalid_params", &message),
        };
        let reply = InstallViewReply {
            version: view.version,
            checksum: view.checksum.to_string(),
        };
        // A retry of the same install is answered as the first was.
        if let Some(applied) = &self.session.operations.view_applied {
            return if applied.view.version == reply.version
                && applied.view.checksum == reply.checksum
            {
                StoreOutcome::ViewInstalled(reply)
            } else {
                refuse(
                    "install_view_refused",
                    "the session already applies another view",
                )
            };
        }
        // An installed view names no provider that handed it over: no `session.apply_view`
        // accepted it.
        let view_record = match broca_session_loop::compaction::view_record(None, &received, None) {
            Ok(record) => record,
            Err(error) => return refuse("invalid_params", &error),
        };
        let carry = vec![
            view_record,
            // No step has run: the view is the one the session's first step applies.
            Record::ViewApplied(ViewApplied {
                step_id: 0,
                version: reply.version,
                checksum: reply.checksum.clone(),
                head_kept: None,
            }),
        ];
        // The cut's marker, as the first step would write it when it applies the view
        // (`State::recover_marker`), so the history before the cut is sealed now rather than at
        // the first step: until then every open and read of the session would hold all of it.
        let tag_before = self.session.border().map(|border| border.tag_checkpoint);
        let marker = cut_marker(view, &entries, tag_before, &self.key);
        let mut records = carry.clone();
        records.extend(marker.clone().map(Record::Marker));
        if let Err(error) = self.session.append(&records, true).await {
            super::warn_refusal(&self.key, None, "write the installed view", error);
            return refuse(
                "install_view_failed",
                "broca could not save this session's update. Try again.",
            );
        }
        // A cut at the border keeps every message of the session, so there is nothing to seal.
        let first = self.session.first_ordinal();
        if let Some(marker) = marker.filter(|marker| marker.first_kept_ordinal > first) {
            // The image index is brought up to every record now, so the seal saves it: an
            // imported head seals again only at its provider's next cut, and until a seal saves
            // the index, each opening of the session builds it again from every record before
            // its first request can go out.
            self.media_current_now().await;
            // The view is installed whether or not the seal succeeds; a session left unsealed
            // is sealed at its first step instead.
            if let Err(error) = broca_session_loop::compaction::seal_installed_cut(
                &mut self.session,
                marker.first_kept_ordinal,
                &carry,
                (self.now_ms)(),
            )
            .await
            {
                tracing::warn!(
                    session = %self.session.address().0,
                    ?error,
                    "an installed view's cut could not be sealed; the first step seals it"
                );
            }
        }
        StoreOutcome::ViewInstalled(reply)
    }

    /// Whether `view` fits the session's history as a compaction provider reads it: each
    /// message, part and anchor it names is one the history holds. The refusal names what
    /// doesn't fit.
    ///
    /// Only what the view can reach is read and projected: the entries its edits name, the
    /// entries after its cut, and back from the cut to the nearest entry with a numbered part,
    /// which [`cut_marker`] takes its numbering from. Everything else before the cut is dropped
    /// unseen, as it is when a step plans the view over its window. Projecting the whole history
    /// instead hashed every part of an imported history with hundreds of thousands of messages,
    /// about 12 s for 398k.
    async fn fits_history(
        &self,
        view: &broca_core::compaction_v2::protocol::view::View,
    ) -> Result<Vec<broca_core::compaction_v2::protocol::read::Entry>, String> {
        use broca_core::compaction_v2::protocol::view::{EditOp, InsertAt};
        let read_error = |error| {
            super::warn_refusal(
                &self.key,
                None,
                "read imported history for an installed view",
                error,
            );
            "broca could not read the imported conversation. Try again. If it keeps failing, broca's log has the cause.".to_owned()
        };
        let project = |stored: &[broca_session_store::session::StoredEntry]| {
            stored
                .iter()
                .map(broca_session_loop::entries::project)
                .collect::<Result<Vec<_>, _>>()
        };
        // An imported tool turn's results can span several rows: each read gives the projection
        // all of them, as `session.entries` does.
        let joined = |stored| broca_session_loop::entries::join_split_turns(&self.session, stored);
        let named: Vec<String> = view
            .edits
            .iter()
            .filter_map(|edit| match &edit.op {
                EditOp::Drop { mid, .. } | EditOp::Replace { mid, .. } => Some(mid.clone()),
                EditOp::Cut { through } => Some(through.clone()),
                EditOp::Insert {
                    at: InsertAt::Before(mid),
                    ..
                } => Some(mid.clone()),
                _ => None,
            })
            .collect();
        let entries = project(
            &joined(
                self.session
                    .entries_by_mid(&named)
                    .await
                    .map_err(read_error)?,
            )
            .await
            .map_err(read_error)?,
        )?;
        let mut entries = crate::chat_border::with_border(&self.session, entries);
        let cut = view.edits.iter().find_map(|edit| match &edit.op {
            EditOp::Cut { through } => entries
                .iter()
                .find(|entry| &entry.mid == through)
                .map(|entry| entry.ordinal),
            _ => None,
        });
        let first = self.session.first_ordinal();
        let kept_from = cut.map_or(first, |ordinal| ordinal + 1);
        let placed = self.session.conversation.placed;
        if let Some(cut) = cut {
            // Part numbers only grow with the history, so the nearest numbered entry at or
            // before the cut holds the highest number the cut drops.
            let mut before = cut;
            while before > first
                && !entries.iter().any(|entry| {
                    entry.ordinal <= cut && entry.parts.iter().any(|p| p.tag.is_some())
                })
            {
                #[cfg(test)]
                LOOKBACKS.with(|reads| reads.set(reads.get() + 1));
                let from = before.saturating_sub(NUMBERED_LOOKBACK).max(first);
                let read = self
                    .session
                    .entries(from, (before - from) as usize)
                    .await
                    .map_err(read_error)?;
                let read = joined(read).await.map_err(read_error)?;
                entries.extend(project(&read)?);
                before = from;
            }
        }
        entries.retain(|entry| entry.ordinal < kept_from);
        if kept_from <= placed {
            let kept = self
                .session
                .entries(kept_from, (placed + 1 - kept_from) as usize)
                .await
                .map_err(read_error)?;
            let kept = joined(kept).await.map_err(read_error)?;
            entries.extend(project(&kept)?);
        }
        entries.sort_by_key(|entry| entry.ordinal);
        entries.dedup_by_key(|entry| entry.ordinal);
        cortexkit_compaction_view::render::plan(&entries, &view.edits)
            .map_err(|error| {
                super::warn_refusal(&self.key, None, "check an installed view against imported history", error);
                "The update names messages or attachments that do not match the imported conversation. Correct it and try again.".to_owned()
            })?;
        Ok(entries)
    }
}

fn write_failed() -> ImportRefusal {
    ImportRefusal::new(
        "import_write_failed",
        "broca could not save this import. Try again.",
    )
}

/// How many entries [`StoreActor::fits_history`] reads back at a time from a cut whose own
/// entry has no numbered part.
const NUMBERED_LOOKBACK: u64 = 64;

#[cfg(test)]
thread_local! {
    /// How many times [`StoreActor::fits_history`] read back from a cut on this thread.
    pub(super) static LOOKBACKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The marker of `view`'s cut over `entries`, the session's compaction entries in order: the
/// entry after the one the cut goes through is the first kept, and the provider's numbering
/// resumes after the highest part number up to the cut, or after `tag_before`, the highest one of
/// the chat's earlier parts, when no entry up to the cut has one. `None` when the view cuts
/// nothing, or cuts through the newest entry, whose next message has no id yet.
fn cut_marker(
    view: &broca_core::compaction_v2::protocol::view::View,
    entries: &[broca_core::compaction_v2::protocol::read::Entry],
    tag_before: Option<u64>,
    key: &broca_protocol::BindIdentity,
) -> Option<broca_session_store::record::Marker> {
    use broca_core::compaction_v2::protocol::view::EditOp;
    let through = view.edits.iter().find_map(|edit| match &edit.op {
        EditOp::Cut { through } => Some(through),
        _ => None,
    })?;
    let position = entries.iter().position(|entry| &entry.mid == through)?;
    let next = entries.get(position + 1)?;
    let checkpoint = entries[..=position]
        .iter()
        .flat_map(|entry| &entry.parts)
        .filter_map(|part| part.tag)
        .max()
        .or(tag_before)
        .unwrap_or(0);
    Some(broca_session_store::record::Marker {
        view_version: view.version,
        first_kept_mid: next.mid.clone(),
        first_kept_ordinal: next.ordinal,
        checkpoint,
        harness: Some(key.harness.clone()),
        session: Some(key.session.clone()),
    })
}
