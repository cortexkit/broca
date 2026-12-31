//! The store actor's side of taking in a chat that ran in another session (`crate::move_in`).

use std::sync::Arc;

use broca_protocol::ModelHandle;
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::{ImportReceipt, ImportedMove};
use broca_session_store::session::SessionError;
use broca_wire::head_import::SealMoveList;
use cortexkit_role_llm_runner::errors;
use cortexkit_role_llm_runner::sealed::{ImportList, ImportReply};

use super::StoreActor;
use crate::executor::ModelFactsError;
use crate::move_in::compare::compare;
use crate::move_in::list;
use crate::move_in::package::{self, Package};
use crate::move_in::parts::Earlier;
use crate::move_in::seed::{self, Importer, Records};
use crate::move_in::{
    check_request, numbering_differs, request_digest, MoveInCommand, MoveInError, RECEIPT_SHAPE,
};
use crate::registry::leaving::may_move_in;
use crate::store_import::{ImportRefusal, MoveSetup, StoreOutcome};
use crate::store_import_stage::ImportStaging;

/// What a try to take the chat in ended with: the error, and whether the actor must go away.
pub(super) type Failed = (MoveInError, bool);

/// What was made of a package before anything is written.
pub(super) struct Prepared {
    package: Arc<Package>,
    earlier: Earlier,
    pub(super) converted: broca_neutral::Converted,
    records: Records,
    gone_media: usize,
    /// For a chat with a compaction provider, what its list is made with beside the messages.
    listing: Option<MoveSetup>,
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Takes in the chat that `command` names, or answers what the same request answered before.
    /// Says also whether the actor must go away, as [`Self::store_command`] does.
    pub(super) async fn move_in(&mut self, command: MoveInCommand) -> (StoreOutcome, bool) {
        let (failed, retire) = match Box::pin(self.try_move_in(command)).await {
            Ok(outcome) => return (outcome, false),
            Err(failed) => failed,
        };
        let outcome = match failed {
            MoveInError::Refused(refusal) => StoreOutcome::Refused(refusal),
            MoveInError::Transient(message) => StoreOutcome::Transient(message),
        };
        (outcome, retire)
    }

    async fn try_move_in(&mut self, command: MoveInCommand) -> Result<StoreOutcome, Failed> {
        let stays = |error: MoveInError| (error, false);
        let request = &command.request;
        check_request(request, &self.key).map_err(|refusal| (refusal.into(), false))?;
        let digest = request_digest(request);
        if !self.empty() {
            // The session is somebody's. Only its owner hears what became of its import, or that
            // it can't take one.
            let ownership = self.ownership().map_err(|error| {
                stays(MoveInError::Transient(format!(
                    "the session's owner could not be read: {error:?}"
                )))
            })?;
            if !may_move_in(&ownership, Some(&command.principal), command.scope.as_ref()) {
                return Err(stays(MoveInError::Refused(ImportRefusal::new(
                    "owner_required",
                    "only the session's owner may do this",
                ))));
            }
        }
        if let Some(receipt) = self.kept_receipt().await.map_err(stays)? {
            if receipt.import_id == request.request_key {
                if receipt.digest != digest {
                    return Err(stays(MoveInError::Refused(ImportRefusal::new(
                        errors::HARNESS_MOVE_KEY_REUSED,
                        "request_key names another import",
                    ))));
                }
                return Ok(StoreOutcome::MovedIn(self.moved_in(&receipt)));
            }
        }
        if !self.empty() {
            return Err(stays(MoveInError::Refused(ImportRefusal::new(
                "session_exists",
                "an import creates its session, which already exists",
            ))));
        }
        let admitted = self.admit_importer(&command.principal, command.scope.as_ref());
        if let Err(refused) = admitted.await {
            return Ok(*refused);
        }
        let Some(staging) = self.import_staging.clone() else {
            tracing::error!(session = ?self.key, error = "this session has nowhere to stage an import", "import staging unavailable");
            return Err(stays(MoveInError::Refused(ImportRefusal::new(
                "internal_error",
                "broca cannot import into this session. Retrying won't help.",
            ))));
        };
        let prepared = self.prepare_move_in(&command).await.map_err(stays)?;
        let gone_media = prepared.gone_media;
        // The names come first: from the moment the session needs a part, nobody may delete it.
        let naming = self.session.address().clone();
        let earlier = &prepared.earlier.beginning.earlier;
        let named = command.parts.name_parts(earlier, &naming).await;
        let named = named.map_err(|error| stays(self.not_written(error)))?;
        self.import_step("after_part_names").await;
        let attempt = broca_session_store::codec::hex(&broca_session_store::keys::random_id().0);
        let written = self
            .move_in_staged(staging.as_ref(), &attempt, &command, prepared, digest)
            .await;
        // A published attempt's staging folder holds nothing more, and a failed one's is never
        // published.
        staging.discard(&attempt);
        drop(named);
        let receipt = written?;
        if gone_media != 0 {
            tracing::warn!(target: "store_import", count = gone_media, "imported a chat with missing media");
        }
        Ok(StoreOutcome::MovedIn(self.moved_in(&receipt)))
    }

    /// Reads the package and everything it needs, and makes the import's records.
    pub(super) async fn prepare_move_in(
        &self,
        command: &MoveInCommand,
    ) -> Result<Prepared, MoveInError> {
        let request = &command.request;
        let model = ModelHandle::new(&request.model.provider, &request.model.model);
        let no_facts = |error: ModelFactsError| match error {
            ModelFactsError::NotYet(message) => MoveInError::Transient(message),
            ModelFactsError::NoSuchModel(message) => {
                ImportRefusal::new(errors::INVALID_PARAMS, message)
                    .with_detail(serde_json::json!({"field": "model"}))
                    .into()
            }
        };
        let form = self.executor.signature_form(&model);
        let form = form.await.map_err(no_facts)?;
        let package = Arc::new(package::read(command.packages.as_ref(), request).await?);
        let sealed = package.header.sealed.as_ref();
        let parts = sealed.map_or(&[][..], |sealed| &sealed.parts);
        let earlier = Earlier::open(command.parts.as_ref(), parts).await?;
        let listing = match &package.header.compaction {
            Some(compaction) => {
                let list = SealMoveList {
                    reader: compaction.provider.clone(),
                    preset: compaction.preset.clone(),
                    model: broca_wire::ModelParams {
                        provider: request.model.provider.clone(),
                        model: request.model.model.clone(),
                        variant: None,
                    },
                    source_map: None,
                };
                let setup = self.executor.move_setup(&list);
                Some(setup.await.map_err(no_facts)?)
            }
            None => None,
        };
        let media = package::read_media(command.packages.as_ref(), &package).await?;
        let gone_media = media.values().filter(|bytes| bytes.is_none()).count();
        let made = {
            let (package, command) = (Arc::clone(&package), command.clone());
            let start = earlier.beginning.start;
            tokio::task::spawn_blocking(move || {
                let request = &command.request;
                let converted = seed::rows(&package, request, start, media, form)?;
                let importer = Importer {
                    principal: &command.principal,
                    scope: command.scope.as_ref(),
                    now_ms: command.now_ms,
                };
                let records = seed::records(&converted, &package, request, &importer)?;
                Ok::<_, MoveInError>((converted, records))
            })
            .await
        };
        let made = made.map_err(|error| MoveInError::Transient(error.to_string()));
        let (converted, records) = made??;
        earlier
            .check_ids(records.ids.iter().map(|(mid, _)| mid.as_str()))
            .await?;
        seed::log_left_out(&converted, &self.key.session);
        Ok(Prepared {
            package,
            earlier,
            converted,
            records,
            gone_media,
            listing,
        })
    }

    /// Writes the import into a replacement of this session staged as `attempt`, checks that the
    /// replacement holds what the package does, and publishes it over this session.
    pub(super) async fn move_in_staged(
        &mut self,
        staging: &dyn ImportStaging<B>,
        attempt: &str,
        command: &MoveInCommand,
        prepared: Prepared,
        digest: String,
    ) -> Result<ImportReceipt, Failed> {
        let stays = |error: MoveInError| (error, false);
        let stored = |error: SessionError| stays(self.not_written(format!("{error:?}")));
        let Prepared {
            package,
            earlier,
            converted,
            records,
            gone_media: _,
            listing,
        } = prepared;
        let backend = staging
            .begin(attempt)
            .map_err(|error| stays(self.not_written(error)))?;
        let beginning = Some(earlier.beginning.clone());
        let mut staged = self
            .session
            .stage_replacement(backend, (self.now_ms)(), beginning)
            .await
            .map_err(stored)?;
        let import = staged
            .prepare_import_without_receipt(&records.records, records.media, records.ids)
            .await
            .map_err(stored)?;
        self.import_step("before_first_batch").await;
        let mut batches = import.records.chunks(self.import_batch).peekable();
        while let Some(batch) = batches.next() {
            staged
                .append_import_batch(&import, batch)
                .await
                .map_err(stored)?;
            if batches.peek().is_some() {
                self.import_step("between_batches").await;
            }
        }
        self.import_step("after_last_batch").await;

        // From here on only what the replacement itself answers counts.
        let first = staged.first_ordinal();
        let entries = crate::store_read::served_compaction_entries(&staged, first, usize::MAX);
        let entries = entries.await.map_err(stored)?;
        if let Err(source_entry) = compare(&package.entries, &converted, &entries) {
            return Err(stays(numbering_differs(source_entry).into()));
        }
        let joined = broca_session_loop::entries::join_split_turns(&staged, entries).await;
        let entries = joined.map_err(stored)?;
        let sealed = match (&package.header.compaction, listing) {
            (Some(compaction), Some(setup)) => {
                let newest = earlier.newest().await.map_err(stays)?;
                let context = list::Context {
                    destination: &self.key,
                    project: command.project.as_ref(),
                    request: &command.request,
                    package: &package,
                    compaction,
                    setup,
                    border: earlier.border().zip(newest),
                    now_ms: command.now_ms,
                };
                let sealed = list::seal(context, &converted, &entries);
                Some(sealed.map_err(|refusal| stays(refusal.into()))?)
            }
            _ => None,
        };
        let (sealed_move, list) = sealed.unzip();
        let receipt = ImportReceipt {
            import_id: command.request.request_key.clone(),
            digest,
            shape: RECEIPT_SHAPE.into(),
            moves: moves(&converted),
            imported_messages: converted.rows.len() as u64,
            dropped_system_messages: 0,
            sealed_move,
            move_id: Some(command.request.move_id.clone()),
        };
        staged
            .store_import_receipt(&receipt, list.as_deref())
            .await
            .map_err(stored)?;
        self.import_step("after_receipt").await;
        drop(staged);
        let published = self.publish_staged(staging, attempt).await;
        published.map_err(|(refusal, retire)| {
            // The publication may have happened although it failed here. The same request asked
            // again finds the chat taken in, or this session still empty, and goes on from there.
            (MoveInError::Transient(refusal.message), retire)
        })?;
        Ok(receipt)
    }

    /// The receipt of the import that this session holds, if one brought its messages.
    async fn kept_receipt(&self) -> Result<Option<ImportReceipt>, MoveInError> {
        self.session.import_receipt().await.map_err(|error| {
            super::warn_refusal(&self.key, None, "read the import receipt", error);
            MoveInError::Transient(
                "broca could not read this session's previous import. Try again.".into(),
            )
        })
    }

    fn not_written(&self, error: String) -> MoveInError {
        super::warn_refusal(&self.key, None, "write a chat that is moved here", error);
        MoveInError::Transient("broca could not save this chat. Try again.".into())
    }

    fn moved_in(&self, receipt: &ImportReceipt) -> ImportReply {
        let list = receipt.sealed_move.as_ref().map(|list| {
            ImportList::new(
                list.id.clone(),
                list.messages,
                list.bytes,
                list.sha256.clone(),
            )
        });
        let session_ref = broca_core::session_refs::agent_session_ref(&self.key);
        ImportReply::new(&self.key.session, session_ref, list)
    }
}

/// Where each message of the source went, and the rows that were added, in the rows' order.
fn moves(converted: &broca_neutral::Converted) -> Vec<ImportedMove> {
    let row = |mid: &str, ordinal: Option<u64>| ImportedMove {
        mid: mid.to_owned(),
        ordinal,
        finished_summary: None,
    };
    let mut moves = Vec::with_capacity(converted.rows.len());
    let mut places = converted.places.messages.iter().peekable();
    for stored in &converted.rows {
        moves.push(row(&stored.facts.mid, Some(stored.facts.ordinal)));
        while let Some(place) = places.next_if(|place| place.listed_with <= stored.facts.ordinal) {
            if place.row.is_none() {
                moves.push(row(&place.mid, None));
            }
        }
    }
    moves
}
