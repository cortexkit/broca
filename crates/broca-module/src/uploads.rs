use std::sync::Arc;

use crate::registry::{LineageKey, LineageRegistry};
use crate::serve::ServeError;
use crate::store_open::StoreRuntime;
use crate::store_status::MediaReadGeneration;
use crate::upload_links::{self, UploadResolution, UploadTag};
use base64::Engine;
use broca_core::media_uploads::{UploadError, UploadMissKind, UploadStaging};
use broca_protocol::{BindPrincipal, SendScope};
use cortexkit_role_llm_runner::attachments as wire;
use serde::de::DeserializeOwned;

pub(crate) async fn upload(
    registry: &LineageRegistry,
    session: &LineageKey,
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
    method: &str,
    params: serde_json::Value,
) -> Result<serde_json::Value, ServeError> {
    let access = UploadAccess {
        registry,
        session,
        principal,
        scope,
    };
    // Begin does not consult links, so it keeps the original authorization path.
    let pinned = if matches!(
        method,
        "session.upload_status" | "session.upload_append" | "session.upload_commit"
    ) {
        access.pin()
    } else {
        Ok(None)
    };
    #[cfg(test)]
    test_pause::at(test_pause::Phase::BeforeOwnership).await;
    access
        .authorize(pinned.as_ref().ok().and_then(Option::as_ref), None)
        .await?;
    let store = registry.upload_store().ok_or_else(|| {
        ServeError::Upload(UploadError::new("upload_store_failed", &session.session))
    })?;
    let upload_session = session.clone();
    let method = method.to_owned();
    let staged =
        tokio::task::spawn_blocking(move || apply(store, &upload_session, &method, params))
            .await
            .map_err(|error| {
                tracing::warn!(?session, ?error, "upload worker failed");
                ServeError::Open(
                    "broca could not finish handling the upload. Try again.".into(),
                    None,
                )
            })?;
    #[cfg(test)]
    test_pause::at(test_pause::Phase::AfterStaging).await;
    let reply = match staged {
        Ok(StagedReply::Ready(reply)) => Ok(reply),
        Ok(StagedReply::Lookup(miss)) => match pinned {
            Ok(pinned) => access.link_reply(pinned, miss).await,
            Err(_) => Err(upload_links::store_failed(&miss.id)),
        },
        Err(error) => Err(error),
    };
    reply.inspect_err(|error| {
        if matches!(error, ServeError::Upload(_)) {
            tracing::warn!(?session, ?error, "refused an upload request");
        }
    })
}

struct UploadAccess<'a> {
    registry: &'a LineageRegistry,
    session: &'a LineageKey,
    principal: Option<&'a BindPrincipal>,
    scope: &'a SendScope,
}

struct PinnedChat {
    store: Arc<StoreRuntime>,
    generation: MediaReadGeneration,
}

impl UploadAccess<'_> {
    fn pin(&self) -> Result<Option<PinnedChat>, ServeError> {
        Ok(self.registry.store_holding(self.session)?.map(|store| {
            let generation = store
                .settled_runs()
                .media_generation(&broca_core::session_addr(self.session));
            PinnedChat { store, generation }
        }))
    }

    async fn authorize(
        &self,
        pinned: Option<&PinnedChat>,
        repeat_id: Option<&str>,
    ) -> Result<(), ServeError> {
        let checks = match (pinned, repeat_id) {
            (Some(pinned), repeat_id) => self
                .registry
                .upload_ownership_in(self.session, &pinned.store)
                .await
                .map_err(|error| match repeat_id {
                    Some(id) => upload_links::store_error(id, error),
                    None => error,
                })?
                .with_known_owner()?,
            (None, Some(id)) => {
                // Retention can still refuse the deleted chat from its expiry marker even
                // though no runtime holds its records. There is no owner to read in this case.
                self.registry
                    .check_authorization_expired(self.session)
                    .await
                    .map_err(|error| upload_links::store_error(id, error.into()))?;
                Default::default()
            }
            (None, None) => self.registry.upload_ownership(self.session).await?,
        };
        authorize_owner(checks, self.session, self.principal, self.scope)
    }

    async fn link_reply(
        &self,
        pinned: Option<PinnedChat>,
        miss: LinkMiss,
    ) -> Result<serde_json::Value, ServeError> {
        if let Some(pinned) = pinned {
            let reply = self.read_link(&pinned, &miss.tag).await;
            #[cfg(test)]
            test_pause::at(test_pause::Phase::AfterLink).await;
            if self.still_holds(&pinned, &miss.id)?
                && !matches!(
                    reply,
                    Err(ServeError::Expired { .. } | ServeError::UnknownSession)
                )
            {
                return miss.reply(reply);
            }
        }

        // A fresh authorization must precede any read of the replacement chat. The staging
        // observation, including whether the caller can use a link, belongs to the whole call.
        self.registry
            .check_move(self.session, miss.operation.writes())
            .map_err(|error| upload_links::store_error(&miss.id, error.into()))?;
        let pinned = self
            .pin()
            .map_err(|error| upload_links::store_error(&miss.id, error))?;
        self.authorize(pinned.as_ref(), Some(&miss.id)).await?;
        let Some(pinned) = pinned else {
            return Err(ServeError::UnknownSession);
        };
        let reply = self.read_link(&pinned, &miss.tag).await;
        if !self.still_holds(&pinned, &miss.id)? {
            return Err(upload_links::store_failed(&miss.id));
        }
        miss.reply(reply)
    }

    fn still_holds(&self, pinned: &PinnedChat, id: &str) -> Result<bool, ServeError> {
        // Check the holder first: deletion ends this generation even if the same runtime now
        // holds a replacement at this address.
        let holder = self
            .registry
            .store_holding(self.session)
            .map_err(|_| upload_links::store_failed(id))?;
        Ok(
            holder.is_some_and(|store| Arc::ptr_eq(&store, &pinned.store))
                && pinned.generation.is_current(),
        )
    }

    async fn read_link(
        &self,
        pinned: &PinnedChat,
        tag: &UploadTag,
    ) -> Result<Result<UploadResolution, broca_session_store::session::SessionError>, ServeError>
    {
        use crate::store_reads::{StoreReadReply, StoreReadRequest};
        use broca_session_store::session::SessionError;

        for repin in [true, false] {
            let read = StoreReadRequest::UploadLink(tag.clone());
            match pinned.store.read(self.registry, self.session, read).await? {
                Some(StoreReadReply::UploadLink(Err(SessionError::Moved))) if repin => continue,
                Some(StoreReadReply::UploadLink(result)) => return Ok(result),
                Some(_) => return Err(crate::store_reads::mismatched()),
                None => return Err(ServeError::UnknownSession),
            }
        }
        unreachable!("the second position probe returns its answer")
    }
}

#[cfg(test)]
pub(crate) mod test_pause {
    use std::sync::Arc;
    use tokio::sync::Notify;

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Phase {
        BeforeOwnership,
        AfterStaging,
        AfterLink,
    }

    type Gate = (Phase, Arc<Notify>, Arc<Notify>);

    tokio::task_local! {
        pub(crate) static PAUSE: Vec<Gate>;
    }

    pub(super) async fn at(phase: Phase) {
        if let Ok(Some(resume)) = PAUSE.try_with(|gates| {
            gates
                .iter()
                .find(|(at, _, _)| *at == phase)
                .map(|(_, reached, resume)| {
                    reached.notify_one();
                    Arc::clone(resume)
                })
        }) {
            resume.notified().await;
        }
    }
}

fn authorize_owner(
    checks: crate::store_authorization::OwnershipChecks,
    session: &LineageKey,
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
) -> Result<(), ServeError> {
    let ownership = checks.owner;
    if ownership.episodes == 0 && checks.first_plan_identity.is_none() {
        return Err(ServeError::Upload(UploadError::new(
            "unknown_session",
            &session.session,
        )));
    }
    let owner =
        broca_core::scope_admission::decide_strict_owner_access(&ownership, principal, scope);
    let named = principal.is_some_and(|principal| {
        let BindPrincipal::Reserved { module_id } = principal else {
            return false;
        };
        checks
            .first_senders
            .iter()
            .any(|sender| broca_protocol::same_module(sender, module_id))
    });
    if !named {
        owner.map_err(ServeError::ScopeRefused)?;
    }
    Ok(())
}

/// The uploads a send names, to be noted as sent once it is accepted.
pub(crate) struct NamedUploads {
    store: Option<broca_core::media_uploads::Uploads>,
    session: LineageKey,
    ids: Vec<String>,
}

impl NamedUploads {
    pub(crate) fn of(registry: &LineageRegistry, send: &crate::serve::SendRequest) -> Self {
        Self {
            store: registry.upload_store(),
            session: send.session.clone(),
            ids: (send.request.content.iter())
                .map(|part| part.upload_id().to_owned())
                .collect(),
        }
    }

    /// Notes them as sent when `outcome` says the session took the send, which has stored their
    /// bytes. A failure only leaves them counting against the upload limits until they expire.
    pub(crate) async fn note(self, outcome: &crate::actor::SendOutcome) {
        use crate::actor::SendOutcome;
        let taken = matches!(
            outcome,
            SendOutcome::Active { .. }
                | SendOutcome::Pending { .. }
                | SendOutcome::Finished { .. }
                | SendOutcome::Paused { .. }
        );
        let Some(store) = self.store.filter(|_| taken && !self.ids.is_empty()) else {
            return;
        };
        let (session, ids) = (self.session, self.ids);
        let noted = tokio::task::spawn_blocking(move || {
            store
                .mark_sent(&session, &ids, crate::person_media::now_seconds())
                .map_err(|error| error.to_string())
        })
        .await
        .unwrap_or_else(|error| Err(error.to_string()));
        if let Err(error) = noted {
            tracing::warn!(target: "broca.uploads", %error,
                "sent attachments could not be marked; they count against the upload limits until they expire");
        }
    }
}

#[derive(Clone, Copy)]
enum UploadOperation {
    Status,
    Append,
    Commit,
}

impl UploadOperation {
    fn writes(self) -> bool {
        !matches!(self, Self::Status)
    }
}

enum StagedReply {
    Ready(serde_json::Value),
    Lookup(LinkMiss),
}

struct LinkMiss {
    id: String,
    tag: UploadTag,
    kind: UploadMissKind,
    operation: UploadOperation,
    original: Result<serde_json::Value, ServeError>,
}

impl LinkMiss {
    fn reply(
        self,
        link: Result<
            Result<UploadResolution, broca_session_store::session::SessionError>,
            ServeError,
        >,
    ) -> Result<serde_json::Value, ServeError> {
        let link = link
            .map_err(|error| upload_links::store_error(&self.id, error))?
            .map_err(|error| upload_links::session_error(&self.id, error))?;
        if self.kind == UploadMissKind::LookupOnly {
            return self.original;
        }
        match link {
            UploadResolution::NoLink => self.original,
            UploadResolution::Unavailable => match self.operation {
                UploadOperation::Status => {
                    encode(wire::UploadStatusReply::new(wire::states::GONE, 0))
                }
                _ => Err(ServeError::Upload(UploadError::new(
                    "upload_gone",
                    &self.id,
                ))),
            },
            UploadResolution::Verified(verified) => match self.operation {
                UploadOperation::Status => encode(wire::UploadStatusReply::new(
                    wire::states::COMMITTED,
                    verified.bytes.len() as u64,
                )),
                UploadOperation::Append => Err(ServeError::Upload(UploadError::invalid(
                    "upload_id",
                    &self.id,
                ))),
                UploadOperation::Commit => encode(wire::UploadCommitReply::new(
                    wire::states::COMMITTED,
                    verified.link.sha256,
                    verified.link.mime,
                    verified.link.bytes,
                )),
            },
        }
    }
}

fn staged<T: serde::Serialize>(
    id: String,
    operation: UploadOperation,
    staged: UploadStaging<T>,
) -> Result<StagedReply, ServeError> {
    match staged {
        UploadStaging::Answer(answer)
        | UploadStaging::Miss {
            tag: None,
            staging: answer,
            ..
        } => encode(answer.map_err(ServeError::Upload)?).map(StagedReply::Ready),
        UploadStaging::Miss {
            kind,
            tag: Some(tag),
            staging,
        } => Ok(StagedReply::Lookup(LinkMiss {
            id,
            tag: UploadTag(tag),
            kind,
            operation,
            original: staging.map_err(ServeError::Upload).and_then(encode),
        })),
    }
}

fn apply(
    store: broca_core::media_uploads::Uploads,
    session: &LineageKey,
    method: &str,
    params: serde_json::Value,
) -> Result<StagedReply, ServeError> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|error| {
            tracing::warn!(?session, ?error, "read the clock for an upload");
            ServeError::Open(
                "broca could not process the upload. Try again. If it keeps failing, broca's log has the cause."
                    .into(),
                None,
            )
        })?
        .as_secs();
    match method {
        "session.upload_begin" => {
            let request: wire::UploadBeginRequest = decode(params)?;
            encode(
                store
                    .begin(session, &request, now)
                    .map_err(ServeError::Upload)?,
            )
            .map(StagedReply::Ready)
        }
        "session.upload_append" => {
            let request: wire::UploadAppendRequest = decode(params)?;
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(&request.data)
                .map_err(|_| {
                    ServeError::Upload(UploadError::invalid("data", &request.upload_id))
                })?;
            let reply = store.append_strict_with_link(
                session,
                &request.upload_id,
                request.offset,
                &bytes,
                now,
            );
            staged(request.upload_id, UploadOperation::Append, reply)
        }
        "session.upload_commit" => {
            let request: wire::UploadCommitRequest = decode(params)?;
            let reply = store.commit_with_link(session, &request.upload_id, now);
            staged(request.upload_id, UploadOperation::Commit, reply)
        }
        "session.upload_status" => {
            let request: wire::UploadStatusRequest = decode(params)?;
            let reply = store.status_with_link(session, &request.upload_id, now);
            staged(request.upload_id, UploadOperation::Status, reply)
        }
        _ => Err(ServeError::InvalidParams {
            field: "method".into(),
            message: format!("unsupported upload method {method}"),
        }),
    }
}

fn encode(reply: impl serde::Serialize) -> Result<serde_json::Value, ServeError> {
    serde_json::to_value(reply).map_err(|error| {
        tracing::warn!(?error, "encode an upload reply");
        ServeError::Open(
            "broca could not return the upload result. Retrying won't help.".into(),
            None,
        )
    })
}

fn decode<T: DeserializeOwned>(params: serde_json::Value) -> Result<T, ServeError> {
    serde_json::from_value(params.clone()).map_err(|error| ServeError::InvalidParams {
        field: broca_wire::failing_field::<T>(&params, &error)
            .unwrap_or_else(|| "upload_id".into()),
        message: error.to_string(),
    })
}

pub(crate) async fn media_read(
    registry: &LineageRegistry,
    session: &LineageKey,
    params: serde_json::Value,
) -> Result<serde_json::Value, ServeError> {
    let request: wire::MediaReadRequest = decode(params)?;
    if request.length > wire::CHUNK_MAX as u64 {
        return Err(ServeError::Upload(UploadError::invalid(
            "length",
            &request.sha256,
        )));
    }
    // Only a medium the session's own durable records name authorizes a digest, so a session
    // the store doesn't hold names none.
    let unknown = || {
        Err(ServeError::Upload(UploadError::new(
            "unknown_media",
            &request.sha256,
        )))
    };
    let Some(store) = registry.store_holding(session)? else {
        return unknown();
    };
    let generation = store
        .settled_runs()
        .media_generation(&broca_core::session_addr(session));
    let reply = store_media_read(registry, &store, session, &request, &generation).await;
    if reply.is_ok() || (generation.is_current() && registry.store_holding(session)?.is_some()) {
        return reply;
    }
    // The session was deleted, moved away or restored while it was read, so files the read still
    // needed may be gone and its failure says nothing about the session: answer as for a read
    // that starts now. A deletion removes the session's head before anything else and ends the
    // generation last, so either one shows it.
    registry.check_move(session, false)?;
    let Some(store) = registry.store_holding(session)? else {
        return unknown();
    };
    let generation = store
        .settled_runs()
        .media_generation(&broca_core::session_addr(session));
    store_media_read(registry, &store, session, &request, &generation).await
}

/// `session.media_read` on a session the store holds. Only a medium the session's own durable
/// records name authorizes a digest. Another session's media, and an upload no send named,
/// read as `unknown_media`. The bytes come from the object the naming record stored, checked
/// against the reference.
async fn store_media_read(
    registry: &LineageRegistry,
    store: &crate::store_open::StoreRuntime,
    session: &LineageKey,
    request: &wire::MediaReadRequest,
    generation: &crate::store_status::MediaReadGeneration,
) -> Result<serde_json::Value, ServeError> {
    let media = read_medium(registry, store, session, &request.sha256, generation).await?;
    let media = media
        .ok_or_else(|| ServeError::Upload(UploadError::new("unknown_media", &request.sha256)))?;
    request
        .check(media.reference.byte_size)
        .map_err(|field| ServeError::Upload(UploadError::invalid(field, &request.sha256)))?;
    let bytes = media.bytes.map_err(|error| {
        tracing::warn!(?session, digest = %request.sha256, ?error, "read stored media");
        ServeError::Open(
            format!("broca could not read the attachment {}. Try again. If it keeps failing, broca's log has the cause.", request.sha256),
            None,
        )
    })?;
    let _reply = crate::store_reads::media_timing::Phase::Reply.start();
    media_reply(request, media.reference, &bytes)
}

/// The medium with digest `sha256` that a record of the session `session` names, read whole into
/// the memory that every read of it shares, or from there.
pub(crate) async fn stored_medium(
    registry: &LineageRegistry,
    store: &crate::store_open::StoreRuntime,
    session: &LineageKey,
    sha256: &str,
) -> Result<Option<crate::store_reads::StoredMedia>, ServeError> {
    let addr = broca_core::session_addr(session);
    let generation = store.settled_runs().media_generation(&addr);
    read_medium(registry, store, session, sha256, &generation).await
}

async fn read_medium(
    registry: &LineageRegistry,
    store: &crate::store_open::StoreRuntime,
    session: &LineageKey,
    sha256: &str,
    generation: &crate::store_status::MediaReadGeneration,
) -> Result<Option<crate::store_reads::StoredMedia>, ServeError> {
    use crate::store_reads::{StoreReadReply, StoreReadRequest};
    let read = StoreReadRequest::Media {
        sha256: sha256.to_owned(),
        generation: generation.clone(),
    };
    match store.read(registry, session, read).await? {
        Some(StoreReadReply::Media(media)) => media,
        Some(_) => Err(crate::store_reads::mismatched()),
        // The session's creation never committed, so no record names anything.
        None => Ok(None),
    }
}

/// The reply to `request` for the medium `reference`, whose verified bytes are `bytes`: its size
/// and type, with the requested range of its bytes unless the request asked for none.
fn media_reply(
    request: &wire::MediaReadRequest,
    reference: broca_protocol::MediaRef,
    bytes: &[u8],
) -> Result<serde_json::Value, ServeError> {
    let mut reply = wire::MediaReadReply::new(reference.byte_size, reference.mime);
    if request.length != 0 {
        let start = request.offset as usize;
        let end = bytes
            .len()
            .min(start.saturating_add(request.length as usize));
        reply =
            reply.with_data(base64::engine::general_purpose::STANDARD.encode(&bytes[start..end]));
    }
    serde_json::to_value(reply).map_err(|error| ServeError::Open(error.to_string(), None))
}
