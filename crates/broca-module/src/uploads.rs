use crate::registry::{LineageKey, LineageRegistry};
use crate::serve::ServeError;
use base64::Engine;
use broca_core::media_uploads::UploadError;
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
    let checks = registry.upload_ownership(session).await?;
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
    let store = registry.upload_store().ok_or_else(|| {
        ServeError::Upload(UploadError::new("upload_store_failed", &session.session))
    })?;
    let upload_session = session.clone();
    let method = method.to_owned();
    tokio::task::spawn_blocking(move || apply(store, &upload_session, &method, params))
        .await
        .map_err(|error| {
            tracing::warn!(?session, ?error, "upload worker failed");
            ServeError::Open(
                "broca could not finish handling the upload. Try again.".into(),
                None,
            )
        })?
        .inspect_err(|error| {
            if matches!(error, ServeError::Upload(_)) {
                tracing::warn!(?session, ?error, "refused an upload request");
            }
        })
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

fn apply(
    store: broca_core::media_uploads::Uploads,
    session: &LineageKey,
    method: &str,
    params: serde_json::Value,
) -> Result<serde_json::Value, ServeError> {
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
    let result = match method {
        "session.upload_begin" => {
            let request: wire::UploadBeginRequest = decode(params)?;
            serde_json::to_value(
                store
                    .begin(session, &request, now)
                    .map_err(ServeError::Upload)?,
            )
        }
        "session.upload_append" => {
            let request: wire::UploadAppendRequest = decode(params)?;
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(&request.data)
                .map_err(|_| {
                    ServeError::Upload(UploadError::invalid("data", &request.upload_id))
                })?;
            let reply =
                store.append_strict(session, &request.upload_id, request.offset, &bytes, now);
            serde_json::to_value(reply.map_err(ServeError::Upload)?)
        }
        "session.upload_commit" => {
            let request: wire::UploadCommitRequest = decode(params)?;
            serde_json::to_value(
                store
                    .commit(session, &request.upload_id, now)
                    .map_err(ServeError::Upload)?,
            )
        }
        "session.upload_status" => {
            let request: wire::UploadStatusRequest = decode(params)?;
            serde_json::to_value(
                store
                    .status(session, &request.upload_id, now)
                    .map_err(ServeError::Upload)?,
            )
        }
        _ => {
            return Err(ServeError::InvalidParams {
                field: "method".into(),
                message: format!("unsupported upload method {method}"),
            })
        }
    };
    result.map_err(|error| {
        tracing::warn!(?session, ?error, "encode an upload reply");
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
