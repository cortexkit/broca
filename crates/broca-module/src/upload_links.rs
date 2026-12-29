//! Resolving an upload ID's saved link never uses another chat part or cached media bytes.

use broca_core::media_uploads::{UploadError, UPLOAD_MAX};
use broca_protocol::MediaRef;
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::MediaObject;
use broca_session_store::session::{Session, SessionError, UploadLink, UploadLinkLookup};

use crate::serve::ServeError;

#[derive(Clone)]
pub struct UploadTag(pub(crate) String);

impl std::fmt::Debug for UploadTag {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("UploadTag")
    }
}

pub struct VerifiedUpload {
    pub link: UploadLink,
    pub bytes: Vec<u8>,
    pub reference: MediaRef,
    pub object: MediaObject,
}

pub enum UploadResolution {
    NoLink,
    Unavailable,
    Verified(Box<VerifiedUpload>),
}

/// A link attests to commit metadata, not to the current availability or type of the bytes.
/// Read each candidate directly from storage, releasing unusable bytes before trying another.
pub(crate) async fn resolve<B: SessionBackend>(
    session: &Session<B>,
    tag: &str,
) -> Result<UploadResolution, SessionError> {
    let link = match session.upload_link(tag, UPLOAD_MAX).await? {
        UploadLinkLookup::Absent => return Ok(UploadResolution::NoLink),
        UploadLinkLookup::Refused => {
            tracing::warn!(kind = "link_refused", "refused a stored upload link");
            return Ok(UploadResolution::NoLink);
        }
        UploadLinkLookup::Found(link) => link,
    };

    let preferred = match session.open_log_medium(&link.sha256) {
        Some(open) => Some(open),
        None => session
            .saved_named_media()
            .await?
            .and_then(|index| index.get(&link.sha256).cloned()),
    };
    let first = preferred.and_then(|medium| Some((medium.stored_object()?, medium)));
    if let Some((object, medium)) = &first {
        if let Some((bytes, reference)) = verify_copy(
            &link.sha256,
            link.bytes,
            &medium.reference,
            session.named_media_bytes(medium),
        )
        .await?
        {
            return Ok(UploadResolution::Verified(Box::new(VerifiedUpload {
                link,
                bytes,
                reference,
                object: object.clone(),
            })));
        }
    }

    for copy in session.stored_media_copies(&link.sha256).await? {
        if first.as_ref().is_some_and(|(object, medium)| {
            *object == copy.object && medium.reference == copy.reference
        }) {
            continue;
        }
        if let Some((bytes, reference)) = verify_copy(
            &link.sha256,
            link.bytes,
            &copy.reference,
            session.read_stored_media_copy(&copy),
        )
        .await?
        {
            return Ok(UploadResolution::Verified(Box::new(VerifiedUpload {
                link,
                bytes,
                reference,
                object: copy.object,
            })));
        }
    }
    Ok(UploadResolution::Unavailable)
}

pub(crate) async fn verify_copy(
    sha256: &str,
    byte_size: u64,
    stored: &MediaRef,
    read: impl std::future::Future<Output = Result<Vec<u8>, SessionError>>,
) -> Result<Option<(Vec<u8>, MediaRef)>, SessionError> {
    if stored.byte_size != byte_size || stored.sha256 != sha256 {
        return Ok(None);
    }
    let bytes = match read.await {
        Ok(bytes) => bytes,
        Err(SessionError::Media(_)) => return Ok(None),
        Err(error) => return Err(error),
    };
    let Ok(reference) = broca_core::media_validation::inspect_media(&bytes, &stored.mime) else {
        return Ok(None);
    };
    Ok((reference.mime == stored.mime
        && reference.byte_size == byte_size
        && reference.sha256 == sha256)
        .then_some((bytes, reference)))
}

/// Don't use an IO error's text as the subject of an upload refusal.
pub(crate) fn store_failed(id: &str) -> ServeError {
    tracing::warn!(kind = "storage", "could not read a stored upload link");
    ServeError::Upload(UploadError::new("upload_store_failed", id))
}

pub(crate) fn store_error(id: &str, error: ServeError) -> ServeError {
    match error {
        ServeError::SessionLeft
        | ServeError::SessionMoving { .. }
        | ServeError::SessionMoved { .. }
        | ServeError::SessionArchived { .. }
        | ServeError::Expired { .. }
        | ServeError::UnknownSession => error,
        _ => store_failed(id),
    }
}

pub(crate) fn session_error(id: &str, error: SessionError) -> ServeError {
    match error {
        SessionError::SessionMoving { cut_id } => ServeError::SessionMoving { cut_id },
        SessionError::SessionMoved { holder } => ServeError::SessionMoved { holder },
        SessionError::SessionArchived { archive } => ServeError::SessionArchived { archive },
        _ => store_failed(id),
    }
}
