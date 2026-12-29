//! Read-only staging and the publication boundary for person attachments.
//!
//! Person input must fit the frozen model's kind, MIME and encoded-payload limits
//! before publication.

use broca_core::{media_uploads::Uploads, RunError};
use broca_protocol::{
    content::{ContentBlock, MediaKind, Message, Role},
    request::SubmissionRequest,
    BindIdentity,
};
use broca_provider::{
    media_profile::MediaProfile,
    person_media::{check_item, check_protected_payload},
};

pub type StagedMedia = broca_protocol::request::StagedUpload;

pub(crate) enum StageSource {
    Skip,
    Held(Vec<StagedMedia>),
    Uploads,
}

#[cfg(test)]
thread_local! {
    pub(crate) static STAGING_ATTEMPTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn model(request: &SubmissionRequest) -> String {
    format!(
        "{}/{}",
        request.model.provider_module_id, request.model.model_id
    )
}

pub fn now_seconds() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// The committed bytes are held until publication. No send-side read extends an
/// upload's expiry or creates an object or manifest.
pub fn stage(
    uploads: Option<&Uploads>,
    identity: &BindIdentity,
    request: &mut SubmissionRequest,
) -> Result<Vec<StagedMedia>, RunError> {
    let staged = match stage_source(identity, request)? {
        StageSource::Skip => return Ok(Vec::new()),
        StageSource::Held(items) => items,
        StageSource::Uploads => {
            let uploads = staging_store(uploads)?;
            let mut staged = Vec::new();
            for part in &request.content {
                let (mime, bytes) = uploads
                    .read_committed(identity, part.upload_id(), now_seconds())
                    .map_err(RunError::Upload)?;
                staged.push(inspect(request, &mime, bytes)?);
            }
            request.staged_uploads = Some(std::sync::Arc::new(
                broca_protocol::request::StagedUploads {
                    identity: identity.clone(),
                    items: staged.clone(),
                    profile: None,
                },
            ));
            staged
        }
    };
    put_references(request, staged.iter())?;
    Ok(staged)
}

pub(crate) fn stage_source(
    identity: &BindIdentity,
    request: &SubmissionRequest,
) -> Result<StageSource, RunError> {
    if request.content.is_empty() {
        return Ok(StageSource::Skip);
    }
    #[cfg(test)]
    STAGING_ATTEMPTS.with(|count| count.set(count.get() + 1));
    // A queued request already owns durable references; its upload may have expired.
    if broca_provider::person_media::references(&request.input).count() == request.content.len() {
        return Ok(StageSource::Skip);
    }
    if let Some(held) = &request.staged_uploads {
        if held.identity != *identity {
            return Err(RunError::Config(
                "staged uploads belong to another session".into(),
            ));
        }
        Ok(StageSource::Held(held.items.clone()))
    } else {
        Ok(StageSource::Uploads)
    }
}

pub(crate) fn staging_store(uploads: Option<&Uploads>) -> Result<&Uploads, RunError> {
    uploads.ok_or_else(|| RunError::Config("upload staging is unavailable".into()))
}

pub(crate) fn inspect(
    request: &SubmissionRequest,
    mime: &str,
    bytes: Vec<u8>,
) -> Result<StagedMedia, RunError> {
    let reference =
        broca_core::media_validation::inspect_media(&bytes, mime).map_err(|reason| {
            let kind = if mime == "application/pdf" {
                MediaKind::Document
            } else if mime.starts_with("audio/") {
                MediaKind::Audio
            } else if mime.starts_with("video/") {
                MediaKind::Video
            } else {
                MediaKind::Image
            };
            RunError::MediaUnsupported(
                broca_provider::person_media::refusal(&model(request), kind, reason).to_string(),
            )
        })?;
    Ok(StagedMedia {
        reference,
        bytes: std::sync::Arc::new(bytes),
    })
}

pub(crate) fn put_references<'a>(
    request: &mut SubmissionRequest,
    staged: impl Iterator<Item = &'a StagedMedia>,
) -> Result<(), RunError> {
    let user = request
        .input
        .iter_mut()
        .rev()
        .find(|message| message.role == Role::User)
        .ok_or_else(|| RunError::Config("attachments require a user message".into()))?;
    user.content
        .extend(staged.map(|media| ContentBlock::Media(media.reference.clone())));
    Ok(())
}

pub fn check(
    profile: Option<&MediaProfile>,
    model: &str,
    input: &[Message],
) -> Result<(), RunError> {
    if let Some(profile) = profile {
        let (max_bytes, max_dimension) = profile.image_limits();
        let mut exceeded_bytes = None;
        let mut exceeded_dimension = None;
        for media in broca_provider::person_media::references(input)
            .filter(|media| media.kind == broca_protocol::MediaKind::Image)
        {
            if let Some(limit) = max_bytes.filter(|limit| media.byte_size > *limit) {
                exceeded_bytes = Some(limit);
            }
            if let Some(limit) = max_dimension.filter(|limit| {
                media
                    .width
                    .zip(media.height)
                    .is_some_and(|(width, height)| width.max(height) > *limit)
            }) {
                exceeded_dimension = Some(limit);
            }
        }
        if exceeded_bytes.is_some() || exceeded_dimension.is_some() {
            return Err(RunError::MediaTooLarge(
                cortexkit_role_llm_runner::errors::MediaTooLargeDetail::new(
                    exceeded_bytes,
                    exceeded_dimension,
                ),
            ));
        }
    }
    for media in broca_provider::person_media::references(input) {
        if media.byte_size > broca_core::media_validation::store_max_bytes(media.kind) {
            return Err(RunError::MediaUnsupported(
                broca_provider::person_media::refusal(
                    model,
                    media.kind,
                    broca_protocol::content::MediaMarkerReason::TooLarge,
                )
                .to_string(),
            ));
        }
        check_item(profile, model, media)
            .map_err(|refusal| RunError::MediaUnsupported(refusal.to_string()))?;
    }
    check_protected_payload(profile, model, input.iter())
        .map_err(|refusal| RunError::MediaUnsupported(refusal.to_string()))
}

/// Refuses an ordered send holding media whose delivery list names no mode that can carry them:
/// only a steer or an idle-start run places the send's own messages, while a tool result carries
/// text only and turn-scoped system text is a template's text. `model` is the model the refusal
/// names.
pub(crate) fn ordered_carrier(
    order: &broca_protocol::DeliveryOrder,
    input: &[Message],
    model: &str,
) -> Result<(), RunError> {
    let carried = order.modes.iter().any(|mode| {
        matches!(
            mode,
            broca_protocol::DeliveryMode::Steer | broca_protocol::DeliveryMode::IdleStart
        )
    });
    match broca_provider::person_media::references(input).next() {
        Some(medium) if !carried => Err(RunError::MediaUnsupported(
            broca_provider::person_media::refusal(
                model,
                medium.kind,
                broca_protocol::MediaMarkerReason::Carrier,
            )
            .to_string(),
        )),
        _ => Ok(()),
    }
}

pub(crate) fn outcome(error: RunError) -> crate::actor::SendOutcome {
    match error {
        RunError::Upload(error) => crate::actor::SendOutcome::Upload(error),
        RunError::MediaTooLarge(detail) => crate::actor::SendOutcome::MediaTooLarge(detail),
        RunError::MediaUnsupported(message) => crate::actor::SendOutcome::DeliveryRefused {
            code: "media_unsupported",
            field: "content",
            message,
        },
        error => crate::actor::SendOutcome::Error(error.to_string()),
    }
}
