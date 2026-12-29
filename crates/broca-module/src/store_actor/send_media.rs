//! Stage attachments in order, looking for saved links only in the actor's current session.

use broca_core::media_uploads::{UploadError, UploadMissKind, UploadStaging, Uploads};
use broca_session_store::record::MediaObject;

use super::*;
use crate::person_media::{self, StageSource, StagedMedia};
use crate::serve::ServeError;
use crate::upload_links::{self, UploadResolution};

pub(super) struct SendMedia {
    media: StagedMedia,
    verified: Option<MediaObject>,
}

impl SendMedia {
    fn staged(media: StagedMedia) -> Self {
        Self {
            media,
            verified: None,
        }
    }

    pub(super) fn hold(&self, held: &mut broca_session_loop::HeldInputMedia) {
        let bytes = Arc::clone(&self.media.bytes);
        if let Some(object) = &self.verified {
            held.hold_verified(&self.media.reference, bytes, object.clone());
        } else {
            held.hold(&self.media.reference, bytes);
        }
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Stage the bytes first, then check the whole input against the frozen model's profile.
    pub(super) async fn stage_media(
        &self,
        request: &mut SubmissionRequest,
        frozen: Option<(
            Option<Box<broca_provider::media_profile::MediaProfile>>,
            String,
        )>,
    ) -> Result<Vec<SendMedia>, SendOutcome> {
        let staged = self.stage_attachments(request).await.inspect_err(|error| {
            let kind = match error {
                SendOutcome::SessionMoving { .. } => Some("session_moving"),
                SendOutcome::SessionMoved { .. } => Some("session_moved"),
                SendOutcome::SessionArchived { .. } => Some("session_archived"),
                _ => None,
            };
            if let Some(kind) = kind {
                tracing::warn!(kind, "could not read a stored upload link");
                return;
            }
            warn_refusal(
                &self.key,
                self.run.as_ref().map(|run| run.run_id.0.as_str()),
                "read the send's attachments",
                error,
            );
        })?;
        let (profile, model) = match frozen {
            Some(frozen) => frozen,
            None => {
                let profile = if broca_provider::person_media::references(&request.input)
                    .next()
                    .is_some()
                {
                    self.executor
                        .media_profile(request)
                        .await
                        .map_err(person_media::outcome)?
                } else {
                    None
                };
                let model = format!(
                    "{}/{}",
                    request.model.provider_module_id, request.model.model_id
                );
                (profile, model)
            }
        };
        person_media::check(profile.as_deref(), &model, &request.input)
            .map_err(person_media::outcome)?;
        Ok(staged)
    }

    async fn stage_attachments(
        &self,
        request: &mut SubmissionRequest,
    ) -> Result<Vec<SendMedia>, SendOutcome> {
        let staged =
            match person_media::stage_source(&self.key, request).map_err(person_media::outcome)? {
                StageSource::Skip => return Ok(Vec::new()),
                StageSource::Held(items) => items.into_iter().map(SendMedia::staged).collect(),
                StageSource::Uploads => {
                    let uploads = person_media::staging_store(self.uploads.as_ref())
                        .map_err(person_media::outcome)?;
                    let mut staged = Vec::new();
                    for part in &request.content {
                        staged.push(
                            self.stage_attachment(uploads, request, part.upload_id())
                                .await?,
                        );
                    }
                    staged
                }
            };
        // Only preflight caches staged bytes on a request. A verified link belongs to this
        // chat part, not just to the bind identity that a later chat part could share.
        person_media::put_references(request, staged.iter().map(|item| &item.media))
            .map_err(person_media::outcome)?;
        Ok(staged)
    }

    async fn stage_attachment(
        &self,
        uploads: &Uploads,
        request: &SubmissionRequest,
        id: &str,
    ) -> Result<SendMedia, SendOutcome> {
        let staging =
            match uploads.read_committed_with_link(&self.key, id, person_media::now_seconds()) {
                UploadStaging::Answer(staging)
                | UploadStaging::Miss {
                    tag: None, staging, ..
                } => staging,
                UploadStaging::Miss {
                    kind,
                    tag: Some(tag),
                    staging,
                } => {
                    // Both miss kinds resolve all the way through object verification. The staging
                    // lock is no longer held, and the run can only access this session via the actor.
                    let resolved =
                        upload_links::resolve(&self.session, &tag)
                            .await
                            .map_err(|error| match upload_links::session_error(id, error) {
                                ServeError::SessionMoving { cut_id } => {
                                    SendOutcome::SessionMoving { cut_id }
                                }
                                ServeError::SessionMoved { holder } => {
                                    SendOutcome::SessionMoved { holder }
                                }
                                ServeError::SessionArchived { archive } => {
                                    SendOutcome::SessionArchived { archive }
                                }
                                ServeError::Upload(error) => SendOutcome::Upload(error),
                                _ => {
                                    SendOutcome::Upload(UploadError::new("upload_store_failed", id))
                                }
                            })?;
                    if kind == UploadMissKind::Eligible {
                        match resolved {
                            UploadResolution::Verified(verified) => {
                                return Ok(SendMedia {
                                    media: StagedMedia {
                                        reference: verified.reference,
                                        bytes: Arc::new(verified.bytes),
                                    },
                                    verified: Some(verified.object),
                                })
                            }
                            UploadResolution::Unavailable => {
                                return Err(SendOutcome::Upload(UploadError::new(
                                    "upload_gone",
                                    id,
                                )));
                            }
                            UploadResolution::NoLink => {}
                        }
                    }
                    staging
                }
            };
        let (mime, bytes) = staging.map_err(SendOutcome::Upload)?;
        person_media::inspect(request, &mime, bytes)
            .map(SendMedia::staged)
            .map_err(person_media::outcome)
    }
}
