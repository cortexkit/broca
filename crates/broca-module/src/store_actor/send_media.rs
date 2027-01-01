//! Stage attachments in order, looking for saved links only in the actor's current session.

use broca_core::media_uploads::{UploadError, UploadMissKind, UploadStaging, Uploads};
use broca_session_store::record::MediaObject;

use super::*;
use crate::person_media::{self, StageSource, StagedMedia};
use crate::serve::ServeError;
use crate::upload_links::{self, UploadResolution};

pub(super) struct SendMedia {
    pub(super) media: StagedMedia,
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
        held.hold_upload(&self.media, self.verified.as_ref());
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
        self.stage_media_at(request, frozen, None).await
    }

    pub(super) async fn stage_selected_turn_media(
        &self,
        request: &mut SubmissionRequest,
    ) -> Result<Vec<SendMedia>, SendOutcome> {
        // A restart test can move past the staging lifetime without waiting an hour. Only
        // the selected resend uses that clock; ordinary upload expiry stays on wall time.
        #[cfg(all(debug_assertions, feature = "test-clock"))]
        let now_seconds = Some((self.now_ms)() / 1_000);
        #[cfg(not(all(debug_assertions, feature = "test-clock")))]
        let now_seconds = None;
        self.stage_media_at(request, None, now_seconds).await
    }

    async fn stage_media_at(
        &self,
        request: &mut SubmissionRequest,
        frozen: Option<(
            Option<Box<broca_provider::media_profile::MediaProfile>>,
            String,
        )>,
        now_seconds: Option<u64>,
    ) -> Result<Vec<SendMedia>, SendOutcome> {
        let staged = self.stage_attachments(request, now_seconds).await;
        let staged = staged.inspect_err(|error| {
            let kind = match error {
                SendOutcome::SessionMoving { .. } => Some("session_moving"),
                SendOutcome::SessionMoved { .. } => Some("session_moved"),
                SendOutcome::SessionArchived { .. } => Some("session_archived"),
                SendOutcome::Upload(error) => {
                    tracing::warn!(
                        target: "broca.store_actor",
                        session = ?self.key,
                        run_id = ?self.run.as_ref().map(|run| run.run_id.0.as_str()),
                        code = error.code,
                        operation = "read the send's attachments",
                        "store actor operation failed",
                    );
                    return;
                }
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
        now_seconds: Option<u64>,
    ) -> Result<Vec<SendMedia>, SendOutcome> {
        let (staged, append_references) =
            match person_media::stage_source(&self.key, request).map_err(person_media::outcome)? {
                StageSource::Skip => return Ok(Vec::new()),
                StageSource::Held {
                    items,
                    append_references,
                } => (
                    items.into_iter().map(SendMedia::staged).collect(),
                    append_references,
                ),
                StageSource::Uploads => {
                    let uploads = person_media::staging_store(self.uploads.as_ref())
                        .map_err(person_media::outcome)?;
                    let mut staged = Vec::new();
                    for part in &request.content {
                        staged.push(
                            self.stage_attachment(uploads, request, part.upload_id(), now_seconds)
                                .await?,
                        );
                    }
                    (staged, true)
                }
            };
        // Never cache a verified link on the request. A new session can reuse the same
        // project folder, harness and session name without owning the original upload.
        if append_references {
            person_media::put_references(request, staged.iter().map(|item| &item.media))
                .map_err(person_media::outcome)?;
        }
        Ok(staged)
    }

    async fn stage_attachment(
        &self,
        uploads: &Uploads,
        request: &SubmissionRequest,
        id: &str,
        now_seconds: Option<u64>,
    ) -> Result<SendMedia, SendOutcome> {
        let staging = match uploads.read_committed_for_send(
            &self.key,
            id,
            now_seconds.unwrap_or_else(person_media::now_seconds),
        ) {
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
                            _ => SendOutcome::Upload(UploadError::new("upload_store_failed", id)),
                        })?;
                if kind == UploadMissKind::Eligible {
                    match resolved {
                        UploadResolution::Verified(verified) => {
                            return Ok(SendMedia {
                                media: StagedMedia::from_verified(
                                    verified.reference,
                                    verified.bytes,
                                    id.to_owned(),
                                    tag,
                                    verified.link.mime,
                                ),
                                verified: Some(verified.object),
                            })
                        }
                        UploadResolution::Unavailable => {
                            return Err(SendOutcome::Upload(UploadError::new("upload_gone", id)));
                        }
                        UploadResolution::NoLink => {}
                    }
                }
                staging
            }
        };
        person_media::inspect(request, id, staging.map_err(SendOutcome::Upload)?)
            .map(SendMedia::staged)
            .map_err(person_media::outcome)
    }
}
