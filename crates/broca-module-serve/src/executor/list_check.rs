//! What a run on the session store asks about its model list before it goes on.

use std::sync::Arc;

use async_trait::async_trait;
use broca_core::provider::BeforeAttempt;
use broca_core::run::RunControl;
use broca_module_serve::catalog_trust::FrozenListId;
use broca_protocol::error::ProviderError;
use broca_protocol::PauseReason;
use broca_session_loop::parts::Parts;
use broca_session_loop::run::ModelCallReady;
use broca_session_loop::shared::ActorWriter;
use broca_session_loop::writer::Writer as _;

use super::LiveLoopExecutor;

/// A run's readiness to call the model: its media, and whether its model list may still be used.
/// Each request asks about the list again right before it is sent. Asking at the step boundary
/// too ends a run whose list is gone before messages that wait for the step count as delivered.
struct ListedRun {
    media: Option<Arc<dyn ModelCallReady>>,
    list: Arc<dyn BeforeAttempt>,
    sender_retry: bool,
}

#[async_trait]
impl ModelCallReady for ListedRun {
    async fn ready(&self) -> Result<(), ProviderError> {
        match &self.media {
            Some(media) => media.ready().await,
            None => Ok(()),
        }
    }

    async fn may_start_step(&self) -> Result<(), ProviderError> {
        self.list.check().await
    }

    /// Looking whether a sign-in is back sends nothing, so only its sender's retry ends the run
    /// here. Once the sign-in is back, the run ends before its next step instead.
    async fn may_resume_sign_in(&self) -> Result<(), ProviderError> {
        match self.sender_retry {
            true => self.list.check().await,
            false => Ok(()),
        }
    }
}

/// A run that is known not to go on.
struct Refused(ProviderError);

#[async_trait]
impl ModelCallReady for Refused {
    async fn ready(&self) -> Result<(), ProviderError> {
        Err(self.0.clone())
    }

    async fn may_start_step(&self) -> Result<(), ProviderError> {
        Err(self.0.clone())
    }

    async fn may_resume_sign_in(&self) -> Result<(), ProviderError> {
        Err(self.0.clone())
    }
}

pub(super) fn refused(error: ProviderError) -> Arc<dyn ModelCallReady> {
    Arc::new(Refused(error))
}

impl LiveLoopExecutor {
    /// `media`, and the check of the model list the run's settings were frozen from, whose trust
    /// id is `list`.
    pub(super) fn listed_run(
        &self,
        media: Option<Arc<dyn ModelCallReady>>,
        list: Option<&str>,
        control: &RunControl,
    ) -> Option<Arc<dyn ModelCallReady>> {
        let Some(reader) = &self.catalog_trust else {
            return media;
        };
        Some(Arc::new(ListedRun {
            media,
            list: reader.request_check(FrozenListId::known(list)),
            sender_retry: control.sender_retry,
        }))
    }

    /// Why a run paused for a sign-in, whose sender sent it again, may not go on under the model
    /// list it was frozen from. Asked before routing or the vault, since neither can change it.
    pub(super) async fn sign_in_retry_refusal(
        &self,
        control: &RunControl,
        writer: &ActorWriter,
        parts: &dyn Parts,
    ) -> Option<ProviderError> {
        let reader = self
            .catalog_trust
            .as_ref()
            .filter(|_| control.sender_retry)?;
        let run = writer.operations().run.as_ref().filter(|run| {
            run.finished.is_none() && run.paused == Some(PauseReason::AuthRequired)
        })?;
        // Settings that can't be read end the resume with their own error.
        let config = broca_session_loop::run::run_config_of_run(run, parts).ok()?;
        let list = FrozenListId::known(config.trust_id.as_deref());
        reader.request_check(list).check().await.err()
    }
}
