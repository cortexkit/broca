//! What a run on the session store asks about its model list before it goes on.

use std::sync::Arc;

use async_trait::async_trait;
use broca_catalog::CatalogSnapshot;
use broca_core::provider::BeforeAttempt;
use broca_core::run::{RunControl, RunError};
use broca_module_serve::catalog_trust::{CatalogTrustReader, FrozenListId, SendList};
use broca_protocol::error::ProviderError;
use broca_protocol::PauseReason;
use broca_provider::ProviderHttpClient;
use broca_records::record::RunConfig;
use broca_session_loop::parts::Parts;
use broca_session_loop::run::ModelCallReady;
use broca_session_loop::shared::ActorWriter;
use broca_session_loop::writer::Writer as _;
use cortexkit_role_llm_runner::errors::{causes, CATALOG_WITHDRAWN};

use super::{send_start::SendStart, LiveLoopExecutor};

/// A run's readiness to call the model: its media, and whether its model list may still be used.
/// Each request asks about the list again right before it is sent. Asking at the step boundary
/// too ends a run whose list is gone before messages that wait for the step count as delivered.
struct ListedRun {
    media: Option<Arc<dyn ModelCallReady>>,
    list: Arc<dyn BeforeAttempt>,
    sender_retry: bool,
    /// The new or queued send whose run is about to start, with the trust id of the run's list.
    send: Option<(Arc<SendStart>, Option<String>)>,
}

#[async_trait]
impl ModelCallReady for ListedRun {
    async fn ready(&self) -> Result<(), ProviderError> {
        match &self.media {
            Some(media) => media.ready().await,
            None => Ok(()),
        }
    }

    async fn may_start_run(&self) -> Result<(), RunError> {
        match &self.send {
            Some((send, list)) => send.may_start(list.as_deref()).await,
            None => Ok(()),
        }
    }

    async fn may_start_step(&self) -> Result<(), ProviderError> {
        self.list.check().await
    }

    /// Looking whether a sign-in is back sends nothing, so only its sender's retry ends the run
    /// here. Once the sign-in is back, the run ends before it takes the new sign-in's settings, or
    /// before its next step when there are none to take.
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

    async fn may_resume(&self) -> Result<(), ProviderError> {
        Err(self.0.clone())
    }
}

/// Whether `error`, for which a request may not be sent, can pass while the run waits for something
/// else. A withdrawn or replaced list never becomes the run's own again.
pub(super) fn is_momentary(error: &ProviderError) -> bool {
    error.provider_code.as_deref() != Some(CATALOG_WITHDRAWN)
        || error.cause.as_deref() == Some(causes::TRUST_RECORD_UNREADABLE)
}

pub(super) fn refused(error: ProviderError) -> Arc<dyn ModelCallReady> {
    Arc::new(Refused(error))
}

impl LiveLoopExecutor {
    /// Stop every request to a provider whose model list `reader` no longer permits.
    pub fn with_catalog_trust(mut self, reader: Arc<CatalogTrustReader>) -> Self {
        self.catalog_trust = Some(reader);
        self.follow_list_trust();
        self
    }

    /// Routing's refusal for a withdrawn list counts like this runner's own check, so only an
    /// executor that checks its list gives it that meaning.
    pub(super) fn follow_list_trust(&self) {
        if let (Some(routing), Some(reader)) = (&self.routing, &self.catalog_trust) {
            routing.follow_list_trust(reader.clone());
        }
    }

    /// Admit new sends, and queued ones when their turn comes, only under a model list that `list`
    /// permits.
    pub fn with_send_list(mut self, list: Arc<SendList>) -> Self {
        self.send_list = Some(list);
        self
    }

    /// The client for the requests of a run whose settings come from `list`.
    pub(super) fn run_client(&self, list: FrozenListId) -> ProviderHttpClient {
        let client = self.provider_client.clone();
        match &self.catalog_trust {
            Some(reader) => client.with_send_check(reader.request_check(list)),
            None => client,
        }
    }

    pub(super) fn warm_client(&self, list: FrozenListId) -> ProviderHttpClient {
        let client = self.provider_client.clone();
        match &self.catalog_trust {
            Some(reader) => client.with_send_check(reader.warm_check(list)),
            None => client,
        }
    }

    /// Refuses a question about the model list that no run asks, such as which image sizes a
    /// model takes, until a check has permitted the list. One that was only read from disk at the
    /// start is as good as none.
    pub(super) async fn list_is_proven(&self) -> Result<(), String> {
        match &self.send_list {
            Some(list) if !list.is_proven().await => {
                Err("the saved model list may not be used yet".into())
            }
            _ => Ok(()),
        }
    }

    /// The installed model list for such a question.
    pub(super) async fn proven_list(&self) -> Result<CatalogSnapshot, String> {
        self.list_is_proven().await?;
        broca_catalog::catalog().map_err(|error| error.to_string())
    }

    /// `media`, and the check of the model list the run's settings were frozen from, whose trust
    /// id is `list`. `send` is the new or queued send that the run starts for, if any.
    pub(super) fn listed_run(
        &self,
        media: Option<Arc<dyn ModelCallReady>>,
        list: Option<&str>,
        control: &RunControl,
        send: Option<Arc<SendStart>>,
    ) -> Option<Arc<dyn ModelCallReady>> {
        let Some(reader) = &self.catalog_trust else {
            return media;
        };
        Some(Arc::new(ListedRun {
            media,
            list: reader.request_check(FrozenListId::known(list)),
            sender_retry: control.sender_retry,
            send: send.map(|send| (send, list.map(str::to_owned))),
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
        if self.catalog_trust.is_none() || !control.sender_retry {
            return None;
        }
        let run = writer.operations().run.as_ref().filter(|run| {
            run.finished.is_none() && run.paused == Some(PauseReason::AuthRequired)
        })?;
        // Settings that can't be read end the resume with their own error.
        let config = broca_session_loop::run::run_config_of_run(run, parts).ok()?;
        self.frozen_list_refusal(&config).await
    }

    /// Why a run whose settings were frozen as `config` may not send another request. Asked before
    /// routing is asked for its account, which would be for nothing then.
    pub(super) async fn frozen_list_refusal(&self, config: &RunConfig) -> Option<ProviderError> {
        let reader = self.catalog_trust.as_ref()?;
        let list = FrozenListId::known(config.trust_id.as_deref());
        reader.request_check(list).check().await.err()
    }
}
