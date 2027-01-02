use super::{Drained, PartReadError, SendOutcome, Start, StoreActor};
use crate::store_head::folder_observation::{self, Kernel, Refusal, Selected, StartPermit};
use broca_fetch_plan::FolderObservation;
use broca_protocol::{ErrorClass, ProviderError, RunId};
use broca_session_store::backend::SessionBackend;
use broca_store::session_folder::FolderIdentity;
use cortexkit_role_llm_runner::errors::{WorkdirMissingDetail, INVALID_PARAMS};
use std::time::Duration;

const WAIT: &str = "The session's current folder could not be confirmed. Try again.";
const MISSING: &str = "The session's current folder could not be opened as a directory.";
const FOLDERLESS_OBSERVATION_LIMIT: Duration = Duration::from_secs(1);

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(crate) fn with_folder_observation(mut self, kernel: Kernel) -> Self {
        // The writer lease was taken and the durable log loaded before this actor was made.
        if let Ok(claim) = kernel.claim_bind(&self.key) {
            claim.reopened();
        }
        self.folder_kernel = Some(kernel);
        self
    }

    pub(super) async fn checked_start_folder(
        &self,
        start: &mut Start,
    ) -> Result<Option<StartPermit>, Refusal> {
        if start.scope.is_none() {
            return Ok(None);
        }
        let Some(kernel) = self.folder_kernel.as_ref() else {
            return if folder_observation::enabled() && !folder_observation::RIG {
                Err(Refusal::Retry)
            } else {
                Ok(None)
            };
        };
        let scope = start.scope.as_mut().expect("checked the run is scoped");
        let owner = &self.session.operations.owner;
        let recorded = self.ownership().map_err(|_| Refusal::Unverifiable)?.scope;
        if let Some(recorded) = recorded {
            scope.scope_epoch = scope.scope_epoch.max(recorded.scope_epoch);
        }
        let head = self.session.head();
        let identity = FolderIdentity {
            bind: self.key.clone(),
            class: self.storage_class(),
            session_id: head.session_id.0,
            incarnation: head.incarnation.0,
            scope: scope.clone(),
        };
        let lifetime = kernel.identify(kernel.claim_bind(&self.key)?, identity.clone());
        let ticket = kernel.begin(identity, &lifetime).await?;
        let admitter = self
            .registry
            .as_ref()
            .and_then(|registry| registry.folder_admitter());
        let observation = match admitter {
            Some(admitter) if ticket.has_confirmed_folderless_history() => {
                // A folderless start can already use its saved answer. Give the owner a short
                // chance to supersede it without waiting out a silent connection's deadline.
                admitter
                    .observe_folder_within(scope, FOLDERLESS_OBSERVATION_LIMIT)
                    .await
            }
            Some(admitter) => admitter.observe_folder(scope).await,
            None => FolderObservation::Unavailable { ended_epoch: None },
        };
        #[cfg(all(debug_assertions, feature = "test-hooks"))]
        let observation = if super::folder_test_hooks::observes_unavailable(&self.key.session).await
        {
            FolderObservation::Unavailable { ended_epoch: None }
        } else {
            observation
        };
        if matches!(&observation, FolderObservation::Live(stamp)
            if start.request.first_plan_folder_epoch.is_some_and(|epoch| stamp.epoch != epoch))
        {
            return Err(Refusal::Retry);
        }
        let kind = if owner.episodes == 0 && !owner.has_import_seed() {
            folder_observation::Start::New
        } else {
            folder_observation::Start::Existing
        };
        let (selected, mut permit) = match kernel.check_start(ticket, observation, kind).await {
            // The account and route admission code already knows how an ended scope is
            // handled. A folder refusal must not replace that decision.
            Err(Refusal::Ended { .. }) => return Ok(None),
            result => result?,
        };
        if start
            .request
            .first_plan_folder_epoch
            .is_some_and(|epoch| epoch != permit.epoch())
        {
            return Err(Refusal::Retry);
        }
        scope.scope_epoch = permit.epoch();
        if let Selected::NoFolderRequired(revision) = selected {
            permit.confirm_folderless(kernel.clone(), revision);
        }
        Ok(Some(permit))
    }

    pub(super) async fn refuse_start_folder(
        &mut self,
        run_id: &RunId,
        drained: Option<&Drained>,
        reply: Option<tokio::sync::oneshot::Sender<SendOutcome>>,
        error: Refusal,
    ) -> PartReadError {
        self.held.clear();
        let detail = match error {
            Refusal::Unusable(path) => Some(
                serde_json::to_value(WorkdirMissingDetail::new(
                    path.0.to_str().expect("folder checked before saving"),
                ))
                .expect("folder detail serializes"),
            ),
            _ => None,
        };
        if let Some(drained) = drained {
            let reason = broca_records::record::SendEndReason::StartRefused;
            let ended = match detail {
                Some(detail) => self
                    .end_unstarted(
                        &drained.submission,
                        run_id,
                        folder_missing_error(),
                        Some(detail),
                        Some(&reason),
                    )
                    .await
                    .is_ok(),
                None => false,
            };
            if !ended {
                self.retry_start_folder(&drained.submission);
            }
            if let Some(reply) = reply {
                let outcome = if ended {
                    SendOutcome::SendEnded {
                        submission_id: drained.submission.clone(),
                        reason,
                    }
                } else {
                    self.pending_reply(drained.submission.clone(), None, None)
                        .await
                };
                let _ = reply.send(outcome);
            }
            if ended {
                Box::pin(self.drain()).await;
            }
        } else if let Some(reply) = reply {
            let outcome = detail.map_or_else(
                || SendOutcome::Transient(WAIT.into()),
                |detail| {
                    SendOutcome::PlanRefused(broca_fetch_plan::Refusal::InvalidParams { detail })
                },
            );
            let _ = reply.send(outcome);
        }
        PartReadError::Transient(WAIT.into())
    }
}

fn folder_missing_error() -> ProviderError {
    ProviderError {
        class: ErrorClass::Permanent,
        message: MISSING.into(),
        provider_code: Some(INVALID_PARAMS.into()),
        status: None,
        retry_after_secs: None,
        cause: None,
        provider_subcode: None,
        refusal: None,
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        provider_details: None,
        account_continue: None,
        pool_reset: None,
        media_failure: None,
    }
}
