//! What a run asks right before each request it sends to a provider: whether the model list its
//! settings were frozen from may still be used.

use super::reader::SAVE_BUDGET;
use super::*;

use broca_core::provider::BeforeAttempt;
use broca_module::serve::admission_refusal::no_catalog_error;
use broca_protocol::error::{ErrorClass, ProviderError};
use cortexkit_role_llm_runner::errors::{causes, provider_codes};

/// The trust id a run's settings were frozen under, shared with the check on the run's HTTP
/// client. The client is part of the provider that admission builds, and only the built provider
/// says which list its settings came from, so the id is filled in right after. `None` inside
/// means settings without an id.
#[derive(Clone, Default)]
pub struct FrozenListId(Arc<OnceLock<Option<String>>>);

impl FrozenListId {
    /// The id of settings that were frozen earlier.
    pub fn known(trust_id: Option<&str>) -> Self {
        let id = Self::default();
        id.fill(trust_id);
        id
    }

    pub fn fill(&self, trust_id: Option<&str>) {
        let filled = self.0.set(trust_id.map(str::to_owned));
        assert!(filled.is_ok(), "a run's settings are frozen once");
    }
}

impl CatalogTrustReader {
    /// The check for the requests of one run, whose settings were frozen under `list`.
    pub fn request_check(self: &Arc<Self>, list: FrozenListId) -> Arc<dyn BeforeAttempt> {
        Arc::new(RequestCheck {
            reader: self.clone(),
            list,
        })
    }

    /// What a check permits for `data` at this moment.
    async fn data_use_now(self: &Arc<Self>, data: CatalogData<'_>) -> DataUse {
        let deadline = self.now() + SAVE_BUDGET;
        self.judge_by(deadline, |decision| decision.data_use(data))
            .await
            .1
    }

    /// The decision of a check, and what `data_use` makes of it at this moment. A permission that
    /// expires, or that a newer observation overtakes, before this can return it is checked
    /// again, all before `deadline`.
    pub(super) async fn judge_by(
        self: &Arc<Self>,
        deadline: Instant,
        mut data_use: impl FnMut(&TrustDecision) -> DataUse,
    ) -> (TrustDecision, DataUse) {
        loop {
            let check = self.check_by(deadline).await;
            #[cfg(any(test, feature = "test-clock"))]
            if let Some(on_answer) = self.on_answer.lock().unwrap().as_mut() {
                on_answer(self);
            }
            let data_use = data_use(&check.decision);
            if data_use != DataUse::Current || self.is_current(&check) {
                return (check.decision, data_use);
            }
            if self.now() >= deadline {
                let unreadable = DataUse::Blocked(Some(causes::TRUST_RECORD_UNREADABLE));
                return (TrustDecision::Unreadable, unreadable);
            }
        }
    }
}

struct RequestCheck {
    reader: Arc<CatalogTrustReader>,
    list: FrozenListId,
}

#[async_trait::async_trait]
impl BeforeAttempt for RequestCheck {
    async fn check(&self) -> Result<(), ProviderError> {
        // A request before the settings are frozen has no list to be judged by, so it is refused.
        let data_use = match self.list.0.get() {
            Some(id) => {
                let data = CatalogData::Frozen(id.as_deref());
                self.reader.data_use_now(data).await
            }
            None => DataUse::Blocked(Some(causes::TRUST_RECORD_UNREADABLE)),
        };
        match data_use {
            DataUse::Current => Ok(()),
            DataUse::Blocked(cause) => Err(next_request_withdrawn(cause)),
            // Frozen settings are never refreshed, so `Refresh` doesn't occur for them.
            DataUse::NoCatalog | DataUse::Refresh => Err(no_catalog_error()),
        }
    }
}

/// The error of a request that was not sent because its model list may not be used.
pub fn next_request_withdrawn(cause: Option<&str>) -> ProviderError {
    let message = match cause {
        None => "The model list was withdrawn. The next request was not sent.",
        Some(causes::MODEL_LIST_REPLACED) => "The model list changed while this run was active.",
        Some(_) => "The model list could not be checked.",
    };
    ProviderError {
        class: ErrorClass::Transient,
        message: message.into(),
        provider_code: Some(provider_codes::CATALOG_WITHDRAWN.into()),
        cause: cause.map(str::to_owned),
        provider_details: None,
        provider_subcode: None,
        refusal: None,
        status: None,
        retry_after_secs: None,
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        account_continue: None,
        media_failure: None,
    }
}

#[cfg(test)]
mod tests;
