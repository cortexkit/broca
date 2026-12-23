//! What a run asks right before each request it sends to a provider: whether the model list its
//! settings were frozen from may still be used.

use super::reader::SAVE_BUDGET;
use super::*;

use broca_core::provider::BeforeAttempt;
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

    /// What a check permits for `data` at this moment. A permission that expires, or that a newer
    /// observation overtakes, before this can return it is checked again, all within one wait.
    async fn data_use_now(self: &Arc<Self>, data: CatalogData<'_>) -> DataUse {
        let deadline = self.now() + SAVE_BUDGET;
        loop {
            let check = self.check_by(deadline).await;
            #[cfg(any(test, feature = "test-clock"))]
            if let Some(on_answer) = self.on_answer.lock().unwrap().as_mut() {
                on_answer(self);
            }
            let data_use = check.decision.data_use(data);
            if data_use != DataUse::Current || self.is_current(&check) {
                return data_use;
            }
            if self.now() >= deadline {
                return DataUse::Blocked(Some(causes::TRUST_RECORD_UNREADABLE));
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
            DataUse::Blocked(cause) => Err(withdrawn(cause)),
            // Frozen settings are never refreshed, so `Refresh` doesn't occur for them.
            DataUse::NoCatalog | DataUse::Refresh => Err(transient(
                "transient",
                broca_module::serve::RUN_ADMISSION_RETRY,
            )),
        }
    }
}

/// The error of a request that was not sent because its model list may not be used.
fn withdrawn(cause: Option<&'static str>) -> ProviderError {
    let message = match cause {
        None => "The model list was withdrawn. The next request was not sent.",
        Some(causes::MODEL_LIST_REPLACED) => "The model list changed while this run was active.",
        Some(_) => "The model list could not be checked.",
    };
    ProviderError {
        cause: cause.map(str::to_owned),
        ..transient(provider_codes::CATALOG_WITHDRAWN, message)
    }
}

fn transient(code: &str, message: &str) -> ProviderError {
    ProviderError {
        class: ErrorClass::Transient,
        message: message.into(),
        provider_code: Some(code.into()),
        provider_details: None,
        cause: None,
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
