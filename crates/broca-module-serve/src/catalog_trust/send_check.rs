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
            wait_for_save: true,
        })
    }

    /// Warms are optional: do not wait for a withdrawal or its replacement to reach disk.
    pub fn warm_check(self: &Arc<Self>, list: FrozenListId) -> Arc<dyn BeforeAttempt> {
        Arc::new(RequestCheck {
            reader: self.clone(),
            list,
            wait_for_save: false,
        })
    }

    /// A fork shares a single wait budget across its early check and every transport check.
    pub fn fork_check(self: &Arc<Self>, id: Option<&str>) -> Arc<ForkListCheck> {
        Arc::new(ForkListCheck {
            reader: self.clone(),
            id: id.map(str::to_owned),
            left: tokio::sync::Mutex::new(SAVE_BUDGET),
            refusal: Mutex::new(None),
        })
    }

    /// The decision of a check, and what `data_use` makes of it at this moment. A permission that
    /// expires, or that a newer observation overtakes, before this can return it is checked
    /// again, all before `deadline`.
    pub(super) async fn judge_by(
        self: &Arc<Self>,
        deadline: Instant,
        data_use: impl FnMut(&TrustDecision) -> DataUse,
    ) -> (TrustDecision, DataUse) {
        self.judge(deadline, true, data_use).await
    }

    async fn judge(
        self: &Arc<Self>,
        deadline: Instant,
        wait_for_save: bool,
        mut data_use: impl FnMut(&TrustDecision) -> DataUse,
    ) -> (TrustDecision, DataUse) {
        loop {
            let check = self.check_by(deadline, wait_for_save).await;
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
    wait_for_save: bool,
}

#[async_trait::async_trait]
impl BeforeAttempt for RequestCheck {
    async fn check(&self) -> Result<(), ProviderError> {
        // A request before the settings are frozen has no list to be judged by, so it is refused.
        let Some(id) = self.list.0.get() else {
            return Err(next_request_withdrawn(Some(
                causes::TRUST_RECORD_UNREADABLE,
            )));
        };
        let budget = if self.wait_for_save {
            SAVE_BUDGET
        } else {
            CHECK_WINDOW
        };
        frozen_refusal(
            &self.reader,
            id.as_deref(),
            self.reader.now() + budget,
            self.wait_for_save,
        )
        .await
        .map_or(Ok(()), Err)
    }
}

async fn frozen_refusal(
    reader: &Arc<CatalogTrustReader>,
    id: Option<&str>,
    deadline: Instant,
    wait_for_save: bool,
) -> Option<ProviderError> {
    let data = CatalogData::Frozen(id);
    match reader
        .judge(deadline, wait_for_save, |decision| decision.data_use(data))
        .await
        .1
    {
        DataUse::Current => None,
        DataUse::Blocked(cause) => Some(next_request_withdrawn(cause)),
        // Frozen settings are never refreshed, so `Refresh` doesn't occur for them.
        DataUse::NoCatalog | DataUse::Refresh => Some(no_catalog_error()),
    }
}

/// A fork's immutable base and the trust time still available to its ask.
pub struct ForkListCheck {
    reader: Arc<CatalogTrustReader>,
    id: Option<String>,
    left: tokio::sync::Mutex<Duration>,
    refusal: Mutex<Option<ProviderError>>,
}

impl ForkListCheck {
    /// Whether the transport ended on the local check's error, not a provider error.
    pub fn refused(&self, error: &ProviderError) -> bool {
        self.refusal.lock().unwrap().as_ref() == Some(error)
    }
}

#[async_trait::async_trait]
impl BeforeAttempt for ForkListCheck {
    async fn check(&self) -> Result<(), ProviderError> {
        let left = self.left.lock().await;
        let wait = TrustWait {
            left,
            reader: &self.reader,
            started: self.reader.now(),
        };
        let refusal = frozen_refusal(
            &self.reader,
            self.id.as_deref(),
            wait.started + *wait.left,
            true,
        )
        .await;
        *self.refusal.lock().unwrap() = refusal.clone();
        refusal.map_or(Ok(()), Err)
    }
}

// Charge a cancelled transport check as well; routing, the vault, and the provider don't
// spend this budget when no trust check is running.
struct TrustWait<'a> {
    left: tokio::sync::MutexGuard<'a, Duration>,
    reader: &'a CatalogTrustReader,
    started: Instant,
}

impl Drop for TrustWait<'_> {
    fn drop(&mut self) {
        *self.left = self
            .left
            .saturating_sub(self.reader.now().saturating_duration_since(self.started));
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
