//! What a new send asks before it is admitted: whether the installed model list may be used, and
//! a fresh one from Model Catalog when it may not.

use super::*;

use std::sync::atomic::{AtomicBool, Ordering};

use broca_core::run::{CatalogWithdrawn, RunError};
use broca_module::executor::SendListCheck;
use cortexkit_role_llm_runner::errors::causes;

use crate::catalog_refresh::{CatalogPoller, PollError};

/// How long one check may hold its send. A refresh that takes longer goes on without the send.
const SEND_BUDGET: Duration = Duration::from_secs(3);

/// The installed model list and the refresh that replaces it.
#[async_trait::async_trait]
pub trait ListSource: Send + Sync {
    /// The trust id of the installed list: `None` without a list, and `Some(None)` for a list
    /// read from a Model Catalog that served no trust record.
    fn installed(&self) -> Option<Option<String>>;

    /// Reads the list again, or waits for a read that is already going on. Dropping this ends
    /// only the wait.
    async fn refresh(&self) -> Result<(), PollError>;
}

#[async_trait::async_trait]
impl ListSource for Arc<CatalogPoller> {
    fn installed(&self) -> Option<Option<String>> {
        self.installed_id()
    }

    async fn refresh(&self) -> Result<(), PollError> {
        self.poll().await
    }
}

/// The check of new sends, and whether any check has found the installed list usable since this
/// process started.
pub struct SendList {
    trust: Arc<CatalogTrustReader>,
    lists: Box<dyn ListSource>,
    proven: AtomicBool,
}

impl SendList {
    pub fn new(trust: Arc<CatalogTrustReader>, lists: impl ListSource + 'static) -> Arc<Self> {
        Arc::new(Self {
            trust,
            lists: Box::new(lists),
            proven: AtomicBool::new(false),
        })
    }

    /// Whether the installed list may be read for something other than a send. A list read from
    /// disk at a start is no permission to use it, so this asks until a check has found the
    /// installed list usable once.
    pub async fn is_proven(&self) -> bool {
        self.proven.load(Ordering::Acquire) || self.may_admit().await.is_ok()
    }
}

#[async_trait::async_trait]
impl SendListCheck for SendList {
    async fn may_admit(&self) -> Result<(), RunError> {
        let deadline = self.trust.now() + SEND_BUDGET;
        // The answer after a refresh rests on what is known then, not on the check that started
        // it. That takes one more check, so the refresh doesn't get all of the time.
        let refresh_until = deadline - CHECK_WINDOW;
        let mut refresh_failed = false;
        loop {
            let mut has_list = false;
            let judged = self.trust.judge_by(deadline, |decision| {
                let installed = self.lists.installed();
                has_list = installed.is_some();
                decision.data_use(match &installed {
                    None => CatalogData::NoCopy,
                    Some(id) => CatalogData::SavedCopy(id.as_deref()),
                })
            });
            let (decision, data_use) = judged.await;
            match data_use {
                DataUse::Current => {
                    self.proven.store(true, Ordering::Release);
                    return Ok(());
                }
                DataUse::Blocked(cause) => return Err(withdrawn(cause)),
                DataUse::Refresh | DataUse::NoCatalog => {}
            }
            let can_refresh =
                matches!(decision, TrustDecision::Verified(_) | TrustDecision::Legacy);
            if refresh_failed || !can_refresh {
                return Err(match decision {
                    // Only a verified record proves that the saved list was replaced.
                    TrustDecision::Verified(_) if has_list => {
                        withdrawn(Some(causes::MODEL_LIST_REFRESH_FAILED))
                    }
                    _ => RunError::Transient("no model list may be used right now".into()),
                });
            }
            let left = refresh_until.saturating_duration_since(self.trust.now());
            refresh_failed = match tokio::time::timeout(left, self.lists.refresh()).await {
                Ok(Ok(())) => false,
                Ok(Err(error)) => {
                    tracing::warn!(target: "catalog", %error, "a send could not refresh the model list");
                    true
                }
                Err(_) => {
                    tracing::warn!(target: "catalog", "a send stopped waiting for the model list");
                    true
                }
            };
        }
    }
}

fn withdrawn(cause: Option<&str>) -> RunError {
    RunError::CatalogWithdrawn(CatalogWithdrawn {
        cause: cause.map(str::to_owned),
    })
}
