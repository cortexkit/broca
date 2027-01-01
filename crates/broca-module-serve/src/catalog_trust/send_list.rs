//! What a new send asks before it is admitted, and a queued one when its turn has come: whether the
//! installed model list may be used, and a fresh one from Model Catalog when it may not.

use super::reader::SAVE_BUDGET;
use super::*;

use std::sync::atomic::{AtomicBool, Ordering};

use broca_core::run::{CatalogWithdrawn, RunError};
use broca_module::executor::SendListCheck;
use broca_module::SEND_LIST_LIMIT;
use cortexkit_role_llm_runner::errors::causes;

use crate::catalog_refresh::{CatalogPoller, PollError};

/// A send stops waiting for a refresh this long before its time is up, which leaves time for one
/// more check. That is enough even when the trust record can't be read from its file and Model
/// Catalog has to be asked for it.
const LAST_LOOK: Duration = Duration::from_millis(200);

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
    #[cfg(feature = "test-clock")]
    frozen_due_id: OnceLock<String>,
}

impl SendList {
    pub fn new(trust: Arc<CatalogTrustReader>, lists: impl ListSource + 'static) -> Arc<Self> {
        Arc::new(Self {
            trust,
            lists: Box::new(lists),
            proven: AtomicBool::new(false),
            #[cfg(feature = "test-clock")]
            frozen_due_id: OnceLock::new(),
        })
    }

    /// Exercise what happens when the next queued turn already has settings durably tied to `id`.
    /// Actual queued sends store no such settings before their run starts.
    #[cfg(feature = "test-clock")]
    pub fn test_frozen_due_id(&self, id: &str) {
        assert!(self.frozen_due_id.set(id.to_owned()).is_ok());
    }

    /// Whether the installed list may be read for something other than a send. A list read from
    /// disk at a start is no permission to use it, so this asks until a check has found the
    /// installed list usable once.
    pub async fn is_proven(&self) -> bool {
        self.proven.load(Ordering::Acquire) || self.may_admit(SEND_LIST_LIMIT).await.is_ok()
    }

    /// Whether settings read from the list `id` may be used now. `None` when that has to be checked
    /// again.
    pub fn permits_now(&self, id: Option<&str>) -> Option<bool> {
        let (decision, _) = self.trust.decision_now()?;
        Some(decision.data_use(CatalogData::SavedCopy(id)) == DataUse::Current)
    }

    /// [`Self::permits_now`], checked again if needed within `left`. Never waits for a new list.
    /// Longer than one check there is nothing to wait for but a withdrawal being saved.
    pub async fn permits(&self, id: Option<&str>, left: Duration) -> bool {
        let deadline = self.trust.now() + left.min(CHECK_WINDOW);
        let judged = self.trust.judge_by(deadline, |decision| {
            decision.data_use(CatalogData::SavedCopy(id))
        });
        judged.await.1 == DataUse::Current
    }

    /// What `decision` makes of the installed list, and whether there is one.
    fn list_use(&self, decision: &TrustDecision) -> (DataUse, bool) {
        let installed = self.lists.installed();
        let data = match &installed {
            None => CatalogData::NoCopy,
            Some(id) => CatalogData::SavedCopy(id.as_deref()),
        };
        (decision.data_use(data), installed.is_some())
    }

    fn pending_refusal(&self) -> RunError {
        // A queued send doesn't own settings just because the catalog is cached or its provider
        // was built. The settings would need to have been saved for the turn before it was due.
        let data = CatalogData::NoCopy;
        #[cfg(feature = "test-clock")]
        let data = self
            .frozen_due_id
            .get()
            .map_or(data, |id| CatalogData::Frozen(Some(id)));
        match TrustDecision::Pending.data_use(data) {
            DataUse::Blocked(cause) => withdrawn(cause),
            DataUse::NoCatalog => {
                // Keep the ordinary transient reply, without the queue wait used when a helper
                // such as Routing or the vault hasn't answered. Model Catalog did answer.
                RunError::WaitingCantHelp("no model list may be used right now".into())
            }
            DataUse::Current | DataUse::Refresh => unreachable!("pending permits no list"),
        }
    }
}

#[async_trait::async_trait]
impl SendListCheck for SendList {
    fn permitted_for(&self) -> Option<Duration> {
        let (decision, usable_for) = self.trust.decision_now()?;
        if self.list_use(&decision).0 != DataUse::Current {
            return None;
        }
        self.proven.store(true, Ordering::Release);
        Some(usable_for)
    }

    fn list_id(&self) -> Option<String> {
        self.lists.installed().flatten()
    }

    async fn still_permits(&self, id: Option<&str>) -> bool {
        self.permits(id, CHECK_WINDOW).await && self.list_id().as_deref() == id
    }

    async fn may_admit(&self, left: Duration) -> Result<(), RunError> {
        let deadline = self.trust.now() + left;
        let mut changes = self.trust.changes();
        let mut refresh = None;
        let mut refresh_ended = false;
        loop {
            changes.borrow_and_update();
            let mut has_list = false;
            // Longer than this nobody waits for a withdrawal to be saved, however much time there
            // is for a new list.
            let saved_by = deadline.min(self.trust.now() + SAVE_BUDGET);
            let judged = self.trust.judge_by(saved_by, |decision| {
                let (data_use, installed) = self.list_use(decision);
                has_list = installed;
                data_use
            });
            let (decision, data_use) = judged.await;
            if decision == TrustDecision::Pending {
                return Err(self.pending_refusal());
            }
            let (refusal, waits) = match data_use {
                DataUse::Current => {
                    self.proven.store(true, Ordering::Release);
                    return Ok(());
                }
                // While the list is being read, a check without an answer decides nothing yet:
                // the next one may have one.
                DataUse::Blocked(cause) => (withdrawn(cause), refresh.is_some() && cause.is_some()),
                DataUse::Refresh | DataUse::NoCatalog => match decision {
                    // Only a verified record proves that the saved list was replaced.
                    TrustDecision::Verified(_) if has_list => {
                        let cause = causes::MODEL_LIST_REFRESH_FAILED;
                        (withdrawn(Some(cause)), true)
                    }
                    decision => (
                        RunError::Transient("no model list may be used right now".into()),
                        matches!(decision, TrustDecision::Verified(_) | TrustDecision::Legacy),
                    ),
                },
            };
            let left = deadline.saturating_duration_since(self.trust.now());
            let unanswered = data_use == DataUse::Blocked(Some(causes::TRUST_RECORD_UNREADABLE));
            if unanswered && refresh.is_none() && !self.trust.is_closing() && left > LAST_LOOK {
                // Nobody has said anything about the list, so there is nothing to refuse yet, and a
                // refresh wouldn't help. A queued send that ended here would lose its message.
                self.trust.next_look(&mut changes, deadline).await;
                continue;
            }
            if refresh_ended || !waits || left <= LAST_LOOK {
                return Err(refusal);
            }
            // The refresh goes on when the send stops waiting for it.
            let reading = refresh.get_or_insert_with(|| self.lists.refresh());
            tokio::select! {
                biased;
                done = reading => {
                    refresh = None;
                    if let Err(error) = done {
                        warn_refresh_failed(&error);
                        refresh_ended = true;
                    }
                }
                // The answer rests on what is known at the end of the wait, not on the check that
                // started the refresh.
                () = self.trust.outdated(&mut changes) => {}
                () = tokio::time::sleep(left - LAST_LOOK) => {
                    warn_stopped_waiting();
                    refresh = None;
                    refresh_ended = true;
                }
            }
        }
    }
}

// Functions of their own, because the list of Broca's log sentences can't show one that is written
// inside `select!`.
fn warn_refresh_failed(error: &PollError) {
    tracing::warn!(target: "catalog", %error, "a send could not refresh the model list");
}

fn warn_stopped_waiting() {
    tracing::warn!(target: "catalog", "a send stopped waiting for the model list");
}

fn withdrawn(cause: Option<&str>) -> RunError {
    RunError::CatalogWithdrawn(CatalogWithdrawn {
        cause: cause.map(str::to_owned),
    })
}
