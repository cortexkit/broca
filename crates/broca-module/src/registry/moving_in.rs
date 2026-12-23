//! Taking a chat in that ran in another session until now (`crate::move_in`).

use std::sync::{Arc, OnceLock};

use broca_protocol::{BindPrincipal, SendScope};
use cortexkit_role_llm_runner::sealed::{ImportReply, ImportRequest};

use super::leaving::SealedHistoryError;
use super::{LineageKey, LineageRegistry};
use crate::move_in::{
    self, MoveInCommand, MoveInError, PackageSource, PackageSources, PageError, Project,
};
use crate::store_import::{ImportRefusal, StoreCommand, StoreOutcome};

/// Where packages are read. Until the module says so at its start, none can be.
#[derive(Default)]
pub(super) struct Packages {
    own: OnceLock<Arc<dyn PackageSource>>,
    others: OnceLock<Arc<dyn PackageSources>>,
}

impl From<MoveInError> for SealedHistoryError {
    fn from(error: MoveInError) -> Self {
        match error {
            MoveInError::Refused(refusal) => refusal.into(),
            MoveInError::Transient(message) => Self::Transient(message),
        }
    }
}

impl From<ImportRefusal> for SealedHistoryError {
    fn from(refusal: ImportRefusal) -> Self {
        Self::Import(Box::new(refusal))
    }
}

impl LineageRegistry {
    /// Serves the packages of this module's own sessions, so that a chat which stays in the module
    /// needs no route to it. The first call decides.
    pub fn read_own_packages_from(&self, source: Arc<dyn PackageSource>) {
        let _ = self.inner.packages.own.set(source);
    }

    /// Opens the packages of other modules. The first call decides.
    pub fn read_packages_through(&self, sources: Arc<dyn PackageSources>) {
        let _ = self.inner.packages.others.set(sources);
    }

    /// Takes the chat that `request` names into the session `key`, which has to be empty, or
    /// answers what the same request answered before. The caller becomes the session's owner.
    pub async fn move_in(
        &self,
        key: &LineageKey,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
        project: Option<Project>,
        request: ImportRequest,
    ) -> Result<ImportReply, SealedHistoryError> {
        // Before anything is created for a request that can't be carried out.
        move_in::check_request(&request, key)?;
        let principal = principal.ok_or(SealedHistoryError::NotPermitted)?;
        let scope = match scope {
            SendScope::Stamped(stamped) => Some(&stamped.scope),
            _ => None,
        };
        let runtime = self.store_creating()?;
        let packages = self.packages_of(&request.package.runner_module, key);
        let packages = packages.await.map_err(MoveInError::from)?;
        let command = StoreCommand::MoveIn(Box::new(MoveInCommand {
            request,
            principal: principal.clone(),
            scope: scope.cloned(),
            project,
            now_ms: self.now_ms(),
            packages,
            parts: runtime,
        }));
        match Box::pin(self.route_store_command(key, command)).await? {
            StoreOutcome::MovedIn(reply) => Ok(reply),
            StoreOutcome::Refused(refusal) => Err(match refusal.code {
                "owner_required" | "scope_required" => SealedHistoryError::NotPermitted,
                _ => refusal.into(),
            }),
            StoreOutcome::ScopeRefused(_) => Err(SealedHistoryError::NotPermitted),
            StoreOutcome::Transient(message) => Err(SealedHistoryError::Transient(message)),
            other => {
                tracing::error!(session = ?key, answer = ?other,
                    error = "a chat's import was answered as another command", "misrouted answer");
                Err(ImportRefusal::new(
                    "internal_error",
                    "broca could not take this chat in. Retrying won't help.",
                )
                .into())
            }
        }
    }

    async fn packages_of(
        &self,
        runner_module: &str,
        key: &LineageKey,
    ) -> Result<Arc<dyn PackageSource>, PageError> {
        let packages = &self.inner.packages;
        let none = || PageError::Unavailable("the runner's packages can't be read here".into());
        if runner_module == move_in::RUNNER_MODULE {
            return packages.own.get().cloned().ok_or_else(none);
        }
        let others = packages.others.get().ok_or_else(none)?;
        others.open(runner_module, key).await
    }
}
