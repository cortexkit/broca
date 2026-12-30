//! Taking a chat in that ran in another session until now (`crate::move_in`).

use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use broca_protocol::{BindPrincipal, SendScope};
use cortexkit_role_llm_runner::sealed::{ImportReply, ImportRequest};

use super::exporting::PackageError;
use super::leaving::{may_move_in, SealedHistoryError};
use super::{LineageKey, LineageRegistry, OpenError};
use crate::harness_move::MoveRefusal;
use crate::move_in::{
    self, MoveInCommand, MoveInError, PackageSource, PackageSources, Page, PageError, PageRead,
    Project,
};
use crate::store_import::{ImportRefusal, StoreCommand, StoreOutcome};

/// Where packages are read. Until the module says so at its start, only its own can be.
#[derive(Default)]
pub(super) struct Sources {
    others: OnceLock<Arc<dyn PackageSources>>,
    /// What a test serves in place of this module's own packages.
    #[cfg(test)]
    own: OnceLock<Arc<dyn PackageSource>>,
}

/// The packages of this module's own sessions. A chat that stays in the module needs no route to
/// it, but the module is a reader like any other: only a package exported for it is read.
struct OwnPackages {
    registry: LineageRegistry,
    reader: BindPrincipal,
}

#[async_trait]
impl PackageSource for OwnPackages {
    async fn page(&self, read: PageRead<'_>) -> Result<Page, PageError> {
        let (registry, reader) = (&self.registry, Some(&self.reader));
        let scope = &SendScope::Internal;
        let PageRead {
            package_id,
            media_ref,
            offset,
            limit,
        } = read;
        let page = match media_ref {
            None => {
                let page = registry.package_page(reader, scope, package_id, offset, limit);
                Box::pin(page).await
            }
            Some(media_ref) => {
                let page = registry.media_page(reader, scope, package_id, media_ref, offset, limit);
                Box::pin(page).await
            }
        };
        let page = page.map_err(|error| match error {
            PackageError::Transient(message) => PageError::Unavailable(message),
            error => PageError::Refused {
                code: error.code().into(),
                message: error.message(),
            },
        })?;
        Ok(Page::new(page.bytes, page.next_offset))
    }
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
        use cortexkit_role_llm_runner::errors;

        // The store also serves ordinary imports. Its internal errors do not tell the
        // coordinator whether the destination was created. Retrying under the same key
        // lets it recover the receipt without starting a second import.
        let refusal = match refusal.code {
            "owner_required" | "scope_required" => return Self::NotPermitted,
            "session_exists" => {
                return Self::InvalidParams {
                    field: Some("session_name".into()),
                    message: "The destination session name is already in use.".into(),
                }
            }
            code if errors::CODES.contains(&code) => refusal,
            cause => ImportRefusal::new(
                errors::TRANSIENT,
                "The chat import could not be confirmed. Try again.",
            )
            .with_detail(serde_json::json!({"cause": cause})),
        };
        Self::Import(Box::new(refusal))
    }
}

impl LineageRegistry {
    /// Serves packages in place of this module's own. The first call decides.
    #[cfg(test)]
    pub(crate) fn read_own_packages_from(&self, source: Arc<dyn PackageSource>) {
        let _ = self.inner.package_sources.own.set(source);
    }

    /// Opens the packages of other modules. The first call decides.
    pub fn read_packages_through(&self, sources: Arc<dyn PackageSources>) {
        let _ = self.inner.package_sources.others.set(sources);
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
        let own_module = runtime.executor().runner_module().to_owned();
        let packages = self.packages_of(&request.package.runner_module, own_module, key);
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
        let taken = match Box::pin(self.route_store_command(key, command)).await {
            Err(OpenError::SessionLeft) => {
                // Whether a session was left is its owner's business too.
                let ownership = self.owner_ownership(key).await?;
                return Err(match may_move_in(&ownership, Some(principal), scope) {
                    true => SealedHistoryError::Move(MoveRefusal::Left),
                    false => SealedHistoryError::NotPermitted,
                });
            }
            taken => taken?,
        };
        match taken {
            StoreOutcome::MovedIn(reply) => Ok(reply),
            StoreOutcome::Refused(refusal) => Err(refusal.into()),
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
        own_module: String,
        key: &LineageKey,
    ) -> Result<Arc<dyn PackageSource>, PageError> {
        let sources = &self.inner.package_sources;
        if runner_module == own_module {
            #[cfg(test)]
            if let Some(own) = sources.own.get() {
                return Ok(Arc::clone(own));
            }
            return Ok(Arc::new(OwnPackages {
                registry: self.clone(),
                reader: BindPrincipal::Reserved {
                    module_id: own_module,
                },
            }));
        }
        let none = || PageError::Unavailable("the runner's packages can't be read here".into());
        let others = sources.others.get().ok_or_else(none)?;
        others.open(runner_module, key).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_role_llm_runner::errors;

    #[test]
    fn a_private_import_error_is_not_a_final_move_refusal() {
        for cause in ["session_busy", "internal_error", "other_store_error"] {
            let error = SealedHistoryError::from(ImportRefusal::new(cause, "private detail"));
            assert_eq!(error.code(), errors::TRANSIENT, "{cause}");
            assert!(errors::is_retryable(error.code()));
            assert_eq!(error.detail(), Some(serde_json::json!({"cause":cause})));
        }
    }

    #[test]
    fn transfer_imports_preserve_contract_errors_and_hide_owner_checks() {
        for code in ["owner_required", "scope_required"] {
            let error = SealedHistoryError::from(ImportRefusal::new(code, "private detail"));
            assert_eq!(error.code(), errors::HARNESS_MOVE_NOT_PERMITTED);
            assert_eq!(error.detail(), None);
        }
        let error = SealedHistoryError::from(move_in::numbering_differs(7));
        assert_eq!(error.code(), errors::HARNESS_MOVE_NUMBERING_DIFFERS);
        assert_eq!(error.detail(), Some(serde_json::json!({"source_entry":7})));
    }
}
