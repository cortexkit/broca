use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;

use broca_core::session_refs::session_addr;
use broca_protocol::BindIdentity;
use broca_store::{session_folder::FolderWrite, SqliteStore};

use super::Claim;
use crate::store_open::blocking;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RetirementError {
    Temporary,
    Lasting,
    Storage,
}

impl fmt::Display for RetirementError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Temporary => "Folder observation is in use.",
            Self::Lasting => "Folder observation does not permit retirement.",
            Self::Storage => "Folder observation retirement could not be stored.",
        })
    }
}

impl std::error::Error for RetirementError {}

/// Keeps folder evidence exclusive from before the head write until the protected operation ends.
/// The caller must keep the existing session lease or cut while this guard is alive.
#[must_use]
pub(crate) struct RetirementGuard<'a>(Option<ActiveRetirement<'a>>);

struct ActiveRetirement<'a> {
    claim: Claim,
    store: &'a SqliteStore,
    address: String,
    bind: BindIdentity,
}

impl<'a> RetirementGuard<'a> {
    /// The path must be the exact spelling used to open the run index. With no index,
    /// a standalone runtime does not need to claim the bind or write folder evidence.
    pub(crate) fn retire(
        store: Option<&'a SqliteStore>,
        store_path: &Path,
        bind: &BindIdentity,
        wait_for_live: bool,
    ) -> Result<Self, RetirementError> {
        let Some(store) = store else {
            return Ok(Self(None));
        };
        let mut claim = None;
        if wait_for_live {
            blocking::section(&mut || {
                claim = Claim::take_after_live(
                    store_path.as_os_str(),
                    bind,
                    crate::actor::SHUTDOWN_SEAL_BOUND,
                );
            });
        } else {
            claim = Claim::take(store_path.as_os_str(), bind);
        }
        let claim = claim.ok_or(RetirementError::Temporary)?;
        let active = ActiveRetirement {
            claim,
            store,
            address: session_addr(bind),
            bind: bind.clone(),
        };
        active.write(Write::Retire)?;
        Ok(Self(Some(active)))
    }

    /// Call immediately after a successful head write. Failure to forget the retired row
    /// cannot undo that write and must not replace its result.
    pub(crate) fn invalidate(&self) {
        if let Some(active) = &self.0 {
            if active.write(Write::Invalidate).is_err() {
                tracing::warn!("Could not invalidate retired folder observation.");
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Write {
    Retire,
    Invalidate,
}

impl ActiveRetirement<'_> {
    fn write(&self, write: Write) -> Result<(), RetirementError> {
        let mut result = None;
        // The lease or cut lives on the caller's stack. Complete one SQL operation here,
        // rather than queuing work that could survive cancellation of that caller.
        blocking::section(&mut || {
            let mut state = self
                .claim
                .fence
                .state
                .lock()
                .expect("folder bind lock poisoned");
            if state.retired {
                result = Some(Ok(()));
                return;
            }
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                #[cfg(test)]
                test_hooks::before_sql(write);
                match write {
                    Write::Retire => self
                        .store
                        .retire_folder_observation(&self.address, &self.bind),
                    Write::Invalidate => self
                        .store
                        .invalidate_folder_observation(&self.address, &self.bind),
                }
            }));
            result = Some(match outcome {
                Ok(Ok(FolderWrite::Applied(_))) => {
                    if write == Write::Invalidate {
                        state.failure = None;
                        state.retired = true;
                    }
                    Ok(())
                }
                Ok(Ok(FolderWrite::Refused(_))) => Err(RetirementError::Lasting),
                Ok(Err(_)) | Err(_) => {
                    state.fail(false);
                    Err(RetirementError::Storage)
                }
            });
        });
        result.expect("the blocking section runs on the caller's stack")
    }
}

#[cfg(test)]
pub(crate) mod test_hooks;
