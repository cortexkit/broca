use std::fs::Metadata;

use super::super::super::checks::checked_type;
use super::super::super::evidence::return_owner::Identity;
use super::super::super::evidence::return_record::exact_name;
use super::super::super::evidence::{
    read_staged_return, StagedReturn, PRIVATE_PREFIX, SENTINEL_NAME,
};
use super::super::super::{paths, CheckResult, StateRootLock};
use super::super::DAMAGED;

pub(super) struct ReturnSources<'lock> {
    staged: StagedReturn<'lock>,
    identities: Identities,
}

#[derive(PartialEq, Eq)]
struct Identities {
    root: (u64, u64),
    private: (u64, u64),
    live: (u64, u64),
    original: Option<(u64, u64)>,
    sentinel: (u64, u64),
    lock: (u64, u64),
}

impl ReturnSources<'_> {
    pub(super) fn read(lock: &StateRootLock) -> CheckResult<Option<ReturnSources<'_>>> {
        let Some(staged) = read_staged_return(lock)? else {
            return Ok(None);
        };
        let identities = Identities::read(lock, &staged)?;
        Ok(Some(ReturnSources { staged, identities }))
    }

    pub(super) fn staged(&self) -> &StagedReturn<'_> {
        &self.staged
    }

    pub(super) fn workspace_ids(&self) -> CheckResult<(Identity, [Identity; 3])> {
        let ids = &self.identities;
        Ok((
            ids.private,
            [ids.root, ids.live, ids.original.ok_or(DAMAGED)?],
        ))
    }

    pub(super) fn recheck(&self, lock: &StateRootLock) -> CheckResult<()> {
        let current = Self::read(lock)?.ok_or(DAMAGED)?;
        if self.staged.receipt() != current.staged.receipt()
            || self.staged.direction() != current.staged.direction()
            || self.staged.live() != current.staged.live()
            || self.staged.original() != current.staged.original()
            || self.identities != current.identities
        {
            return Err(DAMAGED);
        }
        Ok(())
    }
}

impl Identities {
    fn read(lock: &StateRootLock, staged: &StagedReturn<'_>) -> CheckResult<Self> {
        let binding = staged.binding();
        let root = &binding.resolved_destination;
        let root_id = paths::identity(root)?;
        let sentinel = root.join(SENTINEL_NAME);
        let lock_path = lock.path();
        for path in [&sentinel, lock_path] {
            if !checked_type(path, Metadata::is_file, paths::UNSAFE_PATH)? {
                return Err(DAMAGED);
            }
            exact_name(path)?;
            paths::require_same_volume(root, path)?;
        }
        // The reader has already checked these directories and the exact sentinel for the run.
        // Their identities let a recheck detect substitutions that preserve all file bytes.
        Ok(Self {
            root: root_id,
            private: paths::identity(&root.join(format!("{PRIVATE_PREFIX}{}", binding.run)))?,
            live: paths::identity(staged.live().0)?,
            original: staged
                .original()
                .map(|(path, _)| paths::identity(path))
                .transpose()?,
            sentinel: paths::identity(&sentinel)?,
            lock: paths::identity(lock_path)?,
        })
    }
}
