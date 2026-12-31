use std::path::{Path, PathBuf};

use broca_session_store::durable::sync_dir;

use super::super::evidence::ExchangeIntent;
use super::super::intent::compare_class;
use super::super::paths::{real_dir, require_same_volume, UNSAFE_PATH};
use super::{CheckResult, DAMAGED};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Layout {
    Unmoved,
    OriginalSaved,
    Installed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Rename {
    SaveOriginal,
    Install,
}

pub(super) struct Endpoints {
    pub live: PathBuf,
    pub candidate: PathBuf,
    pub previous: PathBuf,
}

impl Endpoints {
    pub fn layout(&self, root: &Path, original_present: bool) -> CheckResult<Layout> {
        let live = present(root, &self.live)?;
        let candidate = present(root, &self.candidate)?;
        let previous = present(root, &self.previous)?;
        match (original_present, live, candidate, previous) {
            (true, true, true, false) | (false, false, true, false) => Ok(Layout::Unmoved),
            (true, false, true, true) => Ok(Layout::OriginalSaved),
            (true, true, false, true) | (false, true, false, false) => Ok(Layout::Installed),
            _ => Err(DAMAGED),
        }
    }

    pub fn compare(
        &self,
        layout: Layout,
        intent: &ExchangeIntent,
        worked: &mut impl FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()> {
        let incoming = Some(intent.candidate_digest.as_str());
        let old = intent.old_digest.as_deref();
        let (live, candidate, previous) = match layout {
            Layout::Unmoved => (old, incoming, None),
            Layout::OriginalSaved => (None, incoming, old),
            Layout::Installed => (incoming, None, old),
        };
        compare_class(&self.live, live, &mut *worked)?;
        compare_class(&self.candidate, candidate, &mut *worked)?;
        compare_class(&self.previous, previous, worked)
    }

    pub fn rename(
        &self,
        root: &Path,
        rename: Rename,
        before_rename: impl FnOnce() -> CheckResult<()>,
    ) -> CheckResult<()> {
        let (from, to) = self.rename_paths(rename);
        #[cfg(test)]
        super::tests::before_rename(rename, from)?;
        if !present(root, from)? || present(root, to)? {
            return Err(DAMAGED);
        }
        before_rename()?;
        broca_owner_only::rename(from, to)?;
        #[cfg(test)]
        super::tests::at(super::tests::Cut::AfterRename(rename))?;
        self.sync_parents(rename)
    }

    fn rename_paths(&self, rename: Rename) -> (&Path, &Path) {
        match rename {
            Rename::SaveOriginal => (&self.live, &self.previous),
            Rename::Install => (&self.candidate, &self.live),
        }
    }

    pub fn sync_parents(&self, rename: Rename) -> CheckResult<()> {
        let (from, to) = self.rename_paths(rename);
        let destination = sync_dir(to.parent().ok_or(UNSAFE_PATH)?);
        let source = sync_dir(from.parent().ok_or(UNSAFE_PATH)?);
        destination?;
        source?;
        Ok(())
    }
}

// Every endpoint is a single child of a checked root, undo directory, or
// private directory. Never walk one of the classes just to authorize a rename.
fn present(root: &Path, endpoint: &Path) -> CheckResult<bool> {
    let parent = endpoint.parent().ok_or(UNSAFE_PATH)?;
    if !real_dir(parent)? {
        return Err(UNSAFE_PATH);
    }
    require_same_volume(root, parent)?;
    let exists = real_dir(endpoint)?;
    if exists {
        require_same_volume(root, endpoint)?;
    }
    Ok(exists)
}
