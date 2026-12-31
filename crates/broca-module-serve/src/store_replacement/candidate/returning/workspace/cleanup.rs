use broca_records::floor::{FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME};

use super::super::super::super::evidence::return_record::exact_name;
use super::super::super::PREPARING_MARKER;
use super::super::settled::CONSUMED_MARKER;
use super::*;

use paths::mount::Mount;

pub(super) fn reclaim(
    private: &Path,
    private_id: Identity,
    protected: [Identity; 3],
    process: [u8; 16],
    transaction: [u8; 32],
) -> CheckResult<()> {
    if directory_id(private)? != Some(private_id) {
        return Err(paths::UNSAFE_PATH);
    }
    for entry in fs::read_dir(private)? {
        let name = entry?.file_name();
        let Some(attempt) = return_owner::committed_attempt(&name)? else {
            continue;
        };
        let layout = Layout::new(private, attempt);
        let mut receipt = return_owner::read(private, attempt, private_id.0)?;
        let owner = &receipt.owner;
        if owner.transaction != transaction || owner.private != private_id {
            return Err(DAMAGED);
        }
        if protected.contains(&owner.work) || protected.contains(&owner.class) {
            return Err(paths::UNSAFE_PATH);
        }
        let earlier_process = owner.process != process;
        if receipt.has_publication_link() {
            if !earlier_process {
                return Err(paths::UNSAFE_PATH);
            }
            layout.check_empty_class(owner)?;
            let mount = Mount::for_cleanup(private, true)?;
            for path in [
                &layout.root,
                &layout.class,
                &receipt.path(private),
                &receipt.temp(private),
            ] {
                mount.check(path)?;
            }
            receipt = receipt.finish_link(private)?;
        }
        receipt.require_single(private)?;
        if earlier_process {
            layout.remove(&receipt, true)?;
        } else {
            // A second preparation under the same lock must not reclaim another
            // live workspace owned by this process.
            layout.state(&receipt.owner)?;
        }
    }
    Ok(())
}

enum State {
    Missing,
    EmptyRoot,
    ClassPresent,
}

impl Layout {
    fn state(&self, owner: &Owner) -> CheckResult<State> {
        if directory_id(&self.private)? != Some(owner.private)
            || owner.work.0 != owner.private.0
            || owner.class.0 != owner.work.0
            || owner.work == owner.private
            || owner.class == owner.private
            || owner.class == owner.work
        {
            return Err(paths::UNSAFE_PATH);
        }
        match directory_id(&self.root)? {
            None => return Ok(State::Missing),
            Some(id) if id == owner.work => (),
            Some(_) => return Err(paths::UNSAFE_PATH),
        }
        match directory_id(&self.class)? {
            Some(id) if id == owner.class => Ok(State::ClassPresent),
            None if empty(&self.root)? => Ok(State::EmptyRoot),
            _ => Err(paths::UNSAFE_PATH),
        }
    }

    pub(super) fn require_class(&self, owner: &Owner) -> CheckResult<()> {
        if !matches!(self.state(owner)?, State::ClassPresent) {
            return Err(paths::UNSAFE_PATH);
        }
        Ok(())
    }

    pub(super) fn check_empty_class(&self, owner: &Owner) -> CheckResult<()> {
        self.require_class(owner)?;
        let mut entries = fs::read_dir(&self.root)?;
        if entries
            .next()
            .transpose()?
            .is_none_or(|entry| entry.path() != self.class)
            || entries.next().transpose()?.is_some()
            || !empty(&self.class)?
        {
            return Err(paths::UNSAFE_PATH);
        }
        Ok(())
    }

    pub(super) fn remove(&self, receipt: &Observed, stale: bool) -> CheckResult<()> {
        let owner = &receipt.owner;
        let state = self.state(owner)?;
        let mount = Mount::for_cleanup(&self.private, stale)?;
        mount.check(&receipt.path(&self.private))?;
        self.check_mount(&state, &mount)?;
        let current = return_owner::read(&self.private, &owner.attempt, owner.private.0)?;
        current.require_single(&self.private)?;
        if &current != receipt {
            return Err(paths::UNSAFE_PATH);
        }
        if matches!(state, State::ClassPresent) {
            let metadata = self.metadata_files(stale, &mount)?;
            // Normal Drop may unlink an injected hard link without writing or following it.
            // Reclaiming a previous process's copy requires the stronger single-link check.
            check_tree(&self.class, stale, |path| mount.check(path))?;
            self.require_class(owner)?;
            self.check_mount(&state, &mount)?;
            for path in metadata {
                fs::remove_file(path)?;
            }
            // If deletion stops after the class is gone, no metadata may reappear in the root.
            sync_dir(&self.root)?;
            fs::remove_dir_all(&self.class)?;
            #[cfg(test)]
            super::super::super::super::transaction_tests::at("return work class removed")?;
        }
        // Never recurse on an absent class or an unchecked root. remove_dir enforces emptiness.
        match self.state(owner)? {
            State::EmptyRoot => {
                mount.check(&self.root)?;
                fs::remove_dir(&self.root)?;
            }
            State::Missing => (),
            State::ClassPresent => return Err(paths::UNSAFE_PATH),
        }
        // The ownership receipt must outlast the directory removal, even across a power loss.
        sync_dir(&self.private)?;
        receipt.retire(&self.private)
    }

    fn check_mount(&self, state: &State, mount: &Mount) -> CheckResult<()> {
        if !matches!(state, State::Missing) {
            mount.check(&self.root)?;
        }
        if matches!(state, State::ClassPresent) {
            mount.check(&self.class)?;
        }
        Ok(())
    }

    fn metadata_files(&self, single_link: bool, mount: &Mount) -> CheckResult<Vec<PathBuf>> {
        let mut files = Vec::new();
        for entry in fs::read_dir(&self.root)? {
            let path = entry?.path();
            if path == self.class {
                continue;
            }
            let meta = fs::symlink_metadata(&path)?;
            if !meta.is_file()
                || broca_owner_only::is_reparse(&meta)
                || !path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(settlement_file)
            {
                return Err(paths::UNSAFE_PATH);
            }
            exact_name(&path)?;
            paths::require_same_volume(&self.root, &path)?;
            mount.check(&path)?;
            if single_link {
                check_single_link(&path, &meta)?;
            }
            files.push(path);
        }
        Ok(files)
    }
}

fn empty(dir: &Path) -> CheckResult<bool> {
    Ok(fs::read_dir(dir)?.next().transpose()?.is_none())
}

fn settlement_file(name: &str) -> bool {
    matches!(name, PREPARING_MARKER | CONSUMED_MARKER | FEATURE_FLOOR_FILENAME | FORMAT_FLOOR_FILENAME | "feature-floor.lock")
        // A crash during a format/feature floor write can leave its unique temporary file.
        || [".feature-floor.", ".format-floor.json."].iter().any(|&prefix| {
            name.strip_prefix(prefix)
                .and_then(|s| s.strip_suffix(".tmp")?.split_once('.'))
                .is_some_and(|(pid, nanos)| {
                    [pid, nanos].iter().all(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
                })
        })
}
