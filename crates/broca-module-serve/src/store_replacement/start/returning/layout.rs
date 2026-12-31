use std::fs;
use std::path::{Path, PathBuf};

use broca_records::session_storage::StorageClass;
use broca_session_store::durable::sync_dir;

use super::super::super::evidence::kept_return::{self, DISPLACED, ORIGINAL};
use super::super::super::evidence::return_record::{exact_name, SettledCopy};
use super::super::super::evidence::SendCheckpointSeal;
use super::super::super::intent::compare_class;
use super::super::super::{paths, paths::mount::Mount, tree};
use super::{CheckResult, Evidence, ReturnRecord, DAMAGED};

pub(super) struct Endpoints {
    kept: PathBuf,
    live: PathBuf,
    displaced: PathBuf,
    original: PathBuf,
    settled: Option<PathBuf>,
}

#[derive(PartialEq, Eq)]
enum Position {
    Unmoved,
    Displaced,
    Installed,
}

impl Endpoints {
    pub(super) fn new(
        evidence: &Evidence<'_>,
        seal: &SendCheckpointSeal,
        settled: Option<&SettledCopy>,
    ) -> Self {
        let kept = kept_return::folder(evidence.root(), seal.exchange());
        Self {
            live: StorageClass::Durable.store_root(evidence.root()),
            displaced: kept.join(DISPLACED),
            original: kept.join(ORIGINAL),
            settled: settled.map(|copy| {
                StorageClass::Durable.store_root(&evidence.private_dir().join(&copy.folder))
            }),
            kept,
        }
    }

    pub(super) fn install(
        &self,
        evidence: &Evidence<'_>,
        record: &ReturnRecord,
        settled: Option<&SettledCopy>,
        check: impl Fn() -> CheckResult<()>,
    ) -> CheckResult<()> {
        let position = self.check_exchange(evidence, record, settled)?;
        let parent = kept_return::parent(evidence.root())?;
        if !dir(&parent)? {
            tree::create_dir(&parent)?;
        }
        sync_dir(evidence.root())?;
        if !dir(&self.kept)? {
            tree::create_dir(&self.kept)?;
            #[cfg(test)]
            cut("return kept folder created")?;
        }
        sync_dir(&self.kept)?;
        sync_dir(&parent)?;
        #[cfg(test)]
        cut("return kept folder synced")?;
        if position == Position::Unmoved {
            check()?;
            rename(
                &self.live,
                &self.displaced,
                #[cfg(test)]
                "return live displaced",
            )?;
        } else {
            // Seeing the renamed child does not prove that both parents made it to disk.
            sync_parents(&self.live, &self.displaced)?;
        }
        if let Some(copy) = &self.settled {
            if position == Position::Installed {
                sync_parents(copy, &self.live)?;
            } else {
                if self.check_exchange(evidence, record, settled)? != Position::Displaced {
                    return Err(DAMAGED);
                }
                check()?;
                rename(
                    copy,
                    &self.live,
                    #[cfg(test)]
                    "return settled installed",
                )?;
            }
        }
        self.check_installed(evidence, record, settled)
    }

    pub(super) fn check_installed(
        &self,
        evidence: &Evidence<'_>,
        record: &ReturnRecord,
        settled: Option<&SettledCopy>,
    ) -> CheckResult<()> {
        if self.check_exchange(evidence, record, settled)? != Position::Installed {
            return Err(DAMAGED);
        }
        Ok(())
    }

    fn check_exchange(
        &self,
        evidence: &Evidence<'_>,
        record: &ReturnRecord,
        settled: Option<&SettledCopy>,
    ) -> CheckResult<Position> {
        let mut dirs = CheckedDirs::new(evidence)?;
        self.check_kept(evidence, &mut dirs, false)?;
        let staged = evidence.return_previous();
        if dirs.add(&staged)? != record.previous_digest.is_some() {
            return Err(DAMAGED);
        }
        compare_class(&staged, record.previous_digest.as_deref(), |_| Ok(()))?;
        let has_copy = if let Some(path) = &self.settled {
            if !dirs.add(path.parent().ok_or(DAMAGED)?)? {
                return Err(DAMAGED);
            }
            dirs.add(path)?
        } else {
            false
        };
        let live = dirs.add(&self.live)?;
        let displaced = dirs.add(&self.displaced)?;
        let old_digest = Some(record.live_digest.as_str());
        let new_digest = settled.map(|copy| copy.digest.as_str());
        let (position, live_digest, copy_digest, displaced_digest) =
            match (new_digest.is_some(), live, has_copy, displaced) {
                (true, true, true, false) => (Position::Unmoved, old_digest, new_digest, None),
                (false, true, false, false) => (Position::Unmoved, old_digest, None, None),
                (true, false, true, true) => (Position::Displaced, None, new_digest, old_digest),
                (true, true, false, true) => (Position::Installed, new_digest, None, old_digest),
                (false, false, false, true) => (Position::Installed, None, None, old_digest),
                _ => return Err(DAMAGED),
            };
        compare_class(&self.live, live_digest, |_| Ok(()))?;
        if let Some(path) = &self.settled {
            compare_class(path, copy_digest, |_| Ok(()))?;
        }
        compare_class(&self.displaced, displaced_digest, |_| Ok(()))?;
        Ok(position)
    }

    pub(super) fn keep_original(
        &self,
        evidence: &Evidence<'_>,
        record: &ReturnRecord,
        settled: Option<&SettledCopy>,
        sentinel: bool,
    ) -> CheckResult<()> {
        let mut dirs = CheckedDirs::new(evidence)?;
        self.check_kept(evidence, &mut dirs, true)?;
        dirs.add(&self.displaced)?;
        dirs.add(&self.live)?;
        if let Some(copy) = &self.settled {
            if dirs.add(copy.parent().ok_or(DAMAGED)?)? && dirs.add(copy)? {
                return Err(DAMAGED);
            }
        }
        let staged = evidence.return_previous();
        let staged_present = dirs.add(&staged)?;
        let kept_present = dirs.add(&self.original)?;
        compare_class(&self.displaced, Some(&record.live_digest), |_| Ok(()))?;
        compare_class(&self.live, settled.map(|copy| copy.digest.as_str()), |_| {
            Ok(())
        })?;
        match (
            record.previous_digest.as_deref(),
            staged_present,
            kept_present,
        ) {
            (None, false, false) => Ok(()),
            (Some(digest), true, false) if sentinel => {
                compare_class(&staged, Some(digest), |_| Ok(()))?;
                rename(
                    &staged,
                    &self.original,
                    #[cfg(test)]
                    "return original kept",
                )
            }
            (Some(digest), false, true) => {
                compare_class(&self.original, Some(digest), |_| Ok(()))?;
                sync_parents(&staged, &self.original)
            }
            _ => Err(DAMAGED),
        }
    }

    fn check_kept(
        &self,
        evidence: &Evidence<'_>,
        dirs: &mut CheckedDirs,
        completing: bool,
    ) -> CheckResult<()> {
        kept_return::parent(evidence.root())?;
        if !dirs.add(&self.kept)? {
            return if completing { Err(DAMAGED) } else { Ok(()) };
        }
        for item in fs::read_dir(&self.kept)? {
            let item = item?;
            match item.file_name().to_str() {
                Some(DISPLACED) => (),
                Some(ORIGINAL | kept_return::NAME | kept_return::TEMP) if completing => (),
                _ => return Err(DAMAGED),
            }
        }
        Ok(())
    }
}

fn rename(from: &Path, to: &Path, #[cfg(test)] step: &'static str) -> CheckResult<()> {
    if !dir(from)? || dir(to)? {
        return Err(DAMAGED);
    }
    #[cfg(all(test, windows))]
    super::super::super::transaction_tests::return_sync("before return rename", from)?;
    broca_owner_only::rename(from, to)?;
    #[cfg(test)]
    cut(step)?;
    sync_parents(from, to)?;
    #[cfg(test)]
    cut(match step {
        "return live displaced" => "return displaced parents synced",
        "return settled installed" => "return installed parents synced",
        _ => "return original parents synced",
    })?;
    Ok(())
}

fn sync_parents(from: &Path, to: &Path) -> CheckResult<()> {
    sync_dir(to.parent().ok_or(DAMAGED)?)?;
    sync_dir(from.parent().ok_or(DAMAGED)?)?;
    Ok(())
}

struct CheckedDirs {
    seen: Vec<(u64, u64)>,
    mount: Mount,
}

impl CheckedDirs {
    fn new(evidence: &Evidence<'_>) -> CheckResult<Self> {
        evidence.check_private_folder()?;
        let mut dirs = Self {
            seen: vec![paths::identity(evidence.root())?],
            mount: Mount::for_cleanup(evidence.root(), true)?,
        };
        if !dirs.add(&evidence.private_dir())? {
            return Err(DAMAGED);
        }
        Ok(dirs)
    }

    fn add(&mut self, path: &Path) -> CheckResult<bool> {
        if !dir(path)? {
            return Ok(false);
        }
        exact_name(path)?;
        let id = paths::identity(path)?;
        if id.0 != self.seen[0].0 || self.seen.contains(&id) {
            return Err(DAMAGED);
        }
        self.mount.check(path).map_err(|_| DAMAGED)?;
        self.seen.push(id);
        Ok(true)
    }
}

fn dir(path: &Path) -> CheckResult<bool> {
    match paths::metadata(path)? {
        Some(meta) if meta.is_dir() && !broca_owner_only::is_reparse(&meta) => Ok(true),
        Some(_) => Err(DAMAGED),
        None => Ok(false),
    }
}

#[cfg(test)]
fn cut(step: &'static str) -> CheckResult<()> {
    super::super::super::transaction_tests::at(step)
}
