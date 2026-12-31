use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs;
use std::num::NonZeroU128;
use std::path::{Path, PathBuf};

use broca_module::store_status::outgoing::Snapshot;
use broca_session_store::durable::sync_dir;
use serde::{Deserialize, Serialize};

use super::super::{paths, tree, CheckError, NEWER_RESTORE};
use super::files::{self, Bounded};
use super::return_owner::{self, Stamp};
use super::send_checkpoint::{exchange_hex, reopen_at, Previous};
use super::{
    validate_pair, CheckResult, Evidence, ExchangeState, JournalPhase, SendCheckpointSeal,
    TreeKind, UndoEvidence, DAMAGED, UNSAFE_PATH,
};

pub(in crate::store_replacement) const NAME: &str = "restore-sends.json";
pub(in crate::store_replacement) const TEMP: &str = "restore-sends.json.tmp";
pub(in crate::store_replacement) const LISTS: &str = "restore-sends";
const VERSION: u32 = 1;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Full {
    version: u32,
    exchanged_at_ms: u64,
    seal: SendCheckpointSeal,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Short {
    version: u32,
    #[serde(with = "exchange_hex")]
    exchange: NonZeroU128,
    exchanged_at_ms: u64,
    expired: bool,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum OnDisk {
    Full(Full),
    Short(Short),
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::store_replacement) struct PublishedPointer {
    exchanged_at_ms: u64,
    content: Content,
}

#[derive(Debug, PartialEq, Eq)]
enum Content {
    Full(SendCheckpointSeal),
    Short(NonZeroU128, Previous),
}

impl PublishedPointer {
    pub(in crate::store_replacement) fn seal(&self) -> Option<&SendCheckpointSeal> {
        match &self.content {
            Content::Full(seal) => Some(seal),
            Content::Short(..) => None,
        }
    }

    pub(in crate::store_replacement) fn exchange(&self) -> NonZeroU128 {
        match &self.content {
            Content::Full(seal) => seal.exchange(),
            Content::Short(exchange, _) => *exchange,
        }
    }

    pub(super) fn predecessor(&self) -> CheckResult<Previous> {
        match &self.content {
            Content::Full(seal) => Previous::of(seal),
            Content::Short(_, previous) => Ok(previous.clone()),
        }
    }

    pub(super) fn snapshot(&self, root: &Path) -> CheckResult<Snapshot> {
        match &self.content {
            Content::Full(seal) => reopen_at(root, seal),
            Content::Short(exchange, _) => Ok(Snapshot::for_expired_exchange(*exchange)),
        }
    }
}

impl Evidence<'_> {
    pub(in crate::store_replacement) fn read_send_pointer(
        &self,
    ) -> CheckResult<Option<PublishedPointer>> {
        self.check_root()?;
        read(self.root())
    }

    /// Validate the old pointer, or recognize that the supplied seal is already published.
    pub fn check_send_pointer(&self, seal: &SendCheckpointSeal) -> CheckResult<bool> {
        let current = self.read_send_pointer()?;
        if current.as_ref().and_then(PublishedPointer::seal) == Some(seal) {
            Ok(true)
        } else if seal.follows_pointer(current.as_ref())? {
            Ok(false)
        } else {
            Err(DAMAGED)
        }
    }

    pub fn publish_send_pointer(&self, seal: &SendCheckpointSeal, at_ms: u64) -> CheckResult<()> {
        self.write_send_pointer(seal, self.check_send_pointer(seal)?, at_ms)
            .map(drop)
    }

    pub fn check_return_pointer(
        &self,
        seal: &SendCheckpointSeal,
        forward: &SendCheckpointSeal,
    ) -> CheckResult<bool> {
        Self::return_pointer(
            self.read_send_pointer()?.as_ref(),
            Some(seal),
            forward,
            DAMAGED,
        )
    }

    pub(in crate::store_replacement) fn check_unstaged_return_pointer(
        &self,
        forward: &SendCheckpointSeal,
    ) -> CheckResult<()> {
        let current = self.read_send_pointer().map_err(|_| DAMAGED)?;
        Self::return_pointer(
            current.as_ref(),
            None,
            forward,
            CheckError::Refused(NEWER_RESTORE),
        )?;
        Ok(())
    }

    fn return_pointer(
        current: Option<&PublishedPointer>,
        seal: Option<&SendCheckpointSeal>,
        forward: &SendCheckpointSeal,
        changed: CheckError,
    ) -> CheckResult<bool> {
        let current_seal = current.and_then(PublishedPointer::seal);
        if seal.is_some() && current_seal == seal {
            Ok(true)
        } else {
            let forward_published = current_seal == Some(forward)
                || current.is_some_and(|pointer| {
                    pointer.seal().is_none() && pointer.exchange() == forward.exchange()
                });
            let allowed = if forward_published {
                match seal {
                    Some(seal) => seal.follows_pointer(current)?,
                    None => true,
                }
            } else {
                // A forward exchange that never published still supplies its full seal.
                forward.follows_pointer(current)?
                    && match seal {
                        Some(seal) => !seal.follows_expired() && seal.follows_forward(forward)?,
                        None => true,
                    }
            };
            if allowed {
                Ok(false)
            } else {
                Err(changed)
            }
        }
    }

    pub fn publish_return_pointer(
        &self,
        seal: &SendCheckpointSeal,
        forward: &SendCheckpointSeal,
        at_ms: u64,
    ) -> CheckResult<u64> {
        self.write_send_pointer(seal, self.check_return_pointer(seal, forward)?, at_ms)
    }

    fn write_send_pointer(
        &self,
        seal: &SendCheckpointSeal,
        already: bool,
        at_ms: u64,
    ) -> CheckResult<u64> {
        if already {
            // A restart may see the rename before its parent directory was synced.
            sync_dir(self.root())?;
            return self
                .read_send_pointer()?
                .map(|pointer| pointer.exchanged_at_ms)
                .ok_or(DAMAGED);
        }
        let bytes = serde_json::to_vec(&Full {
            version: VERSION,
            exchanged_at_ms: at_ms,
            seal: seal.clone(),
        })
        .map_err(|_| DAMAGED)?;
        files::write_json(self.root(), NAME, TEMP, &bytes)?;
        Ok(at_ms)
    }

    pub(in crate::store_replacement) fn clean_send_checkpoints(
        &self,
        undo: &UndoEvidence<'_, '_>,
    ) -> CheckResult<Option<PublishedPointer>> {
        let pointer = self.read_send_pointer()?;
        let journal = self.read_journal()?.ok_or(DAMAGED)?;
        let receipt = undo.read_receipt()?.ok_or(DAMAGED)?;
        validate_pair(&receipt, Some(&journal))?;
        let mut keep = BTreeSet::new();
        if let Some(seal) = pointer.as_ref().and_then(PublishedPointer::seal) {
            keep_seal(&mut keep, seal);
        }
        if let JournalPhase::Exchanging(intent) | JournalPhase::Complete(intent) = &journal.phase {
            keep_seal(&mut keep, &intent.send_checkpoint);
        }
        if let ExchangeState::Exchanging(intent) | ExchangeState::Complete(intent) =
            &receipt.exchange
        {
            keep_seal(&mut keep, &intent.send_checkpoint);
        }

        clean_unreferenced(self.root(), &keep)?;
        Ok(pointer)
    }

    pub fn clean_return_checkpoints(
        &self,
        seal: &SendCheckpointSeal,
        forward: &SendCheckpointSeal,
    ) -> CheckResult<()> {
        if !self.check_return_pointer(seal, forward)? {
            return Err(DAMAGED);
        }
        let mut keep = BTreeSet::new();
        keep_seal(&mut keep, seal);
        keep_seal(&mut keep, forward);
        clean_unreferenced(self.root(), &keep)
    }
}

pub(super) fn read(root: &Path) -> CheckResult<Option<PublishedPointer>> {
    #[cfg(test)]
    super::super::transaction_tests::at("read send checkpoint pointer")?;
    let path = root.join(NAME);
    if !files::regular(&path)? {
        return Ok(None);
    }
    let file = tree::open_regular(&path, TreeKind::Class)?;
    let Bounded::Bytes(bytes) = files::read_bounded_file(&file, 2048)? else {
        return Err(DAMAGED);
    };
    let (exchanged_at_ms, content) = match serde_json::from_slice(&bytes).map_err(|_| DAMAGED)? {
        OnDisk::Full(full) if full.version == VERSION => {
            full.seal.validate()?;
            (full.exchanged_at_ms, Content::Full(full.seal))
        }
        OnDisk::Short(short) if short.version == VERSION && short.expired => (
            short.exchanged_at_ms,
            Content::Short(short.exchange, Previous::expired(short.exchange, &bytes)),
        ),
        _ => return Err(DAMAGED),
    };
    Ok(Some(PublishedPointer {
        exchanged_at_ms,
        content,
    }))
}

/// A full pointer still protects the displaced history's leave marks. A short pointer only
/// records the exchange identity, after the time for a normal return has passed.
pub(in crate::store_replacement) fn permits_leave_sweep(
    root: &Path,
    now_ms: u64,
) -> CheckResult<bool> {
    Ok(read(root)?.is_none_or(|pointer| {
        pointer.seal().is_none() && super::super::keeping::due(now_ms, pointer.exchanged_at_ms)
    }))
}

pub(in crate::store_replacement) fn expire(root: &Path, now_ms: u64) -> CheckResult<()> {
    let Some(pointer) = read(root)? else {
        return Ok(());
    };
    if let Some(seal) = pointer.seal() {
        if !super::super::keeping::due(now_ms, pointer.exchanged_at_ms) {
            if seal.follows_expired() {
                // An Undo may have followed a short pointer before the pass that wrote it
                // got to unlink the old list. The new, still-live list must stay.
                return clean_unreferenced(root, &BTreeSet::from([seal.exchange().get()]));
            }
            return Ok(());
        }
        let bytes = serde_json::to_vec(&Short {
            version: VERSION,
            exchange: pointer.exchange(),
            exchanged_at_ms: pointer.exchanged_at_ms,
            expired: true,
        })
        .map_err(|_| DAMAGED)?;
        files::write_json(root, NAME, TEMP, &bytes)?;
    } else {
        // A previous pass might have stopped after the pointer rename but before its sync.
        sync_dir(root)?;
    }
    clean_unreferenced(root, &BTreeSet::new())
}

fn keep_seal(keep: &mut BTreeSet<u128>, seal: &SendCheckpointSeal) {
    keep.insert(seal.exchange().get());
    keep.extend(seal.previous_id().map(NonZeroU128::get));
}

pub(super) fn list_dir(root: &Path) -> CheckResult<PathBuf> {
    let path = root.join(LISTS);
    if paths::real_dir(&path)? {
        super::return_record::exact_name(&path)?;
        paths::require_same_volume(root, &path)?;
        paths::mount::Mount::for_cleanup(root, true)?.check(&path)?;
    }
    Ok(path)
}

fn clean_unreferenced(root: &Path, keep: &BTreeSet<u128>) -> CheckResult<()> {
    let list_dir = list_dir(root)?;
    let volume = paths::identity(root)?.0;
    let mut groups = BTreeMap::<_, CheckpointFiles>::new();
    #[cfg(test)]
    super::super::transaction_tests::at("scan send checkpoint files")?;
    let entries = match fs::read_dir(&list_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    for entry in entries {
        let entry = entry?;
        let Some((id, kind)) = checkpoint_name(&entry.file_name()) else {
            continue;
        };
        let path = entry.path();
        let (_, stamp) = return_owner::open(&path, volume)?;
        let group = groups.entry(id).or_default();
        let slot = match kind {
            NameKind::Temporary => &mut group.temporary,
            NameKind::Committed => &mut group.committed,
        };
        *slot = Some(CheckpointFile { path, stamp });
    }

    // Validate all names before unlinking anything, including names that must be kept.
    for (id, group) in &groups {
        if !group.single_links() && (keep.contains(id) || !group.interrupted_publication()) {
            return Err(UNSAFE_PATH);
        }
    }
    for (id, group) in groups {
        if !keep.contains(&id) {
            group.remove(&list_dir, volume)?;
        }
    }
    // A previous unlink may be visible even when the pass stopped before its sync.
    Ok(sync_dir(&list_dir)?)
}

#[derive(Default)]
struct CheckpointFiles {
    temporary: Option<CheckpointFile>,
    committed: Option<CheckpointFile>,
}

impl CheckpointFiles {
    fn single_links(&self) -> bool {
        self.temporary
            .iter()
            .chain(&self.committed)
            .all(|file| file.stamp.links == 1)
    }

    fn interrupted_publication(&self) -> bool {
        match (&self.temporary, &self.committed) {
            (Some(temporary), Some(committed)) => {
                temporary.stamp.links == 2 && temporary.stamp == committed.stamp
            }
            _ => false,
        }
    }

    fn remove(mut self, root: &Path, volume: u64) -> CheckResult<()> {
        if self.interrupted_publication() {
            let committed = self.committed.as_mut().ok_or(UNSAFE_PATH)?;
            committed.recheck(volume)?;
            committed.stamp.links = 1;
        }
        // Retire the temporary link first so a crash leaves only a single committed link.
        for file in self.temporary.into_iter().chain(self.committed) {
            file.recheck(volume)?;
            fs::remove_file(file.path)?;
            #[cfg(test)]
            super::super::transaction_tests::at("unreferenced send checkpoint removed")?;
            sync_dir(root)?;
            #[cfg(test)]
            super::super::transaction_tests::at("unreferenced send checkpoint removal synced")?;
        }
        Ok(())
    }
}

struct CheckpointFile {
    path: PathBuf,
    stamp: Stamp,
}

impl CheckpointFile {
    fn recheck(&self, volume: u64) -> CheckResult<()> {
        if return_owner::open(&self.path, volume)?.1 != self.stamp {
            return Err(UNSAFE_PATH);
        }
        Ok(())
    }
}

enum NameKind {
    Temporary,
    Committed,
}

fn checkpoint_name(name: &OsStr) -> Option<(u128, NameKind)> {
    let name = name.to_str()?;
    let (id, kind) = if let Some(id) = name.strip_suffix(".bin") {
        (id, NameKind::Committed)
    } else {
        (name.strip_suffix(".tmp")?, NameKind::Temporary)
    };
    if id.len() != 32 || !id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    Some((u128::from_str_radix(id, 16).ok()?, kind))
}
