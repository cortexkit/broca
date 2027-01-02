//! Folder observations for a session's own scope, not caller inputs or permission to move.

use std::fmt;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

/// A session's observed kind and workdir at one scope epoch.
#[derive(Clone)]
pub struct FolderStamp {
    pub epoch: u64,
    /// Whether the scope is a head at this epoch. The kind can change across epochs.
    pub head: bool,
    /// The workdir the owner named, or an observed absence of a workdir.
    pub workdir: Option<PathBuf>,
}

impl fmt::Debug for FolderStamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FolderStamp")
            .field("epoch", &self.epoch)
            .field("head", &self.head)
            .field("has_workdir", &self.workdir.is_some())
            .finish()
    }
}

/// What a lookup established about the session's scope and its folder.
#[derive(Clone)]
pub enum FolderObservation {
    Live(FolderStamp),
    Unavailable {
        /// If the original owner reports an end but the renamed owner cannot confirm it,
        /// a saved folder must be at least this recent to remain usable. This is not proof
        /// that the scope ended.
        ended_epoch: Option<u64>,
    },
    Ended {
        epoch: Option<u64>,
    },
    /// The scope is live, but the service doesn't know its parent yet, as after a restart. The
    /// folder that its owner named counts for a start now: whether the start may do anything
    /// before the parent is known is decided by the wait for the parent, not here. It doesn't
    /// count later, while nobody answers.
    ParentPending(FolderStamp),
    Unverifiable,
}

impl fmt::Debug for FolderObservation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Live(stamp) => f.debug_tuple("Live").field(stamp).finish(),
            Self::Unavailable { ended_epoch } => f
                .debug_struct("Unavailable")
                .field("ended_epoch", ended_epoch)
                .finish(),
            Self::Ended { epoch } => f.debug_struct("Ended").field("epoch", epoch).finish(),
            Self::ParentPending(stamp) => f.debug_tuple("ParentPending").field(stamp).finish(),
            Self::Unverifiable => f.write_str("Unverifiable"),
        }
    }
}

/// The caller's local observation for the same owner, scope ref and session lifetime.
#[derive(Clone)]
pub struct SavedFolder {
    pub stamp: FolderStamp,
    /// Whether the stamp may answer for the owner during an outage. Only a Live answer makes it usable.
    pub usable: bool,
}

impl SavedFolder {
    fn revoked(&self) -> Option<Self> {
        self.usable.then(|| Self {
            stamp: self.stamp.clone(),
            usable: false,
        })
    }
}

impl fmt::Debug for SavedFolder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SavedFolder")
            .field("stamp", &self.stamp)
            .field("usable", &self.usable)
            .finish()
    }
}

/// Reject an empty or non-absolute workdir under native path rules, or one containing a NUL.
pub fn is_malformed_workdir(path: &Path) -> bool {
    !path.is_absolute() || path.as_os_str().as_encoded_bytes().contains(&0)
}

/// Prior folder use, excluding the observation being selected. The caller must
/// track `HadFolder` separately from the saved observation: once a session has
/// had a workdir, losing the workdir does not erase that history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FolderHistory {
    HadFolder,
    NeverHadFolder,
    Unknown,
}

/// The result of selecting from an owner's answer, before any directory open.
pub enum FolderDecision {
    Check(PathBuf),
    NoFolderRequired,
    Wait,
    /// Raise the session's minimum epoch to a known end epoch if it is higher.
    /// Discard any reply to a lookup begun before accepting the end. A same-epoch
    /// Live reply can make a revoked stamp usable again, and neither the minimum
    /// epoch nor [`SavedFolder::usable`] distinguishes a delayed reply from a
    /// fresh confirmation. The caller must enforce that ordering.
    Ended {
        epoch: Option<u64>,
    },
    Unverifiable,
}

impl fmt::Debug for FolderDecision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Check(_) => f.write_str("Check(..)"),
            Self::NoFolderRequired => f.write_str("NoFolderRequired"),
            Self::Wait => f.write_str("Wait"),
            Self::Ended { epoch } => f.debug_struct("Ended").field("epoch", epoch).finish(),
            Self::Unverifiable => f.write_str("Unverifiable"),
        }
    }
}

/// Commit any offered observation before acting on the decision, even when a
/// folderless observation makes the session wait.
pub struct FolderSelection {
    /// `None` leaves the saved observation unchanged.
    pub save: Option<SavedFolder>,
    pub decision: FolderDecision,
}

impl fmt::Debug for FolderSelection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FolderSelection")
            .field("save", &self.save)
            .field("decision", &self.decision)
            .finish()
    }
}

impl FolderSelection {
    fn without_save(decision: FolderDecision) -> Self {
        Self {
            save: None,
            decision,
        }
    }
}

/// Select from a scope observation and the saved observation for the same
/// owner, scope ref and local session lifetime. A first start without a durable
/// session requires a fresh answer rather than a saved observation.
pub fn select_folder(
    observation: FolderObservation,
    saved: Option<&SavedFolder>,
    minimum_epoch: u64,
    history: FolderHistory,
    first_start: bool,
) -> FolderSelection {
    let (stamp, live) = match observation {
        FolderObservation::Live(stamp) => (stamp, true),
        FolderObservation::ParentPending(stamp) => (stamp, false),
        FolderObservation::Ended { epoch } => {
            if epoch.is_some_and(|epoch| is_stale(epoch, saved, minimum_epoch)) {
                return FolderSelection::without_save(FolderDecision::Unverifiable);
            }
            return FolderSelection {
                save: saved.and_then(SavedFolder::revoked),
                decision: FolderDecision::Ended { epoch },
            };
        }
        FolderObservation::Unavailable { ended_epoch } => {
            let Some(saved) = saved else {
                return FolderSelection::without_save(FolderDecision::Wait);
            };
            let stamp = &saved.stamp;
            if ended_epoch.is_some_and(|epoch| stamp.epoch < epoch) {
                // A later outage may omit the end epoch, so revoke the older stamp now.
                return FolderSelection {
                    save: saved.revoked(),
                    decision: FolderDecision::Wait,
                };
            }
            if !saved.usable || stamp.epoch < minimum_epoch || first_start {
                return FolderSelection::without_save(FolderDecision::Wait);
            }
            if stamp.workdir.as_deref().is_some_and(is_malformed_workdir) {
                return FolderSelection::without_save(FolderDecision::Unverifiable);
            }
            return FolderSelection::without_save(live_folder_decision(stamp, history));
        }
        FolderObservation::Unverifiable => {
            return FolderSelection::without_save(FolderDecision::Unverifiable);
        }
    };

    if is_stale(stamp.epoch, saved, minimum_epoch)
        || stamp.workdir.as_deref().is_some_and(is_malformed_workdir)
        || saved.is_some_and(|saved| {
            stamp.epoch == saved.stamp.epoch && !same_stamp_contents(&stamp, &saved.stamp)
        })
    {
        return FolderSelection::without_save(FolderDecision::Unverifiable);
    }

    let history = if saved.is_some_and(|saved| saved.stamp.workdir.is_some()) {
        FolderHistory::HadFolder
    } else {
        history
    };
    let decision = live_folder_decision(&stamp, history);
    let save = saved
        .is_none_or(|saved| stamp.epoch > saved.stamp.epoch || (live && !saved.usable))
        .then_some(SavedFolder {
            stamp,
            usable: live,
        });
    FolderSelection { save, decision }
}

fn is_stale(epoch: u64, saved: Option<&SavedFolder>, minimum_epoch: u64) -> bool {
    epoch < minimum_epoch || saved.is_some_and(|saved| epoch < saved.stamp.epoch)
}

fn same_stamp_contents(a: &FolderStamp, b: &FolderStamp) -> bool {
    // Path equality ignores some spelling differences, which would mask a changed answer.
    a.head == b.head
        && a.workdir.as_deref().map(Path::as_os_str) == b.workdir.as_deref().map(Path::as_os_str)
}

fn live_folder_decision(stamp: &FolderStamp, history: FolderHistory) -> FolderDecision {
    match &stamp.workdir {
        Some(path) => FolderDecision::Check(path.clone()),
        None if !stamp.head && history == FolderHistory::NeverHadFolder => {
            FolderDecision::NoFolderRequired
        }
        None => FolderDecision::Wait,
    }
}

/// What was established by trying to open a selected workdir as a directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FolderProbe {
    Usable,
    /// The path cannot be opened as a directory.
    Missing,
    /// The probe could not tell whether the path can be opened as a directory.
    Unchecked,
}

/// Try to open the selected workdir on this computer, without reading entries or modifying it.
pub async fn probe_folder(path: &Path) -> FolderProbe {
    let path = path.to_owned();
    // Drop the directory handle on the blocking thread without advancing the iterator.
    let result = tokio::task::spawn_blocking(move || std::fs::read_dir(path).map(drop)).await;
    map_probe_result(result.ok())
}

fn map_probe_result(result: Option<io::Result<()>>) -> FolderProbe {
    match result {
        Some(Ok(())) => FolderProbe::Usable,
        Some(Err(error))
            if matches!(
                error.kind(),
                ErrorKind::NotFound
                    | ErrorKind::NotADirectory
                    | ErrorKind::PermissionDenied
                    | ErrorKind::InvalidFilename
            ) || is_symlink_loop(&error) =>
        {
            FolderProbe::Missing
        }
        _ => FolderProbe::Unchecked,
    }
}

fn is_symlink_loop(error: &io::Error) -> bool {
    // The symlink-loop error number differs across systems; match only known platforms.
    (cfg!(target_os = "linux") && error.raw_os_error() == Some(40))
        || (cfg!(target_os = "macos") && error.raw_os_error() == Some(62))
}

#[cfg(test)]
#[path = "folder_tests.rs"]
mod folder_tests;
