//! Sealed summaries kept on disk, so a restarted broca doesn't read a chat's whole history again.
//!
//! Reading the sealed history of a long chat for the first view after a start takes from seconds to
//! minutes, for a result of a few hundred bytes. So the summary of a long history is also written
//! to a small file of its own under the state root, `restart-cache/sealed-summaries/<address>`,
//! beside the other files that only spare a restarted broca work. The next first view reads that
//! file and adds what was sealed since.
//!
//! - **When a file counts.** Only for the same session incarnation, history version and
//!   enrollment, under the same rule ([`RULE`]), and while sealed history still reaches as far as
//!   the summary does. Also, the newest message it covers must still have the id it had: no two
//!   messages ever get the same id, so a state folder put back from a backup, and continued
//!   differently, is told from the one the file was written for. Anything else, a damaged file
//!   included, means the history is read again, never an error.
//! - **When it is written.** After a summary was built or extended, which happens at most once a
//!   cut, on a thread nobody waits for. A crash before the write leaves the file before it, which
//!   covers a shorter part. The file isn't synced: a power loss can cost it, and one reading.
//! - **When it goes.** With the session: retention, a move away and an archive remove it, and a
//!   start removes the files of sessions that are gone.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use broca_provider::transport::cache_evidence_files::{self as files, Kind};
use broca_session_store::{backend::SessionAddr, codec::hex};
use serde::{Deserialize, Serialize};

use super::sealed_summary::{History, SealedSummary, RUNNING_LIMIT};

/// The number of the rule summaries are made by. Raise it whenever [`SealedSummary::add`], or the
/// projection it reads, decides differently about any message: the files written before then no
/// longer count.
pub(super) const RULE: u32 = 1;

/// How long a write may take before it is given up.
const WRITE_LIMIT: std::time::Duration = std::time::Duration::from_secs(60);

/// What a file's summary was made of, and by which rule.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct MadeOf {
    rule: u32,
    incarnation: String,
    history_version: u64,
    enrollment: Option<String>,
}

impl MadeOf {
    fn now(history: &History) -> Self {
        Self {
            rule: RULE,
            incarnation: hex(&history.incarnation),
            history_version: history.version,
            enrollment: history.enrollment.as_ref().map(|overlay| {
                let (log, generation) = (hex(&overlay.log.0), hex(&overlay.generation.0));
                format!("{log}.{generation}.{}", overlay.seq)
            }),
        }
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Saved {
    before: u64,
    running: Option<Vec<u64>>,
    last_visible: Option<u64>,
    last_non_system: Option<u64>,
    /// The newest summarized message that has an id, and its id.
    newest: (u64, String),
}

/// The summary files under one state root.
pub(in crate::store_actor) struct SummaryFiles {
    state_root: PathBuf,
    waiting: Mutex<Waiting>,
}

/// The summaries to write. One thread writes them, so a session's newest is written last.
#[derive(Default)]
struct Waiting {
    summaries: HashMap<SessionAddr, Arc<SealedSummary>>,
    writing: bool,
}

impl SummaryFiles {
    pub(super) fn under(state_root: &Path) -> Self {
        Self {
            state_root: state_root.to_path_buf(),
            waiting: Mutex::default(),
        }
    }

    fn waiting(&self) -> MutexGuard<'_, Waiting> {
        self.waiting
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    fn path(&self, address: &SessionAddr) -> PathBuf {
        Kind::SealedSummaries.path(&self.state_root, &address.0)
    }

    /// The summary kept for the session at `address`, when it was made of `history` and covers
    /// nothing at or after ordinal `before`. The caller still checks that the newest message it
    /// covers has the id it had.
    pub(super) fn read(
        &self,
        address: &SessionAddr,
        history: &History,
        before: u64,
    ) -> Option<SealedSummary> {
        let (made_of, saved): (MadeOf, Saved) = files::read_file(&self.path(address))?;
        let bounded = saved.before <= before
            && saved.newest.0 < saved.before
            && saved
                .running
                .as_ref()
                .is_none_or(|running| running.len() <= RUNNING_LIMIT);
        (made_of == MadeOf::now(history) && bounded).then(|| SealedSummary {
            history: history.clone(),
            before: saved.before,
            running: saved.running,
            last_visible: saved.last_visible,
            last_non_system: saved.last_non_system,
            newest: Some(saved.newest),
        })
    }

    /// Has `summary` written for the session at `address`, without waiting for it.
    pub(super) fn save(self: &Arc<Self>, address: SessionAddr, summary: Arc<SealedSummary>) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let mut waiting = self.waiting();
        waiting.summaries.insert(address, summary);
        if !std::mem::replace(&mut waiting.writing, true) {
            let files = Arc::clone(self);
            runtime.spawn_blocking(move || files.write_waiting());
        }
    }

    fn write_waiting(&self) {
        loop {
            let (address, summary) = {
                let mut waiting = self.waiting();
                let Some(address) = waiting.summaries.keys().next().cloned() else {
                    waiting.writing = false;
                    return;
                };
                let summary = waiting
                    .summaries
                    .remove(&address)
                    .expect("a waiting summary");
                (address, summary)
            };
            if let Err(error) = self.write(&address, &summary) {
                tracing::debug!(target: "lifecycle", %error, session = %address.0,
                    "could not keep a sealed summary for the next start");
            }
        }
    }

    pub(super) fn write(
        &self,
        address: &SessionAddr,
        summary: &SealedSummary,
    ) -> std::io::Result<()> {
        // Without an id nothing could tell that the summary still fits.
        let Some(newest) = summary.newest.clone() else {
            return Ok(());
        };
        let made_of = MadeOf::now(&summary.history);
        let summary = Saved {
            before: summary.before,
            running: summary.running.clone(),
            last_visible: summary.last_visible,
            last_non_system: summary.last_non_system,
            newest,
        };
        let path = self.path(address);
        let kept: Option<(MadeOf, Saved)> = files::read_file(&path);
        if kept.is_some_and(|kept| kept.0 == made_of && kept.1 == summary) {
            return Ok(());
        }
        let deadline = tokio::time::Instant::now() + WRITE_LIMIT;
        files::save(&path, &made_of, &summary, deadline, |temporary| {
            std::fs::rename(temporary, &path)
        })
    }

    /// Removes what is kept for the session at `address`, which is gone.
    pub(super) fn remove(&self, address: &SessionAddr) {
        self.waiting().summaries.remove(address);
        Kind::SealedSummaries.remove(&self.state_root, &address.0);
    }

    /// [`Self::write`], as a broca whose rule had the number `rule` wrote it.
    #[cfg(test)]
    pub(super) fn write_by_rule(
        &self,
        address: &SessionAddr,
        summary: &SealedSummary,
        rule: u32,
    ) -> std::io::Result<()> {
        self.write(address, summary)?;
        let path = self.path(address);
        let (made_of, saved): (MadeOf, Saved) = files::read_file(&path).unwrap();
        let made_of = MadeOf { rule, ..made_of };
        let deadline = tokio::time::Instant::now() + WRITE_LIMIT;
        files::save(&path, &made_of, &saved, deadline, |temporary| {
            std::fs::rename(temporary, &path)
        })
    }

    /// Whether no summary waits to be written.
    #[cfg(test)]
    pub(in crate::store_actor) fn written(&self) -> bool {
        !self.waiting().writing
    }
}
