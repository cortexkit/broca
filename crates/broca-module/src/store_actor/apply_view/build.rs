//! Building a session's sealed summary beside its actor.
//!
//! The first view an opened session is handed after a start of broca needs the summary of its
//! whole sealed history, tens of seconds of reading on a chat of half a million messages. The
//! actor serves nothing else while it works, so it reads that history itself only when it is
//! short. Otherwise a blocking thread reads it over a handle of its own, pinned to the sealed
//! history as it stood, while sends, reads and the running steps go on. The views wait, and are
//! checked on the actor once the summary is there. Sealed history never changes, except by an undo
//! or an enrollment, and a summary built before one of those is not kept.
//!
//! A build first looks for the summary an earlier broca left on disk (see `summary_files`), and
//! then reads only what was sealed since.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use broca_core::compaction_v2::{received::ReceivedView, views::cut_through};
use broca_session_store::backend::{SessionAddr, SessionBackend};
use broca_session_store::session::{EnrollmentOverlay, SealedConversation, StoredRecords};
use tokio::task::{JoinError, JoinHandle};

use super::{summary_files::SummaryFiles, Commands, History, SealedSummary, StoreActor};
use crate::store_import::ApplyViewCommand;

/// How many sealed messages the actor summarizes itself: a few tens of milliseconds.
pub(super) const SUMMARIZED_INLINE: u64 = 1024;

/// How many sealed messages a build holds decoded at a time.
const BUILD_BATCH: u64 = 2048;

/// What a build ended with: the summary, or why sealed history couldn't be summarized.
pub(in crate::store_actor) type SummaryBuilt = Result<Result<SealedSummary, String>, JoinError>;

/// A summary being built. Dropping it stops the build at its next batch.
pub(in crate::store_actor) struct SummaryBuild {
    task: JoinHandle<Result<SealedSummary, String>>,
    stop: Arc<AtomicBool>,
}

impl Drop for SummaryBuild {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

/// The build's end, or never when none is running.
pub(in crate::store_actor) async fn summary_built(
    build: &mut Option<SummaryBuild>,
) -> SummaryBuilt {
    match build {
        Some(build) => (&mut build.task).await,
        None => std::future::pending().await,
    }
}

/// A session's sealed history as it stood when it was pinned, with what decides how its messages
/// are served to a compaction provider.
pub(super) struct SealedHistory<B> {
    pub(super) records: StoredRecords<B>,
    pub(super) rules: SealedConversation,
    pub(super) window: u64,
    pub(super) overlay: Option<EnrollmentOverlay>,
}

impl<B: SessionBackend> SealedHistory<B> {
    /// The summary of this history, known as `history`, that `files` keep for the session at
    /// `address`, when it still fits.
    pub(super) async fn kept(
        &self,
        files: &SummaryFiles,
        address: &SessionAddr,
        history: &History,
        before: u64,
    ) -> Option<SealedSummary> {
        let summary = files.read(address, history, before)?;
        let (ordinal, mid) = summary.newest.as_ref()?;
        let sealed = self
            .records
            .sealed_entries(self.rules, self.window, *ordinal, 1)
            .await
            .ok()?;
        let newest = EnrollmentOverlay::serve(self.overlay.as_ref(), sealed);
        let fits = newest.first().is_some_and(|entry| {
            let facts = entry.state.facts.as_ref();
            entry.ordinal == *ordinal && facts.is_some_and(|facts| facts.mid == *mid)
        });
        fits.then_some(summary)
    }

    /// `summary` extended to the messages before ordinal `before`, as the actor extends it itself
    /// (`StoreActor::extend_summary`).
    pub(super) async fn summarize(
        &self,
        mut summary: SealedSummary,
        before: u64,
        stopped: &AtomicBool,
    ) -> Result<SealedSummary, String> {
        while summary.before < before && summary.ordinals().is_some() {
            if stopped.load(Ordering::Relaxed) {
                return Err("the session closed while its history was read".into());
            }
            let limit = (before - summary.before).min(BUILD_BATCH);
            let sealed = self
                .records
                .sealed_entries(self.rules, self.window, summary.before, limit as usize)
                .await
                .map_err(|error| format!("{error:?}"))?;
            for entry in EnrollmentOverlay::serve(self.overlay.as_ref(), sealed) {
                summary.add(&entry)?;
            }
            summary.before += limit;
        }
        Ok(summary)
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Starts building the summary the check of `command`'s view needs, when it is too long a
    /// read for the actor. Answers whether it did.
    pub(super) async fn starts_summary_build(&mut self, command: &ApplyViewCommand) -> bool {
        // A build that failed isn't tried again for the views that waited for it: the actor's own
        // read answers them with the error.
        if self.summary_failed {
            return false;
        }
        let Some(readers) = self.readers.clone() else {
            return false;
        };
        let before = self.summary_before();
        let history = History::of(&self.session);
        let cached = self
            .sealed_view_summaries
            .get(self.session.address(), &history, before);
        // Too many running calls to list: every check reads the whole transcript.
        if cached
            .as_ref()
            .is_some_and(|cached| cached.ordinals().is_none())
        {
            return false;
        }
        if before
            - cached
                .as_ref()
                .map_or(self.session.first_ordinal(), |cached| cached.before)
            <= SUMMARIZED_INLINE
        {
            return false;
        }
        // Only the check of a cut uses the summary. A view that can't be read is refused below.
        let cuts = ReceivedView::parse(&command.view)
            .is_ok_and(|received| cut_through(received.view()).is_some());
        if !cuts {
            return false;
        }
        let Ok(overlay) = self.session.enrollment().await else {
            return false;
        };
        let sealed = SealedHistory {
            records: self.session.stored_records(readers()),
            rules: self.session.sealed_conversation(),
            window: self.session.conversation.window_start(),
            overlay,
        };
        let first_ordinal = self.session.first_ordinal();
        let address = self.session.address().clone();
        let summaries = Arc::clone(&self.sealed_view_summaries);
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = Arc::clone(&stop);
        #[cfg(test)]
        let gate = self.summary_build_gate.clone();
        let task = tokio::task::spawn_blocking(move || {
            futures::executor::block_on(async {
                #[cfg(test)]
                if let Some(gate) = gate {
                    gate.notified().await;
                }
                let summary = match cached {
                    Some(cached) => SealedSummary::clone(&cached),
                    None => {
                        let kept = match summaries.files() {
                            Some(files) => sealed.kept(files, &address, &history, before).await,
                            None => None,
                        };
                        kept.unwrap_or_else(|| SealedSummary::new(history, first_ordinal))
                    }
                };
                #[cfg(test)]
                summaries
                    .read_by_builds
                    .fetch_add(before - summary.before, Ordering::Relaxed);
                sealed.summarize(summary, before, &stopped).await
            })
        });
        self.summary_build = Some(SummaryBuild { task, stop });
        true
    }

    /// Takes in a build's end. The views waiting for it are served next.
    pub(in crate::store_actor) fn take_summary(&mut self, built: SummaryBuilt) {
        self.summary_build = None;
        match built {
            // An undo or an enrollment during the build made it a summary of other entries. The
            // waiting views start another.
            Ok(Ok(summary)) if summary.history != History::of(&self.session) => {}
            Ok(Ok(summary)) => self
                .sealed_view_summaries
                .put(self.session.address().clone(), Arc::new(summary)),
            // The runtime is going away, and the views with it: the registry sends them again to
            // the next actor.
            Err(error) if error.is_cancelled() => self.stopping = true,
            Ok(Err(_)) | Err(_) => self.summary_failed = true,
        }
    }

    /// Finishes the views waiting for a build before the session is handed to a move or an
    /// archive, so a view sent before that request is in what it takes.
    pub(in crate::store_actor) async fn settle_views(&mut self, commands: &Commands) {
        while self.run.is_none() && self.summary_build.is_some() {
            let built = summary_built(&mut self.summary_build).await;
            self.take_summary(built);
            self.retry_views(commands).await;
        }
    }
}
