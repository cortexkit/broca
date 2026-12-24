//! `session.apply_view` on a session kept in the session store. The compaction provider hands
//! over a view between steps (a background summary finishing while the session is idle, its
//! answer to the notice after a run's last step, or its re-offer at Setup), and the session
//! records it as the view it accepted. The next step applies it.
//!
//! The view is checked against the session's entries using `State::accept`, the same check
//! used by the run loop. A view that is refused is answered again on retry. The accepted view
//! is written as the session's `View` record and set in the compaction state the actor keeps
//! for its whole life and hands to every run, in the same step, so a run already going or the
//! next one applies it without reading the session again.
//!
//! A run holds that state while it writes its own view through this actor. A command that
//! finds the state held waits in the actor until the run lets it go. The actor continues
//! serving the run while the command waits; waiting on the state there would stop that
//! service.
//!
//! The check needs a few facts about the whole sealed history, kept in a summary (see
//! `sealed_summary`). Reading a long history for the first one takes many seconds, so it is read
//! beside the actor (see `build`), and a view that needs it waits as one does for a run. It is
//! kept on disk for the next start (see `summary_files`).

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use broca_core::compaction_v2::{
    self as v2,
    protocol::view::{ApplyViewAnswer, View as ProviderView},
    received::ReceivedView,
    state::{Journal, State},
};
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::Record;
use broca_session_store::session::Session;
use tokio::sync::oneshot;
use tokio::time::Instant;

use super::{border::CutRefusal, Commands, StoreActor};
use crate::store_import::{ApplyViewCommand, ImportRefusal, StoreOutcome};
use crate::store_timing::{millis, SLOW_HOLD};

mod build;
mod sealed_summary;
mod summary_files;
#[cfg(test)]
mod tests;
pub(super) use build::{summary_built, SummaryBuild, SummaryBuilt};
pub(crate) use sealed_summary::SealedSummaryCache;
use sealed_summary::{History, SealedSummary};

pub(super) struct PendingView {
    command: ApplyViewCommand,
    reply: oneshot::Sender<StoreOutcome>,
    timing: ViewTiming,
}

/// A provider's apply can span several actor turns. Keep one timer with the command, separating
/// parked time from validation. The journal write is part of `accept`, not additional to it.
struct ViewTiming {
    started: Instant,
    pending_since: Option<Instant>,
    pending: Duration,
    restore: Duration,
    parse: Duration,
    config: Duration,
    prepare: Duration,
    accept: Duration,
    journal_ms: u64,
}

impl ViewTiming {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            pending_since: None,
            pending: Duration::ZERO,
            restore: Duration::ZERO,
            parse: Duration::ZERO,
            config: Duration::ZERO,
            prepare: Duration::ZERO,
            accept: Duration::ZERO,
            journal_ms: 0,
        }
    }

    fn resume(&mut self) {
        if let Some(since) = self.pending_since.take() {
            self.pending += since.elapsed();
        }
    }

    fn report(self, address: &str) {
        let total = self.started.elapsed();
        if total > SLOW_HOLD {
            tracing::warn!(target: "broca.store_actor", session_address = address,
                operation = "session.apply_view", total_ms = millis(total),
                pending_ms = millis(self.pending), restore_live_ms = millis(self.restore),
                parse_ms = millis(self.parse), load_config_ms = millis(self.config),
                prepare_entries_ms = millis(self.prepare),
                accept_ms = millis(self.accept), journal_write_ms = self.journal_ms,
                "slow apply_view phases");
        }
    }
}

/// Writes an accepted view through the actor's own session, keeping what it appended so a
/// running run's copy of the session catches up with it. The view records the provider that
/// handed it over.
struct ActorJournal<'s, B: SessionBackend> {
    session: tokio::sync::Mutex<&'s mut Session<B>>,
    applied_by: Option<&'s str>,
    appended: std::sync::Mutex<Vec<(u64, Record)>>,
    write_ms: AtomicU64,
}

impl<B: SessionBackend> Journal for ActorJournal<'_, B> {
    async fn accepted(
        &self,
        previous: Option<&ReceivedView>,
        received: &ReceivedView,
    ) -> Result<(), String> {
        let started = Instant::now();
        let written = async {
            let record =
                broca_session_loop::compaction::view_record(previous, received, self.applied_by)?;
            let seq = self
                .session
                .lock()
                .await
                .append(std::slice::from_ref(&record), true)
                .await
                .map_err(|error| format!("the view could not be written: {error:?}"))?;
            Ok::<_, String>((seq, record))
        }
        .await;
        self.write_ms
            .store(millis(started.elapsed()), Ordering::Relaxed);
        let (seq, record) = written?;
        self.appended
            .lock()
            .map_err(|_| "the journal's record of its appends is poisoned".to_owned())?
            .push((seq, record));
        Ok(())
    }

    async fn applied(&self, _: u64, _: &ProviderView, _: bool) -> Result<(), String> {
        Err("a view is applied by a run's step, never by session.apply_view".into())
    }

    async fn marker(&self, _: &ProviderView, _: &str, _: u64, _: u64) -> Result<(), String> {
        Err("a cut's marker is written by a run's step, never by session.apply_view".into())
    }

    async fn entry_ordinal(&self, mid: &str) -> Result<Option<u64>, String> {
        let session = self.session.lock().await;
        broca_session_loop::writer::Writer::entry_by_mid(&**session, mid)
            .await
            .map(|entry| entry.map(|entry| entry.ordinal))
            .map_err(|error| format!("the history could not be read: {error:?}"))
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Serves `command` and answers `reply`, or keeps both until a run lets the compaction
    /// state go and what the check reads of sealed history is known.
    pub(super) async fn apply_view_or_wait(
        &mut self,
        command: ApplyViewCommand,
        reply: oneshot::Sender<StoreOutcome>,
    ) {
        let mut view = PendingView {
            command,
            reply,
            timing: ViewTiming::new(),
        };
        if self.pending_views.is_empty() {
            self.serve_view(view).await;
        } else {
            // A provider's views are answered in the order it sent them: each is checked
            // against the one accepted before it.
            view.timing.pending_since = Some(Instant::now());
            self.pending_views.push(view);
        }
    }

    async fn serve_view(&mut self, mut view: PendingView) {
        match self.try_apply_view(&view.command, &mut view.timing).await {
            Some(outcome) => {
                view.timing.resume();
                let _ = view.reply.send(outcome);
                view.timing.report(&self.session.address().0);
            }
            None => {
                view.timing.pending_since.get_or_insert_with(Instant::now);
                self.pending_views.push(view);
            }
        }
    }

    /// Serves the commands kept while a run held the compaction state or a summary was built, in
    /// the order they came.
    pub(super) async fn retry_views(&mut self, commands: &Commands) {
        if self.pending_views.is_empty() || self.summary_build.is_some() || self.stopping {
            return;
        }
        for view in std::mem::take(&mut self.pending_views) {
            let started = Instant::now();
            if self.pending_views.is_empty() {
                self.serve_view(view).await;
            } else {
                self.pending_views.push(view);
            }
            self.report_hold(Some(("Store::ApplyView", started)), commands);
        }
        // The views that waited for the failed build have been answered from the actor's own
        // read; a later one may be built again.
        self.summary_failed &= !self.pending_views.is_empty();
    }

    /// `None` while a run holds the compaction state, or while what the check reads of sealed
    /// history is being read beside the actor.
    async fn try_apply_view(
        &mut self,
        command: &ApplyViewCommand,
        timing: &mut ViewTiming,
    ) -> Option<StoreOutcome> {
        if self.summary_build.is_some() || self.starts_summary_build(command).await {
            return None;
        }
        let compaction = std::sync::Arc::clone(&self.compaction_session);
        if !compaction.is_initialized() {
            // No run of this actor read the state from the session yet; read it as a run would.
            let started = Instant::now();
            let restored = async {
                let state = broca_session_loop::compaction::restore_live(&self.session, &self.key)
                    .await
                    .map_err(|error| format!("{error:?}"))?;
                compaction.restore(state).await;
                Ok::<_, String>(())
            }
            .await;
            timing.restore += started.elapsed();
            match restored {
                Ok(()) => {}
                Err(error) => return Some(internal(error)),
            }
        }
        let mut state = compaction.state.try_lock().ok()?;
        timing.resume();
        Some(
            self.accept_view(&mut state, command, timing)
                .await
                .unwrap_or_else(internal),
        )
    }

    /// Checks the view against the session's entries under the provider rules the latest run
    /// froze, and records it as the accepted view when it passes.
    async fn accept_view(
        &mut self,
        state: &mut State,
        command: &ApplyViewCommand,
        timing: &mut ViewTiming,
    ) -> Result<StoreOutcome, String> {
        let started = Instant::now();
        let parsed = ReceivedView::parse(&command.view).map_err(|error| error.to_string());
        timing.parse = started.elapsed();
        let received = parsed?;
        let answer = |answer: &ApplyViewAnswer| {
            serde_json::to_string(answer)
                .map(StoreOutcome::ViewApplied)
                .map_err(|error| error.to_string())
        };
        match self.check_cut(received.view()).await {
            Ok(()) => {}
            Err(CutRefusal::BeforeBorder(moved_through)) => {
                return answer(&ApplyViewAnswer::Refused {
                    refusal: v2::protocol::view::ViewRefusal::CutBeforeMove { moved_through },
                });
            }
            Err(CutRefusal::Unreadable(refusal)) => {
                return Ok(StoreOutcome::Refused(super::border::unreadable(refusal)));
            }
            Err(CutRefusal::Storage(error)) => return Err(error),
        }
        let started = Instant::now();
        let start = self
            .session
            .operations
            .run
            .as_ref()
            .and_then(|run| run.start.as_ref())
            .ok_or("compaction session has no frozen configuration")?;
        let config = broca_session_loop::run::run_config_of_start(start, &self.parts)
            .map_err(|error| format!("{error:?}"));
        timing.config = started.elapsed();
        let config = config?;
        let plan_version = v2::conditions::ViewPlanVersion::of_run(start.compaction_plan_version);
        let started = Instant::now();
        let prepared = async {
            #[cfg(test)]
            let substep = Instant::now();
            let entries = self.entries_to_check(received.view()).await?;
            let mut entries = crate::chat_border::with_border(&self.session, entries);
            #[cfg(test)]
            if crate::chat_border::Served::of(&self.session).count() > 300_000 {
                eprintln!(
                    "entries_to_check {:?} ({})",
                    substep.elapsed(),
                    entries.len()
                );
            }
            #[cfg(test)]
            let substep = Instant::now();
            let floor = broca_session_loop::run::signed_floor(
                &self.session,
                &self.parts,
                &mut Default::default(),
            )
            .await
            .map_err(|error| format!("{error:?}"))?;
            #[cfg(test)]
            if crate::chat_border::Served::of(&self.session).count() > 300_000 {
                eprintln!("signed_floor {:?} ({floor:?})", substep.elapsed());
            }
            #[cfg(test)]
            let substep = Instant::now();
            // The planner locates the floor by id in its input, not by comparing ordinals.
            // A floor in the omitted prefix needs its own entry, even with no edit naming it.
            self.include_floor(&mut entries, floor).await?;
            let floor =
                broca_session_loop::compaction::floor_through(&self.session, &entries, floor)
                    .await
                    .map_err(|error| format!("{error:?}"))?;
            #[cfg(test)]
            if crate::chat_border::Served::of(&self.session).count() > 300_000 {
                eprintln!("floor_through {:?} ({floor:?})", substep.elapsed());
            }
            #[cfg(test)]
            let substep = Instant::now();
            let conditions =
                v2::host::conditions(&config, &entries, false, None, floor.as_deref())?;
            #[cfg(test)]
            if crate::chat_border::Served::of(&self.session).count() > 300_000 {
                eprintln!("conditions {:?}", substep.elapsed());
            }
            #[cfg(test)]
            self.check_alike_against_every_entry(
                &entries,
                state.latest(),
                received.view(),
                &config,
                floor.as_deref(),
                plan_version,
            )
            .await?;
            Ok::<_, String>((entries, conditions))
        }
        .await;
        timing.prepare = started.elapsed();
        let (entries, conditions) = prepared?;
        let journal = ActorJournal {
            session: tokio::sync::Mutex::new(&mut self.session),
            applied_by: command.caller.as_deref(),
            appended: Default::default(),
            write_ms: AtomicU64::new(0),
        };
        let started = Instant::now();
        let accepted = state
            .accept(
                &journal,
                &entries,
                received,
                &conditions.rules,
                v2::host::view_floor(&conditions),
                plan_version,
            )
            .await;
        timing.accept = started.elapsed();
        timing.journal_ms = journal.write_ms.load(Ordering::Relaxed);
        let accepted = match accepted? {
            Ok(()) => {
                // The state names the provider too, so the step that applies the view and a seal
                // carrying it keep who handed it over.
                state.restore_accepted_by(command.caller.clone());
                ApplyViewAnswer::Accepted
            }
            Err(refusal) => ApplyViewAnswer::Refused { refusal },
        };
        let appended = journal
            .appended
            .into_inner()
            .map_err(|_| "the journal's record of its appends is poisoned".to_owned())?;
        if let Some(active) = self.run.as_mut() {
            for (seq, record) in appended {
                active.link.note_own(seq, &[record]);
            }
        }
        answer(&accepted)
    }

    /// The message `view` cuts through, unless it cuts nothing of the session: it has no cut, or
    /// one at the border, which lies before the session's first message.
    fn own_cut<'v>(&self, view: &'v ProviderView) -> Option<&'v str> {
        let border = self.session.border().map(|border| border.mid.as_str());
        v2::views::cut_through(view).filter(|cut| Some(*cut) != border)
    }

    /// A cut checks the retained tail, every named entry, and sealed entries whose removal
    /// could cause a refusal. A view that cuts nothing needs the whole transcript.
    pub(super) async fn entries_to_check(
        &self,
        view: &ProviderView,
    ) -> Result<Vec<v2::protocol::read::Entry>, String> {
        let Some(cut) = self.own_cut(view) else {
            return crate::store_entries::all_entries(&self.session).await;
        };
        let before = self.summary_before();
        let first = self.session.first_ordinal();
        if before == first {
            return crate::store_entries::all_entries(&self.session).await;
        }
        let history = History::of(&self.session);
        let address = self.session.address();
        let cached = self.sealed_view_summaries.get(address, &history, before);
        let cold = cached.is_none();
        let mut summary =
            cached.unwrap_or_else(|| std::sync::Arc::new(SealedSummary::new(history, first)));
        // A later seal grows the immutable prefix. Catch up only its newly sealed entries.
        if summary.before < before && summary.ordinals().is_some() {
            let result = self
                .extend_summary(std::sync::Arc::make_mut(&mut summary), before)
                .await;
            if cold && result.is_err() {
                // The full read gives a later storage error precedence over a projection error.
                return crate::store_entries::all_entries(&self.session).await;
            }
            result?;
            #[cfg(test)]
            if cold && before > 300_000 {
                eprintln!("sealed view summary: {} bytes", summary.bytes());
            }
            self.sealed_view_summaries
                .put(address.clone(), std::sync::Arc::clone(&summary));
        }
        let Some(ordinals) = summary.ordinals() else {
            return crate::store_entries::all_entries(&self.session).await;
        };
        self.cut_entries(view, cut, before, ordinals).await
    }

    fn summary_before(&self) -> u64 {
        self.session
            .conversation
            .window_start()
            .saturating_sub(1)
            .max(self.session.first_ordinal())
    }

    pub(super) fn forget_stale_view_summary(&self) {
        self.sealed_view_summaries.forget_stale(
            self.session.address(),
            &History::of(&self.session),
            self.summary_before(),
        );
    }

    async fn extend_summary(&self, summary: &mut SealedSummary, before: u64) -> Result<(), String> {
        while summary.before < before && summary.ordinals().is_some() {
            let limit = (before - summary.before).min(8192) as usize;
            let sealed =
                crate::store_read::served_compaction_entries(&self.session, summary.before, limit)
                    .await
                    .map_err(|error| format!("{error:?}"))?;
            for entry in &sealed {
                summary.add(entry)?;
            }
            summary.before += limit as u64;
        }
        Ok(())
    }

    async fn cut_entries(
        &self,
        view: &ProviderView,
        cut: &str,
        before: u64,
        ordinals: impl Iterator<Item = u64>,
    ) -> Result<Vec<v2::protocol::read::Entry>, String> {
        let read_error = |error| format!("{error:?}");
        let named = crate::store_read::served_compaction_entries_by_mid(
            &self.session,
            &named_mids([view])
                .into_iter()
                .chain(view.built_through.clone())
                .collect::<Vec<_>>(),
        )
        .await
        .map_err(read_error)?;
        let named = broca_session_loop::entries::join_split_turns(&self.session, named)
            .await
            .map_err(read_error)?;
        let Some(cut) = named.iter().find(|entry| {
            entry
                .state
                .facts
                .as_ref()
                .is_some_and(|facts| facts.mid == cut)
        }) else {
            return crate::store_entries::all_entries(&self.session).await;
        };
        // Keep the whole live window even when the cut is inside it; the sealed summary says
        // nothing about its running calls or its last visible entries.
        let from = cut.ordinal.min(before);
        let mut entries = crate::store_entries::entries_from(&self.session, from).await?;
        let mut named_ordinals = std::collections::BTreeSet::new();
        for entry in named.into_iter().filter(|entry| entry.ordinal < from) {
            named_ordinals.insert(entry.ordinal);
            entries.push(broca_session_loop::entries::project(&entry)?);
        }
        for ordinal in ordinals.filter(|ordinal| *ordinal < from && named_ordinals.insert(*ordinal))
        {
            entries.push(
                self.entry_at(ordinal)
                    .await?
                    .ok_or_else(|| format!("sealed history no longer holds message {ordinal}"))?,
            );
        }
        entries.sort_by_key(|entry| entry.ordinal);
        Ok(entries)
    }

    async fn entry_at(&self, ordinal: u64) -> Result<Option<v2::protocol::read::Entry>, String> {
        let read = crate::store_read::served_compaction_entries(&self.session, ordinal, 1)
            .await
            .map_err(|error| format!("{error:?}"))?;
        broca_session_loop::entries::join_split_turns(&self.session, read)
            .await
            .map_err(|error| format!("{error:?}"))?
            .first()
            .filter(|entry| entry.ordinal == ordinal)
            .map(broca_session_loop::entries::project)
            .transpose()
    }

    /// The first message the session's next request can send, for a caller that asks which of
    /// `notes` it still shows: the window's first, unless the newest view cuts earlier or not at
    /// all. The views are looked at only when a note was placed before the window.
    pub(super) async fn first_sent(
        &self,
        notes: &[broca_session_store::record::PlanNotes],
    ) -> Result<u64, String> {
        let window_start = self.session.conversation.window_start();
        if !notes
            .iter()
            .any(|delivery| delivery.anchor < window_start && !delivery.notes.is_empty())
            || self.session.operations.view_accepted.is_none()
        {
            return Ok(window_start);
        }
        let state = self.view_state().await?;
        let Some(view) = state.latest() else {
            return Ok(window_start);
        };
        let after_cut = match self.own_cut(view) {
            None => self.session.first_ordinal(),
            Some(through) => self
                .session
                .find_message(through)
                .await
                .map_err(|error| format!("{error:?}"))?
                .map_or(window_start, |ordinal| ordinal + 1),
        };
        Ok(after_cut.min(window_start))
    }

    async fn include_floor(
        &self,
        entries: &mut Vec<v2::protocol::read::Entry>,
        floor: Option<u64>,
    ) -> Result<(), String> {
        if let Some(ordinal) = floor.filter(|ordinal| *ordinal > 0) {
            if let Err(index) = entries.binary_search_by_key(&ordinal, |entry| entry.ordinal) {
                if let Some(entry) = self.entry_at(ordinal).await? {
                    entries.insert(index, entry);
                }
            }
        }
        Ok(())
    }

    /// The window's entries, after the sealed ones the applied and accepted views of `state`
    /// name or bring back, in ordinal order: a session sealed behind a cut keeps only these in
    /// the transcript its next step reads (`broca_session_loop::compaction::transcript`). Nearby
    /// named entries share sealed reads without decoding the whole history, and what a run of
    /// this session read of the messages brought back is used again.
    pub(super) async fn window_and_shown(
        &self,
        state: &State,
    ) -> Result<Vec<v2::protocol::read::Entry>, String> {
        let named = named_mids(state.latest().into_iter().chain(state.applied()));
        let window_start = self.session.conversation.window_start();
        let read_error = |error| format!("{error:?}");
        let sealed = crate::store_read::served_compaction_entries_by_mid(&self.session, &named)
            .await
            .map_err(read_error)?;
        let sealed = broca_session_loop::entries::join_split_turns(&self.session, sealed)
            .await
            .map_err(read_error)?;
        let mut entries = sealed
            .iter()
            .filter(|entry| entry.ordinal < window_start)
            .map(broca_session_loop::entries::project)
            .collect::<Result<Vec<_>, _>>()?;
        entries.extend(
            broca_session_loop::compaction::entries_brought_back(&self.session, state)
                .await
                .map_err(|error| format!("{error:?}"))?,
        );
        let window =
            crate::store_read::served_compaction_entries(&self.session, window_start, usize::MAX)
                .await
                .map_err(read_error)?;
        for entry in broca_session_loop::entries::join_split_turns(&self.session, window)
            .await
            .map_err(read_error)?
        {
            entries.push(broca_session_loop::entries::project(&entry)?);
        }
        entries.sort_by_key(|entry| entry.ordinal);
        entries.dedup_by_key(|entry| entry.ordinal);
        Ok(entries)
    }

    /// Test builds check every apply's answer against the answer over every entry, so each
    /// test that applies a view proves [`Self::entries_to_check`] changes no answer. Skipped
    /// for a session longer than [`CROSS_CHECK_ENTRIES`]: the scale gate's heads are, and
    /// reading them whole is what the gate measures away.
    #[cfg(test)]
    async fn check_alike_against_every_entry(
        &self,
        entries: &[v2::protocol::read::Entry],
        latest: Option<&ProviderView>,
        view: &ProviderView,
        config: &broca_records::record::RunConfig,
        floor: Option<&str>,
        plan_version: v2::conditions::ViewPlanVersion,
    ) -> Result<(), String> {
        if crate::chat_border::Served::of(&self.session).count() > CROSS_CHECK_ENTRIES {
            return Ok(());
        }
        let every = crate::store_entries::all_entries(&self.session).await?;
        let every = crate::chat_border::with_border(&self.session, every);
        let answer = |entries: &[v2::protocol::read::Entry]| -> Result<String, String> {
            let conditions = v2::host::conditions(config, entries, false, None, floor)?;
            Ok(format!(
                "{:?}",
                v2::views::check(
                    entries,
                    latest,
                    view,
                    &conditions.rules,
                    v2::host::view_floor(&conditions),
                    plan_version,
                )
            ))
        };
        assert_eq!(
            answer(entries)?,
            answer(&every)?,
            "a view checked against its selected inputs is answered as against every entry"
        );
        Ok(())
    }
}

/// Every message `views` name, each cut's target and each message an edit drops, replaces or
/// inserts before: the sealed entries a transcript keeps in front of the window.
pub(super) fn named_mids<'a>(views: impl IntoIterator<Item = &'a ProviderView>) -> Vec<String> {
    use v2::protocol::view::{EditOp, InsertAt};
    views
        .into_iter()
        .flat_map(|view| &view.edits)
        .filter_map(|edit| match &edit.op {
            EditOp::Drop { mid, .. } | EditOp::Replace { mid, .. } => Some(mid.clone()),
            EditOp::Cut { through } => Some(through.clone()),
            EditOp::Insert {
                at: InsertAt::Before(mid),
                ..
            } => Some(mid.clone()),
            _ => None,
        })
        .collect()
}

/// The longest session a test build cross-checks each apply on.
#[cfg(test)]
const CROSS_CHECK_ENTRIES: u64 = 20_000;

fn internal(message: String) -> StoreOutcome {
    StoreOutcome::Refused(ImportRefusal::new("internal_error", message))
}
