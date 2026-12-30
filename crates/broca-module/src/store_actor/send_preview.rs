//! History previews read one durable position without occupying a Tokio worker.

use std::sync::Arc;
use std::time::{Duration, Instant};

use broca_core::run::NoteRouteApply;
use broca_diagnostics::{spawn_blocking, JobKind};
use broca_protocol::Message;
use broca_session_loop::writer::RidingCandidate;
use broca_session_store::{
    backend::SessionBackend,
    record::Record,
    session::{Position, Session},
};
use tokio::task::JoinHandle;

use super::{
    plan_prefix::{report_failure, ComparisonError, HistoryPreview, LastSend},
    ActorSetupStore, Commands, LineageCmd, LineageStatus, StoreActor,
};

// A replay can temporarily hold two rendered bodies and a folded view. Bound concurrent
// replays so a burst of sends and refreshes does not build every session's history at once.
const PREVIEW_CONCURRENCY: u32 = 2;
static PREVIEW_SLOTS: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(PREVIEW_CONCURRENCY as usize);

/// Startup work doesn't queue ahead of previews. Start a background job only when neither
/// slot is in use, and leave the other slot available to a real send.
pub(super) async fn background_slot(
    stopping: &tokio_util::sync::CancellationToken,
) -> Option<tokio::sync::SemaphorePermit<'static>> {
    tokio::task::yield_now().await;
    while !stopping.is_cancelled() {
        if let Ok(mut slots) = PREVIEW_SLOTS.try_acquire_many(PREVIEW_CONCURRENCY) {
            return slots.split(1);
        }
        tokio::select! {
            _ = stopping.cancelled() => return None,
            _ = tokio::time::sleep(Duration::from_millis(25)) => {}
        }
    }
    None
}

#[derive(Default)]
pub(super) struct HistoryPhases {
    pub(super) snapshot: Duration,
    pub(super) replay: Duration,
    pub(super) render: Duration,
    pub(super) wire_render: Duration,
    pub(super) shape: Duration,
    pub(super) comparisons: usize,
    pub(super) previous_warm: usize,
    pub(super) previous_cold: usize,
    pub(super) family: Option<broca_provider::spec::WireFamilyId>,
    pub(super) candidate: BodySize,
    pub(super) joined: BodySize,
    pub(super) media_renders: usize,
    #[cfg(test)]
    pub(super) request_replays: usize,
    #[cfg(test)]
    pub(super) media_folds: usize,
}

#[derive(Default)]
pub(super) struct BodySize {
    pub(super) bytes: usize,
    pub(super) rows: usize,
}

impl HistoryPhases {
    fn add(&mut self, measured: Self) {
        self.snapshot += measured.snapshot;
        self.replay += measured.replay;
        self.render += measured.render;
        self.wire_render += measured.wire_render;
        self.shape += measured.shape;
        self.comparisons += measured.comparisons;
        self.previous_warm += measured.previous_warm;
        self.previous_cold += measured.previous_cold;
        self.family = measured.family.or(self.family);
        self.candidate.bytes += measured.candidate.bytes;
        self.candidate.rows += measured.candidate.rows;
        self.joined.bytes += measured.joined.bytes;
        self.joined.rows += measured.joined.rows;
        self.media_renders += measured.media_renders;
        #[cfg(test)]
        {
            self.request_replays += measured.request_replays;
            self.media_folds += measured.media_folds;
        }
    }
}

#[derive(Default)]
pub(super) struct PreviewPhases {
    pub(super) history: HistoryPhases,
    pub(super) total: Duration,
    pub(super) wait: Duration,
    pub(super) readable_wait: Duration,
}

#[derive(Default)]
pub(super) struct SendPhases {
    pub(super) details: super::timing::SendDetails,
    pub(super) preview: PreviewPhases,
    pub(super) plan: Duration,
    pub(super) hooks: Duration,
    pub(super) recovery: Duration,
    pub(super) setup: Duration,
    pub(super) ordered_history: OrderedHistory,
}

/// A comparison can cross the ordered queue write, but not any other change to the log.
#[derive(Default)]
pub(super) enum OrderedHistory {
    #[default]
    Off,
    Capture,
    Compared(Box<Comparison>),
    Drain(Box<Comparison>),
}

pub(super) struct Comparison {
    position: Position,
    generation: u64,
    attempt_seq: u64,
    replay_seq: Option<u64>,
    input: Vec<Message>,
    rides: bool,
}

impl OrderedHistory {
    pub(super) fn queue_written(
        &mut self,
        before: Position,
        after: Position,
        records: &[Record],
        staged_media: bool,
    ) {
        let Self::Compared(mut comparison) = std::mem::take(self) else {
            return;
        };
        // These records only keep the input queued; they cannot change the prior attempt's
        // freeze, the rendered history or its prospective view. In particular the queued
        // message is not yet a transcript entry. Do not extend the proof to other writes.
        if comparison.position == before
            && before.version == after.version
            && before.log == after.log
            && !staged_media
            && matches!(records, [Record::DeliveryOrdered(_), Record::QueuedSend(_)])
        {
            comparison.position = after;
            *self = Self::Drain(comparison);
        }
    }
}

pub(super) fn same_preview_input(before: &[Message], after: &[Message]) -> bool {
    // Message equality intentionally ignores tags, some of which the wire render reads.
    before == after
        && before.iter().zip(after).all(|(a, b)| {
            let (a, b) = (&a.tags, &b.tags);
            a.get() == b.get()
                && a.is_rendered() == b.is_rendered()
                && a.rides_after_results() == b.rides_after_results()
                && a.plan_note == b.plan_note
                && a.legacy_plan_note == b.legacy_plan_note
                && a.delivery() == b.delivery()
        })
}

#[derive(Clone)]
enum Work {
    Compare(Arc<(LastSend, Vec<Message>)>),
    NoteRoute,
    RidingRefresh(Arc<RidingCandidate>),
    NextView(u64),
}

enum Answer {
    Compared(Result<bool, ComparisonError>),
    NoteRoute(NoteRouteApply),
    RidingRefresh(Result<bool, String>),
    NextView(Result<bool, String>),
}

impl Work {
    async fn run<B: SessionBackend + Send + Sync + 'static>(
        &self,
        reader: &HistoryPreview<'_, B>,
        phases: &mut HistoryPhases,
    ) -> Answer {
        match self {
            Self::Compare(comparison) => {
                let (last, input) = &**comparison;
                Answer::Compared(
                    Box::pin(reader.exact_history_ride(
                        &last.attempt,
                        last.replay_seq,
                        input,
                        phases,
                    ))
                    .await,
                )
            }
            Self::NoteRoute => {
                let started = Instant::now();
                let route = Box::pin(reader.late_note_apply()).await;
                phases.replay += started.elapsed();
                Answer::NoteRoute(route)
            }
            Self::RidingRefresh(candidate) => Answer::RidingRefresh(
                Box::pin(reader.riding_refresh_history(candidate, phases)).await,
            ),
            Self::NextView(generation) => {
                let started = Instant::now();
                let ready = Box::pin(reader.next_view_at_run_start(*generation)).await;
                phases.replay += started.elapsed();
                Answer::NextView(ready)
            }
        }
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) async fn compare_send_history(
        &mut self,
        last: &LastSend,
        generation: u64,
        input: &[Message],
        mailbox: Option<&mut Commands>,
        phases: &mut SendPhases,
    ) -> bool {
        let ordered = std::mem::take(&mut phases.ordered_history);
        if let OrderedHistory::Drain(comparison) = &ordered {
            if comparison.position == self.session.position()
                && comparison.generation == generation
                && comparison.attempt_seq == last.attempt_seq
                && comparison.replay_seq == last.replay_seq
                && same_preview_input(&comparison.input, input)
            {
                return comparison.rides;
            }
        }
        let work = Work::Compare(Arc::new((last.clone(), input.to_vec())));
        let media_renders = phases.preview.history.media_renders;
        match Box::pin(self.history_preview_work(work, mailbox, &mut phases.preview)).await {
            Answer::Compared(rides) => {
                let reuse = match &rides {
                    Ok(rides) if phases.preview.history.media_renders == media_renders => {
                        Some(*rides)
                    }
                    Err(error) => {
                        report_failure(
                            self.session.head().incarnation.0,
                            &self.key,
                            error.reason(),
                        );
                        // Queueing the input doesn't change the recorded attempt's history or
                        // media at its cut, so a complete render will still give the same digest mismatch.
                        error.same_cut_digest_mismatch().then_some(false)
                    }
                    _ => None,
                };
                if let Some(rides) = reuse.filter(|_| matches!(ordered, OrderedHistory::Capture)) {
                    phases.ordered_history = OrderedHistory::Compared(Box::new(Comparison {
                        position: self.session.position(),
                        generation,
                        attempt_seq: last.attempt_seq,
                        replay_seq: last.replay_seq,
                        input: input.to_vec(),
                        rides,
                    }));
                }
                rides.unwrap_or(false)
            }
            _ => unreachable!("a history comparison returns a ride decision"),
        }
    }

    pub(super) async fn preview_note_route(
        &mut self,
        mailbox: Option<&mut Commands>,
        phases: &mut SendPhases,
    ) -> NoteRouteApply {
        match Box::pin(self.history_preview_work(Work::NoteRoute, mailbox, &mut phases.preview))
            .await
        {
            Answer::NoteRoute(route) => route,
            _ => unreachable!("a note preview returns a route"),
        }
    }

    pub(super) async fn preview_riding_refresh(
        &mut self,
        candidate: RidingCandidate,
        mailbox: Option<&mut Commands>,
        phases: &mut PreviewPhases,
    ) -> Result<bool, String> {
        let work = Work::RidingRefresh(Arc::new(candidate));
        match Box::pin(self.history_preview_work(work, mailbox, phases)).await {
            Answer::RidingRefresh(ride) => ride,
            _ => unreachable!("a refresh preview returns a ride decision"),
        }
    }

    pub(super) async fn preview_next_view(
        &mut self,
        generation: u64,
        mailbox: Option<&mut Commands>,
        phases: &mut SendPhases,
    ) -> bool {
        match Box::pin(self.history_preview_work(
            Work::NextView(generation),
            mailbox,
            &mut phases.preview,
        ))
        .await
        {
            Answer::NextView(Ok(ready)) => ready,
            Answer::NextView(Err(error)) => {
                tracing::debug!(session = %self.key.session, %error, "the next compaction view cannot be determined");
                false
            }
            _ => unreachable!("a view preview returns a view decision"),
        }
    }

    async fn history_preview_work(
        &mut self,
        work: Work,
        mut mailbox: Option<&mut Commands>,
        phases: &mut PreviewPhases,
    ) -> Answer {
        let started = Instant::now();
        if matches!(&work, Work::Compare(_)) {
            // Opening the media index reads the store. Its future need not sit inline in the
            // comparison that will later render against the index.
            Box::pin(self.media_open()).await;
            self.absorb_media();
            // If the checkpoint has no usable index, retain the build the next run would need
            // anyway. The comparison can reuse it once it covers the same log position as the
            // candidate history.
            if self.media_build.is_none() {
                self.build_media();
            }
            if let Some(task) = self.media_build.take() {
                let waiting = Instant::now();
                let built = Box::pin(self.wait_history_preview(
                    task,
                    mailbox.as_deref_mut(),
                    &mut phases.readable_wait,
                ))
                .await;
                phases.wait += waiting.elapsed();
                self.media_built(built).await;
            }
        }
        while let (Some(readers), Some(ActorSetupStore::Configured { deployment, .. })) =
            (&self.readers, &self.storage)
        {
            let position = self.session.position();
            let address = self.session.address().clone();
            let triple = self.session.head().triple.clone();
            let readers = readers.clone();
            let deployment = deployment.clone();
            let key = self.key.clone();
            let parts = self.parts.clone();
            let media = self.media.for_run();
            let media_snapshot = self.media.pin(&self.session);
            let request_shapes = self.request_shapes.clone();
            let restart_shapes = self.restart_shapes.clone();
            let work = work.clone();
            let runtime = tokio::runtime::Handle::current();
            let task = tokio::spawn(async move {
                let slot = PREVIEW_SLOTS
                    .acquire()
                    .await
                    .expect("preview slots stay open");
                spawn_blocking(JobKind::Projection, move || {
                    let _slot = slot;
                    runtime.block_on(async {
                        let mut phases = HistoryPhases::default();
                        let started = Instant::now();
                        let reader = Box::pin(Session::view_at(
                            readers(),
                            address,
                            &triple,
                            &deployment,
                            &position,
                        ))
                        .await;
                        phases.snapshot = started.elapsed();
                        let answer = match reader {
                            Ok(reader) => {
                                let reader = HistoryPreview {
                                    session: &reader,
                                    key: &key,
                                    parts: &parts,
                                    readers: Some(&readers),
                                    media,
                                    media_snapshot,
                                    request_shapes: &request_shapes,
                                    restart_shapes: restart_shapes.as_deref(),
                                };
                                Some(work.run(&reader, &mut phases).await)
                            }
                            Err(_) => None,
                        };
                        (answer, phases)
                    })
                })
                .await
            });
            let waiting = Instant::now();
            let result = Box::pin(self.wait_history_preview(
                task,
                mailbox.as_deref_mut(),
                &mut phases.readable_wait,
            ))
            .await;
            phases.wait += waiting.elapsed();
            let Ok(Ok((answer, measured))) = result else {
                break;
            };
            phases.history.add(measured);
            if self.session.position() != position {
                // A read may sync the writer; never use a preview of a different position.
                continue;
            }
            if let Some(answer) = answer {
                phases.total += started.elapsed();
                return answer;
            }
            break;
        }
        // An in-memory test actor has no independent reader. If an on-disk read failed,
        // the writer can still have the state the original comparison needs.
        let answer = work.run(&self.history_preview(), &mut phases.history).await;
        phases.total += started.elapsed();
        answer
    }

    async fn wait_history_preview<T>(
        &mut self,
        mut task: JoinHandle<T>,
        mailbox: Option<&mut Commands>,
        readable_wait: &mut Duration,
    ) -> Result<T, tokio::task::JoinError> {
        let Some(mailbox) = mailbox else {
            return task.await;
        };
        while mailbox.deferred.is_empty() {
            let started = Instant::now();
            let command = tokio::select! {
                biased;
                result = &mut task => {
                    *readable_wait += started.elapsed();
                    return result;
                }
                command = mailbox.recv() => command,
            };
            *readable_wait += started.elapsed();
            let Some(command) = command else {
                break;
            };
            if let Some(other) = self.answer_read(command).await {
                // The first mutation fences even later reads. Put it back in front of
                // the mailbox so every operation after that mutation sees its result.
                mailbox.deferred.push_front(other);
                break;
            }
        }
        task.await
    }

    /// Answers `command` when it only asks for the session's state, as [`only_reads`] tells, and
    /// gives any other back.
    pub(super) async fn answer_read(&mut self, command: LineageCmd) -> Option<LineageCmd> {
        match command {
            LineageCmd::StoreRead { request, reply } => {
                let _ = reply.send(Box::pin(self.store_read(&request)).await);
            }
            LineageCmd::Status { reply } => {
                let _ = reply.send(self.lineage_status());
            }
            LineageCmd::MemoryReport { reply } => {
                let _ = reply.send(crate::memory_report::MemoryAnswer::Store(Box::new(
                    self.memory(),
                )));
            }
            other => return Some(other),
        }
        None
    }

    pub(super) fn lineage_status(&self) -> LineageStatus {
        match &self.run {
            Some(_) if self.sign_in_probing() => LineageStatus::Probing,
            Some(active) => LineageStatus::Active {
                run_id: active.run_id.clone(),
                step: self
                    .session
                    .operations
                    .run
                    .as_ref()
                    .map_or(0, |run| run.completed_steps),
            },
            _ => LineageStatus::Idle,
        }
    }
}

/// Whether `command` only asks for the session's state, which [`StoreActor::answer_read`] answers
/// also while another command is being worked on.
pub(super) fn only_reads(command: &LineageCmd) -> bool {
    matches!(
        command,
        LineageCmd::StoreRead { .. } | LineageCmd::Status { .. } | LineageCmd::MemoryReport { .. }
    )
}
