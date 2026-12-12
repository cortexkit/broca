//! History previews read one durable position without occupying a Tokio worker.

use std::sync::Arc;
use std::time::{Duration, Instant};

use broca_core::run::NoteRouteApply;
use broca_diagnostics::{spawn_blocking, JobKind};
use broca_protocol::Message;
use broca_session_loop::writer::RidingCandidate;
use broca_session_store::{backend::SessionBackend, session::Session};
use tokio::task::JoinHandle;

use super::{
    plan_prefix::{HistoryPreview, LastSend},
    ActorSetupStore, Commands, LineageCmd, LineageStatus, StoreActor,
};

// A replay can temporarily hold two rendered bodies and a folded view. Bound concurrent
// replays so a burst of sends and refreshes does not build every session's history at once.
static PREVIEW_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);

#[derive(Default)]
pub(super) struct HistoryPhases {
    pub(super) snapshot: Duration,
    pub(super) replay: Duration,
    pub(super) render: Duration,
    #[cfg(test)]
    pub(super) request_replays: usize,
    #[cfg(test)]
    pub(super) media_folds: usize,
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
}

#[derive(Clone)]
enum Work {
    Compare(Arc<(LastSend, Vec<Message>)>),
    NoteRoute,
    RidingRefresh(Arc<RidingCandidate>),
}

enum Answer {
    Compared(bool),
    NoteRoute(NoteRouteApply),
    RidingRefresh(Result<bool, String>),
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
                    Box::pin(reader.history_rides(&last.attempt, last.replay_seq, input, phases))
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
        }
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) async fn compare_send_history(
        &mut self,
        last: &LastSend,
        input: &[Message],
        mailbox: Option<&mut Commands>,
        phases: &mut SendPhases,
    ) -> bool {
        let work = Work::Compare(Arc::new((last.clone(), input.to_vec())));
        match Box::pin(self.history_preview_work(work, mailbox, &mut phases.preview)).await {
            Answer::Compared(rides) => rides,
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
            phases.history.snapshot += measured.snapshot;
            phases.history.replay += measured.replay;
            phases.history.render += measured.render;
            #[cfg(test)]
            {
                phases.history.request_replays += measured.request_replays;
                phases.history.media_folds += measured.media_folds;
            }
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
        while mailbox.deferred.is_none() {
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
            match command {
                Some(LineageCmd::StoreRead { request, reply }) => {
                    let _ = reply.send(Box::pin(self.store_read(&request)).await);
                }
                Some(LineageCmd::Status { reply }) => {
                    let _ = reply.send(self.lineage_status());
                }
                Some(LineageCmd::MemoryReport { reply }) => {
                    let _ = reply.send(crate::memory_report::MemoryAnswer::Store(Box::new(
                        self.memory(),
                    )));
                }
                other => {
                    // The first mutation fences even later reads. Put it back in front of
                    // the mailbox so every operation after that mutation sees its result.
                    mailbox.deferred = other;
                    break;
                }
            }
        }
        task.await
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
