//! A send's history comparison reads one durable position without occupying a Tokio worker.

use std::time::{Duration, Instant};

use broca_core::run::NoteRouteApply;
use broca_diagnostics::{spawn_blocking, JobKind};
use broca_protocol::Message;
use broca_session_store::{backend::SessionBackend, record::Attempt, session::Session};
use tokio::task::JoinHandle;

use super::{
    plan_prefix::HistoryPreview, ActorSetupStore, Commands, LineageCmd, LineageStatus, StoreActor,
};

// A replay can temporarily hold two rendered bodies and a folded view. Bound concurrent
// replays so a burst of sends does not build every session's history at once.
static PREVIEW_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);

#[derive(Default)]
pub(super) struct HistoryPhases {
    pub(super) snapshot: Duration,
    pub(super) replay: Duration,
    pub(super) render: Duration,
}

#[derive(Default)]
pub(super) struct SendPhases {
    pub(super) history: HistoryPhases,
    pub(super) plan: Duration,
    pub(super) preview: Duration,
    pub(super) preview_wait: Duration,
    pub(super) hooks: Duration,
    pub(super) recovery: Duration,
    pub(super) setup: Duration,
}

enum Work<'a> {
    Compare(&'a Attempt, &'a [Message]),
    NoteRoute,
}

enum Answer {
    Compared(bool),
    NoteRoute(NoteRouteApply),
}

impl Work<'_> {
    async fn run<B: SessionBackend + Send + Sync + 'static>(
        &self,
        reader: &HistoryPreview<'_, B>,
        phases: &mut HistoryPhases,
    ) -> Answer {
        match self {
            Self::Compare(attempt, input) => {
                Answer::Compared(Box::pin(reader.history_rides(attempt, input, phases)).await)
            }
            Self::NoteRoute => {
                let started = Instant::now();
                let route = Box::pin(reader.late_note_apply()).await;
                phases.replay += started.elapsed();
                Answer::NoteRoute(route)
            }
        }
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) async fn compare_send_history(
        &mut self,
        attempt: &Attempt,
        input: &[Message],
        mailbox: Option<&mut Commands>,
        phases: &mut SendPhases,
    ) -> bool {
        match Box::pin(self.send_preview(Work::Compare(attempt, input), mailbox, phases)).await {
            Answer::Compared(rides) => rides,
            Answer::NoteRoute(_) => unreachable!("a history comparison returns a ride decision"),
        }
    }

    pub(super) async fn preview_note_route(
        &mut self,
        mailbox: Option<&mut Commands>,
        phases: &mut SendPhases,
    ) -> NoteRouteApply {
        match Box::pin(self.send_preview(Work::NoteRoute, mailbox, phases)).await {
            Answer::NoteRoute(route) => route,
            Answer::Compared(_) => unreachable!("a note preview returns a route"),
        }
    }

    async fn send_preview(
        &mut self,
        work: Work<'_>,
        mut mailbox: Option<&mut Commands>,
        phases: &mut SendPhases,
    ) -> Answer {
        let started = Instant::now();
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
            let request_shapes = self.request_shapes.clone();
            let input = match work {
                Work::Compare(attempt, input) => Some((attempt.clone(), input.to_vec())),
                Work::NoteRoute => None,
            };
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
                                    request_shapes: &request_shapes,
                                };
                                let work = match &input {
                                    Some((attempt, input)) => Work::Compare(attempt, input),
                                    None => Work::NoteRoute,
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
            let result = Box::pin(self.wait_send_preview(task, mailbox.as_deref_mut())).await;
            phases.preview_wait += waiting.elapsed();
            let Ok(Ok((answer, measured))) = result else {
                break;
            };
            phases.history.snapshot += measured.snapshot;
            phases.history.replay += measured.replay;
            phases.history.render += measured.render;
            if self.session.position() != position {
                // A read may sync the writer; never use a preview of a different position.
                continue;
            }
            if let Some(answer) = answer {
                phases.preview += started.elapsed();
                return answer;
            }
            break;
        }
        // An in-memory test actor has no independent reader. If an on-disk read failed,
        // the writer can still have the state the original comparison needs.
        let answer = work.run(&self.history_preview(), &mut phases.history).await;
        phases.preview += started.elapsed();
        answer
    }

    async fn wait_send_preview<T>(
        &mut self,
        mut task: JoinHandle<T>,
        mailbox: Option<&mut Commands>,
    ) -> Result<T, tokio::task::JoinError> {
        let Some(mailbox) = mailbox else {
            return task.await;
        };
        while mailbox.deferred.is_none() {
            tokio::select! {
                biased;
                result = &mut task => return result,
                command = mailbox.recv() => match command {
                    Some(LineageCmd::StoreRead { request, reply }) => {
                        let _ = reply.send(Box::pin(self.store_read(&request)).await);
                    }
                    Some(LineageCmd::Status { reply }) => {
                        let _ = reply.send(self.lineage_status());
                    }
                    Some(LineageCmd::MemoryReport { reply }) => {
                        let _ = reply.send(crate::memory_report::MemoryAnswer::Store(Box::new(self.memory())));
                    }
                    other => {
                        // The first mutation fences even later reads. Put it back in front of
                        // the mailbox so every operation after that mutation sees its result.
                        mailbox.deferred = other;
                        break;
                    }
                },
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
