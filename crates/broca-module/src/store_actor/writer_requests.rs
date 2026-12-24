use super::{send_preview::PreviewPhases, Commands, StoreActor};
use broca_session_loop::shared::Request;
use broca_session_store::backend::SessionBackend;
use broca_session_store::session::{
    EnrollmentOverlay, SessionError, StoredEntry, SEALED_ENTRIES_IN_MEMORY,
};
use tokio::sync::oneshot;

#[cfg(test)]
mod tests;

type EntriesReply = oneshot::Sender<Result<Vec<StoredEntry>, SessionError>>;

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Serves one request from the active run.
    pub(super) async fn serve_request(&mut self, request: Request) {
        self.serve_request_with_preview(request, None, &mut PreviewPhases::default())
            .await;
    }

    pub(super) async fn serve_request_with_preview(
        &mut self,
        request: Request,
        mailbox: Option<&mut Commands>,
        phases: &mut PreviewPhases,
    ) {
        if let Request::RidingRefresh { candidate, reply } = request {
            let _ = reply.send(Ok(Box::pin(
                self.riding_refresh(candidate, mailbox, phases),
            )
            .await));
            return;
        }
        if let Request::InEarlierPart { mid, reply } = request {
            self.answer_in_earlier_part(&mid, reply);
            return;
        }
        let request = match request {
            Request::EntriesBetween {
                from,
                through,
                reply,
            } => match self.read_beside(from, through, reply).await {
                Some(reply) => Request::EntriesBetween {
                    from,
                    through,
                    reply,
                },
                None => return,
            },
            request => request,
        };
        // A seal's own deletions come due a grace period after it, but earlier ones may be due.
        let seals = matches!(request, Request::Seal { .. });
        let active = self
            .run
            .as_mut()
            .expect("a request comes from the active run");
        let parts = self.parts.clone();
        let mut appends = crate::store_media::RunAppends {
            session: &mut self.session,
            // A result's media is stored with the result that names it.
            tool_media: &active.tool_media,
            index: &mut self.media,
            parts: &parts,
            restart_continued: self
                .restart_admitting
                .then_some(&mut self.restart_continued),
            start_by: active.start_by.and_then(|latest_ms| {
                Some(crate::store_media::StartBy {
                    submission: &active.submission.as_ref()?.0,
                    latest_ms,
                    now_ms: self.now_ms.as_ref(),
                })
            }),
        };
        let mut writer = broca_session_loop::durable::Durable {
            writer: &mut appends,
            parts: &mut self.parts,
            store: self.storage.as_ref(),
            // The run's start names the media of the send it places, which are stored with it.
            media: Some(&mut self.held),
        };
        active.link.serve(&mut writer, request).await;
        self.close_releases_of_closing_run();
        self.answer_admission();
        self.refresh_warm_config();
        if seals {
            self.collect_due = true;
        }
    }

    /// Reads the sealed messages from `from` to `through` for the run on a blocking thread and
    /// answers `reply` from there, so the actor goes on serving the session meanwhile. The read
    /// is pinned to the sealed history as it stands, which no run changes but by adding to it.
    /// Gives `reply` back for a read the actor serves itself: a short one, one that reaches the
    /// window, or any when the session has no reader of its own.
    pub(super) async fn read_beside(
        &self,
        from: u64,
        through: u64,
        reply: EntriesReply,
    ) -> Option<EntriesReply> {
        let window = self.session.conversation.window_start();
        let count = (through + 1).saturating_sub(from);
        if count <= SEALED_ENTRIES_IN_MEMORY as u64 || through >= window {
            return Some(reply);
        }
        let Some(readers) = &self.readers else {
            return Some(reply);
        };
        let overlay = match self.session.enrollment().await {
            Ok(overlay) => overlay,
            Err(error) => {
                let _ = reply.send(Err(error));
                return None;
            }
        };
        let records = self.session.stored_records(readers());
        let rules = self.session.sealed_conversation();
        tokio::task::spawn_blocking(move || {
            futures::executor::block_on(async {
                let read = records
                    .sealed_entries(rules, window, from, count as usize)
                    .await
                    .map(|entries| EnrollmentOverlay::serve(overlay.as_ref(), entries));
                let _ = reply.send(read);
            })
        });
        None
    }
}
